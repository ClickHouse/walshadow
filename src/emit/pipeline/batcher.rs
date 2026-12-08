//! Insert batcher — per-table accumulation stage.
//!
//! Merges encoded column chunks ([`PlacedSegment`]) per destination table
//! into budget-sized ClickHouse Native blocks (`InsertBatch`), so rows from
//! every producer and xact share one part per flush window per table
//! instead of one part per producer per xact.
//!
//! Single hub task owns one `TableEncoder` per table; per-table task
//! sharding / hash(pk) splitting is the plan's later optimization.
//!
//! Flush triggers: `row_budget`, `byte_budget`, a per-table deadline armed
//! on first buffered row (so a cold table's rows reach an inserter within
//! `flush_timeout`, else the watermark pins behind them), and explicit
//! flush-all from the DDL/TRUNCATE barrier or shutdown. Each `InsertBatch`
//! carries the `(seq, rows)` counts the ack collector needs.
//!
//! Sleep until earliest table deadline. Checking once per `flush_timeout` can
//! delay a flush by almost twice configured timeout

use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use clickhouse_c::Allocator;
use tokio::sync::{mpsc, oneshot, watch};
use tokio_util::task::AbortOnDropHandle;
// Use Tokio clock so tests can pause time
use tokio::time::Instant;

use crate::backfill::tuple::{BackfillTuple, TupleData, copy_slot, metadata_patch};
use crate::budget::MemoryPermit;
use crate::ch::EmitterError;
use crate::config::ResolvedConfig;
use crate::decode::datum::Datum;
#[cfg(any(test, feature = "test-support"))]
use crate::decode::heap_decoder::CommittedTuple;
use crate::decode::heap_decoder::TupleView;
use crate::decode::heap_decoder::view_block_data_into;
use crate::emit::ch_emitter::{Append, EncodedChunk, TableEncoder, TablePlan};
use crate::emit::ch_emitter::{OP_INSERT, RowStamp};
use crate::emit::column::{ColumnBuf, ColumnEncoding};
use crate::emit::pipeline::encode::EncodedRun;
use crate::emit::pipeline::fatal::Fatal;
use crate::emit::route::RouteSnapshot;
use crate::emit::stats::EmitterStats;
use crate::mimalloc;
use crate::schema::{RelDescriptor, TableKey};
use crate::task_scope;
use foldhash::HashMap;

/// Byte half of dual trigger with configured row cap on one batcher hop.
/// Bounds channel items for fat detoasted rows that would pin many MiB
/// before the row cap fires
pub const DECODE_CHUNK_BYTES: usize = 4 << 20;

/// Partial-batch flush deadline when operator left `flush_timeout` at 0;
/// without it a cold table's rows pin the watermark indefinitely.
const DEFAULT_PIPELINE_FLUSH: Duration = Duration::from_millis(100);

/// Source relation and route captured during planning
#[derive(Clone)]
pub struct RowTable {
    pub rel: Arc<RelDescriptor>,
    pub route: Arc<RouteSnapshot>,
}

/// Planned segment placed under its seq
pub struct PlacedSegment {
    pub seq: u64,
    pub chunks: Vec<EncodedChunk>,
    /// Released once every table holding these rows emits its batch
    pub permit: Option<Arc<crate::budget::MemoryPermit>>,
}

#[cfg(any(test, feature = "test-support"))]
impl PlacedSegment {
    /// Segment of owned rows under one table, each encoded as its own op
    pub fn of_rows(
        seq: u64,
        rel: &Arc<RelDescriptor>,
        route: &Arc<RouteSnapshot>,
        rows: &[CommittedTuple],
    ) -> Result<Self, crate::ch::EmitterError> {
        use crate::emit::pipeline::plan_spool::{ChunkBuilder, op_code};
        let mut builder = ChunkBuilder::new(usize::MAX, usize::MAX);
        let leaf = route.partition.as_ref().map(|p| p.leaf);
        for r in rows {
            let op = op_code(r.decoded.op)?;
            builder.append((), rel, route, |enc| {
                enc.append_routed(r, &route.mapping, op, leaf)
            })?;
        }
        Ok(Self {
            seq,
            chunks: builder.take().into_iter().map(|(_, c)| c).collect(),
            permit: None,
        })
    }
}

/// `(seq, mapped cells)` per row of `segments`, see [`EncodedChunk::cells`]
#[cfg(test)]
pub(crate) fn segment_rows(
    segments: &[PlacedSegment],
) -> Vec<(u64, Vec<crate::decode::datum::Datum>)> {
    segments
        .iter()
        .flat_map(|s| {
            s.chunks
                .iter()
                .flat_map(|c| c.cells())
                .map(move |cells| (s.seq, cells))
        })
        .collect()
}

#[derive(Debug, thiserror::Error)]
#[error("batcher channel closed")]
pub struct BatcherClosed;

/// Per-column name + CH type string. Inserter parses `type_repr` into its
/// own `TypeAst` (`Send` but not `Sync`, so unshareable).
#[derive(Clone)]
pub struct ColMeta {
    pub name: String,
    pub type_repr: String,
    pub cells_inserted: Arc<AtomicU64>,
}

/// Immutable per-table block shape, shared by every batch of that table
/// until a barrier rebuilds it (bumping `schema_epoch`).
pub struct BatchMeta {
    pub table_key: TableKey,
    pub inserts: Vec<crate::emit::ch_emitter::InsertQuery>,
    /// Order matches `InsertBatch::buffers`: mapped columns then the
    /// synthetic ones (lsn, xid, commit_ts, delete marker when configured).
    pub columns: Vec<ColMeta>,
    pub schema_epoch: u64,
    pub rows_inserted: Arc<AtomicU64>,
}

impl BatchMeta {
    fn from_plan(
        plan: &TablePlan,
        table_key: TableKey,
        schema_epoch: u64,
        stats: &EmitterStats,
    ) -> Self {
        let col_meta = |name: &String, type_repr: &String, encoding: &ColumnEncoding| ColMeta {
            name: name.clone(),
            type_repr: type_repr.clone(),
            cells_inserted: stats
                .cells_inserted_by_type
                .counter(&(type_repr.clone(), encoding.label())),
        };
        let mut columns = Vec::with_capacity(plan.columns.len() + 4);
        for c in &plan.columns {
            columns.push(col_meta(&c.name, &c.type_repr, &c.encoding));
        }
        for synth in [
            Some(&plan.synth_lsn),
            Some(&plan.synth_xid),
            Some(&plan.synth_commit_ts),
            plan.synth_is_deleted.as_ref(),
            plan.synth_leaf.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            columns.push(col_meta(&synth.name, &synth.type_repr, &synth.encoding));
        }
        Self {
            rows_inserted: stats.rows_inserted_by_table.counter(&table_key),
            table_key,
            inserts: plan.inserts.clone(),
            columns,
            schema_epoch,
        }
    }
}

/// Rows per Native block; an INSERT carries several under its own limits
pub(crate) const NATIVE_BLOCK_ROWS: usize = 1 << 20;
/// Uncompressed column bytes per Native block
pub(crate) const NATIVE_BLOCK_BYTES: usize = 16 << 20;

/// Owned column slabs of one Native block
pub(crate) struct BlockSlabs {
    pub(crate) buffers: Vec<ColumnBuf>,
    pub(crate) n_rows: usize,
}

/// One independently-durable INSERT's worth of rows in one or more blocks;
/// `per_seq` tags which xacts' rows it carries for ack accounting.
pub(crate) struct InsertBatch {
    pub(crate) meta: Arc<BatchMeta>,
    pub(crate) blocks: Vec<BlockSlabs>,
    pub(crate) n_rows: usize,
    pub(crate) per_seq: Vec<(u64, u64)>,
    /// Output bytes held, shrunk once blocks compress
    pub(crate) encoded: crate::budget::MemoryPermit,
}

/// Rows and `FlushAll` share one FIFO channel so a barrier's flush can never
/// process ahead of rows enqueued before it — else flush seals a partial set
/// and falsely signals "earlier data sealed", pinning the durability wait.
pub enum BatcherMsg {
    /// Segments staged across commits, one hop for the lot, amortizing the
    /// channel send + cross-thread wakeup that dominates coordination
    /// under sustained load
    Segments(Vec<PlacedSegment>),
    /// Encode job for segments staged across commits, merged once it
    /// finishes; later messages wait behind it
    Encoded(AbortOnDropHandle<Result<EncodedRun, String>>),
    /// Load rows, encoded straight into their destinations' open blocks
    Load(Slab),
    /// Seal every open table, push to inserters, reply. Barrier (drain before
    /// DDL/TRUNCATE) and shutdown.
    FlushAll(oneshot::Sender<()>),
}

#[derive(Clone, Copy)]
pub struct BatcherConfig {
    pub row_budget: usize,
    pub byte_budget: usize,
    pub inserters: usize,
    /// Partial-batch deadline, 0 takes pipeline default
    pub flush_timeout: Duration,
}

struct Table {
    /// Open block
    enc: TableEncoder,
    /// Source `enc` is planned for; load rows encode against its plan
    source: RowTable,
    /// Blocks sealed into the open INSERT
    sealed: Vec<BlockSlabs>,
    sealed_rows: usize,
    sealed_bytes: usize,
    allocated_bytes: usize,
    meta: Arc<BatchMeta>,
    seq_counts: Vec<(u64, u64)>,
    /// Admission covering open rows, until the output pool takes them
    slice_permits: Vec<Arc<crate::budget::MemoryPermit>>,
    deadline: Option<Instant>,
}

impl Table {
    /// Rows in the open INSERT
    fn rows(&self) -> usize {
        self.sealed_rows + self.enc.rows
    }

    /// Close the open block into the open INSERT
    fn seal_block(&mut self) -> Result<(), String> {
        if self.enc.rows == 0 {
            return Ok(());
        }
        let (buffers, n_rows) = self.enc.take_block();
        self.sealed_rows += n_rows;
        self.sealed_bytes += buffers
            .iter()
            .map(ColumnBuf::allocated_bytes)
            .sum::<usize>();
        self.sealed.push(BlockSlabs { buffers, n_rows });
        Ok(())
    }
}

#[derive(Default)]
struct Tables {
    slots: HashMap<TableKey, usize>,
    open: Vec<Table>,
}

impl Tables {
    fn slot(&mut self, ctx: &RowCtx<'_>, t: &RowTable) -> Result<usize, String> {
        // Batch partitions sharing root's destination together under root
        let key = TableKey::new(
            t.rel.rfn.db_node,
            t.route.batch_owner(&t.rel.rel_name).clone(),
        );
        let e = match self.slots.entry(key) {
            Entry::Occupied(e) => return Ok(*e.get()),
            Entry::Vacant(e) => e,
        };
        let (enc, meta) = table_encoder(ctx, e.key().clone(), t)?;
        self.open.push(Table {
            enc,
            source: t.clone(),
            sealed: Vec::new(),
            sealed_rows: 0,
            sealed_bytes: 0,
            allocated_bytes: 0,
            meta,
            seq_counts: Vec::new(),
            slice_permits: Vec::new(),
            deadline: None,
        });
        Ok(*e.insert(self.open.len() - 1))
    }
}

/// Read column overrides from route captured during planning.
/// Configuration barrier clears cached plans before applying column changes
fn table_encoder(
    ctx: &RowCtx<'_>,
    key: TableKey,
    t: &RowTable,
) -> Result<(TableEncoder, Arc<BatchMeta>), String> {
    let plan = TablePlan::for_route(ctx.alloc, &t.rel, &t.route).map_err(|e| e.to_string())?;
    let meta = Arc::new(BatchMeta::from_plan(&plan, key, ctx.epoch, ctx.stats));
    let enc = TableEncoder::new(plan).map_err(|e| e.to_string())?;
    Ok((enc, meta))
}

struct BatchOutput {
    sender: async_channel::Sender<InsertBatch>,
    budget: crate::budget::MemoryBudget,
    partial_bytes: AtomicUsize,
    batch_limit: usize,
    sent_nanos: AtomicU64,
}

/// Per-message routing state shared by every row of one `BatcherMsg`
struct RowCtx<'a> {
    cfg: BatcherConfig,
    out: &'a BatchOutput,
    alloc: Allocator,
    epoch: u64,
    stats: &'a EmitterStats,
}

/// Spawn the batcher hub. `msg_rx` is one FIFO channel so a flush seals
/// every row enqueued before it; `out` carries sealed batches to inserters.
pub(crate) fn spawn(
    mut msg_rx: mpsc::Receiver<BatcherMsg>,
    out: async_channel::Sender<InsertBatch>,
    cfg: BatcherConfig,
    budget: crate::budget::MemoryBudget,
    fatal: Fatal,
    stats: Arc<EmitterStats>,
    mut config_rx: Option<watch::Receiver<Arc<ResolvedConfig>>>,
) -> AbortOnDropHandle<()> {
    task_scope::spawn(async move {
        let alloc = Allocator::global(&mimalloc::MiMalloc);
        let out = BatchOutput {
            sender: out,
            batch_limit: (budget.admission_max() / cfg.inserters.max(1)).max(1),
            budget,
            partial_bytes: AtomicUsize::new(0),
            sent_nanos: AtomicU64::new(0),
        };
        let mut tables = Tables::default();
        let mut epoch: u64 = 0;
        let stats = stats.as_ref();
        // Reuse one timer for earliest table deadline and reset it only when
        // that deadline changes. Timer starts ready, but select branch remains
        // disabled until a table has a deadline
        let deadline = tokio::time::sleep(Duration::ZERO);
        tokio::pin!(deadline);
        let mut armed: Option<Instant> = None;
        loop {
            let next = tables.open.iter().filter_map(|t| t.deadline).min();
            if next != armed {
                armed = next;
                if let Some(at) = next {
                    deadline.as_mut().reset(at);
                }
            }
            let waiting = Instant::now();
            let clock = BatcherClock { stats, out: &out };
            tokio::select! {
                msg = msg_rx.recv() => {
                    let busy = clock.woke(waiting);
                    match msg {
                        Some(BatcherMsg::Segments(segments)) => {
                            let live = effective_cfg(&cfg, snapshot(config_rx.as_ref()).as_deref());
                            let ctx = RowCtx { cfg: live, out: &out, alloc, epoch, stats };
                            let mut res = Ok(());
                            for segment in segments {
                                res = handle_segment(&mut tables, &ctx, segment).await;
                                if res.is_err() {
                                    break;
                                }
                            }
                            if let Err(e) = res {
                                fatal.set(format!("batcher: {e}"));
                                break;
                            }
                        }
                        Some(BatcherMsg::Encoded(job)) => {
                            let run = match job.await {
                                Ok(Ok(run)) => run,
                                Ok(Err(e)) => {
                                    fatal.set(format!("encode: {e}"));
                                    break;
                                }
                                Err(e) => {
                                    fatal.set(format!("encode job: {e}"));
                                    break;
                                }
                            };
                            let live = effective_cfg(&cfg, snapshot(config_rx.as_ref()).as_deref());
                            let ctx = RowCtx { cfg: live, out: &out, alloc, epoch, stats };
                            let permit = run.permit.map(Arc::new);
                            let mut res = Ok(());
                            for (chunk, seqs) in run.chunks {
                                res = merge_chunk(&mut tables, &ctx, chunk, &seqs, permit.as_ref()).await;
                                if res.is_err() {
                                    break;
                                }
                            }
                            if let Err(e) = res {
                                fatal.set(format!("batcher: {e}"));
                                break;
                            }
                        }
                        Some(BatcherMsg::Load(slab)) => {
                            let live = effective_cfg(&cfg, snapshot(config_rx.as_ref()).as_deref());
                            let ctx = RowCtx { cfg: live, out: &out, alloc, epoch, stats };
                            if let Err(e) = handle_load(&mut tables, &ctx, slab).await {
                                fatal.set(format!("batcher: {e}"));
                                break;
                            }
                        }
                        Some(BatcherMsg::FlushAll(reply)) => {
                            if let Err(e) = flush_all(&mut tables, &out, &mut epoch, stats).await {
                                fatal.set(format!("batcher barrier flush: {e}"));
                                break;
                            }
                            let _ = reply.send(());
                        }
                        // All senders dropped: final flush
                        None => {
                            if let Err(e) = flush_all(&mut tables, &out, &mut epoch, stats).await {
                                fatal.set(format!("batcher final flush: {e}"));
                            }
                            break;
                        }
                    }
                    clock.done(busy);
                }
                () = &mut deadline, if armed.is_some() => {
                    let busy = clock.woke(waiting);
                    if let Err(e) = flush_due(&mut tables.open, &out, Instant::now(), stats).await {
                        fatal.set(format!("batcher deadline flush: {e}"));
                        break;
                    }
                    clock.done(busy);
                }
                // Apply changed limits to next message. Tables that already
                // contain rows keep their current deadlines
                _ = config_changed(&mut config_rx) => {
                    clock.done(clock.woke(waiting));
                }
            }
        }
    })
}

/// Latest resolved snapshot off the watch, `None` when the overlay is off.
/// Feeds live batch knobs only; column overrides ride the route snapshot.
fn snapshot(rx: Option<&watch::Receiver<Arc<ResolvedConfig>>>) -> Option<Arc<ResolvedConfig>> {
    rx.map(|rx| rx.borrow().clone())
}

/// Effective batch knobs: the live resolved snapshot when the overlay is wired,
/// else the boot config. A zero `flush_timeout` falls back to the pipeline
/// default so a cold table can't pin the watermark.
fn effective_cfg(boot: &BatcherConfig, resolved: Option<&ResolvedConfig>) -> BatcherConfig {
    let cfg = resolved.map_or(*boot, |r| BatcherConfig {
        row_budget: r.row_budget,
        byte_budget: r.byte_budget,
        inserters: boot.inserters,
        flush_timeout: r.flush_timeout,
    });
    if cfg.flush_timeout.is_zero() {
        BatcherConfig {
            flush_timeout: DEFAULT_PIPELINE_FLUSH,
            ..cfg
        }
    } else {
        cfg
    }
}

/// Resolve once the config watch republishes; parks forever when the overlay
/// is off, so the select branch stays inert.
async fn config_changed(rx: &mut Option<watch::Receiver<Arc<ResolvedConfig>>>) {
    if let Some(rx) = rx {
        let _ = rx.changed().await;
    } else {
        std::future::pending::<()>().await
    }
}

/// Merge each chunk of a planned segment into its destination's batch
async fn handle_segment(
    tables: &mut Tables,
    ctx: &RowCtx<'_>,
    segment: PlacedSegment,
) -> Result<(), String> {
    for chunk in segment.chunks {
        let seqs = [(segment.seq, chunk.rows as u64)];
        merge_chunk(tables, ctx, chunk, &seqs, segment.permit.as_ref()).await?;
    }
    Ok(())
}

/// Merge one chunk whose rows belong to `seqs` into its destination's batch
async fn merge_chunk(
    tables: &mut Tables,
    ctx: &RowCtx<'_>,
    mut chunk: EncodedChunk,
    seqs: &[(u64, u64)],
    permit: Option<&Arc<crate::budget::MemoryPermit>>,
) -> Result<(), String> {
    ctx.stats
        .insertbatch_rows_in
        .fetch_add(chunk.rows as u64, Ordering::Relaxed);
    let rt = RowTable {
        rel: chunk.rel.clone(),
        route: chunk.route.clone(),
    };
    let slot = tables.slot(ctx, &rt)?;
    let t = &mut tables.open[slot];
    if !t.enc.accepts(&chunk.buffers) {
        // Same destination, other layout: seal what it holds first
        emit_batch(t, ctx.out, ctx.stats).await?;
        (t.enc, t.meta) = table_encoder(ctx, t.meta.table_key.clone(), &rt)?;
        t.source = rt;
    }
    let rows = chunk.rows;
    // Empty block takes any chunk, so this retries at most once
    while t
        .enc
        .append_block(&mut chunk.buffers, rows)
        .map_err(|e| e.to_string())?
        == Append::Full
    {
        t.seal_block()?;
    }
    appended(tables, ctx, slot, seqs, permit).await
}

/// Encode each load row into its destination's open block
async fn handle_load(tables: &mut Tables, ctx: &RowCtx<'_>, mut slab: Slab) -> Result<(), String> {
    ctx.stats
        .insertbatch_rows_in
        .fetch_add(slab.rows.len() as u64, Ordering::Relaxed);
    let slots = slab
        .tables
        .iter()
        .map(|t| tables.slot(ctx, t))
        .collect::<Result<Vec<_>, _>>()?;
    let mut view = TupleView::default();
    for row in &mut slab.rows {
        let i = row.table as usize;
        let (rt, slot) = (&slab.tables[i], slots[i]);
        let t = &mut tables.open[slot];
        plan_source(t, ctx, rt).await?;
        let seq = row.seq;
        row.encode(&mut view, rt, |append| {
            // Empty block takes any row, so this retries at most once
            while append(&mut t.enc).map_err(|e| e.to_string())? == Append::Full {
                t.seal_block()?;
            }
            Ok(())
        })?;
        appended(tables, ctx, slot, &[(seq, 1)], slab.permit.as_ref()).await?;
    }
    Ok(())
}

/// Plan `t`'s open block for rows of `rt`. Another source of the same
/// layout seals the block, another layout emits the batch
async fn plan_source(t: &mut Table, ctx: &RowCtx<'_>, rt: &RowTable) -> Result<(), String> {
    if Arc::ptr_eq(&t.source.rel, &rt.rel) && Arc::ptr_eq(&t.source.route, &rt.route) {
        return Ok(());
    }
    let (enc, meta) = table_encoder(ctx, t.meta.table_key.clone(), rt)?;
    if t.enc.accepts(&enc.buffers) {
        t.seal_block()?;
    } else {
        emit_batch(t, ctx.out, ctx.stats).await?;
        t.meta = meta;
    }
    t.enc = enc;
    t.source = rt.clone();
    Ok(())
}

/// Account rows of `seqs` just appended to `slot`, sealing what limits
/// call for
async fn appended(
    tables: &mut Tables,
    ctx: &RowCtx<'_>,
    slot: usize,
    seqs: &[(u64, u64)],
    slice_permit: Option<&Arc<crate::budget::MemoryPermit>>,
) -> Result<(), String> {
    let t = &mut tables.open[slot];
    // Rows sharing a permit arrive consecutively, so check only last entry
    if let Some(p) = slice_permit
        && t.slice_permits
            .last()
            .is_none_or(|held| !Arc::ptr_eq(held, p))
    {
        t.slice_permits.push(p.clone());
    }
    for &(seq, rows) in seqs {
        match t.seq_counts.last_mut() {
            Some((s, c)) if *s == seq => *c += rows,
            _ => t.seq_counts.push((seq, rows)),
        }
    }
    if t.deadline.is_none() {
        t.deadline = Some(Instant::now() + ctx.cfg.flush_timeout);
    }
    if t.enc.rows >= NATIVE_BLOCK_ROWS || t.enc.approx_bytes >= NATIVE_BLOCK_BYTES {
        t.seal_block()?;
    }
    let bytes = t.sealed_bytes
        + t.enc
            .buffers
            .iter()
            .map(ColumnBuf::allocated_bytes)
            .sum::<usize>();
    let grown = bytes - t.allocated_bytes;
    // Most load rows fit in reserved capacity; skip shared counters for them
    if grown > 0 {
        ctx.out.partial_bytes.fetch_add(grown, Ordering::Relaxed);
        ctx.stats
            .batcher_open_bytes
            .fetch_add(grown as u64, Ordering::Relaxed);
        t.allocated_bytes = bytes;
    }
    let batch_limit = ctx.cfg.byte_budget.min(ctx.out.batch_limit);
    if t.rows() >= ctx.cfg.row_budget || bytes >= batch_limit {
        emit_batch(t, ctx.out, ctx.stats).await?;
    }
    if ctx.out.partial_bytes.load(Ordering::Relaxed)
        >= ctx.cfg.byte_budget.min(ctx.out.budget.admission_max())
    {
        for table in &mut tables.open {
            emit_batch(table, ctx.out, ctx.stats).await?;
        }
    }
    Ok(())
}

/// Seal one table's buffered rows into an [`InsertBatch`] and hand to an
/// inserter. No-op when empty. Bumps `insertbatch_batches_out` once the batch
/// is on the inserter channel (the inserter bumps `inserter_batches_in` once it
/// drains).
async fn emit_batch(t: &mut Table, out: &BatchOutput, stats: &EmitterStats) -> Result<(), String> {
    let open = std::mem::take(&mut t.allocated_bytes);
    out.partial_bytes.fetch_sub(open, Ordering::Relaxed);
    stats
        .batcher_open_bytes
        .fetch_sub(open as u64, Ordering::Relaxed);
    t.seal_block()?;
    t.deadline = None;
    let blocks = std::mem::take(&mut t.sealed);
    let (n_rows, bytes) = (
        std::mem::take(&mut t.sealed_rows),
        std::mem::take(&mut t.sealed_bytes),
    );
    if n_rows == 0 {
        t.seq_counts.clear();
        t.slice_permits.clear();
        return Ok(());
    }
    let per_seq = std::mem::take(&mut t.seq_counts);
    // Separate pool avoids waiting on decoded payload held by this batch.
    // Oversized batch waits for whole compartment, then holds rest unmetered
    let sending = Instant::now();
    let mut encoded = out
        .budget
        .admit(bytes.min(out.budget.admission_max()))
        .await;
    encoded.settle(bytes as u64);
    // Output pool covers these rows from here to insert ack
    t.slice_permits.clear();
    let batch = InsertBatch {
        meta: t.meta.clone(),
        blocks,
        n_rows,
        per_seq,
        encoded,
    };
    out.sender
        .send(batch)
        .await
        .map_err(|_| "inserter queue closed".to_string())?;
    let sent = sending.elapsed().as_nanos() as u64;
    out.sent_nanos.fetch_add(sent, Ordering::Relaxed);
    stats.batcher_send_nanos.fetch_add(sent, Ordering::Relaxed);
    stats
        .insertbatch_batches_out
        .fetch_add(1, Ordering::Relaxed);
    Ok(())
}

struct BatcherClock<'a> {
    stats: &'a EmitterStats,
    out: &'a BatchOutput,
}

struct BatcherBusy {
    since: Instant,
    sent_before: u64,
}

impl BatcherClock<'_> {
    fn woke(&self, waiting: Instant) -> BatcherBusy {
        self.stats
            .batcher_idle_nanos
            .fetch_add(waiting.elapsed().as_nanos() as u64, Ordering::Relaxed);
        BatcherBusy {
            since: Instant::now(),
            sent_before: self.out.sent_nanos.load(Ordering::Relaxed),
        }
    }

    fn done(&self, busy: BatcherBusy) {
        let sent = self
            .out
            .sent_nanos
            .load(Ordering::Relaxed)
            .saturating_sub(busy.sent_before);
        let elapsed = busy.since.elapsed().as_nanos() as u64;
        self.stats
            .batcher_busy_nanos
            .fetch_add(elapsed.saturating_sub(sent), Ordering::Relaxed);
    }
}

/// Flush tables whose deadlines have passed. `emit_batch` clears each deadline,
/// including when encoder is empty
async fn flush_due(
    tables: &mut [Table],
    out: &BatchOutput,
    now: Instant,
    stats: &EmitterStats,
) -> Result<(), String> {
    for t in tables {
        if t.deadline.is_some_and(|d| now >= d) {
            emit_batch(t, out, stats).await?;
        }
    }
    Ok(())
}

/// Seal every table, drop all encoders, bump `epoch` so next rows rebuild
/// against post-DDL descriptors and inserters re-parse cached types.
async fn flush_all(
    tables: &mut Tables,
    out: &BatchOutput,
    epoch: &mut u64,
    stats: &EmitterStats,
) -> Result<(), String> {
    for t in &mut tables.open {
        if t.rows() > 0 {
            emit_batch(t, out, stats).await?;
        }
    }
    tables.slots.clear();
    tables.open.clear();
    *epoch += 1;
    Ok(())
}

pub(crate) fn decode_err(rel: &RelDescriptor, e: impl std::fmt::Display) -> String {
    format!("bootstrap: {} tuple decode: {e}", rel.rel_name)
}

/// Rows per load slab; the byte limit bounds wide rows
const LOAD_SEGMENT_ROWS: usize = 65536;

/// Routed load rows, encoded by the batcher straight into its open blocks
#[derive(Default)]
pub struct Slab {
    pub(crate) tables: Vec<RowTable>,
    pub(crate) rows: Vec<LoadRow>,
    pub(crate) bytes: usize,
    /// Leaf permit riding these rows to insert ack
    pub(crate) permit: Option<Arc<MemoryPermit>>,
    /// Lane queue share, released once the batcher encoded the slab
    pub(crate) queued: Option<MemoryPermit>,
}

pub(crate) struct LoadRow {
    pub(crate) seq: u64,
    /// Index into containing slab's `tables`
    pub(crate) table: u32,
    tuple: BackfillTuple,
    /// Resolved external values
    patch: Vec<(usize, Datum)>,
}

impl Slab {
    pub(crate) fn push(
        &mut self,
        seq: u64,
        rel: &Arc<RelDescriptor>,
        route: &Arc<RouteSnapshot>,
        tuple: BackfillTuple,
        patch: Vec<(usize, Datum)>,
    ) {
        let table = match self
            .tables
            .iter()
            .rposition(|t| Arc::ptr_eq(&t.rel, rel) && Arc::ptr_eq(&t.route, route))
        {
            Some(i) => i,
            None => {
                self.tables.push(RowTable {
                    rel: rel.clone(),
                    route: route.clone(),
                });
                self.tables.len() - 1
            }
        };
        self.bytes += crate::backfill::tuple::approx_bytes(&tuple)
            + patch.iter().map(|(_, v)| v.approx_bytes()).sum::<usize>();
        self.rows.push(LoadRow {
            seq,
            table: table as u32,
            tuple,
            patch,
        });
    }

    pub(crate) fn due(&self) -> bool {
        self.rows.len() >= LOAD_SEGMENT_ROWS || self.bytes >= DECODE_CHUNK_BYTES
    }

    /// `(seq, rows)` per seq run
    pub(crate) fn seq_rows(&self) -> Vec<(u64, u64)> {
        let mut out: Vec<(u64, u64)> = Vec::new();
        for row in &self.rows {
            match out.last_mut() {
                Some((s, n)) if *s == row.seq => *n += 1,
                _ => out.push((row.seq, 1)),
            }
        }
        out
    }

    /// Heap rows of `cells` under one seq
    #[cfg(test)]
    pub(crate) fn of_cells(seq: u64, t: &RowTable, rows: &[Vec<Option<Datum>>]) -> Self {
        let mut slab = Self::default();
        for cells in rows {
            let tuple = BackfillTuple {
                rfn: t.rel.rfn,
                xid: 0,
                xmax: 0,
                infomask: 0,
                source_lsn: 0,
                page_lsn: 0,
                blkno: 0,
                offnum: 1,
                data: TupleData::from_cells(cells),
                pending: None,
            };
            slab.push(seq, &t.rel, &t.route, tuple, Vec::new());
        }
        slab
    }

    /// Each row encoded into its own chunk, under its seq
    #[cfg(test)]
    pub(crate) fn encoded(mut self) -> Vec<(u64, crate::emit::ch_emitter::EncodedChunk)> {
        use crate::emit::pipeline::plan_spool::ChunkBuilder;
        let mut out = Vec::new();
        let mut view = TupleView::default();
        for row in &mut self.rows {
            let (t, seq) = (&self.tables[row.table as usize], row.seq);
            let mut chunks = ChunkBuilder::new(usize::MAX, usize::MAX);
            row.encode(&mut view, t, |append| {
                chunks.append((), &t.rel, &t.route, append).unwrap();
                Ok(())
            })
            .unwrap();
            out.extend(chunks.take().into_iter().map(|(_, c)| (seq, c)));
        }
        out
    }

    /// `(seq, mapped cells)` per row
    #[cfg(test)]
    pub(crate) fn cells(self) -> Vec<(u64, Vec<Datum>)> {
        self.encoded()
            .into_iter()
            .flat_map(|(seq, c)| c.cells().into_iter().map(move |cells| (seq, cells)))
            .collect()
    }
}

impl LoadRow {
    /// Encode as an insert at its load version against `t`'s plan, through
    /// `append`, which seals and retries on [`Append::Full`]. `view` is
    /// scratch, refilled per heap row
    pub(crate) fn encode<'r>(
        &'r mut self,
        view: &mut TupleView<'r>,
        t: &RowTable,
        append: impl FnOnce(
            &mut dyn FnMut(&mut TableEncoder) -> Result<Append, EmitterError>,
        ) -> Result<(), String>,
    ) -> Result<(), String> {
        let LoadRow { tuple, patch, .. } = self;
        let tuple: &'r BackfillTuple = tuple;
        let RowTable { rel, route } = t;
        let stamp = RowStamp {
            source_lsn: tuple.source_lsn,
            xid: tuple.xid,
            commit_ts: 0,
            op_code: OP_INSERT,
            leaf: route.partition.as_ref().map(|p| p.leaf),
        };
        let appended = match &tuple.data {
            TupleData::Heap(data) => {
                view_block_data_into(data, rel, view).map_err(|e| decode_err(rel, e))?;
                metadata_patch(tuple, rel, patch);
                append(&mut |enc| enc.append_view(rel, &view.datums, patch, &stamp))
            }
            TupleData::Copy(row) => append(&mut |enc| {
                enc.append_slots(|src| Ok(copy_slot(row, rel, src.index)), &stamp)
            }),
        };
        appended.map_err(|e| format!("bootstrap: encode {}: {e}", rel.rel_name))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::datum::build;
    use crate::decode::heap_decoder::{CommittedTuple, DecodedHeap, DecodedTuple, HeapOp};
    use crate::mapping::{ColumnMapping, TableMapping, TableTarget};
    use crate::schema::{RelAttr, RelDescriptor, RelName, ReplIdent};
    use tokio::sync::oneshot;
    use walrus::pg::walparser::RelFileNode;

    fn rel_named(table: &str) -> Arc<RelDescriptor> {
        Arc::new(RelDescriptor {
            rfn: RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node: 16385,
            },
            oid: 16385,
            toast_oid: 0,
            namespace_oid: 2200,
            rel_name: RelName::new("public", table),
            kind: b'r',
            persistence: b'p',
            ancestors: Vec::new(),
            replident: ReplIdent::Default { pk_attnums: None },
            attributes: vec![RelAttr {
                attnum: 1,
                name: "id".into(),
                type_oid: 23,
                typmod: -1,
                not_null: true,
                dropped: false,
                type_name: "int4".into(),
                type_byval: true,
                type_len: 4,
                type_align: b'i',
                type_storage: b'p',
                missing_default: None,
                domain_elem: None,
            }],
        })
    }

    fn route_named(table: &str) -> Arc<RouteSnapshot> {
        RouteSnapshot::freeze(
            Arc::new(TableMapping {
                target: TableTarget::new("default", table),
                columns: vec![ColumnMapping {
                    src_attnum: 1,
                    target_name: "id".into(),
                    target_type: "Int32".into(),
                    type_pinned: false,
                }],
                tees: Vec::new(),
            }),
            Arc::default(),
            Default::default(),
        )
    }

    fn row(seq: u64, id: i32) -> BatcherMsg {
        row_for("t", seq, id)
    }

    fn row_for(table: &str, seq: u64, id: i32) -> BatcherMsg {
        one(rel_named(table), route_named(table), tuple(seq, id))
    }

    fn one(
        rel: Arc<RelDescriptor>,
        route: Arc<RouteSnapshot>,
        (seq, row): (u64, CommittedTuple),
    ) -> BatcherMsg {
        BatcherMsg::Segments(vec![
            PlacedSegment::of_rows(seq, &rel, &route, &[row]).unwrap(),
        ])
    }

    fn tuple(seq: u64, id: i32) -> (u64, CommittedTuple) {
        (
            seq,
            CommittedTuple {
                decoded: DecodedHeap {
                    rfn: RelFileNode {
                        spc_node: 1663,
                        db_node: 5,
                        rel_node: 16385,
                    },
                    xid: 7,
                    source_lsn: 0x1000 + id as u64,
                    op: HeapOp::Insert,
                    new: Some(DecodedTuple {
                        columns: vec![Some(build::int4(id))],
                        partial: false,
                    }),
                    old: None,
                },
                commit_ts: 0,
                commit_lsn: (seq + 1) * 100,
            },
        )
    }

    fn text_table(target_type: &str) -> (Arc<RelDescriptor>, Arc<RouteSnapshot>) {
        let mut rel = rel_named("t");
        let attr = &mut Arc::make_mut(&mut rel).attributes[0];
        attr.type_oid = 25;
        attr.type_name = "text".into();
        attr.type_len = -1;
        attr.type_byval = false;
        let route = RouteSnapshot::freeze(
            Arc::new(TableMapping {
                target: TableTarget::new("default", "t"),
                columns: vec![ColumnMapping {
                    src_attnum: 1,
                    target_name: "id".into(),
                    target_type: target_type.into(),
                    type_pinned: false,
                }],
                tees: Vec::new(),
            }),
            Arc::default(),
            Default::default(),
        );
        (rel, route)
    }

    /// Rows from two xacts coalesce into budget-sized batches; per-seq counts
    /// (what the ack collector compares) reconcile across the split.
    #[tokio::test]
    async fn coalesces_and_tracks_per_seq_counts() {
        let (msg_tx, msg_rx) = mpsc::channel(64);
        let (batches_tx, batches_rx) = async_channel::bounded(64);
        let fatal = Fatal::new();
        let handle = spawn(
            msg_rx,
            batches_tx,
            BatcherConfig {
                row_budget: 2,
                inserters: 1,
                byte_budget: 1 << 30,
                flush_timeout: Duration::from_secs(3600),
            },
            crate::budget::MemoryBudget::new(1 << 30),
            fatal.clone(),
            Arc::new(EmitterStats::default()),
            None,
        );
        for id in 0..3 {
            msg_tx.send(row(0, id)).await.expect("send seq0");
        }
        for id in 0..2 {
            msg_tx.send(row(1, id)).await.expect("send seq1");
        }
        // Drop sender → final flush + graceful exit
        drop(msg_tx);

        let mut total = 0u64;
        let mut per_seq = std::collections::BTreeMap::new();
        while let Ok(b) = batches_rx.recv().await {
            total += b.n_rows as u64;
            for (seq, n) in b.per_seq {
                *per_seq.entry(seq).or_insert(0) += n;
            }
        }
        handle.await.expect("batcher task");
        assert_eq!(total, 5, "all rows sealed exactly once");
        assert_eq!(per_seq, [(0, 3), (1, 2)].into(), "rows per seq");
        assert!(fatal.message().is_none(), "no fatal: {:?}", fatal.message());
    }

    /// Route-carried `config_column` override reaches the encoder plan
    /// unchanged with no config watch wired — the snapshot is the only
    /// override source (spec §Tests / Route and config)
    #[tokio::test]
    async fn route_override_snapshot_reaches_plan() {
        let (msg_tx, msg_rx) = mpsc::channel(8);
        let (batches_tx, batches_rx) = async_channel::bounded(8);
        let fatal = Fatal::new();
        let handle = spawn(
            msg_rx,
            batches_tx,
            BatcherConfig {
                row_budget: 1,
                inserters: 1,
                byte_budget: 1 << 30,
                flush_timeout: Duration::from_secs(3600),
            },
            crate::budget::MemoryBudget::new(1 << 30),
            fatal.clone(),
            Arc::new(EmitterStats::default()),
            None,
        );
        // Int32 → UInt32 is wire-compatible (same fixed width), admissible
        let mut rules = crate::column_rules::ColumnRulesBuilder::new();
        rules.add(
            &RelName::new("public", "t"),
            crate::runtime_config::MatchKind::Exact,
            "id",
            crate::runtime_config::MatchKind::Exact,
            crate::column_rules::ColumnRule {
                target_type: Some("UInt32".into()),
                ..Default::default()
            },
        );
        let route = RouteSnapshot::freeze(
            Arc::new(TableMapping {
                target: TableTarget::new("default", "t"),
                columns: vec![ColumnMapping {
                    src_attnum: 1,
                    target_name: "id".into(),
                    target_type: "Int32".into(),
                    type_pinned: false,
                }],
                tees: Vec::new(),
            }),
            Arc::new(rules.finish().0),
            Default::default(),
        );
        msg_tx
            .send(one(rel_named("t"), route, tuple(0, 1)))
            .await
            .expect("send row");
        drop(msg_tx);
        let batch = batches_rx.recv().await.expect("one batch");
        assert_eq!(batch.meta.columns[0].name, "id");
        assert_eq!(
            batch.meta.columns[0].type_repr, "UInt32",
            "override rode the route snapshot into the plan"
        );
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    /// Partitions sharing root's destination batch together under root.
    /// Partitions staged in tables of their own must not share a key, or
    /// later siblings' rows insert into the first sibling's table
    #[tokio::test]
    async fn staged_partitions_batch_apart_from_shared_ones() {
        use crate::emit::route::PartitionOf;
        let (msg_tx, msg_rx) = mpsc::channel(8);
        let (batches_tx, batches_rx) = async_channel::bounded(8);
        let fatal = Fatal::new();
        let handle = spawn(
            msg_rx,
            batches_tx,
            BatcherConfig {
                row_budget: 10,
                inserters: 1,
                byte_budget: 1 << 30,
                flush_timeout: Duration::from_secs(3600),
            },
            crate::budget::MemoryBudget::new(1 << 30),
            fatal.clone(),
            Arc::new(EmitterStats::default()),
            None,
        );
        let root = RelName::new("public", "m");
        for (leaf, table, shared) in [
            (1, "m", true),
            (2, "m", true),
            (3, "m__wspending_3", false),
            (4, "m__wspending_4", false),
        ] {
            let route = route_named(table).with_partition(PartitionOf {
                root: root.clone(),
                leaf,
                shared,
            });
            let row = one(
                rel_named(&format!("m_{leaf}")),
                route,
                tuple(0, leaf as i32),
            );
            msg_tx.send(row).await.expect("send row");
        }
        drop(msg_tx);
        let mut batches = Vec::new();
        while let Ok(b) = batches_rx.recv().await {
            let table = b.meta.inserts[0]
                .sql
                .split('`')
                .nth(3)
                .expect("INSERT INTO `db`.`table`")
                .to_owned();
            batches.push((b.meta.table_key.rel.name.to_string(), table, b.n_rows));
        }
        handle.await.expect("batcher task");
        batches.sort();
        assert_eq!(
            batches,
            [
                ("m".into(), "m".into(), 2),
                ("m_3".into(), "m__wspending_3".into(), 1),
                ("m_4".into(), "m__wspending_4".into(), 1),
            ]
        );
        assert!(fatal.message().is_none(), "{:?}", fatal.message());
    }

    /// FlushAll seals everything sent before it and replies, even below budget
    /// with a huge deadline (the barrier's drain-before-DDL step). Shared FIFO
    /// channel means the first-enqueued row can't be missed.
    #[tokio::test]
    async fn flush_all_seals_rows_enqueued_before_it() {
        let (msg_tx, msg_rx) = mpsc::channel(64);
        let (batches_tx, batches_rx) = async_channel::bounded(64);
        let fatal = Fatal::new();
        let handle = spawn(
            msg_rx,
            batches_tx,
            BatcherConfig {
                row_budget: 1_000,
                inserters: 1,
                byte_budget: 1 << 30,
                // Huge deadline: only FlushAll, not the timer, can seal
                flush_timeout: Duration::from_secs(3600),
            },
            crate::budget::MemoryBudget::new(1 << 30),
            fatal.clone(),
            Arc::new(EmitterStats::default()),
            None,
        );
        msg_tx.send(row(0, 1)).await.expect("send row");
        let (reply_tx, reply_rx) = oneshot::channel();
        msg_tx
            .send(BatcherMsg::FlushAll(reply_tx))
            .await
            .expect("send flush");
        reply_rx.await.expect("flush-all ack");
        let batch = batches_rx.recv().await.expect("one batch");
        assert_eq!(batch.n_rows, 1);
        assert_eq!(batch.per_seq, [(0, 1)]);
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    /// Batcher under a paused clock; `flush_timeout` is the only deadline knob,
    /// budgets stay out of reach unless a test lowers them.
    fn spawn_deadline_batcher(
        cfg: BatcherConfig,
        config_rx: Option<watch::Receiver<Arc<ResolvedConfig>>>,
    ) -> (
        mpsc::Sender<BatcherMsg>,
        async_channel::Receiver<InsertBatch>,
        Fatal,
        AbortOnDropHandle<()>,
    ) {
        let (msg_tx, msg_rx) = mpsc::channel(64);
        let (batches_tx, batches_rx) = async_channel::bounded(64);
        let fatal = Fatal::new();
        let handle = spawn(
            msg_rx,
            batches_tx,
            cfg,
            crate::budget::MemoryBudget::new(cfg.byte_budget.max(1)),
            fatal.clone(),
            Arc::new(EmitterStats::default()),
            config_rx,
        );
        (msg_tx, batches_rx, fatal, handle)
    }

    fn partial_block_cfg(flush_timeout: Duration) -> BatcherConfig {
        BatcherConfig {
            row_budget: 1_000,
            inserters: 1,
            byte_budget: 1 << 30,
            flush_timeout,
        }
    }

    /// `flush_timeout` is an upper bound, not a ticker period: a row arriving
    /// mid-period still flushes one timeout later, not at the next tick at or
    /// after the deadline (which would land in `[timeout, 2 * timeout)`).
    #[tokio::test(start_paused = true)]
    async fn deadline_bounds_flush_at_one_timeout() {
        let (msg_tx, batches_rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(1)), None);
        // Offset the row from batcher start so a period-aligned ticker is out
        // of phase with the deadline
        tokio::time::sleep(Duration::from_millis(600)).await;
        let sent = Instant::now();
        msg_tx.send(row(0, 1)).await.expect("send row");
        let batch = batches_rx.recv().await.expect("deadline batch");
        let waited = sent.elapsed();
        assert_eq!(batch.n_rows, 1);
        assert!(
            (Duration::from_secs(1)..Duration::from_millis(1100)).contains(&waited),
            "flushed after {waited:?}, want one configured timeout"
        );
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    /// Each table's deadline is armed by its own first row, so a later table
    /// flushes later — no shared phase collapses them onto one tick.
    #[tokio::test(start_paused = true)]
    async fn tables_flush_at_independent_deadlines() {
        let (msg_tx, batches_rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(1)), None);
        let start = Instant::now();
        msg_tx.send(row_for("a", 0, 1)).await.expect("send a");
        tokio::time::sleep(Duration::from_millis(400)).await;
        msg_tx.send(row_for("b", 0, 2)).await.expect("send b");

        let first = batches_rx.recv().await.expect("first batch");
        let first_at = start.elapsed();
        let second = batches_rx.recv().await.expect("second batch");
        let second_at = start.elapsed();
        assert_eq!(first.meta.table_key.rel, RelName::new("public", "a"));
        assert_eq!(second.meta.table_key.rel, RelName::new("public", "b"));
        assert!(
            (Duration::from_secs(1)..Duration::from_millis(1100)).contains(&first_at),
            "table a flushed at {first_at:?}"
        );
        assert!(
            (Duration::from_millis(1400)..Duration::from_millis(1500)).contains(&second_at),
            "table b flushed at {second_at:?}"
        );
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    /// Deadline belongs to the block, not the last row: rows landing inside an
    /// open block coalesce without pushing the seal out.
    #[tokio::test(start_paused = true)]
    async fn extra_rows_do_not_extend_deadline() {
        let (msg_tx, batches_rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(1)), None);
        let start = Instant::now();
        msg_tx.send(row(0, 1)).await.expect("send first");
        tokio::time::sleep(Duration::from_millis(500)).await;
        msg_tx.send(row(0, 2)).await.expect("send second");
        let batch = batches_rx.recv().await.expect("deadline batch");
        let waited = start.elapsed();
        assert_eq!(batch.n_rows, 2, "both rows in one block");
        assert!(
            (Duration::from_secs(1)..Duration::from_millis(1100)).contains(&waited),
            "flushed after {waited:?}, deadline stayed on the first row"
        );
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    #[tokio::test]
    async fn encoded_budget_waits_for_insert_owner_even_after_queue_drains() {
        let (tx, rx, fatal, handle) = spawn_deadline_batcher(
            BatcherConfig {
                row_budget: 1,
                byte_budget: 1,
                inserters: 1,
                flush_timeout: Duration::from_secs(60),
            },
            None,
        );
        tx.send(row(0, 1)).await.unwrap();
        let first = rx.recv().await.unwrap();
        tx.send(row(1, 2)).await.unwrap();
        let (reply, mut flushed) = oneshot::channel();
        tx.send(BatcherMsg::FlushAll(reply)).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut flushed)
                .await
                .is_err()
        );
        assert!(rx.is_empty());
        assert_eq!(first.per_seq, vec![(0, 1)]);
        drop(first);
        let second = rx.recv().await.unwrap();
        assert_eq!(second.per_seq, vec![(1, 1)]);
        flushed.await.unwrap();
        drop(second);
        drop(tx);
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    #[tokio::test]
    async fn partial_tables_share_byte_limit() {
        let (tx, rx, fatal, handle) = spawn_deadline_batcher(
            BatcherConfig {
                row_budget: 1_000,
                byte_budget: 1024,
                inserters: 1,
                flush_timeout: Duration::from_secs(60),
            },
            None,
        );
        for i in 0..40 {
            tx.send(row_for(&format!("t{i}"), i, 1)).await.unwrap();
        }
        let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.n_rows, 1);
        let mut seqs = first.per_seq.clone();
        drop(first);
        drop(tx);
        while let Ok(batch) = rx.recv().await {
            seqs.extend_from_slice(&batch.per_seq);
        }
        seqs.sort_unstable();
        assert_eq!(seqs, (0..40).map(|i| (i, 1)).collect::<Vec<_>>());
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    /// Shared byte trip seals every open table, skipping ones a row trip
    /// already emptied
    #[tokio::test]
    async fn shared_byte_trip_skips_emptied_tables() {
        let (tx, rx, fatal, handle) = spawn_deadline_batcher(
            BatcherConfig {
                row_budget: 2,
                byte_budget: 1024,
                inserters: 1,
                flush_timeout: Duration::from_secs(60),
            },
            None,
        );
        tx.send(row_for("t0", 0, 1)).await.unwrap();
        tx.send(row_for("t0", 1, 2)).await.unwrap();
        for i in 1..60 {
            tx.send(row_for(&format!("t{i}"), i + 1, 1)).await.unwrap();
        }
        drop(tx);
        let mut rows = 0;
        while let Ok(batch) = rx.recv().await {
            rows += batch.n_rows;
        }
        assert_eq!(rows, 61);
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    #[tokio::test]
    async fn oversized_string_batches_make_progress_without_losing_rows() {
        let (tx, rx, fatal, handle) = spawn_deadline_batcher(
            BatcherConfig {
                row_budget: 1000,
                byte_budget: 1024,
                inserters: 2,
                flush_timeout: Duration::from_secs(60),
            },
            None,
        );
        for i in 0..2 {
            let (rel, route) = text_table("String");
            let mut r = tuple(i, 1);
            r.1.decoded.new.as_mut().unwrap().columns =
                vec![Some(build::text("x".repeat(64 << 10)))];
            tx.send(one(rel, route, r)).await.unwrap();
        }
        let first = rx.recv().await.unwrap();
        assert!(first.encoded.bytes() >= 64 << 10);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), rx.recv())
                .await
                .is_err()
        );
        assert_eq!(first.per_seq, vec![(0, 1)]);
        drop(first);
        let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.per_seq, vec![(1, 1)]);
        drop(second);
        drop(tx);
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    /// Rows encoded at planning, one chunk per segment
    fn segment(
        seq: u64,
        rel: &Arc<RelDescriptor>,
        route: &Arc<RouteSnapshot>,
        rows: Vec<(u64, CommittedTuple)>,
    ) -> BatcherMsg {
        let rows: Vec<_> = rows.into_iter().map(|(_, r)| r).collect();
        let segment = PlacedSegment::of_rows(seq, rel, route, &rows).unwrap();
        assert_eq!(segment.chunks.len(), 1, "one chunk per segment");
        BatcherMsg::Segments(vec![segment])
    }

    /// Resident admission covers rows until their batch emits; the tail's
    /// output pool holds them from there to insert ack
    #[tokio::test]
    async fn emit_releases_resident_admission() {
        let resident = crate::budget::MemoryBudget::new(1 << 20);
        let (tx, rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
        let (rel, route) = text_table("Nullable(String)");
        let mut seg = PlacedSegment::of_rows(0, &rel, &route, &[text_row(0, 0, "a").1]).unwrap();
        seg.permit = Some(Arc::new(resident.try_admit(4096).unwrap()));
        tx.send(BatcherMsg::Segments(vec![seg])).await.unwrap();
        assert!(resident.resident_bytes() > 0);
        let (reply_tx, reply_rx) = oneshot::channel();
        tx.send(BatcherMsg::FlushAll(reply_tx)).await.unwrap();
        reply_rx.await.unwrap();
        let batch = rx.recv().await.unwrap();
        assert_eq!(
            resident.resident_bytes(),
            0,
            "released while batch awaits insert"
        );
        drop((batch, tx));
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    /// One encode job over several commits' pending segments merges like
    /// their placed segments, rows counted per seq; a job encoding other
    /// than the planned rows fails the pipeline
    #[tokio::test]
    async fn encode_jobs_merge_like_segments() {
        use crate::emit::pipeline::encode::{self, Encoders, PendingSegment};
        use crate::emit::pipeline::plan_spool::{PlanItem, PlanWriter, Segment, SegmentBody};
        let tmp = tempfile::tempdir().unwrap();
        let (rel, route) = text_table("Nullable(String)");
        let pending = |seq: u64, rows: &[(i32, &str)]| {
            let path = tmp.path().join(format!("{seq}.plan"));
            let mut w = PlanWriter::create(path, 1 << 20, 1 << 20).deferring();
            let table = w.table(&rel, 0, || Some(route.clone()));
            for &(id, text) in rows {
                w.push_cells(text_row(seq, id, text).1.decoded, table)
                    .unwrap();
            }
            let mut rd = w.seal(0, 0).unwrap().replay().unwrap();
            let mut found = Vec::new();
            while let Some(PlanItem::Segment(Segment {
                body: SegmentBody::Pending(records),
                rows,
                ..
            })) = rd.next_item().unwrap()
            {
                found.push(PendingSegment { seq, rows, records });
            }
            assert_eq!(found.len(), 1, "one pending segment");
            found.pop().unwrap()
        };
        let commits: [(u64, &[(i32, &str)]); 3] = [
            (0, &[(0, "a"), (1, "")]),
            (1, &[(2, "ccc")]),
            (2, &[(3, "dd")]),
        ];
        let mut wires = Vec::new();
        for jobbed in [false, true] {
            let (tx, rx, fatal, handle) =
                spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
            if jobbed {
                let segments = commits.iter().map(|(seq, rows)| pending(*seq, rows));
                let job = encode::spawn(
                    segments.collect(),
                    None,
                    Encoders::default(),
                    Arc::default(),
                );
                tx.send(BatcherMsg::Encoded(job)).await.unwrap();
            } else {
                for (seq, rows) in commits {
                    let rows = rows.iter().map(|&(id, t)| text_row(seq, id, t)).collect();
                    tx.send(segment(seq, &rel, &route, rows)).await.unwrap();
                }
            }
            drop(tx);
            let b = rx.recv().await.unwrap();
            assert!(rx.recv().await.is_err(), "one batch");
            assert_eq!(b.per_seq, [(0, 2), (1, 1), (2, 1)]);
            wires.push(
                b.blocks[0]
                    .buffers
                    .iter()
                    .map(|c| format!("{:?}", c.wire()))
                    .collect::<Vec<_>>(),
            );
            handle.await.unwrap();
            assert!(!fatal.is_set());
        }
        assert_eq!(wires[0], wires[1]);

        let (tx, _rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
        let mut short = pending(0, &[(0, "a")]);
        short.rows = 2;
        let job = encode::spawn(vec![short], None, Encoders::default(), Arc::default());
        tx.send(BatcherMsg::Encoded(job)).await.unwrap();
        handle.await.unwrap();
        let msg = fatal.message().unwrap();
        assert!(msg.contains("encoded 1 rows, planned 2"), "{msg}");
    }

    fn text_row(seq: u64, id: i32, text: &str) -> (u64, CommittedTuple) {
        let mut r = tuple(seq, id);
        r.1.decoded.new.as_mut().unwrap().columns = vec![Some(build::text(text))];
        r
    }

    /// Chunks of several transactions merge into one batch with string
    /// offsets rebased, matching one-row chunks
    #[tokio::test]
    async fn segments_merge_like_rows() {
        let (rel, route) = text_table("Nullable(String)");
        let texts = [(0, "a"), (0, ""), (1, "ccc"), (2, "dd")];
        let mut wires = Vec::new();
        for chunked in [false, true] {
            let (tx, rx, fatal, handle) =
                spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
            if chunked {
                for seq in 0..3 {
                    let rows = texts
                        .iter()
                        .enumerate()
                        .filter(|(_, (s, _))| *s == seq)
                        .map(|(i, (s, t))| text_row(*s, i as i32, t))
                        .collect();
                    tx.send(segment(seq, &rel, &route, rows)).await.unwrap();
                }
            } else {
                for (i, (s, t)) in texts.iter().enumerate() {
                    tx.send(one(rel.clone(), route.clone(), text_row(*s, i as i32, t)))
                        .await
                        .unwrap();
                }
            }
            drop(tx);
            let b = rx.recv().await.unwrap();
            assert!(rx.recv().await.is_err(), "one batch");
            assert_eq!(b.n_rows, 4);
            assert_eq!(b.per_seq, [(0, 2), (1, 1), (2, 1)]);
            wires.push(
                b.blocks[0]
                    .buffers
                    .iter()
                    .map(|c| format!("{:?}", c.wire()))
                    .collect::<Vec<_>>(),
            );
            handle.await.unwrap();
            assert!(!fatal.is_set());
        }
        assert_eq!(wires[0], wires[1]);
    }

    /// Chunk that would push oracle cells past the seal threshold opens the
    /// next block of the same INSERT
    #[tokio::test]
    async fn oracle_seal_moves_chunk_to_next_block() {
        let (tx, rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
        // First stays under the block seal, the pair crosses the oracle seal
        let sizes = [
            NATIVE_BLOCK_BYTES / 2,
            crate::ops::oracle::ORACLE_BATCH_SEAL_BYTES - NATIVE_BLOCK_BYTES / 4,
        ];
        let (rel, route) = text_table("Array(Nullable(String))");
        for (seq, len) in (0..).zip(sizes) {
            let text = "x".repeat(len);
            tx.send(segment(seq, &rel, &route, vec![text_row(seq, 1, &text)]))
                .await
                .unwrap();
        }
        drop(tx);
        let b = rx.recv().await.unwrap();
        assert!(rx.recv().await.is_err(), "one INSERT");
        assert_eq!(b.per_seq, [(0, 1), (1, 1)]);
        assert_eq!(
            b.blocks.iter().map(|b| b.n_rows).collect::<Vec<_>>(),
            [1, 1]
        );
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    fn load(
        seq: u64,
        (rel, route): &(Arc<RelDescriptor>, Arc<RouteSnapshot>),
        texts: &[&str],
    ) -> BatcherMsg {
        let t = RowTable {
            rel: rel.clone(),
            route: route.clone(),
        };
        let rows: Vec<_> = texts.iter().map(|x| vec![Some(build::text(x))]).collect();
        BatcherMsg::Load(Slab::of_cells(seq, &t, &rows))
    }

    /// Load rows encode into the open block as segments merge into it.
    /// Another source of the same layout seals the block, another layout
    /// the INSERT
    #[tokio::test]
    async fn load_rows_encode_like_segments_per_source() {
        let a = text_table("Nullable(String)");
        let mut wires = Vec::new();
        for loaded in [false, true] {
            let (tx, rx, fatal, handle) =
                spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
            if loaded {
                tx.send(load(0, &a, &["a", ""])).await.unwrap();
                tx.send(load(1, &a, &["ccc"])).await.unwrap();
            } else {
                let rows = vec![text_row(0, 0, "a"), text_row(0, 0, "")];
                tx.send(segment(0, &a.0, &a.1, rows)).await.unwrap();
                tx.send(segment(1, &a.0, &a.1, vec![text_row(1, 0, "ccc")]))
                    .await
                    .unwrap();
            }
            drop(tx);
            let b = rx.recv().await.unwrap();
            assert!(rx.recv().await.is_err(), "one batch");
            assert_eq!(b.per_seq, [(0, 2), (1, 1)]);
            let wire = b.blocks[0].buffers[0].wire();
            wires.push(format!("{wire:?}"));
            handle.await.unwrap();
            assert!(!fatal.is_set());
        }
        assert_eq!(wires[0], wires[1]);

        let (tx, rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
        tx.send(load(0, &a, &["a", "b"])).await.unwrap();
        tx.send(load(1, &text_table("Nullable(String)"), &["c"]))
            .await
            .unwrap();
        tx.send(load(2, &text_table("String"), &["d"]))
            .await
            .unwrap();
        drop(tx);
        let mut blocks = Vec::new();
        while let Ok(b) = rx.recv().await {
            blocks.push(b.blocks.iter().map(|b| b.n_rows).collect::<Vec<_>>());
        }
        assert_eq!(blocks, [vec![2, 1], vec![1]]);
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    /// Load row past the oracle seal opens the next block of the same INSERT
    #[tokio::test]
    async fn oracle_seal_moves_load_row_to_next_block() {
        let (tx, rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(60)), None);
        let t = text_table("Array(Nullable(String))");
        let texts = [
            "x".repeat(NATIVE_BLOCK_BYTES / 2),
            "x".repeat(crate::ops::oracle::ORACLE_BATCH_SEAL_BYTES - NATIVE_BLOCK_BYTES / 4),
        ];
        tx.send(load(0, &t, &[&texts[0], &texts[1]])).await.unwrap();
        drop(tx);
        let b = rx.recv().await.unwrap();
        assert!(rx.recv().await.is_err(), "one INSERT");
        assert_eq!(b.per_seq, [(0, 2)]);
        assert_eq!(
            b.blocks.iter().map(|b| b.n_rows).collect::<Vec<_>>(),
            [1, 1]
        );
        handle.await.unwrap();
        assert!(!fatal.is_set());
    }

    /// Byte budget wins over an unreached deadline: no clock time passes.
    #[tokio::test(start_paused = true)]
    async fn byte_budget_flushes_before_deadline() {
        let (msg_tx, batches_rx, fatal, handle) = spawn_deadline_batcher(
            BatcherConfig {
                row_budget: 1_000,
                inserters: 1,
                byte_budget: 1,
                flush_timeout: Duration::from_secs(1),
            },
            None,
        );
        let start = Instant::now();
        msg_tx.send(row(0, 1)).await.expect("send row");
        let batch = batches_rx.recv().await.expect("budget batch");
        assert_eq!(batch.n_rows, 1);
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_secs(1),
            "byte budget sealed at {elapsed:?}, not the deadline"
        );
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    /// No armed deadline means no timer branch: an elapsed sleep left pollable
    /// would spin the task and starve this test of its own clock advance.
    #[tokio::test(start_paused = true)]
    async fn idle_batcher_arms_no_timer() {
        let (msg_tx, batches_rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_millis(100)), None);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(batches_rx.try_recv().is_err(), "no rows, no batches");
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    /// Lowering `flush_timeout` live: the open block keeps the deadline it
    /// armed, and the newly armed shorter deadline re-arms the timer ahead of
    /// it instead of waiting behind the old target.
    #[tokio::test(start_paused = true)]
    async fn config_change_keeps_open_deadline_and_rearms_earlier() {
        let (cfg_tx, cfg_rx) = watch::channel(Arc::new(ResolvedConfig {
            flush_timeout: Duration::from_secs(1),
            ..Default::default()
        }));
        let (msg_tx, batches_rx, fatal, handle) =
            spawn_deadline_batcher(partial_block_cfg(Duration::from_secs(1)), Some(cfg_rx));
        let start = Instant::now();
        msg_tx.send(row_for("a", 0, 1)).await.expect("send a");
        // Let the batcher arm table a under the 1 s timeout
        tokio::time::sleep(Duration::from_millis(100)).await;
        cfg_tx.send_replace(Arc::new(ResolvedConfig {
            flush_timeout: Duration::from_millis(200),
            ..Default::default()
        }));
        msg_tx.send(row_for("b", 0, 2)).await.expect("send b");

        let first = batches_rx.recv().await.expect("first batch");
        let first_at = start.elapsed();
        let second = batches_rx.recv().await.expect("second batch");
        let second_at = start.elapsed();
        assert_eq!(
            first.meta.table_key.rel,
            RelName::new("public", "b"),
            "shorter new deadline flushes first"
        );
        assert_eq!(second.meta.table_key.rel, RelName::new("public", "a"));
        assert!(
            (Duration::from_millis(300)..Duration::from_millis(400)).contains(&first_at),
            "table b flushed at {first_at:?}, want 200 ms after its row"
        );
        assert!(
            (Duration::from_secs(1)..Duration::from_millis(1200)).contains(&second_at),
            "table a flushed at {second_at:?}, want its original 1 s deadline"
        );
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
    }

    /// Zero live or boot `flush_timeout` takes the documented pipeline
    /// fallback, so a cold table can never pin the watermark.
    #[test]
    fn zero_live_timeout_takes_pipeline_fallback() {
        let boot = partial_block_cfg(Duration::from_secs(5));
        let resolved = ResolvedConfig {
            flush_timeout: Duration::ZERO,
            ..Default::default()
        };
        assert_eq!(
            effective_cfg(&boot, Some(&resolved)).flush_timeout,
            DEFAULT_PIPELINE_FLUSH
        );
        assert_eq!(effective_cfg(&boot, None).flush_timeout, boot.flush_timeout);
        let zero_boot = partial_block_cfg(Duration::ZERO);
        assert_eq!(
            effective_cfg(&zero_boot, None).flush_timeout,
            DEFAULT_PIPELINE_FLUSH
        );
    }

    /// Feed `msgs`, hold input open until the batcher exits when `hold`,
    /// else close it; return the fatal the batcher recorded
    async fn batcher_fatal(msgs: Vec<BatcherMsg>, output_open: bool, hold: bool) -> String {
        let cfg = partial_block_cfg(Duration::from_secs(1));
        let (msg_tx, batches_rx, fatal, handle) = spawn_deadline_batcher(cfg, None);
        let _output = output_open.then_some(batches_rx);
        for msg in msgs {
            msg_tx.send(msg).await.unwrap();
        }
        let _input = hold.then_some(msg_tx);
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .expect("batcher exits on fault")
            .unwrap();
        fatal.message().expect("batcher trips fatal")
    }

    fn date_table(target_type: &str) -> (Arc<RelDescriptor>, Arc<RouteSnapshot>) {
        let mut rel = rel_named("t");
        Arc::make_mut(&mut rel).attributes[0].type_oid = crate::schema::DATEOID;
        let mut mapping = (*route_named("t").mapping).clone();
        mapping.columns[0].target_type = target_type.into();
        let route = RouteSnapshot::freeze(Arc::new(mapping), Arc::default(), Default::default());
        (rel, route)
    }

    #[test]
    fn row_faults_fail_segment_encoding() {
        let fault = |rel, route, row: CommittedTuple| {
            PlacedSegment::of_rows(0, &rel, &route, &[row])
                .err()
                .expect("faulty row encodes")
                .to_string()
        };
        let (_, mut truncate) = tuple(0, 1);
        truncate.decoded.op = HeapOp::Truncate;
        let msg = fault(rel_named("t"), route_named("t"), truncate);
        assert!(msg.contains("TRUNCATE planned as a row"), "{msg}");

        let (rel, route) = date_table("Date32");
        let (_, mut overflow) = tuple(0, 1);
        overflow.decoded.new.as_mut().unwrap().columns[0] =
            Some(crate::decode::datum::build::date(i32::MAX - 1));
        let msg = fault(rel, route, overflow);
        assert!(msg.contains("Date32 epoch"), "{msg}");
        let (rel, route) = date_table("Int32");
        let msg = fault(rel, route, tuple(0, 1).1);
        assert!(msg.contains("local temporal encoding"), "{msg}");
    }

    #[test]
    fn oversized_oracle_row_fails_after_sealing_open_chunk() {
        use crate::decode::datum::Datum;
        use crate::emit::pipeline::plan_spool::{ChunkBuilder, op_code};
        use crate::ops::bridge::MAX_REQUEST_BYTES;
        let (rel, route) = text_table("Array(Nullable(String))");
        let mut builder = ChunkBuilder::new(usize::MAX, usize::MAX);
        let mut append = |seq, bytes| {
            let (_, mut row) = tuple(seq, 1);
            row.decoded.new.as_mut().unwrap().columns = vec![Some(Datum::Varlena(bytes))];
            let op = op_code(row.decoded.op).unwrap();
            builder.append((), &rel, &route, |enc| {
                enc.append_routed(&row, &route.mapping, op, None)
            })
        };
        append(0, vec![b'x']).unwrap();
        let err = append(1, vec![0; MAX_REQUEST_BYTES]).unwrap_err();
        let want = MAX_REQUEST_BYTES + 5;
        assert_eq!(
            err.to_string(),
            format!("type: row needs {want} oracle bytes, one request carries {MAX_REQUEST_BYTES}")
        );
        let chunks = builder.take();
        assert_eq!(chunks.len(), 1);
        assert_eq!(chunks[0].1.rows, 1);
    }

    /// Chunk whose buffers do not lay out its own route fails merging,
    /// placed or encoded; so do an unplannable load and an encode job that
    /// never finished
    #[tokio::test]
    async fn mislaid_chunk_and_lost_encode_job_trip_fatal() {
        let mislaid = || {
            let (rel, route) = text_table("Nullable(String)");
            let mut seg =
                PlacedSegment::of_rows(0, &rel, &route, &[text_row(0, 1, "a").1]).unwrap();
            seg.chunks[0].rel = rel_named("t");
            seg.chunks[0].route = route_named("t");
            seg
        };
        let msg = batcher_fatal(vec![BatcherMsg::Segments(vec![mislaid()])], true, true).await;
        assert!(
            msg.starts_with("batcher: ") && msg.contains("layout differs"),
            "{msg}"
        );

        let seg = mislaid();
        let run = EncodedRun {
            chunks: seg.chunks.into_iter().map(|c| (c, vec![(0, 1)])).collect(),
            permit: None,
        };
        let job = task_scope::spawn(async { Ok(run) });
        let msg = batcher_fatal(vec![BatcherMsg::Encoded(job)], true, true).await;
        assert!(
            msg.starts_with("batcher: ") && msg.contains("layout differs"),
            "{msg}"
        );

        let msg = batcher_fatal(vec![load(0, &text_table("Nullable("), &["a"])], true, true).await;
        assert!(msg.starts_with("batcher: type: Nullable("), "{msg}");

        let job = task_scope::spawn(std::future::pending());
        job.abort();
        let msg = batcher_fatal(vec![BatcherMsg::Encoded(job)], true, true).await;
        assert!(
            msg.starts_with("encode job: ") && msg.contains("cancelled"),
            "{msg}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn closed_inserter_queue_trips_every_flush_path() {
        let (reply, _reply_rx) = oneshot::channel();
        let msg = batcher_fatal(vec![row(0, 1), BatcherMsg::FlushAll(reply)], false, true).await;
        assert_eq!(msg, "batcher barrier flush: inserter queue closed");
        let msg = batcher_fatal(vec![row(0, 1)], false, false).await;
        assert_eq!(msg, "batcher final flush: inserter queue closed");
        let msg = batcher_fatal(vec![row(0, 1)], false, true).await;
        assert_eq!(msg, "batcher deadline flush: inserter queue closed");
    }
}

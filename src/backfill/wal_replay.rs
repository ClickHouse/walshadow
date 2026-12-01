//! Decode bounded WAL ranges through shared transaction pipeline
//!
//! Used by greenfield window replay and object-store gap replay. Emit commits
//! above page-walk coverage and through each target's upper bound

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::{Mutex, mpsc};
use walrus::pg::wal::segment::SegmentName;
use walrus::pg::walparser::{Oid, RelFileNode, RmId};

use crate::budget::{MemoryBudget, MemoryPermit, acquire_opt};
use crate::catalog::desc_log::{DescriptorLog, DescriptorLogs};
use crate::config::ResolvedConfig;
use crate::decode::datum::Datum;
use crate::decode::heap_decoder::{
    HeapOp, XLH_DELETE_IS_SUPER, XLOG_HEAP_DELETE, XLOG_HEAP_HOT_UPDATE, XLOG_HEAP_INSERT,
    XLOG_HEAP_OPMASK, XLOG_HEAP_UPDATE, view_heap_record,
};
use crate::decode::visibility::PgXactPatch;
use crate::decode::wal_xact::{
    XLOG_XACT_ABORT, XLOG_XACT_ABORT_PREPARED, XLOG_XACT_ASSIGNMENT, XLOG_XACT_COMMIT,
    XLOG_XACT_COMMIT_PREPARED, XLOG_XACT_OPMASK, parse_xact_assignment, parse_xact_payload,
};
use crate::emit::pipeline::ack::{AckHandle, BufferedRowSender, OpenSeq, Publish, SeqAlloc};
use crate::emit::pipeline::batcher::{
    BatcherClosed, BatcherMsg, DECODE_CHUNK_BYTES, PlacedSegment,
};
use crate::emit::pipeline::plan_spool::{ChunkBuilder, ViewChange};
use crate::emit::route::{RouteSnapshot, freeze_routes};
use crate::emit::stats::EmitterStats;
use crate::mapping::MappingSnapshot;
use crate::pos::Pos;
use crate::record::{Record, RecordSink, SegmentSink, SinkError, WAL_SEG_SIZE};
use crate::schema::{FIRST_NORMAL_OBJECT_ID, RelDescriptor};
use crate::source::wal_stream::WalStream;
use crate::toast::{ChunkRefMap, ToastResolver, ToastRow, ToastRowRef};
use crate::xact::spill::{BodySpoolFile, DescribedInput};
use crate::xact::xact_buffer::{
    BufferingDecoderSink, DrainEntry, DrainedBatch, SubxactTracker, WalkStep, XactBuffer,
    detoast_sites, external_sites, resolve_stash,
};
use foldhash::{HashMap, HashSet};

/// Per-filenode descriptor and exclusive replay ceiling
pub type ReplayTargets = HashMap<RelFileNode, (Arc<RelDescriptor>, u64)>;

/// Replay inputs shared across records
pub struct WalReplayInputs {
    pub log: Arc<DescriptorLog>,
    pub buffer: Arc<Mutex<XactBuffer>>,
    pub resolver: ToastResolver,
    /// Rfns whose heap records reach the decoder: targets plus their toast rels
    pub filter_rfns: HashSet<RelFileNode>,
    pub targets: ReplayTargets,
    /// Walk-coverage floor; commits at or below it drop
    pub from_lsn: u64,
    /// Treat unfiltered user filenodes as DDL when filter covers database
    pub whole_db_filter: bool,
    pub mapping: MappingSnapshot,
    pub stats: Arc<EmitterStats>,
    pub budget: Option<MemoryBudget>,
    pub row_policy: crate::mapping::RowPolicy,
    pub config: Option<Arc<ResolvedConfig>>,
    pub batch_rows: usize,
    pub batch_bytes: usize,
    pub msg_tx: mpsc::Sender<BatcherMsg>,
    pub ack: AckHandle,
    pub next_seq: u64,
    /// Commit/abort overlay for walked-tuple visibility
    pub patch: Option<Arc<std::sync::Mutex<PgXactPatch>>>,
    /// Collect [`WalReplaySink::take_replaced`] evidence
    pub track_replaced: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplayStats {
    /// One past the last seq the leg registered
    pub next_seq: u64,
    pub rows_replayed: u64,
    pub commits_past_through: u64,
    /// Commits covered by walked pages
    pub commits_below_from: u64,
    /// Unknown user filenodes when filter covers database
    pub unknown_rfns: u64,
}

/// Heap tuple slot: relation file, block, line pointer
pub type HeapTid = (RelFileNode, u32, u16);

/// Slots replaced by committed replay, whose output outranks walked rows
#[derive(Debug, Default)]
struct ReplacedTids {
    open: HashMap<u32, Vec<HeapTid>>,
    committed: HashSet<HeapTid>,
}

impl ReplacedTids {
    fn commit(&mut self, xid: u32, subxacts: &[u32], keep: bool) {
        for x in std::iter::once(&xid).chain(subxacts) {
            if let Some(tids) = self.open.remove(x).filter(|_| keep) {
                self.committed.extend(tids);
            }
        }
    }

    fn abort(&mut self, xid: u32, subxacts: &[u32]) {
        self.commit(xid, subxacts, false);
    }
}

/// Slot deleted or updated by a heap record. Exclude speculative insert
/// cancellations, which no snapshot could see
fn ended_tid(record: &Record<'_>) -> Option<HeapTid> {
    let parsed = &record.parsed;
    if parsed.header.resource_manager_id != RmId::Heap as u8 {
        return None;
    }
    let block_id = match parsed.header.info & XLOG_HEAP_OPMASK {
        XLOG_HEAP_DELETE if parsed.main_data.get(7)? & XLH_DELETE_IS_SUPER == 0 => 0,
        // Old page registers as block 1 only when it differs from new page
        XLOG_HEAP_UPDATE | XLOG_HEAP_HOT_UPDATE => {
            u8::from(parsed.blocks.iter().any(|b| b.header.block_id == 1))
        }
        _ => return None,
    };
    let block = parsed
        .blocks
        .iter()
        .find(|b| b.header.block_id == block_id)?;
    let offnum = u16::from_le_bytes(parsed.main_data.get(4..6)?.try_into().ok()?);
    Some((
        block.header.location.rel,
        block.header.location.block_no,
        offnum,
    ))
}

/// Offnum a heap insert fills on block 0. Its page image is captured after
/// the insert lands but carries the pre-insert `pd_lsn`
fn inserted_offnum(record: &Record<'_>) -> Option<u16> {
    let parsed = &record.parsed;
    if parsed.header.resource_manager_id != RmId::Heap as u8
        || parsed.header.info & XLOG_HEAP_OPMASK != XLOG_HEAP_INSERT
    {
        return None;
    }
    Some(u16::from_le_bytes(
        parsed.main_data.get(0..2)?.try_into().ok()?,
    ))
}

/// Tombstone a committed birth's slot just above walked rows (`lsn` 0). Slot
/// was free before insert, so a backup copy taken after it is no evidence of
/// what slot held at lower bounds
fn slot_floor(birth: &ToastRow) -> ToastRow {
    ToastRow {
        chunk_id: 0,
        chunk_seq: 0,
        chunk_data: bytes::Bytes::new(),
        lsn: 1,
        ..birth.clone()
    }
}

/// Serial replay drain over prefiltered records
pub struct WalReplaySink {
    decoder: BufferingDecoderSink,
    buffer: Arc<Mutex<XactBuffer>>,
    log: Arc<DescriptorLog>,
    subxact_tracker: SubxactTracker,
    resolver: ToastResolver,
    filter_rfns: HashSet<RelFileNode>,
    targets: Arc<HashMap<RelFileNode, ReplayTarget>>,
    from_lsn: u64,
    /// See [`WalReplayInputs::whole_db_filter`]
    whole_db_filter: bool,
    stats: Arc<EmitterStats>,
    budget: Option<MemoryBudget>,
    /// Drain-slice budget, same knobs as the pipeline reorder
    batch_rows: usize,
    batch_bytes: usize,
    msg_tx: mpsc::Sender<BatcherMsg>,
    /// Open commit's encoded rows, keyed by descriptor identity
    chunks: ChunkBuilder<usize>,
    /// Segments not yet on the batcher channel, shipped with held seq events
    staged: Vec<PlacedSegment>,
    staged_rows: usize,
    patch: Option<Arc<std::sync::Mutex<PgXactPatch>>>,
    seqs: SeqAlloc,
    /// Current seq and its routed rows, registered on first row
    open: Option<(OpenSeq, u64)>,
    /// Rows waiting for next mirror write
    pending_rows: Vec<ToastRow>,
    pending_bytes: usize,
    /// Leaf permits covering the materialized bodies in `pending_rows`
    pending_permits: Vec<MemoryPermit>,
    /// Resident ceiling for `pending_rows`, inside the leaf share so a
    /// held batch never withholds bytes a drain admit waits on
    pending_cap: usize,
    replay: ReplayStats,
    replaced: Option<ReplacedTids>,
    /// Insert LSN of each filtered TOAST slot a replayed insert filled, the
    /// version its birth row mirrors at. One entry per slot, reuse
    /// overwrites, about 32 bytes each, held until the sink drops
    toast_births: HashMap<(RelFileNode, u32, u16), u64>,
}

/// Relation and route captured at replay start
struct ReplayTarget {
    rel: Arc<RelDescriptor>,
    /// Last commit LSN to replay, inclusive
    through: u64,
    route: Option<Arc<RouteSnapshot>>,
}

fn tail_closed(_: BatcherClosed) -> SinkError {
    SinkError::Other("wal_replay: tail closed".into())
}

fn encode_err(e: crate::ch::EmitterError) -> SinkError {
    SinkError::Other(format!("wal_replay: encode: {e}"))
}

/// Rows staged before a channel hop
const STAGED_ROWS: usize = 65536;

/// Commit a drained batch belongs to, with its TOAST sources
struct Commit<'a> {
    ts: i64,
    lsn: u64,
    spool: Option<&'a BodySpoolFile>,
    ref_maps: &'a [&'a ChunkRefMap],
}

impl WalReplaySink {
    pub fn new(inputs: WalReplayInputs) -> Self {
        let pending_cap = inputs
            .resolver
            .budget()
            .map_or(usize::MAX, MemoryBudget::leaf_max);
        let routes = freeze_routes(
            &inputs.mapping,
            inputs.config.as_deref(),
            &inputs.row_policy,
        );
        let targets = inputs
            .targets
            .into_iter()
            .map(|(key, (rel, through))| {
                let route = routes.route(&rel);
                (
                    key,
                    ReplayTarget {
                        rel,
                        through,
                        route,
                    },
                )
            })
            .collect();
        Self {
            decoder: BufferingDecoderSink::new(
                DescriptorLogs::single(inputs.log.clone()),
                inputs.buffer.clone(),
            ),
            buffer: inputs.buffer,
            log: inputs.log,
            subxact_tracker: SubxactTracker::new(),
            resolver: inputs.resolver,
            filter_rfns: inputs.filter_rfns,
            targets: Arc::new(targets),
            from_lsn: inputs.from_lsn,
            whole_db_filter: inputs.whole_db_filter,
            stats: inputs.stats,
            budget: inputs.budget,
            batch_rows: inputs.batch_rows,
            batch_bytes: inputs.batch_bytes,
            msg_tx: inputs.msg_tx,
            chunks: ChunkBuilder::new(STAGED_ROWS, DECODE_CHUNK_BYTES),
            staged: Vec::new(),
            staged_rows: 0,
            patch: inputs.patch,
            seqs: inputs.ack.seqs(inputs.next_seq).buffer_events(),
            open: None,
            pending_rows: Vec::new(),
            pending_bytes: 0,
            pending_permits: Vec::new(),
            pending_cap,
            replay: ReplayStats::default(),
            replaced: inputs.track_replaced.then(ReplacedTids::default),
            toast_births: HashMap::default(),
        }
    }

    /// Take slots deleted or updated by commits above `from_lsn` on routed
    /// relations with TOAST that keep deletes. Empty unless tracking is enabled
    pub fn take_replaced(&mut self) -> HashSet<HeapTid> {
        self.replaced
            .as_mut()
            .map(|r| std::mem::take(&mut r.committed))
            .unwrap_or_default()
    }

    /// Record where replay filled filtered TOAST slots. PG writes chunks
    /// only through `heap_insert` (PG
    /// `src/backend/access/common/toast_internals.c`) and never updates
    /// them, so an image tuple dates from its slot's last replayed insert,
    /// or predates replay when there is none
    fn note_toast_birth(&mut self, record: &Record<'_>) {
        if !self.resolver.stores_chunks() {
            return;
        }
        let (Some(offnum), Some(block)) = (inserted_offnum(record), record.parsed.blocks.first())
        else {
            return;
        };
        let rfn = block.header.location.rel;
        if !self.targets.contains_key(&rfn) {
            // Same version the birth row mirrors at on commit
            self.toast_births.insert(
                (rfn, block.header.location.block_no, offnum),
                record.source_lsn,
            );
        }
    }

    fn note_ended(&mut self, record: &Record<'_>) {
        let Some(replaced) = self.replaced.as_mut() else {
            return;
        };
        let Some(tid @ (rfn, _, _)) = ended_tid(record) else {
            return;
        };
        let Some(target) = self.targets.get(&rfn) else {
            return;
        };
        if target.rel.toast_oid != 0 && target.route.as_ref().is_some_and(|r| !r.drops_deletes()) {
            replaced
                .open
                .entry(record.parsed.header.xact_id)
                .or_default()
                .push(tid);
        }
    }

    /// Transactions needing replay below `lsn` to rebuild buffered prefix
    pub async fn xacts_opened_below(&mut self, lsn: u64) -> Vec<(u32, u64)> {
        self.buffer
            .lock()
            .await
            .inflight_snapshot()
            .into_iter()
            .filter(|e| e.first_lsn < lsn)
            .map(|e| (e.xid, e.first_lsn))
            .collect()
    }

    pub fn stats(&self) -> ReplayStats {
        ReplayStats {
            next_seq: self.seqs.next(),
            ..self.replay
        }
    }

    /// Mirror writes flushed, seq boundary reported. Commits close their own
    /// seq, so a segment boundary leaves none open
    pub async fn segment_boundary(&mut self) -> std::result::Result<u64, SinkError> {
        self.flush_pending().await?;
        self.flush_rows().await?;
        self.resolver
            .sync_store()
            .await
            .map_err(SinkError::ctx("sync TOAST store"))?;
        Ok(self.seqs.next())
    }

    /// Lowest first-record LSN still buffered. A resume above it would drop
    /// the prefix of a transaction that commits later
    pub async fn oldest_inflight(&mut self) -> Option<u64> {
        self.buffer
            .lock()
            .await
            .inflight_snapshot()
            .into_iter()
            .map(|e| e.first_lsn)
            .min()
    }

    /// Flush pending rows and finish replay
    pub async fn finish(mut self) -> std::result::Result<ReplayStats, SinkError> {
        self.segment_boundary().await?;
        Ok(self.stats())
    }

    /// Seq of the open commit, registered on its first routed row; counts
    /// `rows` against it
    fn place_rows(&mut self, commit_lsn: u64, rows: usize) -> u64 {
        let (open, placed) = self
            .open
            .get_or_insert_with(|| (self.seqs.open(commit_lsn, None, Publish::Commit), 0));
        *placed += rows as u64;
        open.seq()
    }

    /// Stage encoded rows as a segment of `seq` once due, or at once when a
    /// leaf permit rides them: ship it before another acquisition can
    /// wait on it
    async fn encoded(
        &mut self,
        seq: u64,
        permit: Option<MemoryPermit>,
    ) -> std::result::Result<(), SinkError> {
        if permit.is_none() && !self.chunks.due() {
            return Ok(());
        }
        let ship = permit.is_some();
        self.stage(seq, permit.map(Arc::new));
        self.ship_staged(ship).await
    }

    /// Ship staged segments once they reach [`STAGED_ROWS`], or at once on `now`
    async fn ship_staged(&mut self, now: bool) -> std::result::Result<(), SinkError> {
        if now || self.staged_rows >= STAGED_ROWS {
            self.flush_pending().await?;
        }
        Ok(())
    }

    fn stage(&mut self, seq: u64, permit: Option<Arc<MemoryPermit>>) {
        let chunks: Vec<_> = self.chunks.take().into_iter().map(|(_, c)| c).collect();
        if chunks.is_empty() {
            return;
        }
        self.staged_rows += chunks.iter().map(|c| c.rows()).sum::<usize>();
        self.staged.push(PlacedSegment {
            seq,
            chunks,
            permit,
        });
    }

    /// Mirror all chunks from restored TOAST page image. Bypass transaction
    /// stash because neighboring tuples may belong to other transactions.
    ///
    /// Repair backup pages copied during concurrent writes.
    ///
    /// Process Heap images and XLOG_FPI_FOR_HINT images. Deletes of pre-backup
    /// chunks may have only latter image.
    async fn harvest_toast_images(
        &mut self,
        record: &Record<'_>,
    ) -> std::result::Result<(), SinkError> {
        if !self.resolver.stores_chunks() {
            return Ok(());
        }
        let inserted = inserted_offnum(record);
        let mut rows = Vec::new();
        for block in record.parsed.blocks.iter().filter(|b| b.header.has_image()) {
            if i32::from(block.header.fork_num()) != crate::filter::main_data::MAIN_FORKNUM {
                continue;
            }
            let rfn = block.header.location.rel;
            let Ok((rel, _)) = self.log.descriptor_at_spanned(rfn, record.next_lsn) else {
                continue;
            };
            if rel.kind != b't' {
                continue;
            }
            let page = crate::decode::fpi::restore_block_image(block, record.page_magic)
                .map_err(SinkError::ctx("wal_replay: toast image restore"))?;
            let page_lsn = crate::decode::page::page_pd_lsn(&page);
            let blkno = block.header.location.block_no;
            // Date each tuple at its slot's birth, capped by `page_lsn`: a
            // replayed insert's LSN, else `from_lsn`, before which the slot
            // already held it. Dating at `page_lsn` alone lets a mirror
            // merge collapse the walked or birth row into a version above
            // referrers' bounds
            let walked = self.filter_rfns.contains(&rfn);
            let mut harvested = crate::backfill::backup_page_walk::toast_rows_from_page(
                &page,
                &rel,
                blkno,
                |offnum| {
                    if !walked {
                        return page_lsn;
                    }
                    let birth = self.toast_births.get(&(rfn, blkno, offnum));
                    page_lsn.min(birth.copied().unwrap_or(self.from_lsn))
                },
            );
            // Insert reaches mirror at its own LSN on commit
            if block.header.block_id == 0
                && let Some(offnum) = inserted
            {
                harvested.retain(|r| r.offnum != offnum);
            }
            rows.extend(harvested);
        }
        if rows.is_empty() {
            return Ok(());
        }
        self.stats
            .toast_image_rows_mirrored
            .fetch_add(rows.len() as u64, std::sync::atomic::Ordering::Relaxed);
        for row in rows {
            self.queue_row(row).await?;
        }
        Ok(())
    }

    /// Seal a batch that reached a put limit, or that the next body would
    /// push past the resident cap, then cover the body the caller is
    /// about to hold. Sealing first keeps held permits inside
    /// `pending_cap`, so the acquire never waits on units this sink holds
    async fn reserve_pending(
        &mut self,
        bytes: usize,
    ) -> std::result::Result<Option<MemoryPermit>, SinkError> {
        if self
            .resolver
            .put_limit_reached(self.pending_rows.len(), self.pending_bytes)
            || self.pending_bytes + bytes > self.pending_cap
        {
            self.flush_rows().await?;
        }
        Ok(acquire_opt(self.resolver.budget(), bytes).await)
    }

    fn push_pending(&mut self, row: ToastRow, permit: Option<MemoryPermit>) {
        self.pending_bytes += row.chunk_data.len();
        self.pending_permits.extend(permit);
        self.pending_rows.push(row);
    }

    /// Buffer rows to reduce store round trips. Flush before reads, at batch
    /// limit, and when replay closes
    async fn queue_row(&mut self, row: ToastRow) -> std::result::Result<(), SinkError> {
        let permit = self.reserve_pending(row.chunk_data.len()).await?;
        self.push_pending(row, permit);
        Ok(())
    }

    /// Load file-backed data before transaction spool is removed
    async fn queue_rows(
        &mut self,
        spool: Option<&BodySpoolFile>,
        rows: &[ToastRowRef],
    ) -> std::result::Result<(), SinkError> {
        for r in rows {
            // Permit before the read: the body is resident from here
            let permit = self.reserve_pending(r.chunk_data.len()).await?;
            let row = r
                .materialize(spool)
                .map_err(SinkError::ctx("wal_replay: toast body load"))?;
            let floor = (!row.is_tombstone()).then(|| slot_floor(&row));
            self.push_pending(row, permit);
            self.pending_rows.extend(floor);
        }
        Ok(())
    }

    /// Write pending rows to chunk store
    async fn flush_rows(&mut self) -> std::result::Result<(), SinkError> {
        if self.pending_rows.is_empty() {
            return Ok(());
        }
        let rows = std::mem::take(&mut self.pending_rows);
        self.pending_bytes = 0;
        // Bodies stay covered until the write lands
        let _permits = std::mem::take(&mut self.pending_permits);
        self.resolver
            .put_batched(&rows)
            .await
            .map_err(SinkError::ctx("wal_replay: write toast rows"))
    }

    async fn on_commit(
        &mut self,
        xid: u32,
        info: u8,
        record: &Record<'_>,
    ) -> std::result::Result<(), SinkError> {
        // Require subxact list to preserve buffered rows
        let payload = parse_xact_payload(info, &record.parsed.main_data, record.page_magic)
            .map_err(SinkError::ctx("wal_replay: commit payload"))?;
        // Prepared xid owns buffered work and visibility verdict
        let xid = payload.twophase_xid.unwrap_or(xid);
        if let Some(patch) = &self.patch {
            patch
                .lock()
                .expect("wal_replay patch lock")
                .commit(xid, &payload.subxacts);
        }
        // Commits at or below from_lsn emit nothing, see apply_batch
        let emits = record.source_lsn > self.from_lsn;
        if let Some(replaced) = self.replaced.as_mut() {
            replaced.commit(xid, &payload.subxacts, emits);
        }
        // Resolve filenodes invisible at record time before drain
        let stash = resolve_stash(
            &self.buffer,
            &self.log,
            xid,
            &payload.subxacts,
            record.next_lsn,
            self.resolver.stats_handle(),
        )
        .await
        .map_err(SinkError::from)?;
        let mut drain = self
            .buffer
            .lock()
            .await
            .drain_committed(
                stash,
                payload.xact_time,
                record.source_lsn,
                &payload.subxacts,
                self.resolver.stores_chunks(),
            )
            .await
            .map_err(SinkError::from)?;
        while let Some(batch) = drain
            .next_batch(self.batch_rows, self.batch_bytes, self.budget.as_ref())
            .await
            .map_err(SinkError::from)?
        {
            self.apply_batch(batch, drain.commit_ts, drain.commit_lsn)
                .await?;
        }
        drain.finish().await.map_err(SinkError::from)?;
        if let Some((seq, rows)) = self.open.take() {
            self.stage(seq.seq(), None);
            self.seqs.place(seq, rows);
            self.ship_staged(false).await?;
        }
        self.subxact_tracker.forget_tree(xid);
        Ok(())
    }

    async fn apply_batch(
        &mut self,
        batch: DrainedBatch,
        commit_ts: i64,
        commit_lsn: u64,
    ) -> std::result::Result<(), SinkError> {
        let walk = batch.into_walk();
        let targets = Arc::clone(&self.targets);
        let ref_maps: Vec<&ChunkRefMap> = walk.chunks.iter().map(|g| g.map()).collect();
        // One spool per transaction
        let spool = walk.chunks.iter().find_map(|g| g.spool());
        let mut rows_cursor = 0usize;
        for step in walk.steps {
            match step {
                WalkStep::Rows { upto } => {
                    if upto > rows_cursor {
                        self.queue_rows(walk.new_rows.spool(), &walk.new_rows[rows_cursor..upto])
                            .await?;
                        rows_cursor = upto;
                    }
                }
                // Live stream owns DDL/config apply. xl_heap_truncate carries
                // no block ref, so never passes the rfn filter
                WalkStep::Event(DrainEntry::Catalog(_))
                | WalkStep::Event(DrainEntry::Config(_))
                | WalkStep::Truncate { .. } => {}
                WalkStep::Event(DrainEntry::ToastBarrier {
                    toast_relid,
                    marker_lsn,
                }) => {
                    // Barrier reads rows from current rewrite
                    self.flush_rows().await?;
                    self.resolver
                        .rewrite_barrier(self.log.db_oid(), toast_relid, marker_lsn, commit_lsn)
                        .await
                        .map_err(SinkError::ctx("toast rewrite barrier"))?;
                }
                WalkStep::Heap(input) => {
                    let rfn = input.descriptor.rfn;
                    let rows = u64::from(input.input.tuples);
                    // Decode TOAST chunks, route through parent row
                    let Some(target) = targets.get(&rfn) else {
                        continue;
                    };
                    if commit_lsn <= self.from_lsn {
                        // Walked pages cover commits through from_lsn
                        self.replay.commits_below_from += rows;
                        continue;
                    }
                    if commit_lsn > target.through {
                        self.replay.commits_past_through += rows;
                        continue;
                    }
                    let Some(route) = &target.route else {
                        self.stats
                            .unsupported_relations
                            .fetch_add(rows, std::sync::atomic::Ordering::Relaxed);
                        continue;
                    };
                    let at = Commit {
                        ts: commit_ts,
                        lsn: commit_lsn,
                        spool,
                        ref_maps: &ref_maps,
                    };
                    self.replay_views(&input, route, &at).await?;
                }
            }
        }
        Ok(())
    }

    /// Whether `op` lands; append-only destinations drop deletes
    fn lands(&self, route: &RouteSnapshot, op: HeapOp) -> bool {
        let dropped = route.drops_deletes() && op == HeapOp::Delete;
        if dropped {
            self.stats
                .deletes_discarded
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        !dropped
    }

    /// Encode an input's tuple images in place, external values resolved
    /// into per-image patches
    async fn replay_views(
        &mut self,
        input: &DescribedInput,
        route: &Arc<RouteSnapshot>,
        at: &Commit<'_>,
    ) -> std::result::Result<(), SinkError> {
        let rel = &input.descriptor;
        let lsn = input.input.source_lsn;
        let images = view_heap_record(input.input.record_bytes(), rel)
            .map_err(|e| SinkError::Other(format!("wal_replay: decode at {lsn:#X}: {e}")))?;
        for h in &images {
            if h.new.as_ref().is_some_and(|t| t.partial) {
                return Err(SinkError::Other(format!(
                    "wal_replay: partial update at {lsn:#X}"
                )));
            }
            if !self.lands(route, h.op) {
                continue;
            }
            let sites = external_sites([h.new.as_ref(), h.old.as_ref()]);
            let mut patches: [Vec<(usize, Datum)>; 2] = Default::default();
            let mut permit = None;
            if !sites.is_empty() {
                // Make earlier commits available before resolving values.
                // Inline-only heaps read nothing: flushing for them shreds
                // the batch on a row-heavy segment
                self.flush_rows().await?;
                let db = rel.rfn.db_node;
                let (values, leaf) =
                    detoast_sites(&sites, db, lsn, at.spool, at.ref_maps, &self.resolver)
                        .await
                        .map_err(SinkError::from)?;
                for (site, v) in sites.iter().zip(values) {
                    patches[site.image].push((site.idx, v));
                }
                permit = leaf;
            }
            let change = ViewChange {
                op: h.op,
                xid: input.input.xid,
                source_lsn: lsn,
                new: h.new.as_ref(),
                old: h.old.as_ref(),
                new_patch: &patches[0],
                old_patch: &patches[1],
            };
            let key = Arc::as_ptr(rel) as usize;
            let rows = self
                .chunks
                .push_views(key, rel, route, change, at.ts)
                .map_err(encode_err)?;
            let seq = self.place_rows(at.lsn, rows);
            self.replay.rows_replayed += 1;
            self.encoded(seq, permit).await?;
        }
        Ok(())
    }

    async fn handle(&mut self, record: &Record<'_>) -> std::result::Result<(), SinkError> {
        let rm = record.parsed.header.resource_manager_id;
        // Capture TOAST page images from Heap and XLOG resource managers
        if crate::filter::classify::is_page_image(&record.parsed) {
            self.harvest_toast_images(record).await?;
        }
        if rm == RmId::Heap as u8 || rm == RmId::Heap2 as u8 {
            if let Some(rel) = record.parsed.blocks.first().map(|b| b.header.location.rel) {
                if self.filter_rfns.contains(&rel) {
                    self.note_toast_birth(record);
                    self.harvest_toast_images(record).await?;
                    self.decoder.on_record(record).await?;
                    self.note_ended(record);
                } else if self.whole_db_filter
                    && rel.db_node == self.log.db_oid()
                    && rel.rel_node >= FIRST_NORMAL_OBJECT_ID
                {
                    self.replay.unknown_rfns += 1;
                }
            }
        } else if rm == RmId::Xact as u8 {
            let info = record.parsed.header.info;
            let xid = record.parsed.header.xact_id;
            match info & XLOG_XACT_OPMASK {
                XLOG_XACT_COMMIT | XLOG_XACT_COMMIT_PREPARED => {
                    self.on_commit(xid, info, record).await?;
                }
                XLOG_XACT_ABORT | XLOG_XACT_ABORT_PREPARED => {
                    let payload =
                        parse_xact_payload(info, &record.parsed.main_data, record.page_magic)
                            .map_err(|e| {
                                SinkError::Other(format!("wal_replay: abort payload: {e}"))
                            })?;
                    // ABORT PREPARED keys off the prepared xid too
                    let xid = payload.twophase_xid.unwrap_or(xid);
                    if let Some(patch) = &self.patch {
                        patch
                            .lock()
                            .expect("wal_replay patch lock")
                            .abort(xid, &payload.subxacts);
                    }
                    if let Some(replaced) = self.replaced.as_mut() {
                        replaced.abort(xid, &payload.subxacts);
                    }
                    self.buffer
                        .lock()
                        .await
                        .abort(xid, Pos::new(record.source_lsn), &payload.subxacts)
                        .await
                        .map_err(SinkError::from)?;
                    self.subxact_tracker.forget_tree(xid);
                }
                XLOG_XACT_ASSIGNMENT => {
                    // Assignment only guides eviction policy
                    if let Some((xtop, subs)) = parse_xact_assignment(&record.parsed.main_data) {
                        self.subxact_tracker.assign(xtop, &subs);
                    }
                }
                _ => {
                    // PREPARE / INVALIDATIONS unhandled; xact stays
                    // buffered until COMMIT_PREPARED
                }
            }
        }
        Ok(())
    }
}

impl BufferedRowSender for WalReplaySink {
    fn seqs(&mut self) -> &mut SeqAlloc {
        &mut self.seqs
    }

    async fn send_rows(&mut self) -> std::result::Result<(), SinkError> {
        if self.staged.is_empty() {
            return Ok(());
        }
        self.staged_rows = 0;
        let staged = std::mem::take(&mut self.staged);
        self.msg_tx
            .send(BatcherMsg::Segments(staged))
            .await
            .map_err(|_| tail_closed(BatcherClosed))
    }
}

impl RecordSink for WalReplaySink {
    fn on_record<'a>(
        &'a mut self,
        record: &'a Record<'a>,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<(), SinkError>> + Send + 'a>> {
        Box::pin(async move {
            let Err(e) = self.handle(record).await else {
                return Ok(());
            };
            // Failed commit's seq stays unplaced, pinning ack below it
            let _ = self.chunks.take();
            self.flush_pending().await?;
            Err(e)
        })
    }

    /// Batcher flush timeout only bounds rows already shipped
    fn on_idle<'a>(
        &'a mut self,
    ) -> Pin<Box<dyn Future<Output = std::result::Result<(), SinkError>> + Send + 'a>> {
        Box::pin(self.flush_pending())
    }
}

/// Discard segment output while retaining record dispatch
pub struct DropSegments;

impl SegmentSink for DropSegments {
    fn on_segment<'a>(
        &'a mut self,
        _seg: SegmentName,
        _bytes: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = std::result::Result<(), SinkError>> + Send + 'a>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// Segment-at-a-time driver behind [`pump_segments_through`]. Split out so a
/// resumable caller can checkpoint between segments without closing the
/// stream, which would strand a record spanning the boundary
pub struct SegmentPump {
    stream: WalStream,
    seg_sink: DropSegments,
}

impl SegmentPump {
    pub fn start(first: &SegmentName, target_db_oid: Oid) -> Result<Self> {
        let mut stream = WalStream::builder(
            first.timeline,
            WAL_SEG_SIZE,
            Pos::new(first.start_lsn(WAL_SEG_SIZE)),
        )
        .context("wal_replay: WalStream")?;
        stream.filter_mut().set_target_db(target_db_oid);
        Ok(Self {
            stream: stream.start(),
            seg_sink: DropSegments,
        })
    }

    pub async fn push(
        &mut self,
        seg: &SegmentName,
        path: &Path,
        sink: &mut (dyn RecordSink + Send),
    ) -> Result<()> {
        if seg.timeline != self.stream.timeline() {
            self.stream
                .adopt_timeline(seg.timeline)
                .map_err(|e| anyhow::anyhow!("wal_replay: {}: {e}", seg.format()))?;
        }
        let bytes = tokio::fs::read(path)
            .await
            .with_context(|| format!("read {}", path.display()))?;
        self.stream
            .push(
                seg.start_lsn(WAL_SEG_SIZE),
                &bytes,
                sink,
                &mut self.seg_sink,
            )
            .await
            .map_err(|e| anyhow::anyhow!("wal_replay: {}: {e}", seg.format()))?;
        sink.on_idle()
            .await
            .map_err(|e| anyhow::anyhow!("wal_replay: {}: {e}", seg.format()))
    }
}

/// Replay fetched segments in LSN order, following each segment's timeline
pub async fn pump_segments_through(
    segments: &[(SegmentName, PathBuf)],
    target_db_oid: Oid,
    sink: &mut (dyn RecordSink + Send),
) -> Result<()> {
    let Some((first, _)) = segments.first() else {
        return Ok(());
    };
    let mut pump = SegmentPump::start(first, target_db_oid)?;
    for (seg, path) in segments {
        pump.push(seg, path, sink).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::desc_log::DescLogIdentity;
    use crate::decode::datum::build;
    use crate::decode::heap_decoder::SIZE_OF_HEAP_UPDATE;
    use crate::decode::visibility::{PgXactAccum, PgXactView, SealedPatch, XidStatus};
    use crate::decode::wal_xact::{
        XACT_XINFO_HAS_SUBXACTS, XACT_XINFO_HAS_TWOPHASE, XLOG_XACT_HAS_INFO,
    };
    use crate::emit::pipeline::ack;
    use crate::pos::{EmitterAck, Monotone};
    use crate::record::Record;
    use std::path::Path;
    use walrus::pg::walparser::{XLogRecord, XLogRecordHeader};

    const DB: Oid = 5;
    /// Backend that runs COMMIT PREPARED; not the xact that wrote the rows
    const FINISHER_XID: u32 = 777;
    const PREPARED_XID: u32 = 4242;
    const PREPARED_SUBXID: u32 = 4243;

    fn xact_record(op: u8, xid: u32, subxacts: &[u32], twophase: Option<u32>) -> Record<'static> {
        let mut md: Vec<u8> = 0i64.to_le_bytes().to_vec();
        let mut xinfo = 0u32;
        if !subxacts.is_empty() {
            xinfo |= XACT_XINFO_HAS_SUBXACTS;
        }
        if twophase.is_some() {
            xinfo |= XACT_XINFO_HAS_TWOPHASE;
        }
        md.extend_from_slice(&xinfo.to_le_bytes());
        if !subxacts.is_empty() {
            md.extend_from_slice(&(subxacts.len() as i32).to_le_bytes());
            for sub in subxacts {
                md.extend_from_slice(&sub.to_le_bytes());
            }
        }
        if let Some(prepared) = twophase {
            md.extend_from_slice(&prepared.to_le_bytes());
        }
        Record {
            parsed: XLogRecord {
                header: XLogRecordHeader {
                    resource_manager_id: RmId::Xact as u8,
                    info: op | XLOG_XACT_HAS_INFO,
                    xact_id: xid,
                    ..Default::default()
                },
                main_data: std::borrow::Cow::Owned(md),
                ..Default::default()
            },
            source_lsn: 0x5000,
            next_lsn: 0x5100,
            page_magic: 0xD116,
            ..Default::default()
        }
    }

    fn heap_record(info: u8, flags: u8, offnum: u16, blocks: &[(u8, u32)]) -> Record<'static> {
        use walrus::pg::walparser::{BlockLocation, XLogRecordBlock, XLogRecordBlockHeader};
        let mut md = vec![0u8; SIZE_OF_HEAP_UPDATE];
        md[4..6].copy_from_slice(&offnum.to_le_bytes());
        md[7] = flags;
        let blocks = blocks
            .iter()
            .map(|&(block_id, block_no)| {
                let mut header = XLogRecordBlockHeader::new(block_id);
                header.location = BlockLocation {
                    rel: tid_rfn(),
                    block_no,
                };
                XLogRecordBlock {
                    header,
                    ..Default::default()
                }
            })
            .collect();
        Record {
            parsed: XLogRecord {
                header: XLogRecordHeader {
                    resource_manager_id: RmId::Heap as u8,
                    info,
                    ..Default::default()
                },
                main_data: std::borrow::Cow::Owned(md),
                blocks,
                ..Default::default()
            },
            ..Default::default()
        }
    }

    fn tid_rfn() -> RelFileNode {
        RelFileNode {
            spc_node: 1663,
            db_node: DB,
            rel_node: 16385,
        }
    }

    #[test]
    fn ended_tid_names_the_old_slot() {
        use crate::decode::heap_decoder::{XLOG_HEAP_INSERT, XLOG_HEAP_LOCK};
        let cases = [
            (XLOG_HEAP_DELETE, 0, &[(0, 4)][..], Some((4, 9))),
            (XLOG_HEAP_DELETE, XLH_DELETE_IS_SUPER, &[(0, 4)], None),
            (XLOG_HEAP_UPDATE, 0, &[(0, 4)], Some((4, 9))),
            (XLOG_HEAP_UPDATE, 0, &[(0, 8), (1, 4)], Some((4, 9))),
            (XLOG_HEAP_HOT_UPDATE, 0, &[(0, 4)], Some((4, 9))),
            (XLOG_HEAP_INSERT, 0, &[(0, 4)], None),
            (XLOG_HEAP_LOCK, 0, &[(0, 4)], None),
        ];
        for (info, flags, blocks, want) in cases {
            let got = ended_tid(&heap_record(info, flags, 9, blocks));
            let want = want.map(|(blk, off)| (tid_rfn(), blk, off));
            assert_eq!(
                got, want,
                "info={info:#x} flags={flags:#x} blocks={blocks:?}"
            );
        }
    }

    #[test]
    fn replaced_tids_keep_only_emitting_commits() {
        let tid = |off: u16| (tid_rfn(), 0, off);
        let mut r = ReplacedTids::default();
        for (xid, off) in [(10, 1), (11, 2), (12, 3), (13, 4), (14, 5), (15, 6)] {
            r.open.entry(xid).or_default().push(tid(off));
        }
        r.commit(10, &[11], true);
        r.abort(12, &[]);
        r.commit(13, &[14], false);
        let committed: HashSet<_> = [tid(1), tid(2)].into_iter().collect();
        assert_eq!(r.committed, committed);
        assert_eq!(
            r.open.keys().copied().collect::<Vec<_>>(),
            [15],
            "open xact gives no evidence"
        );
    }

    /// Heap record carrying one TOAST page image and nothing else, the
    /// shape an FPI takes when a backup forces page writes
    fn image_record(page: &[u8], rel_node: Oid, block_no: u32) -> Record<'static> {
        use walrus::pg::walparser::{
            BKP_BLOCK_HAS_IMAGE, BlockLocation, XLogRecordBlock, XLogRecordBlockHeader,
            XLogRecordBlockImageHeader,
        };
        let mut header = XLogRecordBlockHeader::new(0);
        header.fork_flags = BKP_BLOCK_HAS_IMAGE;
        header.image_header = XLogRecordBlockImageHeader {
            image_length: page.len() as u16,
            hole_offset: 0,
            hole_length: 0,
            info: 0,
        };
        header.location = BlockLocation::new(1663, DB, rel_node, block_no);
        Record {
            parsed: XLogRecord {
                header: XLogRecordHeader {
                    resource_manager_id: RmId::Heap as u8,
                    info: crate::decode::heap_decoder::XLOG_HEAP_INSERT,
                    xact_id: 55,
                    ..Default::default()
                },
                blocks: vec![XLogRecordBlock {
                    header,
                    image: std::borrow::Cow::Owned(page.to_vec()),
                    data: std::borrow::Cow::Borrowed(&[]),
                }],
                ..Default::default()
            },
            source_lsn: 0x7000,
            next_lsn: 0x7100,
            page_magic: walrus::pg::walparser::XLP_PAGE_MAGIC_PG15,
            ..Default::default()
        }
    }

    /// Neighbours on a restored image reach the mirror, so a value whose
    /// chunks the backup copy lost still assembles. They date from the
    /// page's own version, below the walked referrer's bound
    #[tokio::test]
    async fn image_harvest_mirrors_every_chunk_on_the_page() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::fetched::FetchedValue;
        use crate::toast::{ChunkStore, MemChunkStore};

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let store = Arc::new(MemChunkStore::new());
        let resolver = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()));
        let mut sink = image_sink(dir.path(), log, resolver).await;

        let page = synth_toast_chunk_page(
            &[
                (7, 0, b"first".as_slice()),
                (8, 0, b"only".as_slice()),
                (7, 1, b"third".as_slice()),
            ],
            0x6000,
        );
        let record = image_record(&page, rel.rfn.rel_node, 3);
        sink.harvest_toast_images(&record).await.unwrap();
        sink.finish().await.unwrap();

        // Referrer bound is the walk's `start_lsn`, above the page version
        assert_eq!(
            store
                .fetch(rel.rfn.db_node, rel.oid, 7, 0x6800, 10)
                .await
                .unwrap(),
            FetchedValue::Assembled(b"firstthird".to_vec()),
        );
        assert_eq!(
            store
                .fetch(rel.rfn.db_node, rel.oid, 8, 0x6800, 4)
                .await
                .unwrap(),
            FetchedValue::Assembled(b"only".to_vec()),
        );
    }

    /// Batch image rows from multiple records into one store write
    #[tokio::test]
    async fn image_harvest_batches_rows_across_records() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::fetched::FetchedValue;
        use crate::toast::{ChunkStore, MemChunkStore};
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let store = Arc::new(MemChunkStore::new());
        let stats = Arc::new(EmitterStats::default());
        let resolver = ToastResolver::with_store(store.clone(), stats.clone());
        let mut sink = image_sink(dir.path(), log, resolver).await;

        for (block_no, value_id) in [(3u32, 7u32), (4, 8)] {
            let page = synth_toast_chunk_page(&[(value_id, 0, b"body".as_slice())], 0x6000);
            let record = image_record(&page, rel.rfn.rel_node, block_no);
            sink.harvest_toast_images(&record).await.unwrap();
        }
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 0);

        sink.finish().await.unwrap();
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 1);
        for value_id in [7, 8] {
            assert_eq!(
                store
                    .fetch(rel.rfn.db_node, rel.oid, value_id, 0x6800, 4)
                    .await
                    .unwrap(),
                FetchedValue::Assembled(b"body".to_vec()),
            );
        }
    }

    /// Queued bodies live off the store until flush, so they must ride
    /// permits the way the per-slice put they replaced did
    #[tokio::test]
    async fn queued_rows_hold_budget_until_flush() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::MemChunkStore;

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let budget = MemoryBudget::new(1 << 20);
        let resolver = ToastResolver::with_store(
            Arc::new(MemChunkStore::new()),
            Arc::new(EmitterStats::default()),
        )
        .with_budget(budget.clone());
        let mut sink = image_sink(dir.path(), log, resolver).await;

        let page = synth_toast_chunk_page(&[(7, 0, b"body".as_slice())], 0x6000);
        let record = image_record(&page, rel.rfn.rel_node, 3);
        sink.harvest_toast_images(&record).await.unwrap();
        assert_eq!(budget.resident_bytes(), 4);

        sink.finish().await.unwrap();
        assert_eq!(budget.resident_bytes(), 0);
    }

    /// Image an insert carries already holds the inserted tuple under the
    /// pre-insert `pd_lsn`. Only neighbours mirror from it
    #[tokio::test]
    async fn image_harvest_skips_the_slot_its_insert_fills() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::fetched::FetchedValue;
        use crate::toast::{ChunkStore, MemChunkStore};

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let store = Arc::new(MemChunkStore::new());
        let resolver = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()));
        let mut sink = image_sink(dir.path(), log, resolver).await;

        let page = synth_toast_chunk_page(
            &[(7, 0, b"kept".as_slice()), (8, 0, b"born".as_slice())],
            0x6000,
        );
        let mut record = image_record(&page, rel.rfn.rel_node, 3);
        record.parsed.main_data = std::borrow::Cow::Owned(vec![2, 0, 0]);
        sink.harvest_toast_images(&record).await.unwrap();
        sink.finish().await.unwrap();

        let fetch = |value_id, size| store.fetch(rel.rfn.db_node, rel.oid, value_id, 0x6800, size);
        assert_eq!(
            fetch(7, 4).await.unwrap(),
            FetchedValue::Assembled(b"kept".to_vec())
        );
        assert_eq!(fetch(8, 4).await.unwrap(), FetchedValue::Missing);
    }

    /// Value ID reused inside window: backup copied new value's slots after
    /// reuse, image below start holds old value. Reads under the reusing
    /// insert see old value alone, not old chunk 0 spliced onto new chunk 1
    #[tokio::test]
    async fn committed_birth_hides_walked_copy_of_its_slot_below_insert() {
        use crate::toast::fetched::FetchedValue;
        use crate::toast::{ChunkStore, MemChunkStore};

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(crate::backfill::backup_page_walk::toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let store = Arc::new(MemChunkStore::new());
        let resolver = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()));
        let mut sink = image_sink(dir.path(), log, resolver).await;

        // Image of old value sits on block 2, new value's slots on block 3
        fn row<B: From<bytes::Bytes>>(
            rel: &RelDescriptor,
            (blkno, offnum): (u32, u16),
            seq: u32,
            body: &'static [u8],
            lsn: u64,
        ) -> ToastRow<B> {
            ToastRow {
                db_oid: rel.rfn.db_node,
                toast_relid: rel.oid,
                blkno,
                offnum,
                chunk_id: 7,
                chunk_seq: seq,
                chunk_data: bytes::Bytes::from_static(body).into(),
                lsn,
            }
        }
        store
            .put(&[
                row(&rel, (2, 1), 0, b"ab", 0x6000),
                row(&rel, (3, 1), 0, b"XY", 0),
                row(&rel, (3, 2), 1, b"ZW", 0),
            ])
            .await
            .unwrap();
        let births: [ToastRowRef; 2] = [
            row(&rel, (3, 1), 0, b"XY", 0x7000),
            row(&rel, (3, 2), 1, b"ZW", 0x7000),
        ];
        sink.queue_rows(None, &births).await.unwrap();
        sink.finish().await.unwrap();

        let fetch = |bound, size| store.fetch(rel.rfn.db_node, rel.oid, 7, bound, size);
        assert_eq!(
            fetch(0x6800, 2).await.unwrap(),
            FetchedValue::Assembled(b"ab".to_vec())
        );
        assert_eq!(
            fetch(0x7000, 4).await.unwrap(),
            FetchedValue::Assembled(b"XYZW".to_vec())
        );
    }

    /// Chunk walked from the backup copy, and dated below every bootstrap read
    fn walked_chunk(rel: &RelDescriptor, tid: (u32, u16), body: &'static [u8]) -> ToastRow {
        ToastRow {
            db_oid: rel.rfn.db_node,
            toast_relid: rel.oid,
            blkno: tid.0,
            offnum: tid.1,
            chunk_id: 7,
            chunk_seq: 0,
            chunk_data: bytes::Bytes::from_static(body),
            lsn: 0,
        }
    }

    /// Unchanged pre-backup chunk on a page an image re-logs inside the
    /// window. A merge keeps only the image's row for the slot, which must
    /// stay readable at backup start for a referrer on an older heap page,
    /// above the floor a later insert into the slot lays over walked rows
    #[tokio::test]
    async fn image_of_pre_window_chunk_survives_mirror_merge() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::fetched::FetchedValue;
        use crate::toast::{ChunkStore, MemChunkStore};

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let store = Arc::new(MemChunkStore::new());
        let resolver = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()));
        let mut sink = walked_image_sink(dir.path(), log, resolver, &rel, 0x6800).await;

        let walked = walked_chunk(&rel, (3, 1), b"kept");
        store.put(&[slot_floor(&walked), walked]).await.unwrap();
        let page = synth_toast_chunk_page(&[(7, 0, b"kept".as_slice())], 0x7000);
        sink.harvest_toast_images(&image_record(&page, rel.rfn.rel_node, 3))
            .await
            .unwrap();
        sink.finish().await.unwrap();
        store.merge();

        assert_eq!(
            store
                .fetch(rel.rfn.db_node, rel.oid, 7, 0x6800, 4)
                .await
                .unwrap(),
            FetchedValue::Assembled(b"kept".to_vec())
        );
    }

    /// TOAST insert into `tid` at `lsn`
    fn toast_insert(rel: &RelDescriptor, (blkno, offnum): (u32, u16), lsn: u64) -> Record<'static> {
        let page = crate::backfill::backup_page_walk::synth_toast_chunk_page(&[], 0);
        let mut record = image_record(&page, rel.rfn.rel_node, blkno);
        record.parsed.main_data =
            std::borrow::Cow::Owned([&offnum.to_le_bytes()[..], &[0]].concat());
        record.source_lsn = lsn;
        record
    }

    /// Chunk born inside the window at 0x6c00, its page re-logged at 0x7000.
    /// A merge keeps only the image's row for the slot, which must stay
    /// readable for referrers bounded between the two
    #[tokio::test]
    async fn image_of_window_birth_survives_mirror_merge() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::fetched::FetchedValue;
        use crate::toast::{ChunkStore, MemChunkStore};

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let store = Arc::new(MemChunkStore::new());
        let resolver = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()));
        let mut sink = walked_image_sink(dir.path(), log, resolver, &rel, 0x6800).await;

        sink.note_toast_birth(&toast_insert(&rel, (3, 1), 0x6c00));
        let birth = ToastRow {
            lsn: 0x6c00,
            ..walked_chunk(&rel, (3, 1), b"born")
        };
        store.put(&[birth]).await.unwrap();
        let page = synth_toast_chunk_page(&[(7, 0, b"born".as_slice())], 0x7000);
        sink.harvest_toast_images(&image_record(&page, rel.rfn.rel_node, 3))
            .await
            .unwrap();
        sink.finish().await.unwrap();
        store.merge();

        assert_eq!(
            store
                .fetch(rel.rfn.db_node, rel.oid, 7, 0x6e00, 4)
                .await
                .unwrap(),
            FetchedValue::Assembled(b"born".to_vec())
        );
    }

    /// Value ID reused inside window: an image holds the new generation a
    /// replayed insert wrote. It stays invisible below that insert, so reads
    /// there still see the walked old generation
    #[tokio::test]
    async fn image_of_window_birth_stays_invisible_below_its_insert() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::fetched::FetchedValue;
        use crate::toast::{ChunkStore, MemChunkStore};

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let store = Arc::new(MemChunkStore::new());
        let resolver = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()));
        let mut sink = walked_image_sink(dir.path(), log, resolver, &rel, 0x6800).await;

        store
            .put(&[walked_chunk(&rel, (2, 1), b"old!")])
            .await
            .unwrap();
        sink.note_toast_birth(&toast_insert(&rel, (3, 1), 0x6c00));
        let page = synth_toast_chunk_page(&[(7, 0, b"new!".as_slice())], 0x7000);
        sink.harvest_toast_images(&image_record(&page, rel.rfn.rel_node, 3))
            .await
            .unwrap();
        sink.finish().await.unwrap();
        store.merge();

        let fetch = |bound| store.fetch(rel.rfn.db_node, rel.oid, 7, bound, 4);
        assert_eq!(
            fetch(0x6bff).await.unwrap(),
            FetchedValue::Assembled(b"old!".to_vec())
        );
        assert_eq!(
            fetch(0x6c00).await.unwrap(),
            FetchedValue::Assembled(b"new!".to_vec())
        );
    }

    async fn seed_test_log(
        dir: &Path,
        catalog: &crate::backfill::backup_page_walk::CatalogMap,
    ) -> Arc<DescriptorLog> {
        use crate::catalog::desc_log::{BatchRecord, LogEntry, LogValue};
        let desc_dir = dir.join("desc_log");
        tokio::fs::create_dir_all(&desc_dir).await.unwrap();
        let log = DescriptorLog::open(
            &desc_dir,
            DescLogIdentity {
                pg_major: 17,
                system_id: "7300000000000000001".into(),
                timeline: 1,
                db_oid: DB,
                wal_seg_size: WAL_SEG_SIZE as u32,
            },
        )
        .await
        .unwrap();
        log.seed(
            BatchRecord {
                captured_at: 0x1000,
                commit_lsn: 0,
                observations: Vec::new(),
                ambiguities: Vec::new(),
                entries: catalog
                    .descriptors()
                    .map(|d| {
                        Arc::new(LogEntry {
                            valid_from: 0x1000,
                            oid: d.oid,
                            rfn: d.rfn,
                            value: LogValue::Present(d.clone()),
                        })
                    })
                    .collect(),
            },
            0x1000,
        )
        .await
        .unwrap();
        Arc::new(log)
    }

    async fn image_sink(
        dir: &Path,
        log: Arc<DescriptorLog>,
        resolver: ToastResolver,
    ) -> WalReplaySink {
        let spill = dir.join("image_spill");
        tokio::fs::create_dir_all(&spill).await.unwrap();
        let buffer = Arc::new(Mutex::new(
            XactBuffer::new(crate::xact::xact_buffer::XactBufferConfig::new(spill)).unwrap(),
        ));
        let (msg_tx, _msg_rx) = mpsc::channel(8);
        let (ack, _collector) = ack::spawn(
            Arc::new(Monotone::<EmitterAck>::default()),
            crate::emit::pipeline::fatal::Fatal::new(),
        );
        WalReplaySink::new(WalReplayInputs {
            log,
            buffer,
            resolver,
            filter_rfns: HashSet::default(),
            targets: ReplayTargets::default(),
            from_lsn: 0,
            whole_db_filter: false,
            mapping: Arc::default(),
            stats: Arc::new(EmitterStats::default()),
            budget: None,
            row_policy: Default::default(),
            config: None,
            batch_rows: 64,
            batch_bytes: 1 << 20,
            msg_tx,
            ack,
            next_seq: 0,
            patch: None,
            track_replaced: false,
        })
    }

    /// Image sink replaying from `from_lsn` with walked TOAST relation `rel`
    async fn walked_image_sink(
        dir: &Path,
        log: Arc<DescriptorLog>,
        resolver: ToastResolver,
        rel: &RelDescriptor,
        from_lsn: u64,
    ) -> WalReplaySink {
        let mut sink = image_sink(dir, log, resolver).await;
        sink.filter_rfns.insert(rel.rfn);
        sink.from_lsn = from_lsn;
        sink
    }

    /// Sink with no targets: the xact records under test carry no rows, so
    /// only the patch and the buffer see them
    async fn patch_sink(dir: &Path, patch: &Arc<std::sync::Mutex<PgXactPatch>>) -> WalReplaySink {
        replay_sink(
            dir,
            ReplayTargets::default(),
            Arc::default(),
            Some(patch.clone()),
            |_| {},
        )
        .await
        .0
    }

    async fn replay_sink(
        dir: &Path,
        targets: ReplayTargets,
        mapping: MappingSnapshot,
        patch: Option<Arc<std::sync::Mutex<PgXactPatch>>>,
        tune: impl FnOnce(&mut WalReplayInputs),
    ) -> (
        WalReplaySink,
        Arc<Mutex<XactBuffer>>,
        mpsc::Receiver<BatcherMsg>,
    ) {
        let desc_dir = dir.join("desc_log");
        tokio::fs::create_dir_all(&desc_dir).await.unwrap();
        let log = DescriptorLog::open(
            &desc_dir,
            DescLogIdentity {
                pg_major: 17,
                system_id: "7300000000000000001".into(),
                timeline: 1,
                db_oid: DB,
                wal_seg_size: WAL_SEG_SIZE as u32,
            },
        )
        .await
        .unwrap();
        let spill = dir.join("xact_spill");
        tokio::fs::create_dir_all(&spill).await.unwrap();
        let buffer = Arc::new(Mutex::new(
            XactBuffer::new(crate::xact::xact_buffer::XactBufferConfig::new(spill)).unwrap(),
        ));
        let (msg_tx, msg_rx) = mpsc::channel(8);
        let (ack, _collector) = ack::spawn(
            Arc::new(Monotone::<EmitterAck>::default()),
            crate::emit::pipeline::fatal::Fatal::new(),
        );
        let mut inputs = WalReplayInputs {
            log: Arc::new(log),
            buffer: buffer.clone(),
            resolver: ToastResolver::disabled(),
            filter_rfns: HashSet::default(),
            targets,
            from_lsn: 0,
            whole_db_filter: false,
            mapping,
            stats: Arc::new(EmitterStats::default()),
            budget: None,
            row_policy: Default::default(),
            config: None,
            batch_rows: 64,
            batch_bytes: 1 << 20,
            msg_tx,
            ack,
            next_seq: 0,
            patch,
            track_replaced: true,
        };
        tune(&mut inputs);
        (WalReplaySink::new(inputs), buffer, msg_rx)
    }

    fn status(patch: &SealedPatch, xid: u32) -> XidStatus {
        let accum = PgXactAccum::new();
        PgXactView::new(&accum, patch).xid_status(xid)
    }

    /// Patch prepared xid, not finishing backend xid
    #[tokio::test]
    async fn commit_prepared_patches_the_prepared_xid() {
        let tmp = tempfile::tempdir().unwrap();
        let patch = Arc::new(std::sync::Mutex::new(PgXactPatch::new()));
        let mut sink = patch_sink(tmp.path(), &patch).await;
        sink.on_record(&xact_record(
            XLOG_XACT_COMMIT_PREPARED,
            FINISHER_XID,
            &[PREPARED_SUBXID],
            Some(PREPARED_XID),
        ))
        .await
        .unwrap();
        let patch = std::mem::take(&mut *patch.lock().unwrap()).seal();
        assert_eq!(status(&patch, PREPARED_XID), XidStatus::Committed);
        assert_eq!(status(&patch, PREPARED_SUBXID), XidStatus::Committed);
        assert_ne!(status(&patch, FINISHER_XID), XidStatus::Committed);
    }

    #[tokio::test]
    async fn abort_prepared_patches_the_prepared_xid() {
        let tmp = tempfile::tempdir().unwrap();
        let patch = Arc::new(std::sync::Mutex::new(PgXactPatch::new()));
        let mut sink = patch_sink(tmp.path(), &patch).await;
        sink.on_record(&xact_record(
            XLOG_XACT_ABORT_PREPARED,
            FINISHER_XID,
            &[],
            Some(PREPARED_XID),
        ))
        .await
        .unwrap();
        let patch = std::mem::take(&mut *patch.lock().unwrap()).seal();
        assert_eq!(status(&patch, PREPARED_XID), XidStatus::Aborted);
        assert_ne!(status(&patch, FINISHER_XID), XidStatus::Aborted);
    }

    #[derive(Default)]
    struct CountingSink(usize);

    impl RecordSink for CountingSink {
        fn on_record<'a>(
            &'a mut self,
            _record: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<(), SinkError>> + Send + 'a>> {
            self.0 += 1;
            Box::pin(std::future::ready(Ok(())))
        }
    }

    /// Write two records followed by zeros, which mark end of valid WAL
    async fn write_segment(dir: &Path, seg: SegmentName) -> PathBuf {
        use walrus::pg::walparser::{
            RmId, WAL_PAGE_SIZE, X_LOG_RECORD_HEADER_SIZE, XLP_LONG_HEADER, XLP_PAGE_MAGIC_PG15,
            XLR_BLOCK_ID_DATA_SHORT,
        };
        let mut rec = Vec::new();
        rec.extend_from_slice(&0u32.to_le_bytes()); // total_len backpatched
        rec.extend_from_slice(&0u32.to_le_bytes()); // xid
        rec.extend_from_slice(&0u64.to_le_bytes()); // prev
        rec.push(0); // info
        rec.push(RmId::Clog as u8);
        rec.extend_from_slice(&[0u8; 2]); // pad
        rec.extend_from_slice(&0u32.to_le_bytes()); // crc backpatched
        rec.push(XLR_BLOCK_ID_DATA_SHORT);
        rec.push(4);
        rec.extend_from_slice(&[0xDEu8; 4]);
        let total = (X_LOG_RECORD_HEADER_SIZE + 6) as u32;
        assert_eq!(total as usize, rec.len());
        rec[0..4].copy_from_slice(&total.to_le_bytes());
        let crc = crate::filter::rewrite::compute_crc(&rec);
        rec[20..24].copy_from_slice(&crc.to_le_bytes());

        let mut page = Vec::with_capacity(WAL_PAGE_SIZE as usize);
        page.extend_from_slice(&XLP_PAGE_MAGIC_PG15.to_le_bytes());
        page.extend_from_slice(&XLP_LONG_HEADER.to_le_bytes());
        page.extend_from_slice(&seg.timeline.to_le_bytes());
        page.extend_from_slice(&seg.start_lsn(WAL_SEG_SIZE).to_le_bytes());
        page.extend_from_slice(&0u32.to_le_bytes()); // remaining_data_len
        page.extend_from_slice(&12345u64.to_le_bytes()); // sysid
        page.extend_from_slice(&(WAL_SEG_SIZE as u32).to_le_bytes());
        page.extend_from_slice(&(WAL_PAGE_SIZE as u32).to_le_bytes());
        page.extend_from_slice(&[0u8; 4]); // pad to 40
        for _ in 0..2 {
            page.extend_from_slice(&rec);
            let pad = (8 - (page.len() % 8)) % 8;
            page.extend(std::iter::repeat_n(0u8, pad));
        }

        let path = dir.join(seg.format());
        let mut file = tokio::fs::File::create(&path).await.unwrap();
        tokio::io::AsyncWriteExt::write_all(&mut file, &page)
            .await
            .unwrap();
        // Keep zero tail sparse
        file.set_len(WAL_SEG_SIZE).await.unwrap();
        path
    }

    #[tokio::test]
    async fn pump_crosses_a_timeline_switch_between_segments() {
        let tmp = tempfile::tempdir().unwrap();
        let mut segments = Vec::new();
        for (timeline, seg_no) in [(1u32, 1u32), (2, 2)] {
            let seg = SegmentName {
                timeline,
                log_id: 0,
                seg_no,
            };
            segments.push((seg, write_segment(tmp.path(), seg).await));
        }
        let mut sink = CountingSink::default();
        pump_segments_through(&segments, DB, &mut sink)
            .await
            .unwrap();
        assert_eq!(sink.0, 4, "two records out of each branch's segment");
    }

    #[tokio::test]
    async fn pump_refuses_a_segment_below_the_branch_it_reached() {
        let tmp = tempfile::tempdir().unwrap();
        let mut segments = Vec::new();
        for (timeline, seg_no) in [(2u32, 1u32), (1, 2)] {
            let seg = SegmentName {
                timeline,
                log_id: 0,
                seg_no,
            };
            segments.push((seg, write_segment(tmp.path(), seg).await));
        }
        let mut sink = CountingSink::default();
        let err = pump_segments_through(&segments, DB, &mut sink)
            .await
            .expect_err("a descending branch is not a lineage");
        assert!(err.to_string().contains("timeline"), "{err}");
    }

    /// Reject payloads missing subxact list
    #[tokio::test]
    async fn malformed_xact_payload_stops_the_leg() {
        let tmp = tempfile::tempdir().unwrap();
        let patch = Arc::new(std::sync::Mutex::new(PgXactPatch::new()));
        let mut sink = patch_sink(tmp.path(), &patch).await;
        let mut rec = xact_record(XLOG_XACT_COMMIT, 900, &[901], None);
        rec.parsed.main_data = std::borrow::Cow::Owned(vec![0u8; 10]);
        assert!(sink.on_record(&rec).await.is_err());
        let mut rec = xact_record(XLOG_XACT_ABORT, 900, &[901], None);
        rec.parsed.main_data = std::borrow::Cow::Owned(vec![0u8; 10]);
        assert!(sink.on_record(&rec).await.is_err());
    }

    #[tokio::test]
    async fn error_between_commits_ships_committed_rows() {
        use crate::decode::heap_decoder::{DecodedHeap, DecodedTuple, DescribedHeap, HeapOp};
        use crate::mapping::{ColumnMapping, TableMapping, TableTarget};
        use crate::schema::{RelName, ReplIdent};
        use walrus::pg::walparser::RelFileNode;

        let tmp = tempfile::tempdir().unwrap();
        let rel = Arc::new(RelDescriptor {
            rfn: RelFileNode {
                spc_node: 1663,
                db_node: DB,
                rel_node: 16385,
            },
            oid: 16385,
            toast_oid: 0,
            namespace_oid: 2200,
            rel_name: RelName::new("public", "t"),
            kind: b'r',
            persistence: b'p',
            ancestors: Vec::new(),
            replident: ReplIdent::Default { pk_attnums: None },
            attributes: Vec::new(),
        });
        let table = TableMapping {
            target: TableTarget::new("db", "t"),
            columns: vec![ColumnMapping {
                src_attnum: 1,
                target_name: "id".into(),
                target_type: "Int32".into(),
                type_pinned: false,
            }],
            tees: Vec::new(),
        };
        let (mut sink, buffer, mut msg_rx) = replay_sink(
            tmp.path(),
            [(rel.rfn, (rel.clone(), u64::MAX))].into_iter().collect(),
            Arc::new(crate::mapping::shared(
                [(rel.rel_name.clone(), table)].into_iter().collect(),
            )),
            None,
            |_| {},
        )
        .await;
        let insert = |xid, source_lsn| DescribedHeap {
            decoded: DecodedHeap {
                rfn: rel.rfn,
                xid,
                source_lsn,
                op: HeapOp::Insert,
                new: Some(DecodedTuple {
                    columns: vec![Some(build::int4(1))],
                    partial: false,
                }),
                old: None,
            },
            descriptor: rel.clone(),
            descriptor_valid_from: 1,
        };
        buffer.lock().await.on_heap(insert(900, 10)).await.unwrap();
        let mut commit = xact_record(XLOG_XACT_COMMIT, 900, &[], None);
        commit.source_lsn = 20;
        sink.on_record(&commit).await.unwrap();
        assert!(msg_rx.try_recv().is_err(), "commit row stays staged");

        let mut abort = xact_record(XLOG_XACT_ABORT, 901, &[902], None);
        abort.parsed.main_data = std::borrow::Cow::Owned(vec![0u8; 10]);
        assert!(sink.on_record(&abort).await.is_err());
        let shipped = msg_rx.try_recv();
        assert!(matches!(
            &shipped,
            Ok(BatcherMsg::Segments(s)) if crate::emit::pipeline::batcher::segment_rows(s).len() == 1
        ));

        // Rows staged past a closed tail fail the replay
        buffer.lock().await.on_heap(insert(903, 30)).await.unwrap();
        let mut commit = xact_record(XLOG_XACT_COMMIT, 903, &[], None);
        commit.source_lsn = 40;
        sink.on_record(&commit).await.unwrap();
        drop(msg_rx);
        let err = sink.finish().await.unwrap_err();
        assert!(err.to_string().contains("tail closed"), "{err}");
    }

    fn int_rel(rel_node: Oid, name: &str) -> Arc<RelDescriptor> {
        crate::backfill::backup_page_walk::make_rel_named(
            rel_node,
            rel_node,
            0,
            crate::schema::RelName::new("public", name),
        )
    }

    fn mapping_of(rel: &RelDescriptor) -> MappingSnapshot {
        typed_mapping_of(rel, "Int32")
    }

    /// `rel`'s id column mapped to CH type `target_type`
    fn typed_mapping_of(rel: &RelDescriptor, target_type: &str) -> MappingSnapshot {
        use crate::mapping::{ColumnMapping, TableMapping, TableTarget};
        let table = TableMapping {
            target: TableTarget::new("db", &rel.rel_name.name),
            columns: vec![ColumnMapping {
                src_attnum: 1,
                target_name: "id".into(),
                target_type: target_type.into(),
                type_pinned: false,
            }],
            tees: Vec::new(),
        };
        Arc::new(crate::mapping::shared(
            [(rel.rel_name.clone(), table)].into_iter().collect(),
        ))
    }

    fn targets_of(rels: &[&Arc<RelDescriptor>]) -> ReplayTargets {
        rels.iter()
            .map(|r| (r.rfn, ((*r).clone(), u64::MAX)))
            .collect()
    }

    fn described(
        rel: &Arc<RelDescriptor>,
        xid: u32,
        source_lsn: u64,
        op: crate::decode::heap_decoder::HeapOp,
    ) -> crate::decode::heap_decoder::DescribedHeap {
        use crate::decode::datum::build;
        use crate::decode::heap_decoder::{DecodedHeap, DecodedTuple, HeapOp};
        let tuple = Some(DecodedTuple {
            columns: vec![Some(build::int4(1))],
            partial: false,
        });
        let deletes = matches!(op, HeapOp::Delete);
        crate::decode::heap_decoder::DescribedHeap {
            decoded: DecodedHeap {
                rfn: rel.rfn,
                xid,
                source_lsn,
                op,
                new: tuple.clone().filter(|_| !deletes),
                old: tuple.filter(|_| deletes),
            },
            descriptor: rel.clone(),
            descriptor_valid_from: 1,
        }
    }

    async fn commit(sink: &mut WalReplaySink, xid: u32, source_lsn: u64) {
        let mut record = xact_record(XLOG_XACT_COMMIT, xid, &[], None);
        record.source_lsn = source_lsn;
        sink.on_record(&record).await.unwrap();
    }

    fn assert_one_row_shipped(msg_rx: &mut mpsc::Receiver<BatcherMsg>) {
        let shipped = msg_rx.try_recv();
        assert!(matches!(
            &shipped,
            Ok(BatcherMsg::Segments(s)) if crate::emit::pipeline::batcher::segment_rows(s).len() == 1
        ));
        assert!(msg_rx.try_recv().is_err(), "nothing else ships");
    }

    /// Rows of unrouted relations never reach the batcher; catalog events
    /// and rewrite barriers ride the drain without emitting
    #[tokio::test]
    async fn replay_emits_only_routed_rows() {
        use crate::decode::heap_decoder::HeapOp;
        use std::sync::atomic::Ordering;

        let tmp = tempfile::tempdir().unwrap();
        let routed = int_rel(16385, "routed");
        let unmapped = int_rel(16386, "unmapped");
        let untargeted = int_rel(16387, "untargeted");
        let (mut sink, buffer, mut msg_rx) = replay_sink(
            tmp.path(),
            targets_of(&[&routed, &unmapped]),
            mapping_of(&routed),
            None,
            |_| {},
        )
        .await;
        {
            let mut buffer = buffer.lock().await;
            for (lsn, rel) in [(10, &untargeted), (11, &unmapped), (12, &routed)] {
                buffer
                    .on_heap(described(rel, 900, lsn, HeapOp::Insert))
                    .await
                    .unwrap();
            }
            buffer.on_schema_event(
                900,
                13,
                crate::schema::SchemaEvent::Dropped {
                    oid: 16399,
                    rel_name: crate::schema::RelName::new("public", "gone"),
                    partition: None,
                },
            );
            buffer.on_toast_barrier(900, 20, 16390, 5);
        }
        commit(&mut sink, 900, 20).await;
        let emitter = sink.stats.clone();
        assert_eq!(sink.finish().await.unwrap().rows_replayed, 1);
        assert_one_row_shipped(&mut msg_rx);
        assert_eq!(emitter.unsupported_relations.load(Ordering::Relaxed), 1);
    }

    /// Images replay cannot decode or encode fail the commit, naming the
    /// record or the destination type
    #[tokio::test]
    async fn replay_rejects_undecodable_and_partial_images() {
        use crate::decode::heap_decoder::HeapOp;
        let rel = int_rel(16385, "t");
        let insert =
            || DescribedInput::try_from(described(&rel, 900, 10, HeapOp::Insert)).expect("insert");
        let mut torn = insert();
        // Insert body read as an update falls short of its main data
        torn.input.info = XLOG_HEAP_UPDATE;
        let mut update = described(&rel, 900, 10, HeapOp::Update);
        update.decoded.new.as_mut().unwrap().partial = true;
        let partial = DescribedInput::try_from(update).expect("update");
        for (input, ty, want) in [
            (torn, "Int32", "wal_replay: decode at 0xA"),
            (partial, "Int32", "wal_replay: partial update at 0xA"),
            (insert(), "NoSuchType", "wal_replay: encode: "),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let (mut sink, buffer, _msg_rx) = replay_sink(
                tmp.path(),
                targets_of(&[&rel]),
                typed_mapping_of(&rel, ty),
                None,
                |_| {},
            )
            .await;
            buffer.lock().await.on_input(input).await.unwrap();
            let mut record = xact_record(XLOG_XACT_COMMIT, 900, &[], None);
            record.source_lsn = 20;
            let err = sink.on_record(&record).await.unwrap_err();
            assert!(err.to_string().contains(want), "{err}");
        }
    }

    #[tokio::test]
    async fn append_only_replay_discards_deletes() {
        use crate::decode::heap_decoder::HeapOp;
        use std::sync::atomic::Ordering;

        let tmp = tempfile::tempdir().unwrap();
        let rel = int_rel(16385, "log");
        let (mut sink, buffer, mut msg_rx) = replay_sink(
            tmp.path(),
            targets_of(&[&rel]),
            mapping_of(&rel),
            None,
            |inputs| {
                inputs.row_policy.system = Arc::new(crate::mapping::SystemColumns {
                    is_deleted: None,
                    ..Default::default()
                });
            },
        )
        .await;
        for (lsn, op) in [(10, HeapOp::Insert), (11, HeapOp::Delete)] {
            buffer
                .lock()
                .await
                .on_heap(described(&rel, 900, lsn, op))
                .await
                .unwrap();
        }
        commit(&mut sink, 900, 20).await;
        let emitter = sink.stats.clone();
        assert_eq!(sink.finish().await.unwrap().rows_replayed, 1);
        assert_one_row_shipped(&mut msg_rx);
        assert_eq!(emitter.deletes_discarded.load(Ordering::Relaxed), 1);
    }

    /// Whole-database filter counts user filenodes it does not follow;
    /// untracked aborts and malformed assignments leave no state behind
    #[tokio::test]
    async fn whole_db_replay_counts_unknown_filenodes() {
        use crate::decode::heap_decoder::{HeapOp, XLOG_HEAP_INSERT};

        let tmp = tempfile::tempdir().unwrap();
        let (mut sink, buffer, _msg_rx) = replay_sink(
            tmp.path(),
            ReplayTargets::default(),
            Arc::default(),
            None,
            |inputs| {
                inputs.whole_db_filter = true;
                inputs.track_replaced = false;
            },
        )
        .await;
        sink.on_record(&heap_record(XLOG_HEAP_INSERT, 0, 1, &[(0, 0)]))
            .await
            .unwrap();
        assert_eq!(sink.stats().unknown_rfns, 1);

        let rel = int_rel(16385, "t");
        buffer
            .lock()
            .await
            .on_heap(described(&rel, 901, 30, HeapOp::Insert))
            .await
            .unwrap();
        assert_eq!(sink.oldest_inflight().await, Some(30));
        sink.on_record(&xact_record(XLOG_XACT_ABORT, 901, &[], None))
            .await
            .unwrap();
        assert_eq!(sink.oldest_inflight().await, None);

        let mut assignment = xact_record(XLOG_XACT_ASSIGNMENT, 902, &[], None);
        assignment.parsed.main_data = std::borrow::Cow::Owned(vec![0u8; 2]);
        sink.on_record(&assignment).await.unwrap();
        assert_eq!(sink.subxact_tracker.top_for(903), 903);
    }

    /// A full put batch writes before the next row queues
    #[tokio::test]
    async fn image_harvest_writes_once_put_batch_fills() {
        use crate::backfill::backup_page_walk::{synth_toast_chunk_page, toast_chunk_rel};
        use crate::toast::MemChunkStore;
        use std::sync::atomic::Ordering;

        let dir = tempfile::tempdir().unwrap();
        let rel = Arc::new(toast_chunk_rel());
        let mut catalog = crate::backfill::backup_page_walk::CatalogMap::new();
        catalog.insert(rel.clone());
        let log = seed_test_log(dir.path(), &catalog).await;
        let stats = Arc::new(EmitterStats::default());
        let resolver = ToastResolver::with_store(Arc::new(MemChunkStore::new()), stats.clone())
            .with_put_batch_rows(1);
        let mut sink = image_sink(dir.path(), log, resolver).await;

        for (block_no, value_id) in [(3u32, 7u32), (4, 8)] {
            let page = synth_toast_chunk_page(&[(value_id, 0, b"body".as_slice())], 0x6000);
            let record = image_record(&page, rel.rfn.rel_node, block_no);
            sink.harvest_toast_images(&record).await.unwrap();
        }
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 1);
        sink.finish().await.unwrap();
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 2);
    }

    struct IdleFails;

    impl RecordSink for IdleFails {
        fn on_record<'a>(
            &'a mut self,
            _record: &'a Record<'a>,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<(), SinkError>> + Send + 'a>> {
            Box::pin(std::future::ready(Ok(())))
        }

        fn on_idle<'a>(
            &'a mut self,
        ) -> Pin<Box<dyn Future<Output = std::result::Result<(), SinkError>> + Send + 'a>> {
            Box::pin(std::future::ready(Err(SinkError::Other("idle".into()))))
        }
    }

    #[tokio::test]
    async fn pump_names_the_segment_whose_idle_flush_failed() {
        let tmp = tempfile::tempdir().unwrap();
        let seg = SegmentName {
            timeline: 1,
            log_id: 0,
            seg_no: 1,
        };
        let path = write_segment(tmp.path(), seg).await;
        let err = pump_segments_through(&[(seg, path)], DB, &mut IdleFails)
            .await
            .unwrap_err();
        assert_eq!(
            err.to_string(),
            "wal_replay: 000000010000000000000001: idle"
        );
    }
}

//! Oracle resolve, off the inserters' critical path.
//!
//! An inserter that resolves its own batch leaves its ClickHouse connection
//! idle for the whole round trip, and the oracle idle for the whole INSERT:
//! throughput is `1 / (T_oracle + T_ch / P)` where it could be
//! `1 / max(T_oracle / W, T_ch / P)`. This stage sits between batcher and
//! inserter pool so the two overlap, `W` wide to match the bridge — that is
//! how many requests the shadow answers at once.
//!
//! Costs one extra resident batch per inserter, which is what a queue deep
//! enough to keep every inserter fed takes.
//!
//! A batch with no oracle column crosses unchanged, without touching the
//! bridge.
//!
//! ## Output pool
//!
//! Each tail owns one pool, separate from the global admission pool its
//! batches already hold. Batcher admits slab bytes per batch; permit rides
//! batch through sealing until insert ack. Resolvers draw seal workspace
//! from leaf reserve, which queued batches never hold, so sealing finishes
//! however full the queue is. Order per block: take workspace, resolve,
//! seal, drop slabs and workspace. Output past admitted slab bytes, such as
//! frame overhead on incompressible data, settles as unmetered overshoot
//! instead of waiting. Blocks whose workspace exceeds reserve seal one at a
//! time. Inserters take nothing from pool, so acks always release it

use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use clickhouse_c::{Allocator, BlockBuilder, TypeAst};
use tokio::sync::watch;
use tokio_util::task::AbortOnDropHandle;

use crate::budget::MemoryBudget;
use crate::ch::{CompressionChoice, EmitterError};
use crate::config::ResolvedConfig;
use crate::emit::column::{ColumnBuf, literal_column, with_roots};
use crate::emit::pipeline::batcher::{BatchMeta, BlockSlabs, InsertBatch, NATIVE_BLOCK_BYTES};
use crate::emit::pipeline::fatal::Fatal;
use crate::emit::pipeline::sealed::SealedBlock;
use crate::emit::stats::EmitterStats;
use crate::mimalloc;
use crate::ops::oracle::{
    ORACLE_BATCH_SEAL_BYTES, Oracle, OracleBlock, OracleError, OracleRequestColumn, OracleStop,
};
use crate::schema::TableKey;
use crate::task_scope;
use foldhash::HashMap;

/// Resolved INSERT: every block serialized and compressed, slabs and
/// oracle output released
pub(crate) struct ResolvedBatch {
    pub meta: Arc<BatchMeta>,
    pub blocks: Vec<SealedBlock>,
    /// Compression every block was sealed in
    pub compression: CompressionChoice,
    pub n_rows: usize,
    pub per_seq: Vec<(u64, u64)>,
    _encoded: crate::budget::MemoryPermit,
}

/// `None` oracle resolves nothing, which a pipeline with no oracle column
/// and a pipeline that has one but no shadow both look like; the second
/// fails at its first oracle batch
#[derive(Clone)]
pub(crate) struct ResolverOptions {
    pub oracle: Option<Arc<Oracle>>,
    /// Boot compression of prepared blocks, re-read from `config_rx`
    pub codec: CompressionChoice,
    pub stats: Arc<EmitterStats>,
    pub fatal: Fatal,
    pub config_rx: Option<watch::Receiver<Arc<ResolvedConfig>>>,
    pub stop_retries: OracleStop,
    /// Tail's output pool, see [`output_pool`]
    pub budget: MemoryBudget,
}

/// clickhouse-c frame stage plus one compressed frame,
/// `CHC_COMPRESS_MAX_CHUNK` in `clickhouse-compression.h`
const SEAL_SCRATCH: usize = 160 << 10;

/// Pool admitting `queued` bytes of batches, plus seal workspace for each
/// of `resolvers`: largest block's output, and with `oracle` its request
/// copy and decoded response
pub(crate) fn output_pool(
    queued: usize,
    resolvers: usize,
    oracle: bool,
    gauge: Arc<std::sync::atomic::AtomicU64>,
) -> MemoryBudget {
    let oracle = if oracle {
        2 * ORACLE_BATCH_SEAL_BYTES
    } else {
        0
    };
    let reserve = resolvers.max(1) * (SEAL_SCRATCH + NATIVE_BLOCK_BYTES + oracle);
    MemoryBudget::gauged(queued.max(1) + reserve, reserve, gauge)
}

/// Bytes sealing `block` holds beside its slabs: compressed output before
/// slabs drop, frame scratch, oracle request and response
fn workspace_bytes(block: &BlockSlabs) -> usize {
    let slabs: usize = block.buffers.iter().map(ColumnBuf::allocated_bytes).sum();
    let oracle: usize = block
        .buffers
        .iter()
        .filter(|b| matches!(b, ColumnBuf::Oracle(_)))
        .map(ColumnBuf::allocated_bytes)
        .sum();
    slabs + slabs / 128 + SEAL_SCRATCH + 2 * oracle
}

/// Spawn `n` resolvers over the shared batch queue. Drops the sender it was
/// handed, so the inserters' queue closes once every resolver exits
pub(crate) fn spawn_pool(
    n: usize,
    rx: async_channel::Receiver<InsertBatch>,
    tx: async_channel::Sender<ResolvedBatch>,
    opts: ResolverOptions,
) -> Vec<AbortOnDropHandle<()>> {
    (0..n.max(1))
        .map(|_| task_scope::spawn(run(rx.clone(), tx.clone(), opts.clone())))
        .collect()
}

/// Per-task resolver state: parsed column types and compression codec
pub(crate) struct Sealer {
    alloc: Allocator,
    compression: CompressionChoice,
    codec: Option<std::pin::Pin<Box<clickhouse_c::Codec>>>,
    /// Parsed column types per table, refreshed when a batch's
    /// `schema_epoch` changes. `TypeAst` is `Send` but not `Sync`, so each
    /// task parses its own
    asts: HashMap<TableKey, (u64, Vec<TypeAst>)>,
}

impl Sealer {
    pub(crate) fn new(compression: CompressionChoice) -> Result<Self, EmitterError> {
        Ok(Self {
            alloc: Allocator::global(&mimalloc::MiMalloc),
            compression,
            codec: compression.build_codec()?,
            asts: HashMap::default(),
        })
    }

    /// Config resolution rejects a codec this build cannot construct
    fn set_compression(&mut self, compression: CompressionChoice) {
        if compression != self.compression {
            self.codec = compression.build_codec().expect("config validated codec");
            self.compression = compression;
        }
    }

    /// Serialize and compress one block over its slabs and oracle answer
    pub(crate) fn seal(
        &mut self,
        meta: &BatchMeta,
        block: &BlockSlabs,
        resolved: Option<&OracleBlock>,
    ) -> Result<SealedBlock, EmitterError> {
        let asts = match self.asts.entry(meta.table_key.clone()) {
            Entry::Occupied(e) if e.get().0 == meta.schema_epoch => e.into_mut(),
            e => {
                let parsed = meta
                    .columns
                    .iter()
                    .map(|c| TypeAst::parse(&c.type_repr, self.alloc))
                    .collect::<Result<Vec<_>, _>>()?;
                let fresh = (meta.schema_epoch, parsed);
                match e {
                    Entry::Occupied(mut e) => {
                        e.insert(fresh);
                        e.into_mut()
                    }
                    Entry::Vacant(e) => e.insert(fresh),
                }
            }
        };
        let (alloc, compression) = (self.alloc, self.compression);
        let codec = self.codec.as_ref().map(|c| c.as_ref());
        with_roots(&block.buffers, block.n_rows, |roots| {
            let mut bb = BlockBuilder::new();
            for (i, col) in meta.columns.iter().enumerate() {
                match roots[i] {
                    Some(node) => bb.append(&col.name, asts.1[i].view(), node)?,
                    None => {
                        let decoded =
                            resolved.and_then(|r| r.column(i as u32)).ok_or_else(|| {
                                EmitterError::Type(format!(
                                    "oracle answered no column for {}",
                                    col.name
                                ))
                            })?;
                        bb.append_column(&col.name, asts.1[i].view(), decoded)?;
                    }
                }
            }
            SealedBlock::seal(&bb, compression, codec, alloc)
        })
    }
}

async fn run(
    rx: async_channel::Receiver<InsertBatch>,
    tx: async_channel::Sender<ResolvedBatch>,
    opts: ResolverOptions,
) {
    let fatal = opts.fatal.clone();
    if let Err(e) = resolve_batches(rx, tx, opts).await {
        fatal.set(e);
    }
}

/// Resolve and seal until either channel closes; Err is fatal. A failed
/// seq stays unacknowledged, so a restart replays it
async fn resolve_batches(
    rx: async_channel::Receiver<InsertBatch>,
    tx: async_channel::Sender<ResolvedBatch>,
    opts: ResolverOptions,
) -> Result<(), String> {
    let ResolverOptions {
        oracle,
        codec,
        stats,
        config_rx,
        budget,
        stop_retries,
        ..
    } = opts;
    let alloc = Allocator::global(&mimalloc::MiMalloc);
    let mut sealer = Sealer::new(codec).map_err(|e| format!("seal codec: {e}"))?;
    while let Ok(batch) = rx.recv().await {
        if let Some(rx) = config_rx.as_ref() {
            sealer.set_compression(rx.borrow().compression);
        }
        let InsertBatch {
            meta,
            blocks,
            n_rows,
            per_seq,
            mut encoded,
        } = batch;
        let mut sealed = Vec::with_capacity(blocks.len());
        for mut block in blocks {
            resolve_local_columns(&mut block, &stats);
            let _workspace = budget.acquire(workspace_bytes(&block)).await;
            let started = std::time::Instant::now();
            let resolved = resolve_oracle_with_retry(&oracle, alloc, &meta, &block, &stop_retries)
                .await
                .map_err(|e| format!("oracle resolve: {e}"))?;
            stats
                .oracle_resolve_nanos
                .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
            let started = std::time::Instant::now();
            // Blocking pool: compression holds a thread for the whole block
            let at = meta.clone();
            let (back, b) = tokio::task::spawn_blocking(move || {
                let b = sealer.seal(&at, &block, resolved.as_ref());
                (sealer, b)
            })
            .await
            .expect("seal does not panic");
            sealer = back;
            let b = b.map_err(|e| format!("seal block: {e}"))?;
            stats
                .resident_raw_bytes
                .fetch_add(b.raw_len() as u64, Ordering::Relaxed);
            stats
                .resident_stored_bytes
                .fetch_add(b.allocated_bytes() as u64, Ordering::Relaxed);
            sealed.push(b);
            stats
                .resident_seal_nanos
                .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        // Slabs and oracle output already dropped
        encoded.settle(sealed.iter().map(|b| b.allocated_bytes() as u64).sum());
        let ready = ResolvedBatch {
            meta,
            blocks: sealed,
            compression: sealer.compression,
            n_rows,
            per_seq,
            _encoded: encoded,
        };
        if tx.send(ready).await.is_err() {
            break;
        }
    }
    Ok(())
}

fn resolve_local_columns(block: &mut BlockSlabs, stats: &EmitterStats) {
    let mut n = 0;
    for buf in &mut block.buffers {
        if let ColumnBuf::Oracle(o) = buf
            && let Some(local) = literal_column(o, block.n_rows)
        {
            *buf = local;
            n += 1;
        }
    }
    if n > 0 {
        stats.oracle_local_columns.fetch_add(n, Ordering::Relaxed);
    }
}

/// Ask shadow to convert columns that need PostgreSQL
async fn resolve_oracle_with_retry(
    oracle: &Option<Arc<Oracle>>,
    alloc: Allocator,
    meta: &BatchMeta,
    block: &BlockSlabs,
    stop: &OracleStop,
) -> Result<Option<OracleBlock>, EmitterError> {
    let columns: Vec<OracleRequestColumn<'_>> = block
        .buffers
        .iter()
        .enumerate()
        .filter_map(|(i, buf)| match buf {
            ColumnBuf::Oracle(o) => Some(OracleRequestColumn {
                ordinal: i as u32,
                name: &meta.columns[i].name,
                target_type: &meta.columns[i].type_repr,
                buf: o,
            }),
            _ => None,
        })
        .collect();
    if columns.is_empty() {
        return Ok(None);
    }
    let Some(oracle) = oracle else {
        let e = OracleError::Absent(format!(
            "{} needs the shadow oracle, which this pipeline has none of",
            meta.table_key
        ));
        return Err(EmitterError::Type(e.to_string()));
    };
    oracle
        .retrying(stop, || {
            oracle.encode_batch(meta.table_key.db_oid, &columns, block.n_rows, alloc)
        })
        .await
        .map(Some)
        .map_err(|e| EmitterError::Type(e.to_string()))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::decode::datum::build;
    use crate::decode::heap_decoder::{CommittedTuple, DecodedHeap, DecodedTuple, HeapOp};
    use crate::emit::column::Wire;
    use crate::emit::pipeline::batcher::{BatcherConfig, BatcherMsg, PlacedSegment, RowTable};
    use crate::emit::route::RouteSnapshot;
    use crate::mapping::{ColumnMapping, TableMapping, TableTarget};
    use crate::ops::bridge::tests::{fake_worker, frame, hello_body, remote_body, spawn_worker};
    use crate::ops::bridge::{Bridge, Op, PROJECTION_VERSION, PROTO_VERSION};
    use crate::ops::oracle::{OracleStats, STOP_GRACE};
    use crate::schema::{RelAttr, RelDescriptor, RelName, ReplIdent};
    use std::sync::atomic::AtomicU32;
    use std::time::Duration;
    use tokio::sync::{mpsc, oneshot};
    use walrus::pg::walparser::RelFileNode;

    /// An oracle-routed column the local matrix does not cover, rendered by
    /// the daemon: the shape a PostGIS 2-D point takes
    pub(crate) const GEOM_OID: u32 = 999_999;

    pub(crate) fn wkt_table() -> RowTable {
        let rel = Arc::new(RelDescriptor {
            rfn: RelFileNode {
                spc_node: 1663,
                db_node: 5,
                rel_node: 16385,
            },
            oid: 16385,
            toast_oid: 0,
            namespace_oid: 2200,
            rel_name: RelName::new("public", "g"),
            kind: b'r',
            persistence: b'p',
            ancestors: Vec::new(),
            replident: ReplIdent::Default { pk_attnums: None },
            attributes: vec![RelAttr {
                attnum: 1,
                name: "geom".into(),
                type_oid: GEOM_OID,
                typmod: -1,
                not_null: false,
                dropped: false,
                type_name: "geometry".into(),
                type_byval: false,
                type_len: -1,
                type_align: b'i',
                type_storage: b'x',
                missing_default: None,
                domain_elem: None,
            }],
        });
        let route = RouteSnapshot::freeze(
            Arc::new(TableMapping {
                target: TableTarget::new("default", "g"),
                columns: vec![ColumnMapping {
                    src_attnum: 1,
                    target_name: "geom".into(),
                    target_type: "Nullable(String)".into(),
                    type_pinned: false,
                }],
                tees: Vec::new(),
            }),
            Arc::default(),
            Default::default(),
        );
        RowTable { rel, route }
    }

    pub(crate) fn wkt_row(seq: u64, point: Option<(f64, f64)>) -> (u64, CommittedTuple) {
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
                    source_lsn: 0x1000 + seq,
                    op: HeapOp::Insert,
                    new: Some(DecodedTuple {
                        columns: vec![
                            point.map(|(x, y)| build::bytes(crate::ops::oracle::point_body(x, y))),
                        ],
                        partial: false,
                    }),
                    old: None,
                },
                commit_ts: 0,
                commit_lsn: (seq + 1) * 100,
            },
        )
    }

    /// One batch of the rows, sealed through the real batcher: `InsertBatch`
    /// is only reachable that way, and its cell tags are what the encoder
    /// chose rather than what a test asserted
    pub(crate) async fn seal(rows: Vec<(u64, CommittedTuple)>) -> InsertBatch {
        let (msg_tx, msg_rx) = mpsc::channel(64);
        let (batches_tx, batches_rx) = async_channel::bounded(64);
        let fatal = Fatal::new();
        let handle = crate::emit::pipeline::batcher::spawn(
            msg_rx,
            batches_tx,
            BatcherConfig {
                row_budget: 1_000,
                byte_budget: 1 << 30,
                inserters: 1,
                flush_timeout: Duration::from_secs(3600),
            },
            crate::budget::MemoryBudget::new(1 << 30),
            fatal.clone(),
            Arc::new(EmitterStats::default()),
            None,
        );
        let RowTable { rel, route } = wkt_table();
        let segments = rows
            .into_iter()
            .map(|(seq, row)| PlacedSegment::of_rows(seq, &rel, &route, &[row]).unwrap())
            .collect();
        msg_tx
            .send(BatcherMsg::Segments(segments))
            .await
            .expect("send rows");
        let (reply_tx, reply_rx) = oneshot::channel();
        msg_tx
            .send(BatcherMsg::FlushAll(reply_tx))
            .await
            .expect("send flush");
        reply_rx.await.expect("flush ack");
        let batch = batches_rx.recv().await.expect("one batch");
        drop(msg_tx);
        handle.await.expect("batcher task");
        assert!(fatal.message().is_none());
        batch
    }

    /// Cells the daemon rendered against a `String` target never reach the
    /// bridge: the same batch resolves with no oracle at all, and fails
    /// without the local path
    #[tokio::test]
    async fn rendered_cells_against_a_string_target_stay_local() {
        let mut batch = seal(vec![
            wkt_row(0, Some((1.0, 2.0))),
            wkt_row(0, None),
            wkt_row(0, Some((3.0, 4.0))),
        ])
        .await;
        assert!(
            matches!(batch.blocks[0].buffers[0], ColumnBuf::Oracle(_)),
            "premise: an uncovered source type routes to the oracle",
        );

        assert_absent(&batch).await;
        let stats = EmitterStats::default();
        resolve_local_columns(&mut batch.blocks[0], &stats);
        assert_eq!(stats.oracle_local_columns.load(Ordering::Relaxed), 1);
        assert_eq!(
            batch.blocks[0].buffers[0].wire(),
            Wire::NullableString {
                offsets: &[10, 10, 20],
                data: b"POINT(1 2)POINT(3 4)",
                null_map: &[0, 1, 0],
                absent: b"",
            }
        );

        // Locally converted columns still work after the deadline
        tokio::time::pause();
        let stop = OracleStop::default();
        stop.cancel();
        tokio::time::advance(STOP_GRACE).await;
        assert!(
            resolve_first(&None, &batch, &stop)
                .await
                .expect("no request to make")
                .is_none(),
        );
        resolve_local_columns(&mut batch.blocks[0], &stats);
        assert_eq!(stats.oracle_local_columns.load(Ordering::Relaxed), 1);
    }

    /// Queued batches holding all admitted bytes leave sealing its
    /// workspace, so a stalled inserter cannot block its own queue
    #[tokio::test]
    async fn sealing_finishes_while_queued_output_fills_admission() {
        let gauge = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let budget = output_pool(4 << 10, 1, false, gauge.clone());
        let queued = budget.admit(budget.admission_max()).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let (batch_tx, batch_rx) = async_channel::bounded(1);
        let (resolved_tx, resolved_rx) = async_channel::bounded(1);
        let fatal = Fatal::new();
        let task = task_scope::spawn(run(
            batch_rx,
            resolved_tx,
            ResolverOptions {
                oracle: None,
                codec: CompressionChoice::Lz4,
                stats: Arc::default(),
                fatal: fatal.clone(),
                config_rx: None,
                budget: budget.clone(),
                stop_retries: OracleStop::default(),
            },
        ));
        batch_tx.send(batch).await.unwrap();
        let resolved = tokio::time::timeout(Duration::from_secs(5), resolved_rx.recv())
            .await
            .expect("sealed under full admission")
            .unwrap();
        assert_eq!(resolved.blocks.len(), 1);
        assert!(budget.peak_bytes() > queued.bytes(), "workspace taken");
        assert_eq!(
            budget.resident_bytes(),
            queued.bytes(),
            "workspace returned"
        );
        drop(batch_tx);
        task.await.unwrap();
        assert!(fatal.message().is_none());
        drop(queued);
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
    }

    fn hello() -> Option<Vec<u8>> {
        Some(hello_body(PROTO_VERSION, PROJECTION_VERSION))
    }

    async fn oracle_at(path: &std::path::Path, supervised: bool) -> Option<Arc<Oracle>> {
        let oracle = Oracle::new(Arc::new(Bridge::connect(path).await.unwrap()));
        Some(Arc::new(if supervised {
            oracle.supervised()
        } else {
            oracle
        }))
    }

    async fn resolve_first(
        oracle: &Option<Arc<Oracle>>,
        batch: &InsertBatch,
        stop: &OracleStop,
    ) -> Result<Option<OracleBlock>, EmitterError> {
        let alloc = Allocator::global(&mimalloc::MiMalloc);
        resolve_oracle_with_retry(oracle, alloc, &batch.meta, &batch.blocks[0], stop).await
    }

    async fn assert_absent(batch: &InsertBatch) {
        let e = resolve_first(&None, batch, &OracleStop::default())
            .await
            .expect_err("conversion requires shadow");
        assert!(e.to_string().contains("oracle absent"), "{e}");
    }

    fn stats(oracle: &Option<Arc<Oracle>>) -> &OracleStats {
        &oracle.as_ref().expect("oracle").stats
    }

    /// `ENCODE_NATIVE` answer for one `Nullable(String)` geom row
    fn point_answer() -> Vec<u8> {
        let mut b = vec![0, 1, 1];
        for s in ["geom", "Nullable(String)"] {
            b.push(s.len() as u8);
            b.extend_from_slice(s.as_bytes());
        }
        // Not null, then the 10-byte string
        b.extend_from_slice(&[0, 10]);
        b.extend_from_slice(b"POINT(1 2)");
        b
    }

    /// Drop the first conversion request when `crash` fires or closes,
    /// then answer later requests
    fn spawn_held_worker() -> (
        tempfile::TempDir,
        std::path::PathBuf,
        Arc<AtomicU32>,
        oneshot::Sender<()>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bridge.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let requests = Arc::new(AtomicU32::new(0));
        let seen = requests.clone();
        let (crash_tx, crash) = oneshot::channel();
        task_scope::detach(async move {
            let mut crash = Some(crash);
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut hdr = [0u8; 4];
                while sock.read_exact(&mut hdr).await.is_ok() {
                    let mut body = vec![0u8; u32::from_be_bytes(hdr) as usize];
                    sock.read_exact(&mut body).await.unwrap();
                    if body[0] == Op::Hello as u8 {
                        sock.write_all(&frame(hello().unwrap())).await.unwrap();
                        continue;
                    }
                    seen.fetch_add(1, Ordering::Relaxed);
                    if let Some(crash) = crash.take() {
                        let _ = crash.await;
                        break;
                    }
                    sock.write_all(&frame(point_answer())).await.unwrap();
                }
            }
        });
        (tmp, path, requests, crash_tx)
    }

    /// Connect to shadow, then take it offline
    async fn oracle_outliving_postmaster(
        supervised: bool,
    ) -> (tempfile::TempDir, std::path::PathBuf, Option<Arc<Oracle>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bridge.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        let worker = async {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut hello_req = [0u8; 5];
            sock.read_exact(&mut hello_req).await.unwrap();
            sock.write_all(&frame(hello().unwrap())).await.unwrap();
        };
        let (oracle, ()) = tokio::join!(oracle_at(&path, supervised), worker);
        drop(listener);
        std::fs::remove_file(&path).unwrap();
        (tmp, path, oracle)
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn supervised_oracle_waits_out_refused_connects() {
        let (_tmp, path, oracle) = oracle_outliving_postmaster(true).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let stop = OracleStop::default();
        let resolve = resolve_first(&oracle, &batch, &stop);
        tokio::pin!(resolve);
        while stats(&oracle).retries.load(Ordering::Relaxed) <= 3 {
            let waited = tokio::time::timeout(Duration::from_secs(60), &mut resolve).await;
            assert!(waited.is_err(), "conversion ended while shadow was down");
        }
        assert!(stats(&oracle).waits.oldest() >= Duration::from_secs(60));

        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        task_scope::detach(fake_worker(listener, vec![hello(), Some(point_answer())]));
        let block = tokio::time::timeout(Duration::from_secs(60), resolve)
            .await
            .expect("conversion finishes after shadow restarts")
            .expect("conversion succeeds")
            .expect("oracle column");
        let col = block.column(0).and_then(|c| c.nullable_inner());
        assert_eq!(col.and_then(|c| c.string()).unwrap().1, b"POINT(1 2)");
        assert_eq!(stats(&oracle).waits.oldest(), Duration::ZERO);
    }

    /// Fail the initial load when shadow stays down past the reconnect timeout
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn unsupervised_oracle_fails_once_postmaster_is_gone() {
        let (_tmp, _path, oracle) = oracle_outliving_postmaster(false).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let e = tokio::time::timeout(
            Duration::from_secs(60),
            resolve_first(&oracle, &batch, &OracleStop::default()),
        )
        .await
        .expect("conversion returns within 60 seconds")
        .expect_err("shadow stayed down");
        assert!(e.to_string().contains("bridge io"), "{e}");
        assert_eq!(stats(&oracle).retries.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn request_lost_twice_fails() {
        let script = std::iter::repeat_n([hello(), None], 2).flatten().collect();
        let (_tmp, path) = spawn_worker(script);
        let oracle = oracle_at(&path, true).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let e = resolve_first(&oracle, &batch, &OracleStop::default())
            .await
            .expect_err("worker dropped the same request twice");
        assert!(e.to_string().contains("bridge lost request"), "{e}");
        assert_eq!(stats(&oracle).retries.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn request_lost_once_retries() {
        let (_tmp, path) = spawn_worker(vec![hello(), None, hello(), Some(point_answer())]);
        let oracle = oracle_at(&path, false).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let resolved = resolve_first(&oracle, &batch, &OracleStop::default())
            .await
            .expect("conversion succeeds after shadow restarts");
        assert!(resolved.is_some());
        assert_eq!(stats(&oracle).retries.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn stop_during_request_sends_no_replay() {
        let (_tmp, path, requests, crash) = spawn_held_worker();
        let oracle = oracle_at(&path, true).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let stop = OracleStop::default();
        let resolve = resolve_first(&oracle, &batch, &stop);
        tokio::pin!(resolve);
        while requests.load(Ordering::Relaxed) == 0 {
            let waited = tokio::time::timeout(Duration::from_secs(1), &mut resolve).await;
            assert!(waited.is_err(), "request finished while worker held it");
        }
        stop.cancel();
        crash.send(()).unwrap();
        let e = resolve.await.expect_err("lost request is not resent");
        assert!(e.to_string().contains("bridge lost request"), "{e}");
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        assert_eq!(stats(&oracle).retries.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn stop_ends_backoff_at_once() {
        let (_tmp, path) = spawn_worker(vec![hello()]);
        let oracle = oracle_at(&path, true).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let stop = OracleStop::default();
        let resolve = resolve_first(&oracle, &batch, &stop);
        tokio::pin!(resolve);
        // Long enough for backoff to reach its cap
        let waited = tokio::time::timeout(Duration::from_secs(60), &mut resolve).await;
        assert!(waited.is_err(), "conversion ended while shadow was down");
        stop.cancel();
        let e = tokio::time::timeout(Duration::from_secs(1), resolve)
            .await
            .expect("shutdown interrupts the wait between retries")
            .expect_err("conversion fails when retries stop");
        assert!(
            e.to_string().contains("oracle retry stopped after: "),
            "{e}"
        );
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn stop_fails_an_unanswered_call_at_the_deadline() {
        let (_tmp, path, requests, _crash) = spawn_held_worker();
        let oracle = oracle_at(&path, true).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let stop = OracleStop::default();
        let resolve = resolve_first(&oracle, &batch, &stop);
        tokio::pin!(resolve);
        let waited = tokio::time::timeout(Duration::from_secs(3600), &mut resolve).await;
        assert!(waited.is_err(), "silent worker answered");
        assert_eq!(requests.load(Ordering::Relaxed), 1);
        stop.cancel();
        let waited = tokio::time::timeout(STOP_GRACE - Duration::from_secs(1), &mut resolve).await;
        assert!(waited.is_err(), "conversion ended before the deadline");
        let e = resolve.await.expect_err("deadline ends request");
        assert!(e.to_string().contains("shadow conversion timed out"), "{e}");
    }

    /// Requests queued after shutdown starts share the time left
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn queued_calls_share_one_deadline() {
        let (_tmp, path, requests, _crash) = spawn_held_worker();
        let oracle = oracle_at(&path, true).await;
        let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let stop = OracleStop::default();
        stop.cancel();
        tokio::time::advance(Duration::from_secs(10)).await;
        let first = resolve_first(&oracle, &batch, &stop);
        tokio::pin!(first);
        let left = STOP_GRACE - Duration::from_secs(10);
        let waited = tokio::time::timeout(left - Duration::from_secs(1), &mut first).await;
        assert!(waited.is_err(), "conversion ended before the deadline");
        let e = tokio::time::timeout(Duration::from_secs(2), first)
            .await
            .expect("first call ends at the shared deadline")
            .expect_err("no answer");
        assert!(e.to_string().contains("shadow conversion timed out"), "{e}");
        assert_eq!(requests.load(Ordering::Relaxed), 1);

        let at = tokio::time::Instant::now();
        let e = resolve_first(&oracle, &batch, &stop)
            .await
            .expect_err("past deadline");
        assert!(e.to_string().contains("shadow conversion timed out"), "{e}");
        assert_eq!(tokio::time::Instant::now(), at);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            requests.load(Ordering::Relaxed),
            1,
            "request sent past deadline"
        );
    }

    /// Return conversion errors and malformed replies immediately
    #[tokio::test]
    async fn worker_answer_fails_without_retry() {
        for answer in [remote_body("conversion failed"), vec![7]] {
            let (_tmp, path) = spawn_worker(vec![hello(), Some(answer)]);
            let oracle = oracle_at(&path, true).await;
            let batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
            let res = resolve_first(&oracle, &batch, &OracleStop::default()).await;
            assert!(res.is_err());
            assert_eq!(stats(&oracle).retries.load(Ordering::Relaxed), 0);
        }
    }

    /// A cell PG must convert keeps the whole column in the request, even
    /// when its neighbours are rendered
    #[tokio::test]
    async fn one_unrendered_cell_keeps_the_column_remote() {
        let mut rows = vec![wkt_row(0, Some((1.0, 2.0)))];
        let mut raw = wkt_row(0, None);
        raw.1.decoded.new.as_mut().unwrap().columns[0] = Some(build::bytes(vec![1, 2, 3]));
        rows.push(raw);
        let mut batch = seal(rows).await;

        let stats = EmitterStats::default();
        resolve_local_columns(&mut batch.blocks[0], &stats);
        assert!(matches!(batch.blocks[0].buffers[0], ColumnBuf::Oracle(_)));
        assert_eq!(stats.oracle_local_columns.load(Ordering::Relaxed), 0);
        assert_absent(&batch).await;
    }

    async fn run_one(batch: InsertBatch, output_open: bool) -> Fatal {
        let fatal = Fatal::new();
        let opts = ResolverOptions {
            oracle: None,
            codec: CompressionChoice::None,
            stats: Arc::default(),
            fatal: fatal.clone(),
            config_rx: None,
            budget: MemoryBudget::new(1 << 30),
            stop_retries: OracleStop::default(),
        };
        let (in_tx, in_rx) = async_channel::bounded(1);
        let (out_tx, out_rx) = async_channel::bounded(1);
        if !output_open {
            drop(out_rx);
        }
        in_tx.send(batch).await.unwrap();
        run(in_rx, out_tx, opts).await;
        fatal
    }

    /// Resolver exits on a missing oracle (fatal) or a closed output (quiet)
    #[tokio::test]
    async fn resolver_exits_on_oracle_failure_or_closed_output() {
        let mut raw = wkt_row(0, None);
        raw.1.decoded.new.as_mut().unwrap().columns[0] = Some(build::bytes(vec![1]));
        let fatal = run_one(seal(vec![raw]).await, true).await;
        let msg = fatal.message().expect("missing oracle trips fatal");
        assert!(msg.starts_with("oracle resolve: "), "{msg}");
        let fatal = run_one(seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await, false).await;
        assert!(fatal.message().is_none());
    }

    #[tokio::test]
    async fn short_slab_fails_seal() {
        let mut sealer = Sealer::new(CompressionChoice::None).unwrap();
        let mut batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let block = &mut batch.blocks[0];
        block.buffers[0] = ColumnBuf::NullableFixed {
            width: 4,
            null_map: vec![0],
            inner: Vec::new(),
        };
        let leaf = sealer
            .seal(&batch.meta, block, None)
            .err()
            .expect("short nullable slab fails");
        let mut batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let block = &mut batch.blocks[0];
        let fixed = block
            .buffers
            .iter_mut()
            .find(|b| matches!(b, ColumnBuf::Fixed { width: 8, .. }))
            .unwrap();
        *fixed = ColumnBuf::Fixed {
            width: 8,
            bytes: Vec::new(),
        };
        let root = sealer
            .seal(&batch.meta, block, None)
            .err()
            .expect("short fixed slab fails");
        for e in [leaf, root] {
            assert!(e.to_string().contains("fixed data"), "{e}");
        }
    }

    /// Block shape faults fail sealing
    #[tokio::test]
    async fn unanswered_oracle_column_and_bad_type_fail_seal() {
        let mut sealer = Sealer::new(CompressionChoice::None).unwrap();
        let mut raw = wkt_row(0, None);
        raw.1.decoded.new.as_mut().unwrap().columns[0] = Some(build::bytes(vec![1]));
        let batch = seal(vec![raw]).await;
        let e = sealer
            .seal(&batch.meta, &batch.blocks[0], None)
            .err()
            .expect("unanswered oracle column fails");
        assert!(e.to_string().contains("oracle answered no column"), "{e}");

        let mut batch = seal(vec![wkt_row(0, Some((1.0, 2.0)))]).await;
        let mut columns = batch.meta.columns.clone();
        columns[0].type_repr = "Nope(((".into();
        batch.meta = Arc::new(BatchMeta {
            table_key: batch.meta.table_key.clone(),
            inserts: batch.meta.inserts.clone(),
            columns,
            schema_epoch: batch.meta.schema_epoch + 1,
            rows_inserted: Arc::default(),
        });
        assert!(sealer.seal(&batch.meta, &batch.blocks[0], None).is_err());
        let fatal = run_one(batch, true).await;
        let msg = fatal.message().expect("bad type trips fatal");
        assert!(msg.starts_with("seal block: "), "{msg}");
    }
}

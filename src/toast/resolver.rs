//! Durable backstop for TOAST chunks outside current transaction buffer
//!
//! ClickHouse mirrors line-pointer occupancy by heap TID, versioned by WAL
//! record LSN. `ReplacingMergeTree` reclaims tombstoned chunk bodies

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use async_trait::async_trait;
use clickhouse_c::{
    Allocator, Block, BlockBuilder, ColumnBuilder, Event, QueryOpts, QuerySetting, TypeAst,
};
use futures::stream::StreamExt;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio_util::task::AbortOnDropHandle;

use bytes::Bytes;

use crate::ch::conn::ChConn;
use crate::ch::{EmitterError, drain_to_end_of_stream, is_retryable, quote_ident};
use crate::decode::datum::{Datum, ToastPointer};
use crate::decode::heap_decoder::{VARLENA_EXTSIZE_BITS, decompress_varlena};
use crate::emit::stats::EmitterStats;
use crate::emitter_config::{EmitterConfig, InlineValueOverflow, ToastMode};
use crate::mimalloc;
use crate::task_scope;
use crate::toast::fetched::{FETCH_REQUEST_BYTES, FetchedValue};
use crate::toast::read_ahead::{
    AHEAD_BATCH, PendingReads, ReadValue, VARHDRSZ, pointer_extsize, pointer_footprint,
    retained_bytes,
};
use crate::xact::spill::{BodyRef, BodySpoolFile, ToastChunk, ToastDelete};
use foldhash::{HashMap, HashMapExt, HashSet, HashSetExt};

/// `(toast_relid, value_id) -> chunk_seq -> bytes`; bodies shared with
/// mirror rows via `Bytes`
pub type ChunkMap = HashMap<(u32, u32), BTreeMap<u32, Bytes>>;

/// Row seal for one store put slice. One `INSERT` is one CH part and a part
/// commit costs the same whatever it holds, so small parts waste it
pub const CHUNK_PUT_BATCH: usize = 65_536;
/// Byte seal for one store put slice; typical chunks trip the row seal
/// first, this bounds atypically fat bodies
pub const CHUNK_PUT_BYTES: usize = 64 << 20;
/// Fetch result rows per block: bounds one block's buffer to ~2 MiB at
/// `TOAST_MAX_CHUNK_SIZE`, ordering validated across block boundaries
const FETCH_BLOCK_ROWS: QuerySetting = QuerySetting::new("max_block_size", "1024");
const FETCH_QUERY_IDS: usize = 1024;

const CHUNK_ID_INDEX_FP: f64 = 0.000001;

/// `toast_save_datum` writes a compressed datum out from `VARDATA` (`ptr + 4`),
/// so the chunks begin with the inline varlena's `va_tcinfo` word, which is not
/// part of the compressed payload
const TCINFO_LEN: usize = 4;

#[derive(Debug, Error)]
pub enum ChunkStoreError {
    #[error("toast store clickhouse: {0}")]
    Clickhouse(String),
    /// Mirror absence does not prove supersession, never fill
    #[error("toast store: no mirror for db {db_oid} toast relid {toast_relid}")]
    MissingMirror { db_oid: u32, toast_relid: u32 },
    /// Body spool read at row materialization
    #[error("toast store io: {0}")]
    Io(#[from] std::io::Error),
    /// Shadow read failed in bridge or worker
    #[error("toast store shadow: {0}")]
    Shadow(String),
    /// Backend is read-only
    #[error("toast store shadow is read-only, refused {0}")]
    ReadOnly(&'static str),
    #[error("toast store local: {0}")]
    Local(String),
}

#[derive(Debug, Error)]
pub enum ToastValueError {
    #[error("toast decompression: {0}")]
    Detoast(String),
    #[error("toast value of {rawsize} bytes exceeds inline_value_max {max}")]
    ValueTooLarge { rawsize: usize, max: usize },
}

/// `VARATT_EXTERNAL_IS_COMPRESSED`: stored fewer bytes than the value holds.
/// Not the method bits — pglz is method 0, so those are zero for a pglz datum
fn pointer_is_compressed(p: &ToastPointer) -> bool {
    (pointer_extsize(p) as i64) < i64::from(p.va_rawsize - VARHDRSZ)
}

/// Check value limits and return memory needed for decoding
///
/// Ignore oversized values under [`InlineValueOverflow::Null`], caller replaces
/// them without fetching
pub(crate) fn check_value_caps(
    pointers: impl IntoIterator<Item = ToastPointer>,
    max: usize,
    overflow: InlineValueOverflow,
) -> Result<usize, ToastValueError> {
    let mut retained = 0usize;
    let mut transient = 0usize;
    for p in pointers {
        let footprint = pointer_footprint(&p);
        if footprint > max {
            if overflow == InlineValueOverflow::Null {
                continue;
            }
            return Err(ToastValueError::ValueTooLarge {
                rawsize: footprint,
                max,
            });
        }
        retained += footprint;
        if pointer_is_compressed(&p) {
            transient = transient.max(pointer_extsize(&p));
        }
    }
    Ok(retained + transient)
}

/// Detoasted body as the datum it stands for and bytes it holds, `None`
/// unless `fits` admits them
pub(crate) fn detoasted_within(
    raw: Vec<u8>,
    fits: impl FnOnce(usize) -> bool,
) -> Option<(Datum, usize)> {
    let held = raw.len();
    fits(held).then_some((Datum::Varlena(raw), held))
}

/// [`detoasted_within`] for leaf holders, whose retained bytes settle after
pub(crate) fn detoasted_sized(raw: Vec<u8>) -> (Datum, usize) {
    let held = raw.len();
    (Datum::Varlena(raw), held)
}

/// Convert stored bytes to raw bytes using pointer compression method
pub(crate) fn finish_value(p: &ToastPointer, stored: Vec<u8>) -> Result<Vec<u8>, ToastValueError> {
    if !pointer_is_compressed(p) {
        return Ok(stored);
    }
    let method = ((p.va_extinfo >> VARLENA_EXTSIZE_BITS) & 0x3) as u8;
    let raw_len = (p.va_rawsize - VARHDRSZ).max(0) as usize;
    let payload = stored.get(TCINFO_LEN..).unwrap_or(&[]);
    match decompress_varlena(method, payload, raw_len) {
        Some(out) => Ok(out),
        None => Err(ToastValueError::Detoast(format!(
            "decompress failed (method {method}, {} bytes \u{2192} {raw_len}) for value {} in \
             pg_toast_{}",
            payload.len(),
            p.va_valueid,
            p.va_toastrelid,
        ))),
    }
}

/// Chunk birth or TID tombstone, keyed by heap TID and record LSN
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToastRow<B = Bytes> {
    pub db_oid: u32,
    pub toast_relid: u32,
    pub blkno: u32,
    pub offnum: u16,
    /// `va_valueid`, InvalidOid marks tombstones
    pub chunk_id: u32,
    pub chunk_seq: u32,
    pub chunk_data: B,
    /// Record LSN orders same-commit birth and death at one TID
    pub lsn: u64,
}

impl<B: From<Bytes>> ToastRow<B> {
    pub fn tombstone(d: &ToastDelete) -> Self {
        Self {
            db_oid: d.db_oid,
            toast_relid: d.toast_relid,
            blkno: d.blkno,
            offnum: d.offnum,
            chunk_id: 0,
            chunk_seq: 0,
            chunk_data: Bytes::new().into(),
            lsn: d.source_lsn,
        }
    }
}

impl<B> ToastRow<B> {
    pub fn with_body(c: &ToastChunk, chunk_data: B) -> Self {
        Self {
            db_oid: c.db_oid,
            toast_relid: c.toast_relid,
            blkno: c.blkno,
            offnum: c.offnum,
            chunk_id: c.value_id,
            chunk_seq: c.chunk_seq,
            chunk_data,
            lsn: c.source_lsn,
        }
    }

    pub fn is_tombstone(&self) -> bool {
        self.chunk_id == 0
    }
}

/// Chunk body location: memory until a drain's cumulative chunk bytes
/// cross the spool threshold, file-backed past it
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Body {
    Mem(Bytes),
    File(BodyRef),
}

impl Body {
    pub fn len(&self) -> usize {
        match self {
            Body::Mem(b) => b.len(),
            Body::File(r) => r.len as usize,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Body bytes: `Mem` is a refcount clone, `File` positional-reads
    pub fn load(&self, spool: Option<&BodySpoolFile>) -> std::io::Result<Bytes> {
        match self {
            Body::Mem(b) => Ok(b.clone()),
            Body::File(r) => spool
                .ok_or_else(|| std::io::Error::other("file body without spool"))?
                .read(*r)
                .map(Bytes::from),
        }
    }
}

impl From<Bytes> for Body {
    fn from(value: Bytes) -> Self {
        Self::Mem(value)
    }
}

/// Per-value chunk coverage: dense contiguous spool-prefix run plus
/// out-of-pattern tail. PG `toast_save_datum` writes one value's chunk
/// INSERTs consecutively from a single backend, so file-backed values
/// normally collapse to one run; a run records no chunk boundaries, so
/// deviations (and all memory bodies) land in `tail`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueRef {
    /// Concatenated spool bodies of seq `0..run_chunks`; `len` 0 when
    /// value is memory-resident or started out of pattern
    pub run: BodyRef,
    pub run_chunks: u32,
    /// Reassembly expects dense `run_chunks..N` here; keys below
    /// `run_chunks` are byte-identical re-inserts (PG chunk rows immutable
    /// per value id), ignored
    pub tail: BTreeMap<u32, Body>,
}

impl ValueRef {
    pub fn new(seq: u32, body: Body) -> Self {
        let mut v = Self {
            run: BodyRef { offset: 0, len: 0 },
            run_chunks: 0,
            tail: BTreeMap::new(),
        };
        v.push(seq, body);
        v
    }

    /// Extend run on dense contiguous file append, else tail (last-wins).
    /// True when it adds a tail entry
    pub fn push(&mut self, seq: u32, body: Body) -> bool {
        if let Body::File(r) = body
            && self.tail.is_empty()
            && seq == self.run_chunks
            && (self.run_chunks == 0 || r.offset == self.run.offset + u64::from(self.run.len))
        {
            if self.run_chunks == 0 {
                self.run = r;
            } else {
                self.run.len += r.len;
            }
            self.run_chunks += 1;
            return false;
        }
        self.tail.insert(seq, body).is_none()
    }
}

/// File-backed generation map: [`ChunkMap`] keying, bodies as
/// memory bytes or spool ranges
pub type ChunkRefMap = HashMap<(u32, u32), ValueRef>;

/// TOAST row with body deferred behind memory or spool reference
pub type ToastRowRef = ToastRow<Body>;

impl ToastRow<Body> {
    /// Just-in-time body load for bounded store puts
    pub fn materialize(&self, spool: Option<&BodySpoolFile>) -> std::io::Result<ToastRow> {
        Ok(ToastRow {
            db_oid: self.db_oid,
            toast_relid: self.toast_relid,
            blkno: self.blkno,
            offnum: self.offnum,
            chunk_id: self.chunk_id,
            chunk_seq: self.chunk_seq,
            chunk_data: self.chunk_data.load(spool)?,
            lsn: self.lsn,
        })
    }
}

/// Ordered chunk assembler: seqs must arrive ascending, bytes append into
/// one exact-capacity buffer. Seq regression (disorder / duplicate) is a
/// contract violation; gap, short run, and overrun resolve to
/// [`FetchedValue::Mismatch`] at finish.
pub struct ChunkAssembler {
    expected: usize,
    next_seq: u32,
    gapped: bool,
    got: usize,
    buf: Vec<u8>,
}

impl ChunkAssembler {
    pub fn new(expected: usize) -> Self {
        Self {
            expected,
            next_seq: 0,
            gapped: false,
            got: 0,
            buf: Vec::new(),
        }
    }

    /// `Err` on non-ascending seq: fetch order contract broken
    pub fn push(&mut self, seq: u32, body: &[u8]) -> Result<(), String> {
        if seq < self.next_seq {
            return Err(format!(
                "chunk_seq {seq} after {}: fetch order contract broken",
                self.next_seq.wrapping_sub(1)
            ));
        }
        if seq > self.next_seq {
            self.gapped = true;
        }
        self.next_seq = seq + 1;
        self.got += body.len();
        if !self.gapped && self.got <= self.expected {
            if self.buf.capacity() == 0 {
                self.buf.reserve_exact(self.expected);
            }
            self.buf.extend_from_slice(body);
        }
        Ok(())
    }

    pub fn finish(self) -> FetchedValue {
        if self.next_seq == 0 {
            FetchedValue::Missing
        } else if self.gapped || self.got != self.expected {
            FetchedValue::Mismatch { got: self.got }
        } else {
            FetchedValue::Assembled(self.buf)
        }
    }
}

/// Durable TID-keyed chunk store, read-only unless it overrides the writes
#[async_trait]
pub trait ChunkStore: Send + Sync {
    /// Whether backend accepts decoded chunk rows
    fn accepts_writes(&self) -> bool {
        false
    }
    /// Whether fetches read the rows puts wrote, so a miss is a gap
    fn reads_own_writes(&self) -> bool {
        self.accepts_writes()
    }
    /// Replay emits byte-identical rows at equal key and version
    async fn put(&self, _rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        Err(ChunkStoreError::ReadOnly("put"))
    }
    /// Persist completed puts before recording resumable backfill progress
    async fn sync(&self) -> Result<(), ChunkStoreError> {
        Ok(())
    }
    /// Assemble newest live row per sequence at `max_lsn` against each
    /// pointer's stored size (`va_extsize`) over one mirror's
    /// `(value_id, expected_size)` batch, results aligned with `values`.
    /// Ids must be unique: a store resolves each one once
    ///
    /// [`FetchedValue::Missing`] when no live row remains at bound,
    /// [`ChunkStoreError::MissingMirror`] when mirror is absent
    async fn fetch_many(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Vec<FetchedValue>, ChunkStoreError>;
    fn mixed_bounds(&self) -> bool {
        false
    }
    async fn replayed_through(&self) -> Option<u64> {
        None
    }
    async fn fetch_bounded(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize, u64)],
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        let bound = values.iter().map(|v| v.2).max().unwrap_or(0);
        let ids: Vec<(u32, usize)> = values.iter().map(|v| (v.0, v.1)).collect();
        self.fetch_many(db_oid, toast_relid, &ids, bound).await
    }
    /// [`Self::fetch_many`] for one value
    async fn fetch(
        &self,
        db_oid: u32,
        toast_relid: u32,
        value_id: u32,
        max_lsn: u64,
        expected_size: usize,
    ) -> Result<FetchedValue, ChunkStoreError> {
        let mut got = self
            .fetch_many(db_oid, toast_relid, &[(value_id, expected_size)], max_lsn)
            .await?;
        Ok(got.pop().unwrap_or(FetchedValue::Missing))
    }
    /// Empty mirror without dropping it
    ///
    /// Owner TRUNCATE orders destination wipe after replayed fills. DROP callers
    /// wait until persisted replay floor passes dropping commit
    async fn truncate_mirror(
        &self,
        _db_oid: u32,
        _toast_relid: u32,
    ) -> Result<(), ChunkStoreError> {
        Err(ChunkStoreError::ReadOnly("truncate_mirror"))
    }
    /// TRUNCATE at its WAL position. Versioned stores preserve older reads
    async fn truncate_mirror_at(
        &self,
        db_oid: u32,
        toast_relid: u32,
        _lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        self.truncate_mirror(db_oid, toast_relid).await
    }
    /// Rewrite-generation residual deaths `O - B`: tombstone at `commit_lsn`
    /// every TID live as of `marker_lsn` (generation's `XLOG_SMGR_CREATE`)
    /// with no row past it. Caller puts the generation's births first.
    /// Missing mirror is a no-op: nothing lived
    async fn rewrite_barrier(
        &self,
        _db_oid: u32,
        _toast_relid: u32,
        _marker_lsn: u64,
        _commit_lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        Err(ChunkStoreError::ReadOnly("rewrite_barrier"))
    }
}

/// In-memory implementation of ClickHouse as-of algorithm
#[derive(Default)]
pub struct MemChunkStore {
    mirrors: std::sync::Mutex<HashMap<(u32, u32), Vec<ToastRow>>>,
}

impl MemChunkStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Keep each TID's newest row, as a `ReplacingMergeTree` merge does;
    /// equal versions keep the later insert
    #[cfg(test)]
    pub(crate) fn merge(&self) {
        for rows in self.mirrors.lock().unwrap().values_mut() {
            let mut newest: HashMap<(u32, u16), ToastRow> = HashMap::new();
            for r in rows.drain(..) {
                match newest.get(&(r.blkno, r.offnum)) {
                    Some(kept) if kept.lsn > r.lsn => {}
                    _ => {
                        newest.insert((r.blkno, r.offnum), r);
                    }
                }
            }
            rows.extend(newest.into_values());
        }
    }
}

#[async_trait]
impl ChunkStore for MemChunkStore {
    fn accepts_writes(&self) -> bool {
        true
    }

    async fn put(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        let mut mirrors = self.mirrors.lock().unwrap();
        for r in rows {
            mirrors
                .entry((r.db_oid, r.toast_relid))
                .or_default()
                .push(r.clone());
        }
        Ok(())
    }

    /// One pass over the mirror for the whole batch, as the CH store's one
    /// query is: a per-value pass would make a batch quadratic
    async fn fetch_many(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        let mirrors = self.mirrors.lock().unwrap();
        let Some(rows) = mirrors.get(&(db_oid, toast_relid)) else {
            return Err(ChunkStoreError::MissingMirror {
                db_oid,
                toast_relid,
            });
        };
        let wanted: HashSet<u32> = values.iter().map(|&(id, _)| id).collect();
        let mut latest: HashMap<(u32, u16), &ToastRow> = HashMap::new();
        for r in rows.iter().filter(|r| r.lsn <= max_lsn) {
            latest
                .entry((r.blkno, r.offnum))
                .and_modify(|e| {
                    if r.lsn >= e.lsn {
                        *e = r;
                    }
                })
                .or_insert(r);
        }
        let mut live: Vec<&ToastRow> = latest
            .into_values()
            .filter(|r| !r.is_tombstone() && wanted.contains(&r.chunk_id))
            .collect();
        // Newest copy of a chunk wins, as across TIDs after a rewrite
        live.sort_by_key(|r| r.lsn);
        let mut newest: HashMap<u32, BTreeMap<u32, &[u8]>> = HashMap::new();
        for r in live {
            newest
                .entry(r.chunk_id)
                .or_default()
                .insert(r.chunk_seq, &r.chunk_data);
        }
        values
            .iter()
            .map(|&(value_id, expected_size)| {
                let mut asm = ChunkAssembler::new(expected_size);
                for (&seq, body) in newest.get(&value_id).into_iter().flatten() {
                    asm.push(seq, body).map_err(ChunkStoreError::Clickhouse)?;
                }
                Ok(asm.finish())
            })
            .collect()
    }

    async fn truncate_mirror(&self, db_oid: u32, toast_relid: u32) -> Result<(), ChunkStoreError> {
        if let Some(rows) = self.mirrors.lock().unwrap().get_mut(&(db_oid, toast_relid)) {
            rows.clear();
        }
        Ok(())
    }

    async fn rewrite_barrier(
        &self,
        db_oid: u32,
        toast_relid: u32,
        marker_lsn: u64,
        commit_lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        let mut mirrors = self.mirrors.lock().unwrap();
        let Some(rows) = mirrors.get_mut(&(db_oid, toast_relid)) else {
            return Ok(());
        };
        let mut latest_below: HashMap<(u32, u16), &ToastRow> = HashMap::new();
        let mut past_marker: HashSet<(u32, u16)> = HashSet::new();
        for r in rows.iter() {
            let tid = (r.blkno, r.offnum);
            if r.lsn > marker_lsn {
                past_marker.insert(tid);
                continue;
            }
            latest_below
                .entry(tid)
                .and_modify(|e| {
                    if r.lsn >= e.lsn {
                        *e = r;
                    }
                })
                .or_insert(r);
        }
        let residual: Vec<ToastRow> = latest_below
            .into_iter()
            .filter(|(tid, r)| !r.is_tombstone() && !past_marker.contains(tid))
            .map(|((blkno, offnum), _)| {
                ToastRow::tombstone(&ToastDelete {
                    db_oid,
                    toast_relid,
                    blkno,
                    offnum,
                    source_lsn: commit_lsn,
                })
            })
            .collect();
        rows.extend(residual);
        Ok(())
    }
}

/// Missing database/table errors bypass retry as [`ChunkStoreError::MissingMirror`]
const CH_UNKNOWN_TABLE: i32 = 60;
const CH_UNKNOWN_DATABASE: i32 = 81;

struct ChState {
    client: ChConn,
    created: HashSet<(u32, u32)>,
}

/// Name TOAST mirror by database OID so database renames preserve mirror names
pub fn mirror_table_name(db_oid: u32, toast_relid: u32) -> String {
    format!("pg_toast_{db_oid}_{toast_relid}")
}

/// `(db_oid, toast_relid)` of a [`mirror_table_name`]
pub fn parse_mirror_name(name: &str) -> Option<(u32, u32)> {
    let (db, rel) = name.strip_prefix("pg_toast_")?.split_once('_')?;
    Some((db.parse().ok()?, rel.parse().ok()?))
}

/// Mirror row version `(blkno, offnum, _lsn)` a scan resumes after
pub type ScanKey = (u32, u16, u64);

/// Store TOAST rows by TID in a separate ClickHouse mirror per source database relation
///
/// Fetch aggregates version history explicitly, independent of merge state
pub struct ClickHouseChunkStore {
    dest: Arc<crate::config::DestEmitter>,
    alloc: Allocator,
    /// Taken round-robin: a restore is often one relid, so keying on it
    /// would serialize the whole thing
    states: Vec<Mutex<ChState>>,
    next: AtomicUsize,
}

impl ClickHouseChunkStore {
    pub fn new(dest: Arc<crate::config::DestEmitter>) -> Self {
        let conn = dest.current();
        let slots = conn
            .toast
            .connections
            .map_or_else(|| conn.inserter_pool_size.max(1), |n| n.get());
        Self {
            alloc: Allocator::global(&mimalloc::MiMalloc),
            states: (0..slots)
                .map(|_| {
                    Mutex::new(ChState {
                        client: ChConn::deferred(dest.clone()),
                        created: HashSet::new(),
                    })
                })
                .collect(),
            next: AtomicUsize::new(0),
            dest,
        }
    }

    async fn slot(&self) -> tokio::sync::MutexGuard<'_, ChState> {
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        for i in 0..self.states.len() {
            let at = (start + i) % self.states.len();
            if let Ok(guard) = self.states[at].try_lock() {
                return guard;
            }
        }
        self.states[start % self.states.len()].lock().await
    }

    async fn slot_for(&self, toast_relid: u32) -> tokio::sync::MutexGuard<'_, ChState> {
        let at = toast_relid as usize % self.states.len();
        self.states[at].lock().await
    }

    fn toast_table(&self, db_oid: u32, toast_relid: u32) -> String {
        format!(
            "{}.{}",
            quote_ident(&self.dest.current().conn.database),
            quote_ident(&mirror_table_name(db_oid, toast_relid))
        )
    }

    fn create_sql(&self, db_oid: u32, toast_relid: u32) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} (\n  \
             `blkno` UInt32,\n  `offnum` UInt16,\n  `chunk_id` UInt32,\n  `chunk_seq` UInt32,\n  \
             `chunk_data` String,\n  `_lsn` UInt64,\n  `_is_deleted` UInt8,\n  \
             INDEX `idx_chunk_id` `chunk_id` \
             TYPE bloom_filter({CHUNK_ID_INDEX_FP}) GRANULARITY 1\n\
             ) ENGINE = ReplacingMergeTree(`_lsn`, `_is_deleted`)\nORDER BY (`blkno`, `offnum`)",
            self.toast_table(db_oid, toast_relid)
        )
    }

    fn insert_sql(&self, db_oid: u32, toast_relid: u32) -> String {
        format!(
            "INSERT INTO {} (`blkno`, `offnum`, `chunk_id`, `chunk_seq`, `chunk_data`, \
             `_lsn`, `_is_deleted`) FORMAT Native",
            self.toast_table(db_oid, toast_relid)
        )
    }

    fn truncate_sql(&self, db_oid: u32, toast_relid: u32) -> String {
        format!(
            "TRUNCATE TABLE IF EXISTS {}",
            self.toast_table(db_oid, toast_relid)
        )
    }

    /// `O - B` server-side in one scan: a TID survives when its newest row
    /// is a birth at or below the marker. Any row past the marker excludes
    /// it, generation births and residuals an earlier run inserted alike, so
    /// re-runs insert nothing. `GROUP BY` matches the table's `ORDER BY`, so
    /// aggregation streams in key order instead of hashing every mirrored TID
    fn rewrite_barrier_sql(
        &self,
        db_oid: u32,
        toast_relid: u32,
        marker_lsn: u64,
        commit_lsn: u64,
    ) -> String {
        let table = self.toast_table(db_oid, toast_relid);
        format!(
            "INSERT INTO {table} (`blkno`, `offnum`, `chunk_id`, `chunk_seq`, `chunk_data`, \
             `_lsn`, `_is_deleted`)\n\
             SELECT `blkno`, `offnum`, 0, 0, '', {commit_lsn}, 1\n\
             FROM {table}\n\
             GROUP BY `blkno`, `offnum`\n\
             HAVING max(`_lsn`) <= {marker_lsn} AND argMax(`_is_deleted`, `_lsn`) = 0"
        )
    }

    /// Break equal-version ties deterministically; TID order cannot identify
    /// newer generations. `chunk_id` leads the projection so one query
    /// assembles a batch of values, each seq-ordered
    fn fetch_sql(&self, db_oid: u32, toast_relid: u32, ids: &[u32], max_lsn: u64) -> String {
        let table = self.toast_table(db_oid, toast_relid);
        let ids = ids
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "SELECT `chunk_id`, `chunk_seq`, \
             argMax(`chunk_data`, (`ver`, `blkno`, `offnum`)) AS `chunk_data`\n\
             FROM (\n  \
             SELECT `blkno`, `offnum`,\n         \
             argMax(`chunk_id`, `_lsn`) AS `chunk_id`,\n         \
             argMax(`chunk_seq`, `_lsn`) AS `chunk_seq`,\n         \
             argMax(`chunk_data`, `_lsn`) AS `chunk_data`,\n         \
             max(`_lsn`) AS `ver`,\n         \
             argMax(`_is_deleted`, `_lsn`) AS `dead`\n  \
             FROM {table}\n  \
             WHERE `_lsn` <= {max_lsn}\n    \
             AND (`blkno`, `offnum`) IN (\n      \
             SELECT `blkno`, `offnum` FROM {table}\n      \
             WHERE `chunk_id` IN ({ids}) AND `_lsn` <= {max_lsn})\n  \
             GROUP BY `blkno`, `offnum`\n\
             )\n\
             WHERE `chunk_id` IN ({ids}) AND `dead` = 0\n\
             GROUP BY `chunk_id`, `chunk_seq`\n\
             ORDER BY `chunk_id`, `chunk_seq`"
        )
    }

    async fn exec_write(
        &self,
        state: &mut ChState,
        sql: &str,
        opts: &QueryOpts<'_>,
        bb: Option<&BlockBuilder<'_>>,
    ) -> Result<(), EmitterError> {
        state
            .client
            .retry_when(
                |e| is_retryable(e) && !is_missing_mirror(e),
                |mut client| async move {
                    let result = async {
                        client.send_query(sql, opts).await?;
                        if let Some(bb) = bb {
                            client.send_data(bb).await?;
                            client.send_data_end().await?;
                        }
                        drain_to_end_of_stream(&mut client).await?;
                        Ok(())
                    }
                    .await;
                    (client, result)
                },
                |_, _| {},
            )
            .await
    }

    async fn put_locked(&self, state: &mut ChState, rows: &[ToastRow]) -> Result<(), EmitterError> {
        let mut by_mirror: HashMap<(u32, u32), Vec<&ToastRow>> = HashMap::new();
        for r in rows {
            by_mirror
                .entry((r.db_oid, r.toast_relid))
                .or_default()
                .push(r);
        }
        for ((db_oid, relid), group) in by_mirror {
            if !state.created.contains(&(db_oid, relid)) {
                let create = self.create_sql(db_oid, relid);
                self.exec_write(state, &create, &QueryOpts::new(), None)
                    .await?;
                state.created.insert((db_oid, relid));
            }
            let n = group.len();
            let mut blkno = Vec::with_capacity(n * 4);
            let mut offnum = Vec::with_capacity(n * 2);
            let mut chunk_id = Vec::with_capacity(n * 4);
            let mut chunk_seq = Vec::with_capacity(n * 4);
            let mut lsn = Vec::with_capacity(n * 8);
            let mut is_deleted = Vec::with_capacity(n);
            let mut offsets = Vec::with_capacity(n);
            let data_len = group.iter().map(|r| r.chunk_data.len()).sum();
            let mut data = Vec::with_capacity(data_len);
            for r in &group {
                blkno.extend_from_slice(&r.blkno.to_le_bytes());
                offnum.extend_from_slice(&r.offnum.to_le_bytes());
                chunk_id.extend_from_slice(&r.chunk_id.to_le_bytes());
                chunk_seq.extend_from_slice(&r.chunk_seq.to_le_bytes());
                lsn.extend_from_slice(&r.lsn.to_le_bytes());
                is_deleted.push(r.is_tombstone() as u8);
                data.extend_from_slice(&r.chunk_data);
                offsets.push(data.len() as u64);
            }
            let u8_ast = TypeAst::parse("UInt8", self.alloc)?;
            let u16_ast = TypeAst::parse("UInt16", self.alloc)?;
            let u32_ast = TypeAst::parse("UInt32", self.alloc)?;
            let u64_ast = TypeAst::parse("UInt64", self.alloc)?;
            let string_ast = TypeAst::parse("String", self.alloc)?;
            let u8_w = u8_ast.view().elem_size();
            let u16_w = u16_ast.view().elem_size();
            let u32_w = u32_ast.view().elem_size();
            let u64_w = u64_ast.view().elem_size();
            let blkno_col = ColumnBuilder::fixed(&blkno, u32_w, n)?;
            let offnum_col = ColumnBuilder::fixed(&offnum, u16_w, n)?;
            let chunk_id_col = ColumnBuilder::fixed(&chunk_id, u32_w, n)?;
            let chunk_seq_col = ColumnBuilder::fixed(&chunk_seq, u32_w, n)?;
            let chunk_data_col = ColumnBuilder::string(&offsets, &data, n)?;
            let lsn_col = ColumnBuilder::fixed(&lsn, u64_w, n)?;
            let is_deleted_col = ColumnBuilder::fixed(&is_deleted, u8_w, n)?;
            let mut bb = BlockBuilder::new();
            bb.append("blkno", u32_ast.view(), &blkno_col)?;
            bb.append("offnum", u16_ast.view(), &offnum_col)?;
            bb.append("chunk_id", u32_ast.view(), &chunk_id_col)?;
            bb.append("chunk_seq", u32_ast.view(), &chunk_seq_col)?;
            bb.append("chunk_data", string_ast.view(), &chunk_data_col)?;
            bb.append("_lsn", u64_ast.view(), &lsn_col)?;
            bb.append("_is_deleted", u8_ast.view(), &is_deleted_col)?;
            let insert = self.insert_sql(db_oid, relid);
            self.exec_write(state, &insert, &QueryOpts::new(), Some(&bb))
                .await?;
        }
        Ok(())
    }

    async fn query_locked<A: Default>(
        &self,
        state: &mut ChState,
        sql: &str,
        opts: &QueryOpts<'_>,
        parse: impl Fn(&Block, &mut A) -> Result<(), EmitterError>,
    ) -> Result<A, EmitterError> {
        state
            .client
            .retry_when(
                |e| is_retryable(e) && !is_missing_mirror(e),
                |mut client| async {
                    let result = async {
                        client.send_query(sql, opts).await?;
                        let mut out = A::default();
                        loop {
                            match client.recv_event().await? {
                                Event::Data(block) => {
                                    if let Err(e) = parse(&block, &mut out) {
                                        // Next query on this connection must
                                        // start at its own answer
                                        drain_to_end_of_stream(&mut client).await?;
                                        return Err(e);
                                    }
                                }
                                Event::EndOfStream => break,
                                Event::Exception(exc) => {
                                    return Err(EmitterError::ServerException {
                                        code: exc.code(),
                                        message: String::from_utf8_lossy(exc.display_text())
                                            .into_owned(),
                                    });
                                }
                                _ => {}
                            }
                        }
                        Ok(out)
                    }
                    .await;
                    (client, result)
                },
                |_, _| {},
            )
            .await
    }

    /// One query, one connection: the batch's values assembled off a single
    /// `chunk_id IN (…)` scan
    async fn fetch_batch(
        &self,
        db_oid: u32,
        toast_relid: u32,
        ids: &[u32],
        max_lsn: u64,
        expected: &HashMap<u32, (usize, usize)>,
    ) -> Result<Vec<(u32, ChunkAssembler)>, ChunkStoreError> {
        let sql = self.fetch_sql(db_oid, toast_relid, ids, max_lsn);
        let mut state = self.slot().await;
        let opts = QueryOpts::new().settings(&[FETCH_BLOCK_ROWS]);
        self.query_locked(&mut state, &sql, &opts, |block, out| {
            read_value_block(block, expected, out)
        })
        .await
        .map_err(|e| match e {
            EmitterError::ServerException { code, .. }
                if code == CH_UNKNOWN_TABLE || code == CH_UNKNOWN_DATABASE =>
            {
                ChunkStoreError::MissingMirror {
                    db_oid,
                    toast_relid,
                }
            }
            e => ChunkStoreError::Clickhouse(e.to_string()),
        })
    }

    /// Mirrors in the destination database
    pub async fn mirrors(&self) -> Result<Vec<(u32, u32)>, ChunkStoreError> {
        let sql = "SELECT name FROM system.tables \
                   WHERE database = currentDatabase() AND startsWith(name, 'pg_toast_')";
        let mut state = self.slot().await;
        self.query_locked(
            &mut state,
            sql,
            &QueryOpts::new(),
            |block, out: &mut Vec<_>| {
                if block.n_rows() == 0 {
                    return Ok(());
                }
                let (ends, data) = scan_strings(block, 0)?;
                let mut start = 0;
                for &end in ends {
                    let name = std::str::from_utf8(&data[start..end as usize]).ok();
                    out.extend(name.and_then(parse_mirror_name));
                    start = end as usize;
                }
                Ok(())
            },
        )
        .await
        .map_err(|e| ChunkStoreError::Clickhouse(e.to_string()))
    }

    /// Up to `limit` rows of one mirror past `after`, every version and
    /// tombstone in `(blkno, offnum, _lsn)` order. Absent mirror reads empty
    pub async fn scan(
        &self,
        db_oid: u32,
        toast_relid: u32,
        after: Option<ScanKey>,
        limit: usize,
    ) -> Result<Vec<ToastRow>, ChunkStoreError> {
        let table = self.toast_table(db_oid, toast_relid);
        // Leading `blkno` bound lets the primary key skip scanned granules
        let past = after.map_or_else(String::new, |(b, o, l)| {
            format!("WHERE `blkno` >= {b} AND (`blkno`, `offnum`, `_lsn`) > ({b}, {o}, {l})\n")
        });
        let sql = format!(
            "SELECT `blkno`, `offnum`, `chunk_id`, `chunk_seq`, `chunk_data`, `_lsn`\n\
             FROM {table}\n{past}ORDER BY `blkno`, `offnum`, `_lsn` LIMIT {limit}"
        );
        let mut state = self.slot().await;
        let rows = self
            .query_locked(&mut state, &sql, &QueryOpts::new(), |block, out| {
                read_scan_block(block, db_oid, toast_relid, out)
            })
            .await;
        match rows {
            Err(e) if is_missing_mirror(&e) => Ok(Vec::new()),
            rows => rows.map_err(|e| ChunkStoreError::Clickhouse(e.to_string())),
        }
    }
}

fn scan_shape(column: usize) -> EmitterError {
    EmitterError::Type(format!("toast scan: column {column} has the wrong type"))
}

fn scan_strings(block: &Block, column: usize) -> Result<(&[u64], &[u8]), EmitterError> {
    block
        .column(column)
        .and_then(|c| c.string())
        .ok_or_else(|| scan_shape(column))
}

/// Columns in [`ClickHouseChunkStore::scan`] order
fn read_scan_block(
    block: &Block,
    db_oid: u32,
    toast_relid: u32,
    out: &mut Vec<ToastRow>,
) -> Result<(), EmitterError> {
    if block.n_rows() == 0 {
        return Ok(());
    }
    let fixed = |i: usize, width: usize| match block.column(i).and_then(|c| c.fixed()) {
        Some((w, bytes)) if w == width => Ok(bytes),
        _ => Err(scan_shape(i)),
    };
    let (blkno, offnum, chunk_id, chunk_seq, lsn) = (
        fixed(0, 4)?,
        fixed(1, 2)?,
        fixed(2, 4)?,
        fixed(3, 4)?,
        fixed(5, 8)?,
    );
    let (ends, data) = scan_strings(block, 4)?;
    let word = |b: &[u8], i: usize| u32::from_le_bytes(b[i * 4..][..4].try_into().unwrap());
    let mut start = 0;
    for (i, &end) in ends.iter().enumerate() {
        out.push(ToastRow {
            db_oid,
            toast_relid,
            blkno: word(blkno, i),
            offnum: u16::from_le_bytes(offnum[i * 2..][..2].try_into().unwrap()),
            chunk_id: word(chunk_id, i),
            chunk_seq: word(chunk_seq, i),
            chunk_data: Bytes::copy_from_slice(&data[start..end as usize]),
            lsn: u64::from_le_bytes(lsn[i * 8..][..8].try_into().unwrap()),
        });
        start = end as usize;
    }
    Ok(())
}

fn is_missing_mirror(error: &EmitterError) -> bool {
    matches!(
        error,
        EmitterError::ServerException { code, .. }
            if *code == CH_UNKNOWN_TABLE || *code == CH_UNKNOWN_DATABASE
    )
}

/// SQL orders chunks by value id and sequence across result blocks
fn read_value_block(
    block: &Block,
    expected: &HashMap<u32, (usize, usize)>,
    out: &mut Vec<(u32, ChunkAssembler)>,
) -> Result<(), EmitterError> {
    let n = block.n_rows();
    if n == 0 {
        return Ok(());
    }
    let (id_elem, id_bytes) = block
        .column(0)
        .and_then(|c| c.fixed())
        .ok_or_else(|| EmitterError::Type("toast fetch: chunk_id not fixed-width".into()))?;
    let (seq_elem, seq_bytes) = block
        .column(1)
        .and_then(|c| c.fixed())
        .ok_or_else(|| EmitterError::Type("toast fetch: chunk_seq not fixed-width".into()))?;
    if id_elem != 4 || seq_elem != 4 {
        return Err(EmitterError::Type(format!(
            "toast fetch: chunk_id/chunk_seq elem sizes {id_elem}/{seq_elem} != 4"
        )));
    }
    let (offsets, data) = block
        .column(2)
        .and_then(|c| c.string())
        .ok_or_else(|| EmitterError::Type("toast fetch: chunk_data not String".into()))?;
    for i in 0..n {
        let id = u32::from_le_bytes(id_bytes[i * 4..i * 4 + 4].try_into().unwrap());
        let seq = u32::from_le_bytes(seq_bytes[i * 4..i * 4 + 4].try_into().unwrap());
        let start = if i == 0 { 0 } else { offsets[i - 1] as usize };
        let end = offsets[i] as usize;
        if out.last().is_none_or(|(last, _)| *last != id) {
            if out.last().is_some_and(|(last, _)| *last > id) {
                return Err(EmitterError::Type(format!(
                    "toast fetch: chunk_id {id}: fetch order contract broken"
                )));
            }
            let size = expected.get(&id).map_or(0, |(_, size)| *size);
            out.push((id, ChunkAssembler::new(size)));
        }
        out.last_mut()
            .expect("assembler for current value")
            .1
            .push(seq, &data[start..end])
            .map_err(|e| EmitterError::Type(format!("toast fetch: {e}")))?;
    }
    Ok(())
}

#[async_trait]
impl ChunkStore for ClickHouseChunkStore {
    fn accepts_writes(&self) -> bool {
        true
    }

    async fn put(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        if rows.is_empty() {
            return Ok(());
        }
        // One batch, one INSERT: splitting across slots multiplies CH parts,
        // and a part commit costs the same whatever it holds
        let mut state = self.slot().await;
        self.put_locked(&mut state, rows)
            .await
            .map_err(|e| ChunkStoreError::Clickhouse(e.to_string()))
    }

    async fn fetch_many(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let mut expected = HashMap::with_capacity(values.len());
        for (index, &(id, size)) in values.iter().enumerate() {
            let prev = expected.insert(id, (index, size));
            debug_assert!(
                prev.is_none(),
                "batch repeats value {id} from {}",
                mirror_table_name(db_oid, toast_relid),
            );
        }
        let mut ids: Vec<u32> = expected.keys().copied().collect();
        // Ascending: a split's ids stay adjacent in the mirror's granules
        ids.sort_unstable();
        let mut assembled = vec![FetchedValue::Missing; values.len()];
        let queries = ids.len().div_ceil(FETCH_QUERY_IDS).max(1);
        let width = ids.len().div_ceil(queries);
        let concurrency = queries.min(self.states.len());
        let split: Vec<_> = ids
            .chunks(width)
            .map(|ids| self.fetch_batch(db_oid, toast_relid, ids, max_lsn, &expected))
            .collect();
        let mut batches = futures::stream::iter(split).buffer_unordered(concurrency);
        while let Some(batch) = batches.next().await {
            for (id, chunks) in batch? {
                if let Some(&(index, _)) = expected.get(&id) {
                    assembled[index] = chunks.finish();
                }
            }
        }
        Ok(assembled)
    }

    async fn truncate_mirror(&self, db_oid: u32, toast_relid: u32) -> Result<(), ChunkStoreError> {
        let sql = self.truncate_sql(db_oid, toast_relid);
        let mut state = self.slot_for(toast_relid).await;
        self.exec_write(&mut state, &sql, &QueryOpts::new(), None)
            .await
            .map_err(|e| ChunkStoreError::Clickhouse(e.to_string()))
    }

    async fn rewrite_barrier(
        &self,
        db_oid: u32,
        toast_relid: u32,
        marker_lsn: u64,
        commit_lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        let sql = self.rewrite_barrier_sql(db_oid, toast_relid, marker_lsn, commit_lsn);
        let mut state = self.slot_for(toast_relid).await;
        let in_order = [QuerySetting::new("optimize_aggregation_in_order", "1")];
        let opts = QueryOpts::new().settings(&in_order);
        match self.exec_write(&mut state, &sql, &opts, None).await {
            Ok(()) => Ok(()),
            // Never-populated mirror: no table, nothing lived, nothing to
            // tombstone
            Err(EmitterError::ServerException { code, .. })
                if code == CH_UNKNOWN_TABLE || code == CH_UNKNOWN_DATABASE =>
            {
                Ok(())
            }
            Err(e) => Err(ChunkStoreError::Clickhouse(e.to_string())),
        }
    }
}

#[derive(Default)]
struct PendingMirror {
    rows: Vec<ToastRow>,
    bytes: usize,
    permits: Vec<crate::budget::MemoryPermit>,
    tids: HashSet<(u32, u32, u32, u16)>,
    /// Pending TOAST values keyed by database, table and value ID
    values: HashSet<(u32, u32, u32)>,
    /// Tables with pending deletes. TOAST deletes give only a row location
    tombstoned: HashSet<(u32, u32)>,
    /// First INSERT error, returned by every later flush
    failed: Option<String>,
}

impl PendingMirror {
    fn collides(&self, batch: &[ToastRow]) -> bool {
        batch.iter().any(|r| self.tids.contains(&tid_of(r)))
    }

    /// PG reuses a TID only after pruning a deleted tuple, whose tombstone
    /// came first. Rewrites keep value IDs (PG `toast_save_datum`), so a
    /// value's newer copy outranks its chunks at TIDs a new birth reuses
    fn affects(&self, db: u32, rel: u32, values: &[(u32, usize)]) -> bool {
        self.tombstoned.contains(&(db, rel))
            || values
                .iter()
                .any(|&(id, _)| self.values.contains(&(db, rel, id)))
    }

    fn push(
        &mut self,
        batch: Vec<ToastRow>,
        bytes: usize,
        permit: Option<crate::budget::MemoryPermit>,
    ) {
        self.tids.extend(batch.iter().map(tid_of));
        for r in &batch {
            if r.is_tombstone() {
                self.tombstoned.insert((r.db_oid, r.toast_relid));
            } else {
                self.values.insert((r.db_oid, r.toast_relid, r.chunk_id));
            }
        }
        self.rows.extend(batch);
        self.bytes += bytes;
        self.permits.extend(permit);
    }

    fn clear(&mut self) {
        self.rows.clear();
        self.permits.clear();
        self.tids.clear();
        self.values.clear();
        self.tombstoned.clear();
        self.bytes = 0;
    }
}

fn tid_of(r: &ToastRow) -> (u32, u32, u32, u16) {
    (r.db_oid, r.toast_relid, r.blkno, r.offnum)
}

async fn put_rows(
    store: &dyn ChunkStore,
    stats: &EmitterStats,
    rows: &[ToastRow],
) -> Result<(), ChunkStoreError> {
    if rows.is_empty() {
        return Ok(());
    }
    let started = std::time::Instant::now();
    store.put(rows).await?;
    stats
        .toast_chunk_put_nanos
        .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
    stats.toast_chunk_puts.fetch_add(1, Ordering::Relaxed);
    let tombstones = rows.iter().filter(|r| r.is_tombstone()).count() as u64;
    stats
        .toast_chunks_stored
        .fetch_add(rows.len() as u64 - tombstones, Ordering::Relaxed);
    stats
        .toast_tombstones_stored
        .fetch_add(tombstones, Ordering::Relaxed);
    Ok(())
}

async fn put_rows_batched(
    store: &dyn ChunkStore,
    stats: &EmitterStats,
    limits: (usize, usize),
    rows: &[ToastRow],
) -> Result<(), ChunkStoreError> {
    let reached = |n: usize, bytes: usize| n >= limits.0 || bytes >= limits.1;
    let mut start = 0usize;
    let mut bytes = 0usize;
    for (i, r) in rows.iter().enumerate() {
        if i > start && reached(i - start, bytes) {
            put_rows(store, stats, &rows[start..i]).await?;
            start = i;
            bytes = 0;
        }
        bytes += r.chunk_data.len();
    }
    put_rows(store, stats, &rows[start..]).await
}

struct AheadRequest {
    token: u64,
    value_id: u32,
    size: usize,
    lsn: u64,
    started: Arc<std::sync::atomic::AtomicBool>,
    tx: tokio::sync::oneshot::Sender<FetchedValue>,
}

struct AheadFetch {
    budget: crate::budget::MemoryBudget,
    queued: std::sync::Mutex<HashMap<(u32, u32), Vec<AheadRequest>>>,
    slots: Arc<tokio::sync::Semaphore>,
    tokens: AtomicU64,
    replayed: AtomicU64,
}

struct Withdraw<'a> {
    ahead: &'a AheadFetch,
    key: (u32, u32),
    token: u64,
}

impl Drop for Withdraw<'_> {
    fn drop(&mut self) {
        self.ahead.withdraw(self.key, self.token);
    }
}

impl AheadFetch {
    fn new(budget: crate::budget::MemoryBudget) -> Self {
        Self {
            budget,
            queued: std::sync::Mutex::default(),
            slots: Arc::new(tokio::sync::Semaphore::new(
                crate::ops::bridge::MAX_BRIDGE_WORKERS,
            )),
            tokens: AtomicU64::new(0),
            replayed: AtomicU64::new(0),
        }
    }

    fn withdraw(&self, key: (u32, u32), token: u64) -> Option<AheadRequest> {
        let mut queued = self.queued.lock().expect("ahead fetch");
        let waiting = queued.get_mut(&key)?;
        let at = waiting.iter().position(|r| r.token == token)?;
        let req = waiting.swap_remove(at);
        if waiting.is_empty() {
            queued.remove(&key);
        }
        Some(req)
    }

    fn push(&self, key: (u32, u32), req: AheadRequest) {
        self.queued
            .lock()
            .expect("ahead fetch")
            .entry(key)
            .or_default()
            .push(req);
    }

    /// Replayed reads fitting one bridge request, with a reservation for
    /// their fetched bytes that outlives any reader dropping out
    fn take(
        &self,
        key: (u32, u32),
        covered: u64,
    ) -> Option<(Vec<AheadRequest>, crate::budget::MemoryPermit)> {
        let mut queued = self.queued.lock().expect("ahead fetch");
        let waiting = queued.remove(&key)?;
        let mut ids = HashSet::new();
        let mut bytes = 0usize;
        let mut batch = Vec::new();
        let mut rest = Vec::new();
        for req in waiting {
            if req.lsn <= covered
                && batch.len() < AHEAD_BATCH
                && (batch.is_empty() || bytes.saturating_add(req.size) <= FETCH_REQUEST_BYTES)
                && ids.insert(req.value_id)
            {
                bytes = bytes.saturating_add(req.size);
                batch.push(req);
            } else {
                rest.push(req);
            }
        }
        let held = (!batch.is_empty())
            .then(|| self.budget.try_speculate(bytes))
            .flatten();
        if held.is_none() {
            batch.append(&mut rest);
            std::mem::swap(&mut batch, &mut rest);
        }
        if !rest.is_empty() {
            queued.insert(key, rest);
        }
        let held = held?;
        for req in &batch {
            req.started.store(true, Ordering::Release);
        }
        Some((batch, held))
    }
}

/// TOAST resolution policy and optional store
#[derive(Clone)]
pub struct ToastResolver {
    store: Option<Arc<dyn ChunkStore>>,
    database_stores: Option<Arc<HashMap<u32, Arc<dyn ChunkStore>>>>,
    stats: Arc<EmitterStats>,
    put_batch_rows: usize,
    put_batch_bytes: usize,
    /// V3 hard per-value decode-target cap, checked before allocation
    inline_value_max: usize,
    /// Action for values over `inline_value_max`
    overflow: InlineValueOverflow,
    /// Leaf permits for per-value transients (assembly, decompress, JIT
    /// materialization); `None` = unmetered (serial/metrics-only paths)
    budget: Option<crate::budget::MemoryBudget>,
    /// Pending reads consumed by commit-ordered planning
    ahead: Option<Arc<std::sync::Mutex<PendingReads>>>,
    coalesce: Option<Arc<AheadFetch>>,
    pending: Arc<tokio::sync::Mutex<PendingMirror>>,
}

impl ToastResolver {
    pub fn disabled() -> Self {
        Self {
            store: None,
            database_stores: None,
            stats: Arc::new(EmitterStats::default()),
            put_batch_rows: CHUNK_PUT_BATCH,
            put_batch_bytes: CHUNK_PUT_BYTES,
            inline_value_max: usize::MAX,
            overflow: InlineValueOverflow::default(),
            budget: None,
            ahead: None,
            coalesce: None,
            pending: Arc::default(),
        }
    }

    /// Build resolver without a bridge
    ///
    /// Disabled mode keeps no store, other modes use ClickHouse mirror.
    /// [`Self::for_mode`] builds `local` and `shadow` stores
    pub fn from_config(dest: Arc<crate::config::DestEmitter>, stats: Arc<EmitterStats>) -> Self {
        let emitter = dest.current();
        let store: Option<Arc<dyn ChunkStore>> = match emitter.toast.mode {
            ToastMode::Disabled => None,
            _ => Some(Arc::new(ClickHouseChunkStore::new(dest))),
        };
        Self::with_limits(store, &emitter, stats)
    }

    pub(crate) fn with_limits(
        store: Option<Arc<dyn ChunkStore>>,
        emitter: &EmitterConfig,
        stats: Arc<EmitterStats>,
    ) -> Self {
        Self {
            store,
            database_stores: None,
            stats,
            put_batch_rows: emitter
                .toast
                .put_batch_rows
                .map_or(CHUNK_PUT_BATCH, |n| n.get()),
            put_batch_bytes: emitter
                .toast
                .put_batch_bytes
                .map_or(CHUNK_PUT_BYTES, |n| n.get()),
            inline_value_max: emitter.inline_value_max,
            overflow: emitter.inline_value_overflow,
            budget: None,
            ahead: None,
            coalesce: None,
            pending: Arc::default(),
        }
    }

    /// Store-backed resolver for tests
    pub fn with_store(store: Arc<dyn ChunkStore>, stats: Arc<EmitterStats>) -> Self {
        Self {
            store: Some(store),
            database_stores: None,
            stats,
            put_batch_rows: CHUNK_PUT_BATCH,
            put_batch_bytes: CHUNK_PUT_BYTES,
            inline_value_max: usize::MAX,
            overflow: InlineValueOverflow::default(),
            budget: None,
            ahead: None,
            coalesce: None,
            pending: Arc::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_put_batch_rows(mut self, rows: usize) -> Self {
        self.put_batch_rows = rows;
        self
    }

    pub fn with_database_stores(
        mut self,
        stores: impl IntoIterator<Item = (u32, Arc<dyn ChunkStore>)>,
    ) -> Self {
        self.database_stores = Some(Arc::new(stores.into_iter().collect()));
        self
    }

    /// Resident-payload pool, attached at pipeline spawn
    pub fn with_budget(mut self, budget: crate::budget::MemoryBudget) -> Self {
        self.ahead = None;
        self.coalesce = None;
        self.budget = Some(budget);
        self
    }

    pub fn with_read_ahead(mut self) -> Self {
        self.ahead = None;
        self.coalesce = None;
        if self.fill_on_miss() {
            return self;
        }
        let Some(budget) = self.budget.clone() else {
            return self;
        };
        let reads = if self.store.as_ref().is_some_and(|s| s.mixed_bounds()) {
            self.coalesce = Some(Arc::new(AheadFetch::new(budget.clone())));
            PendingReads::batched(budget.clone())
        } else {
            PendingReads::new(budget.clone())
        };
        let pending = Arc::new(std::sync::Mutex::new(reads));
        budget.register_reclaimer(&pending);
        self.ahead = Some(pending);
        self
    }

    fn pending(&self) -> Option<std::sync::MutexGuard<'_, PendingReads>> {
        Some(self.ahead.as_ref()?.lock().expect("pending reads"))
    }

    pub fn read_ahead(&self, db_oid: u32, p: ToastPointer, lsn: u64) {
        if self.value_oversize(&p) {
            return;
        }
        let Some(mut pending) = self.pending() else {
            return;
        };
        let budget = pending.budget().clone();
        // Pending reads own task abort handle, so task must not hold them
        let this = Self {
            ahead: None,
            ..self.clone()
        };
        pending.reserve(db_oid, &p, lsn, |mut permit, started| async move {
            this.stats
                .toast_values_read_ahead
                .fetch_add(1, Ordering::Relaxed);
            let raw = this.read_raw(db_oid, p, lsn, started).await?;
            let fits = |held: usize| {
                let need = retained_bytes(held, &p);
                if need > permit.bytes() {
                    let Some(more) = budget.try_speculate((need - permit.bytes()) as usize) else {
                        return false;
                    };
                    permit.absorb(more);
                }
                true
            };
            let (value, held) = detoasted_within(raw, fits)?;
            permit.shrink(retained_bytes(held, &p));
            Some(ReadValue { value, permit })
        });
    }

    async fn read_raw(
        &self,
        db_oid: u32,
        p: ToastPointer,
        lsn: u64,
        started: Arc<std::sync::atomic::AtomicBool>,
    ) -> Option<Vec<u8>> {
        // Unflushed mirror rows read as a miss, foreground resolution refetches
        let got = if let Some(ahead) = &self.coalesce {
            self.read_coalesced(ahead, db_oid, &p, lsn, started).await
        } else {
            self.fetch_stored(
                db_oid,
                p.va_toastrelid,
                &[(p.va_valueid, pointer_extsize(&p))],
                lsn,
            )
            .await
            .ok()??
            .into_iter()
            .next()
        };
        let Some(FetchedValue::Assembled(stored)) = got else {
            return None;
        };
        finish_value(&p, stored).ok()
    }

    async fn read_coalesced(
        &self,
        ahead: &Arc<AheadFetch>,
        db_oid: u32,
        p: &ToastPointer,
        lsn: u64,
        started: Arc<std::sync::atomic::AtomicBool>,
    ) -> Option<FetchedValue> {
        let key = (db_oid, p.va_toastrelid);
        let size = pointer_extsize(p);
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        let token = ahead.tokens.fetch_add(1, Ordering::Relaxed);
        ahead.push(
            key,
            AheadRequest {
                token,
                value_id: p.va_valueid,
                size,
                lsn,
                started: started.clone(),
                tx,
            },
        );
        let _withdraw = Withdraw { ahead, key, token };
        let slot = loop {
            let slot = tokio::select! {
                biased;
                got = &mut rx => {
                    let Ok(got) = got else { break None };
                    return Some(got);
                }
                slot = ahead.slots.clone().acquire_owned() => slot.ok()?,
            };
            let mut covered = ahead.replayed.load(Ordering::Acquire);
            if lsn > covered {
                // Another reader's batch may deliver this value mid-probe
                covered = tokio::select! {
                    biased;
                    got = &mut rx => {
                        let Ok(got) = got else { break Some(slot) };
                        return Some(got);
                    }
                    at = self.replayed_through(db_oid) => at,
                };
                ahead.replayed.fetch_max(covered, Ordering::AcqRel);
            }
            let Some((mut batch, held)) = ahead.take(key, covered) else {
                if ahead.withdraw(key, token).is_some() {
                    break Some(slot);
                }
                drop(slot);
                let Ok(got) = (&mut rx).await else { break None };
                return Some(got);
            };
            let this = self.clone();
            let shared = ahead.clone();
            // Ends once fetched or every waiter abandons
            task_scope::detach(async move {
                let _slot = slot;
                let _held = held;
                let values: Vec<(u32, usize, u64)> =
                    batch.iter().map(|r| (r.value_id, r.size, r.lsn)).collect();
                let got = {
                    let abandoned =
                        futures::future::join_all(batch.iter_mut().map(|r| r.tx.closed()));
                    tokio::select! {
                        biased;
                        _ = abandoned => return,
                        got = this.fetch_stored_bounded(key.0, key.1, &values) => got,
                    }
                };
                if let Ok(Some(got)) = got {
                    for (req, value) in batch.into_iter().zip(got) {
                        let _ = req.tx.send(value);
                    }
                } else {
                    shared.replayed.store(0, Ordering::Release);
                }
            });
        };
        // Past replay, over budget or batch failed: read alone as before batching
        let _slot = if let Some(slot) = slot {
            slot
        } else {
            ahead.slots.clone().acquire_owned().await.ok()?
        };
        started.store(true, Ordering::Release);
        self.fetch_stored(db_oid, key.1, &[(p.va_valueid, size)], lsn)
            .await
            .ok()??
            .into_iter()
            .next()
    }

    /// Speculative read of `p` started ahead of planning, its permit
    /// absorbed into `permit`
    pub async fn take_ahead(
        &self,
        db_oid: u32,
        p: &ToastPointer,
        lsn: u64,
        permit: &mut Option<crate::budget::MemoryPermit>,
    ) -> Option<Datum> {
        let slot = self.pending().and_then(|mut c| c.take(db_oid, p, lsn))?;
        let started = std::time::Instant::now();
        let value = slot.take().await;
        self.stats
            .toast_value_wait_nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        let ReadValue {
            value,
            permit: read,
        } = value?;
        crate::budget::absorb_into(permit, read);
        Some(value)
    }

    /// Forget reads of `keys` reserved below `before`
    pub fn forget_reads<'a>(&self, keys: impl IntoIterator<Item = &'a (u32, u32)>, before: u64) {
        if let Some(mut pending) = self.pending() {
            keys.into_iter().for_each(|k| pending.forget(*k, before));
        }
    }

    pub fn clear_reads(&self) {
        if let Some(mut pending) = self.pending() {
            pending.clear();
        }
    }

    pub fn with_stats(mut self, stats: Arc<EmitterStats>) -> Self {
        self.stats = stats;
        self
    }

    /// Per-value cap override (tests)
    pub fn with_inline_value_max(mut self, max: usize) -> Self {
        self.inline_value_max = max;
        self
    }

    pub fn inline_value_max(&self) -> usize {
        self.inline_value_max
    }

    /// Override oversized value action
    pub fn with_overflow(mut self, overflow: InlineValueOverflow) -> Self {
        self.overflow = overflow;
        self
    }

    pub fn overflow(&self) -> InlineValueOverflow {
        self.overflow
    }

    /// Return whether value exceeds limit
    pub fn value_oversize(&self, p: &ToastPointer) -> bool {
        pointer_footprint(p) > self.inline_value_max
    }

    /// Whether an oversized value fills NULL, counting the fill. True when
    /// the pointer is settled and needs no fetch
    pub fn fills_oversize(&self, p: &ToastPointer) -> bool {
        if !self.value_oversize(p) {
            return false;
        }
        self.note_filled_oversize();
        true
    }

    pub fn budget(&self) -> Option<&crate::budget::MemoryBudget> {
        self.budget.as_ref()
    }

    /// Whether resolver store accepts decoded chunks
    pub fn stores_chunks(&self) -> bool {
        self.store.as_ref().is_some_and(|s| s.accepts_writes())
    }

    /// Whether fetches read back chunks this resolver stores
    pub fn reads_own_chunks(&self) -> bool {
        self.store.as_ref().is_some_and(|s| s.reads_own_writes())
    }

    pub fn put_limit_reached(&self, rows: usize, bytes: usize) -> bool {
        rows >= self.put_batch_rows || bytes >= self.put_batch_bytes
    }

    /// Shared counters, for commit-time stash resolution off the serial path
    pub fn stats_handle(&self) -> Arc<EmitterStats> {
        self.stats.clone()
    }

    /// Fill unresolved pointers only without store
    pub fn fill_on_miss(&self) -> bool {
        self.store.is_none()
    }

    /// As-of store fetch assembled against the pointer's stored size;
    /// `None` without store
    pub async fn fetch_value(
        &self,
        db_oid: u32,
        toast_relid: u32,
        value_id: u32,
        max_lsn: u64,
        expected_size: usize,
    ) -> Result<Option<FetchedValue>, ChunkStoreError> {
        let Some(v) = self
            .fetch_values(db_oid, toast_relid, &[(value_id, expected_size)], max_lsn)
            .await?
        else {
            return Ok(None);
        };
        Ok(Some(v.into_iter().next().unwrap_or(FetchedValue::Missing)))
    }

    /// Fetch values in request order. Each value ID must be unique.
    /// Return `None` if there is no store. Write pending rows first if they
    /// could change what the read returns
    pub async fn fetch_values(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Option<Vec<FetchedValue>>, ChunkStoreError> {
        if self.reads_own_chunks() {
            let mut pending = self.pending.lock().await;
            if pending.affects(db_oid, toast_relid, values) {
                self.flush_locked(&mut pending).await?;
            }
        }
        self.fetch_stored(db_oid, toast_relid, values, max_lsn)
            .await
    }

    /// [`Self::fetch_values`] blind to unflushed mirror rows
    async fn fetch_stored(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Option<Vec<FetchedValue>>, ChunkStoreError> {
        let bounded: Vec<(u32, usize, u64)> = values
            .iter()
            .map(|&(id, size)| (id, size, max_lsn))
            .collect();
        self.fetch_stored_bounded(db_oid, toast_relid, &bounded)
            .await
    }

    fn store_for(&self, db_oid: u32) -> Result<Option<&Arc<dyn ChunkStore>>, ChunkStoreError> {
        let Some(store) = &self.store else {
            return Ok(None);
        };
        Ok(Some(match &self.database_stores {
            Some(stores) => stores.get(&db_oid).ok_or_else(|| {
                ChunkStoreError::Shadow(format!("no TOAST store for database {db_oid}"))
            })?,
            None => store,
        }))
    }

    async fn replayed_through(&self, db_oid: u32) -> u64 {
        if let Ok(Some(store)) = self.store_for(db_oid)
            && let Some(at) = store.replayed_through().await
        {
            at
        } else {
            0
        }
    }

    async fn fetch_stored_bounded(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize, u64)],
    ) -> Result<Option<Vec<FetchedValue>>, ChunkStoreError> {
        let Some(store) = self.store_for(db_oid)? else {
            return Ok(None);
        };
        if values.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let started = std::time::Instant::now();
        let got = store.fetch_bounded(db_oid, toast_relid, values).await?;
        self.stats
            .toast_value_fetch_nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        self.stats
            .toast_value_fetch_batches
            .fetch_add(1, Ordering::Relaxed);
        self.stats
            .toast_values_per_fetch
            .observe(values.len() as u64);
        let assembled = got
            .iter()
            .filter(|v| matches!(v, FetchedValue::Assembled(_)))
            .count();
        self.stats
            .toast_values_fetched
            .fetch_add(assembled as u64, Ordering::Relaxed);
        Ok(Some(got))
    }

    /// Persist births and tombstones, no-op without store
    pub async fn put(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        put_rows(store.as_ref(), &self.stats, rows).await
    }

    /// Overlapping puts for a caller that keeps filling batches meanwhile
    pub fn chunk_puts(&self) -> ChunkPuts {
        ChunkPuts {
            resolver: self.clone(),
            batch: Vec::new(),
            batch_bytes: 0,
            inflight: None,
        }
    }

    /// [`Self::put_batched`] over row refs: materialize each slice just in
    /// time so resident bodies peak at one sealed slice, covered by one
    /// leaf permit acquired before the reads
    pub async fn put_row_refs(
        &self,
        spool: Option<&BodySpoolFile>,
        rows: &[ToastRowRef],
    ) -> Result<(), ChunkStoreError> {
        if self.store.is_none() || rows.is_empty() {
            return Ok(());
        }
        let mut start = 0usize;
        while start < rows.len() {
            let mut end = start;
            let mut bytes = 0usize;
            while end < rows.len() && !self.put_limit_reached(end - start, bytes) {
                bytes += rows[end].chunk_data.len();
                end += 1;
            }
            // Pending rows hold leaves only a flush releases
            let mut leaf = self.budget.as_ref().and_then(|b| b.try_acquire(bytes));
            if leaf.is_none()
                && let Some(budget) = &self.budget
            {
                self.flush_mirror().await?;
                leaf = Some(budget.acquire(bytes).await);
            }
            let mut batch: Vec<ToastRow> = Vec::with_capacity(end - start);
            for r in &rows[start..end] {
                batch.push(r.materialize(spool)?);
            }
            let mut pending = self.pending.lock().await;
            if pending.collides(&batch) {
                self.flush_locked(&mut pending).await?;
            }
            pending.push(batch, bytes, leaf);
            if self.put_limit_reached(pending.rows.len(), pending.bytes) {
                self.flush_locked(&mut pending).await?;
            }
            start = end;
        }
        Ok(())
    }

    pub async fn flush_mirror(&self) -> Result<(), ChunkStoreError> {
        let mut pending = self.pending.lock().await;
        self.flush_locked(&mut pending).await
    }

    pub(crate) async fn sync_store(&self) -> Result<(), ChunkStoreError> {
        if let Some(store) = &self.store {
            store.sync().await?;
        }
        Ok(())
    }

    async fn flush_locked(&self, pending: &mut PendingMirror) -> Result<(), ChunkStoreError> {
        if let Some(e) = &pending.failed {
            return Err(ChunkStoreError::Clickhouse(e.clone()));
        }
        let Some(store) = &self.store else {
            return Ok(());
        };
        let put = put_rows_batched(
            store.as_ref(),
            &self.stats,
            self.put_limits(),
            &pending.rows,
        );
        if let Err(e) = put.await {
            pending.failed = Some(e.to_string());
            return Err(e);
        }
        pending.clear();
        Ok(())
    }

    /// [`Self::put`] in WAL-order slices sealed at configured row or byte limit
    pub async fn put_batched(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        put_rows_batched(store.as_ref(), &self.stats, self.put_limits(), rows).await
    }

    fn put_limits(&self) -> (usize, usize) {
        (self.put_batch_rows, self.put_batch_bytes)
    }

    async fn clear_mirror(
        &self,
        db_oid: u32,
        toast_relid: u32,
        lsn: Option<u64>,
        metric: &AtomicU64,
    ) -> Result<(), ChunkStoreError> {
        let Some(store) = &self.store.as_ref().filter(|s| s.accepts_writes()) else {
            return Ok(());
        };
        self.flush_mirror().await?;
        if let Some(lsn) = lsn {
            store.truncate_mirror_at(db_oid, toast_relid, lsn).await?;
        } else {
            store.truncate_mirror(db_oid, toast_relid).await?;
        }
        metric.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Empty owner mirror at TRUNCATE barrier
    pub async fn truncate_mirror(
        &self,
        db_oid: u32,
        toast_relid: u32,
    ) -> Result<(), ChunkStoreError> {
        self.clear_mirror(
            db_oid,
            toast_relid,
            None,
            &self.stats.toast_mirror_truncates,
        )
        .await
    }

    pub async fn truncate_mirror_at(
        &self,
        db_oid: u32,
        toast_relid: u32,
        lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        self.clear_mirror(
            db_oid,
            toast_relid,
            Some(lsn),
            &self.stats.toast_mirror_truncates,
        )
        .await
    }

    /// Clear a TOAST mirror before scanning a fresh backup, if the store accepts writes.
    pub async fn reset_mirror(&self, db_oid: u32, toast_relid: u32) -> Result<(), ChunkStoreError> {
        self.clear_mirror(db_oid, toast_relid, None, &self.stats.toast_mirror_resets)
            .await
    }

    /// Empty retired mirror without dropping it, no-op without store
    pub async fn retire_mirror(
        &self,
        db_oid: u32,
        toast_relid: u32,
    ) -> Result<(), ChunkStoreError> {
        self.clear_mirror(db_oid, toast_relid, None, &self.stats.toast_mirror_retires)
            .await
    }

    /// Residual `O - B` tombstones after a rewrite generation's births are
    /// put; no-op without store
    pub async fn rewrite_barrier(
        &self,
        db_oid: u32,
        toast_relid: u32,
        marker_lsn: u64,
        commit_lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        let Some(store) = &self.store.as_ref().filter(|s| s.accepts_writes()) else {
            return Ok(());
        };
        self.flush_mirror().await?;
        store
            .rewrite_barrier(db_oid, toast_relid, marker_lsn, commit_lsn)
            .await?;
        self.stats
            .toast_rewrite_barriers
            .fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    pub fn note_filled_default(&self) {
        self.stats
            .toast_values_filled_default
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Count oversized value replacement
    pub fn note_filled_oversize(&self) {
        self.stats
            .toast_values_filled_oversize
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Count fill from collapsed history or replayed owner TRUNCATE
    pub fn note_filled_superseded(&self) {
        self.stats
            .toast_values_filled_superseded
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Count dense store run shorter than pointer size
    pub fn note_filled_mismatch(&self) {
        self.stats
            .toast_values_filled_mismatch
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Count fill caused by value-ID reuse
    pub fn note_filled_generation(&self) {
        self.stats
            .toast_values_filled_generation
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn note_fetch_miss(&self) {
        self.stats.toast_fetch_miss.fetch_add(1, Ordering::Relaxed);
    }
}

/// Batches rows into [`ToastResolver::put`]s running off caller's task
///
/// Depth 1: [`ClickHouseChunkStore`] serializes puts per mirror on one
/// connection, so a second in-flight put would only queue on that lock.
/// Dropping discards buffered rows and aborts the in-flight put
pub struct ChunkPuts {
    resolver: ToastResolver,
    batch: Vec<ToastRow>,
    batch_bytes: usize,
    inflight: Option<AbortOnDropHandle<Result<(), ChunkStoreError>>>,
}

impl ChunkPuts {
    /// Buffer `row`, starting a put once batch reaches put limit. Cancelled
    /// push keeps `row` buffered
    pub async fn push(&mut self, row: ToastRow) -> Result<(), ChunkStoreError> {
        self.batch_bytes += row.chunk_data.len();
        self.batch.push(row);
        if self
            .resolver
            .put_limit_reached(self.batch.len(), self.batch_bytes)
        {
            self.submit().await?;
        }
        Ok(())
    }

    /// Every pushed row durable
    pub async fn flush(&mut self) -> Result<(), ChunkStoreError> {
        self.submit().await?;
        self.join().await?;
        self.resolver.sync_store().await
    }

    async fn submit(&mut self) -> Result<(), ChunkStoreError> {
        if self.batch.is_empty() {
            return Ok(());
        }
        self.join().await?;
        let rows = std::mem::take(&mut self.batch);
        self.batch_bytes = 0;
        let resolver = self.resolver.clone();
        self.inflight = Some(task_scope::spawn(async move { resolver.put(&rows).await }));
        Ok(())
    }

    async fn join(&mut self) -> Result<(), ChunkStoreError> {
        // Await in place so a cancelled caller leaves the put running
        let Some(put) = &mut self.inflight else {
            return Ok(());
        };
        let joined = put.await;
        self.inflight = None;
        joined.map_err(|e| match e.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            // Runtime shutting down
            Err(e) => ChunkStoreError::Clickhouse(e.to_string()),
        })?
    }
}

/// Store whose puts and fetches each wait on a permit, for observing calls
/// in flight. Fetches assemble every value as `v`
#[cfg(test)]
pub(crate) struct GatedStore {
    pub inner: MemChunkStore,
    pub permits: tokio::sync::Semaphore,
    pub puts_started: AtomicUsize,
    pub fail: bool,
}

#[cfg(test)]
impl GatedStore {
    pub fn new() -> Self {
        Self {
            inner: MemChunkStore::new(),
            permits: tokio::sync::Semaphore::new(0),
            puts_started: AtomicUsize::new(0),
            fail: false,
        }
    }
}

#[cfg(test)]
#[async_trait]
impl ChunkStore for GatedStore {
    async fn put(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        self.puts_started.fetch_add(1, Ordering::Relaxed);
        self.permits.acquire().await.unwrap().forget();
        if self.fail {
            return Err(ChunkStoreError::Clickhouse("gated failure".into()));
        }
        self.inner.put(rows).await
    }

    async fn fetch_many(
        &self,
        _: u32,
        _: u32,
        values: &[(u32, usize)],
        _: u64,
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        self.permits.acquire().await.unwrap().forget();
        Ok(values
            .iter()
            .map(|_| FetchedValue::Assembled(b"v".to_vec()))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    fn fixed(cfg: EmitterConfig) -> Arc<crate::config::DestEmitter> {
        crate::config::DestEmitter::new(Arc::new(cfg), None)
    }

    use super::*;
    use crate::decode::datum::build;
    use crate::decode::heap_decoder::VARLENA_EXTSIZE_MASK;
    use crate::emitter_config::InstanceConfig;
    use std::time::Duration;

    /// Query orders by value id, so a smaller id after a larger one fails
    #[test]
    fn value_ids_out_of_order_are_refused() {
        use clickhouse_c::{BlockOpts, BlockReader, SliceIo};
        // chunk_id [8, 7], chunk_seq [0, 0], chunk_data ['a', 'b']
        let native = b"\x03\x02\x08chunk_id\x06UInt32\x08\0\0\0\x07\0\0\0\
            \x09chunk_seq\x06UInt32\0\0\0\0\0\0\0\0\
            \x0achunk_data\x06String\x01a\x01b";
        let mut io = SliceIo::new(native);
        let mut reader =
            BlockReader::new(io.as_mut(), Allocator::default(), BlockOpts::default()).unwrap();
        let block = reader.read().unwrap().unwrap();
        let expected = [(8, (0, 1)), (7, (1, 1))].into_iter().collect();
        let mut out = Vec::new();
        let e = read_value_block(&block, &expected, &mut out).unwrap_err();
        assert_eq!(
            e.to_string(),
            "type: toast fetch: chunk_id 7: fetch order contract broken"
        );
        assert_eq!(out.iter().map(|(id, _)| *id).collect::<Vec<_>>(), [8]);
    }

    fn row(value_id: u32, seq: u32, tid: (u32, u16), lsn: u64, body: &[u8]) -> ToastRow {
        ToastRow {
            db_oid: 0,
            toast_relid: 16500,
            blkno: tid.0,
            offnum: tid.1,
            chunk_id: value_id,
            chunk_seq: seq,
            chunk_data: Bytes::copy_from_slice(body),
            lsn,
        }
    }

    fn assembled(body: &[u8]) -> FetchedValue {
        FetchedValue::Assembled(body.to_vec())
    }

    /// Put per pushed row
    fn gated_puts(store: GatedStore) -> (Arc<GatedStore>, ChunkPuts) {
        let store = Arc::new(store);
        let resolver =
            ToastResolver::with_store(store.clone(), Arc::default()).with_put_batch_rows(1);
        (store, resolver.chunk_puts())
    }

    #[tokio::test]
    async fn push_returns_while_put_runs() {
        let (store, mut puts) = gated_puts(GatedStore::new());
        puts.push(row(7, 0, (1, 1), 1, b"a")).await.unwrap();
        tokio::task::yield_now().await;
        assert_eq!(store.puts_started.load(Ordering::Relaxed), 1);
        assert!(matches!(
            store.inner.fetch(0, 16500, 7, u64::MAX, 1).await,
            Err(ChunkStoreError::MissingMirror { .. })
        ));
    }

    #[tokio::test]
    async fn push_waits_for_predecessor() {
        let (store, mut puts) = gated_puts(GatedStore::new());
        puts.push(row(7, 0, (1, 1), 1, b"a")).await.unwrap();
        tokio::time::timeout(
            Duration::from_millis(50),
            puts.push(row(8, 0, (1, 2), 1, b"b")),
        )
        .await
        .expect_err("second put must wait out the first");
        store.permits.add_permits(2);
        tokio::time::timeout(Duration::from_secs(5), puts.flush())
            .await
            .expect("puts landed")
            .unwrap();
        assert_eq!(store.puts_started.load(Ordering::Relaxed), 2);
        for (id, body) in [(7, b"a"), (8, b"b")] {
            assert_eq!(
                store.inner.fetch(0, 16500, id, u64::MAX, 1).await.unwrap(),
                assembled(body)
            );
        }
    }

    #[tokio::test]
    async fn flush_surfaces_put_error() {
        let (store, mut puts) = gated_puts(GatedStore {
            fail: true,
            ..GatedStore::new()
        });
        store.permits.add_permits(1);
        puts.push(row(7, 0, (1, 1), 1, b"a")).await.unwrap();
        let err = puts.flush().await.unwrap_err();
        assert!(err.to_string().contains("gated failure"), "{err}");
    }

    /// Put task panic resurfaces on the joining caller
    #[tokio::test]
    async fn flush_resumes_put_panic() {
        let (store, mut puts) = gated_puts(GatedStore::new());
        store.permits.close();
        puts.push(row(7, 0, (1, 1), 1, b"a")).await.unwrap();
        let joined = task_scope::spawn(async move { puts.flush().await }).await;
        assert!(joined.unwrap_err().is_panic());
    }

    /// Put cancelled by its runtime shutting down surfaces as an error
    #[test]
    fn flush_surfaces_put_cancelled_by_shutdown() {
        let rt = || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let (_store, mut puts) = gated_puts(GatedStore::new());
        let doomed = rt();
        doomed
            .block_on(puts.push(row(7, 0, (1, 1), 1, b"a")))
            .unwrap();
        doomed.shutdown_background();
        let err = rt().block_on(puts.flush()).unwrap_err();
        assert!(err.to_string().contains("cancelled"), "{err}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn storeless_and_empty_calls_are_noops() {
        let r = ToastResolver::disabled();
        r.put_batched(&[row(7, 0, (1, 1), 1, b"a")]).await.unwrap();
        r.put_row_refs(None, &[]).await.unwrap();
        let stored = ToastResolver::with_store(Arc::new(MemChunkStore::new()), Arc::default());
        let got = stored.fetch_stored(0, 16500, &[], 1).await.unwrap();
        assert_eq!(got, Some(Vec::new()));
    }

    /// Older row of a TID arriving after a newer one keeps the newer as
    /// latest; only a live latest below the marker earns a residual tombstone
    #[tokio::test(flavor = "current_thread")]
    async fn mem_rewrite_barrier_keys_latest_row_per_tid() {
        let store = MemChunkStore::new();
        let tomb = ToastRow::tombstone(&ToastDelete {
            db_oid: 0,
            toast_relid: 16500,
            blkno: 1,
            offnum: 1,
            source_lsn: 20,
        });
        store
            .put(&[
                tomb,
                row(7, 0, (1, 1), 10, b"a"),
                row(8, 0, (1, 2), 10, b"b"),
            ])
            .await
            .unwrap();
        store.rewrite_barrier(0, 16500, 30, 40).await.unwrap();
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 1).await.unwrap(),
            FetchedValue::Missing
        );
        assert_eq!(
            store.fetch(0, 16500, 8, 39, 1).await.unwrap(),
            assembled(b"b")
        );
        assert_eq!(
            store.fetch(0, 16500, 8, u64::MAX, 1).await.unwrap(),
            FetchedValue::Missing
        );
    }

    const PG_LZ4_CHUNKS: &[u8] = include_bytes!("testdata/compressed_external_lz4.bin");
    const PG_PGLZ_CHUNKS: &[u8] = include_bytes!("testdata/compressed_external_pglz.bin");
    const PG_PLAIN: &str = include_str!("testdata/compressed_external_plain.txt");

    /// Fixtures are the concatenated `pg_toast_*.chunk_data` of one
    /// compressed-external `text` value, taken verbatim from PostgreSQL 18
    /// with `default_toast_compression` set each way. Every other TOAST test
    /// uses `SET STORAGE EXTERNAL`, which turns compression off, so nothing
    /// else covers this path
    #[test]
    fn pg_compressed_external_chunks_carry_a_tcinfo_prefix() {
        for (method, chunks) in [(1u8, PG_LZ4_CHUNKS), (0, PG_PGLZ_CHUNKS)] {
            let raw_len = PG_PLAIN.len();
            let tcinfo = u32::from_le_bytes(chunks[..4].try_into().unwrap());
            assert_eq!(tcinfo & VARLENA_EXTSIZE_MASK, raw_len as u32);
            assert_eq!(tcinfo >> VARLENA_EXTSIZE_BITS, u32::from(method));

            let p = ToastPointer {
                va_rawsize: raw_len as i32 + VARHDRSZ,
                va_extinfo: chunks.len() as u32 | (u32::from(method) << VARLENA_EXTSIZE_BITS),
                va_valueid: 229503,
                va_toastrelid: 16550,
            };
            let out = finish_value(&p, chunks.to_vec()).expect("detoasts");
            assert_eq!(String::from_utf8(out).unwrap(), PG_PLAIN);

            assert!(
                decompress_varlena(method, chunks, raw_len).is_none(),
                "method {method}: the tcinfo prefix has to be skipped",
            );
        }
    }

    #[test]
    fn detoast_failure_names_the_value() {
        let p = ToastPointer {
            va_rawsize: 314008 + VARHDRSZ,
            va_extinfo: 79453 | (1 << VARLENA_EXTSIZE_BITS),
            va_valueid: 229503,
            va_toastrelid: 16550,
        };
        let err = finish_value(&p, vec![0u8; 79453]).expect_err("garbage fails");
        assert_eq!(
            err.to_string(),
            "toast decompression: decompress failed (method 1, 79449 bytes \u{2192} 314008) \
             for value 229503 in pg_toast_16550",
        );
    }

    fn tomb(tid: (u32, u16), lsn: u64) -> ToastRow {
        ToastRow::tombstone(&ToastDelete {
            db_oid: 0,
            toast_relid: 16500,
            blkno: tid.0,
            offnum: tid.1,
            source_lsn: lsn,
        })
    }

    #[tokio::test]
    async fn database_stores_isolate_colliding_value_ids() {
        let first = Arc::new(MemChunkStore::new());
        let second = Arc::new(MemChunkStore::new());
        first
            .put(&[in_db(1, row(7, 0, (1, 1), 10, b"first"))])
            .await
            .unwrap();
        second
            .put(&[in_db(2, row(7, 0, (1, 1), 10, b"other"))])
            .await
            .unwrap();
        let resolver = ToastResolver::with_store(first.clone(), Arc::default())
            .with_database_stores([
                (1, first as Arc<dyn ChunkStore>),
                (2, second as Arc<dyn ChunkStore>),
            ]);
        for (db_oid, expected) in [(1, b"first"), (2, b"other")] {
            assert_eq!(
                resolver.fetch_value(db_oid, 16500, 7, 10, 5).await.unwrap(),
                Some(FetchedValue::Assembled(expected.to_vec())),
            );
        }
        assert!(matches!(
            resolver.fetch_value(3, 16500, 7, 10, 5).await,
            Err(ChunkStoreError::Shadow(_)),
        ));
    }

    fn in_db(db_oid: u32, row: ToastRow) -> ToastRow {
        ToastRow { db_oid, ..row }
    }

    /// Keep source databases separate when relation OIDs and TIDs match
    #[tokio::test]
    async fn mirror_store_isolates_colliding_databases() {
        let store = Arc::new(MemChunkStore::new());
        let resolver = ToastResolver::with_store(store, Arc::default());
        resolver
            .put(&[
                in_db(1, row(7, 0, (1, 1), 10, b"first")),
                in_db(2, row(7, 0, (1, 1), 10, b"other")),
            ])
            .await
            .unwrap();
        for (db_oid, expected) in [(1, b"first"), (2, b"other")] {
            assert_eq!(
                resolver.fetch_value(db_oid, 16500, 7, 10, 5).await.unwrap(),
                Some(FetchedValue::Assembled(expected.to_vec())),
            );
        }
        resolver.truncate_mirror(2, 16500).await.unwrap();
        resolver.rewrite_barrier(2, 16500, 20, 30).await.unwrap();
        assert_eq!(
            resolver.fetch_value(2, 16500, 7, 10, 5).await.unwrap(),
            Some(FetchedValue::Missing),
        );
        assert_eq!(
            resolver.fetch_value(1, 16500, 7, 30, 5).await.unwrap(),
            Some(FetchedValue::Assembled(b"first".to_vec())),
        );
    }

    #[tokio::test]
    async fn mem_store_roundtrip_and_absent_value() {
        let store = MemChunkStore::new();
        store
            .put(&[
                row(7, 0, (1, 1), 0x1000, b"abc"),
                row(7, 1, (1, 2), 0x1001, b"de"),
                row(9, 0, (1, 3), 0x1002, b"zz"),
            ])
            .await
            .unwrap();
        let got = store.fetch(0, 16500, 7, u64::MAX, 5).await.unwrap();
        assert_eq!(got, assembled(b"abcde"));
        assert_eq!(
            store.fetch(0, 16500, 404, u64::MAX, 3).await.unwrap(),
            FetchedValue::Missing
        );
        assert!(matches!(
            store.fetch(0, 404, 7, u64::MAX, 3).await,
            Err(ChunkStoreError::MissingMirror {
                db_oid: 0,
                toast_relid: 404
            })
        ));
    }

    #[tokio::test]
    async fn mem_store_tombstone_hides_value_as_of_death() {
        let store = MemChunkStore::new();
        store
            .put(&[row(7, 0, (1, 1), 0x1000, b"abc"), tomb((1, 1), 0x2000)])
            .await
            .unwrap();
        let live = store.fetch(0, 16500, 7, 0x1fff, 3).await.unwrap();
        assert_eq!(live, assembled(b"abc"));
        assert_eq!(
            store.fetch(0, 16500, 7, 0x2000, 3).await.unwrap(),
            FetchedValue::Missing
        );
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 3).await.unwrap(),
            FetchedValue::Missing
        );
    }

    #[tokio::test]
    async fn mem_store_tid_reuse_supersedes_tombstone_and_old_value() {
        let store = MemChunkStore::new();
        store
            .put(&[
                row(7, 0, (1, 1), 0x1000, b"old"),
                tomb((1, 1), 0x2000),
                row(9, 0, (1, 1), 0x3000, b"new"),
            ])
            .await
            .unwrap();
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 3).await.unwrap(),
            FetchedValue::Missing
        );
        let new = store.fetch(0, 16500, 9, u64::MAX, 3).await.unwrap();
        assert_eq!(new, assembled(b"new"));
        let old = store.fetch(0, 16500, 7, 0x1fff, 3).await.unwrap();
        assert_eq!(old, assembled(b"old"));
    }

    #[tokio::test]
    async fn mem_store_lagging_bound_excludes_future_generation() {
        let store = MemChunkStore::new();
        store
            .put(&[
                row(7, 0, (1, 1), 0x1000, b"g1-0"),
                row(7, 1, (1, 2), 0x1001, b"g1-1"),
                tomb((1, 1), 0x2000),
                tomb((1, 2), 0x2001),
                row(7, 0, (2, 1), 0x3000, b"g2-0"),
            ])
            .await
            .unwrap();
        let old = store.fetch(0, 16500, 7, 0x1fff, 8).await.unwrap();
        assert_eq!(old, assembled(b"g1-0g1-1"));
        // Dead generation's seq 1 dropped: only g2's seq 0 assembles
        let new = store.fetch(0, 16500, 7, u64::MAX, 4).await.unwrap();
        assert_eq!(new, assembled(b"g2-0"));
    }

    #[tokio::test]
    async fn mem_store_newest_per_seq_under_duplicate_live_copies() {
        let store = MemChunkStore::new();
        store
            .put(&[
                row(7, 0, (1, 1), 0x1000, b"copy-a"),
                row(7, 0, (2, 1), 0x2000, b"copy-b"),
            ])
            .await
            .unwrap();
        let got = store.fetch(0, 16500, 7, u64::MAX, 6).await.unwrap();
        assert_eq!(got, assembled(b"copy-b"));
    }

    #[tokio::test]
    async fn mem_store_same_commit_birth_then_death() {
        let store = MemChunkStore::new();
        store
            .put(&[row(7, 0, (1, 1), 0x1000, b"x"), tomb((1, 1), 0x1001)])
            .await
            .unwrap();
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 1).await.unwrap(),
            FetchedValue::Missing
        );
        assert_eq!(
            store.fetch(0, 16500, 7, 0x1000, 1).await.unwrap(),
            assembled(b"x")
        );
    }

    #[tokio::test]
    async fn mem_store_truncate_empties_without_uncreating() {
        let store = MemChunkStore::new();
        store
            .put(&[row(7, 0, (1, 1), 0x1000, b"abc"), {
                let mut other = row(9, 0, (1, 1), 0x1000, b"zz");
                other.toast_relid = 200;
                other
            }])
            .await
            .unwrap();
        store.truncate_mirror(0, 16500).await.unwrap();
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 3).await.unwrap(),
            FetchedValue::Missing
        );
        assert_eq!(
            store.fetch(0, 200, 9, u64::MAX, 2).await.unwrap(),
            assembled(b"zz")
        );
        store.truncate_mirror(0, 404).await.unwrap();
        assert!(matches!(
            store.fetch(0, 404, 7, u64::MAX, 3).await,
            Err(ChunkStoreError::MissingMirror {
                db_oid: 0,
                toast_relid: 404
            })
        ));
        store
            .put(&[row(11, 0, (0, 1), 0x2000, b"new")])
            .await
            .unwrap();
        assert_eq!(
            store.fetch(0, 16500, 11, u64::MAX, 3).await.unwrap(),
            assembled(b"new")
        );
    }

    #[tokio::test]
    async fn mem_store_rewrite_barrier_tombstones_residual_tids() {
        let store = MemChunkStore::new();
        // Old generation: value 7 at (1,1)/(1,2), value 9 at (2,1) dead
        // pre-marker, (3,1) live pre-marker
        store
            .put(&[
                row(7, 0, (1, 1), 0x1000, b"a"),
                row(7, 1, (1, 2), 0x1001, b"b"),
                row(9, 0, (2, 1), 0x1002, b"c"),
                tomb((2, 1), 0x1500),
                row(11, 0, (3, 1), 0x1003, b"d"),
            ])
            .await
            .unwrap();
        // Rewrite generation reuses (1,1) for value 7's single chunk
        store
            .put(&[row(7, 0, (1, 1), 0x3000, b"a2")])
            .await
            .unwrap();
        store
            .rewrite_barrier(0, 16500, 0x2000, 0x4000)
            .await
            .unwrap();
        // Reused TID survives at the birth version
        let v7 = store.fetch(0, 16500, 7, u64::MAX, 2).await.unwrap();
        assert_eq!(v7, assembled(b"a2"));
        // Residual live TIDs (1,2) and (3,1) tombstoned; dead (2,1) untouched
        assert_eq!(
            store.fetch(0, 16500, 11, u64::MAX, 1).await.unwrap(),
            FetchedValue::Missing
        );
        // As-of before the rewrite still resolves the old generation whole
        let old = store.fetch(0, 16500, 7, 0x1fff, 2).await.unwrap();
        assert_eq!(old, assembled(b"ab"));
        // Re-run converges: prior residuals sit past the marker, no new rows
        let before = store.mirrors.lock().unwrap()[&(0, 16500)].len();
        store
            .rewrite_barrier(0, 16500, 0x2000, 0x4000)
            .await
            .unwrap();
        let after = store.mirrors.lock().unwrap()[&(0, 16500)].len();
        assert_eq!(before, after, "barrier re-run must insert nothing");
        // Empty generation: nothing past marker, every live TID dies
        store
            .rewrite_barrier(0, 16500, 0x5000, 0x6000)
            .await
            .unwrap();
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 2).await.unwrap(),
            FetchedValue::Missing
        );
        // Missing mirror is a no-op
        store.rewrite_barrier(0, 404, 0x10, 0x20).await.unwrap();
    }

    #[tokio::test]
    async fn resolver_mirror_ops_count_and_noop_without_store() {
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(Arc::new(MemChunkStore::new()), stats.clone());
        r.put(&[row(7, 0, (1, 1), 0x1000, b"x")]).await.unwrap();
        r.truncate_mirror(0, 16500).await.unwrap();
        r.retire_mirror(0, 16500).await.unwrap();
        assert_eq!(stats.toast_mirror_truncates.load(Ordering::Relaxed), 1);
        assert_eq!(stats.toast_mirror_retires.load(Ordering::Relaxed), 1);

        let disabled = ToastResolver::disabled();
        disabled.truncate_mirror(0, 16500).await.unwrap();
        disabled.retire_mirror(0, 16500).await.unwrap();
    }

    #[test]
    fn value_ref_extends_run_only_on_dense_contiguous_file_append() {
        let f = |offset, len| Body::File(BodyRef { offset, len });
        // Dense contiguous file appends stay one compact run
        let mut v = ValueRef::new(0, f(0, 4));
        assert!(!v.push(1, f(4, 4)));
        assert!(!v.push(2, f(8, 2)));
        assert_eq!((v.run.offset, v.run.len, v.run_chunks), (0, 10, 3));
        assert!(v.tail.is_empty());
        // Non-contiguous append (another value interleaved) → tail
        assert!(v.push(3, f(20, 4)));
        assert!(!v.push(3, f(20, 4)), "re-insert replaces its entry");
        assert_eq!(v.run_chunks, 3);
        assert_eq!(v.tail.get(&3), Some(&f(20, 4)));
        // Later dense chunk still lands in tail once degraded
        v.push(4, f(24, 4));
        assert_eq!(v.tail.len(), 2);
        // Out-of-order start: empty run, tail from the get-go
        let v2 = ValueRef::new(2, f(0, 4));
        assert_eq!((v2.run_chunks, v2.run.len), (0, 0));
        assert_eq!(v2.tail.get(&2), Some(&f(0, 4)));
        // Memory bodies never extend a run
        let mut v3 = ValueRef::new(0, Body::Mem(Bytes::from_static(b"abcd")));
        v3.push(1, f(0, 4));
        assert_eq!(v3.run_chunks, 0);
        assert_eq!(v3.tail.len(), 2);
    }

    #[tokio::test]
    async fn put_row_refs_materializes_mem_and_file_bodies() {
        let tmp = tempfile::tempdir().unwrap();
        let mut w = crate::xact::spill::BodySpoolWriter::create(tmp.path(), 1, 0x40, None).unwrap();
        let store = Arc::new(MemChunkStore::new());
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(store.clone(), stats);
        let mut refs = vec![ToastRowRef {
            db_oid: 0,
            toast_relid: 16500,
            blkno: 1,
            offnum: 1,
            chunk_id: 7,
            chunk_seq: 0,
            chunk_data: Body::Mem(Bytes::from_static(b"aaaa")),
            lsn: 0x1000,
        }];
        for seq in 1..3u32 {
            let body = [b'a' + seq as u8; 4];
            refs.push(ToastRowRef {
                db_oid: 0,
                toast_relid: 16500,
                blkno: 1,
                offnum: 1 + seq as u16,
                chunk_id: 7,
                chunk_seq: seq,
                chunk_data: Body::File(w.append(&body).unwrap()),
                lsn: 0x1000 + u64::from(seq),
            });
        }
        refs.push(ToastRowRef::tombstone(&ToastDelete {
            db_oid: 0,
            toast_relid: 16500,
            blkno: 9,
            offnum: 9,
            source_lsn: 0x2000,
        }));
        w.flush().unwrap();
        r.put_row_refs(Some(w.shared().as_ref()), &refs)
            .await
            .unwrap();
        r.flush_mirror().await.unwrap();
        let got = store.fetch(0, 16500, 7, u64::MAX, 12).await.unwrap();
        assert_eq!(got, assembled(b"aaaabbbbcccc"));
        // Tombstone materializes bodiless, no spool needed
        let tomb = refs[3].materialize(None).unwrap();
        assert!(tomb.is_tombstone() && tomb.chunk_data.is_empty());
        // File body without spool is an error, not a panic
        assert!(refs[1].materialize(None).is_err());
    }

    /// Read-only backend neither stores chunks nor fills missing values
    #[tokio::test(flavor = "current_thread")]
    async fn read_only_store_reads_without_accepting_writes() {
        struct ReadOnly(MemChunkStore);

        #[async_trait]
        impl ChunkStore for ReadOnly {
            async fn fetch_many(
                &self,
                db_oid: u32,
                relid: u32,
                values: &[(u32, usize)],
                max_lsn: u64,
            ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
                self.0.fetch_many(db_oid, relid, values, max_lsn).await
            }
        }

        let inner = MemChunkStore::new();
        inner
            .put(&[ToastRow {
                db_oid: 0,
                toast_relid: 16500,
                blkno: 1,
                offnum: 1,
                chunk_id: 7,
                chunk_seq: 0,
                chunk_data: Bytes::from_static(b"body"),
                lsn: 0x1000,
            }])
            .await
            .unwrap();

        let r =
            ToastResolver::with_store(Arc::new(ReadOnly(inner)), Arc::new(EmitterStats::default()));
        assert!(!r.stores_chunks(), "nothing should collect rows for it");
        assert!(!r.fill_on_miss(), "a miss still has to be explained");
        assert_eq!(
            r.fetch_value(0, 16500, 7, u64::MAX, 4).await.unwrap(),
            Some(assembled(b"body")),
        );
        // Reject writes instead of dropping rows
        assert!(
            r.put(&[ToastRow {
                db_oid: 0,
                toast_relid: 16500,
                blkno: 2,
                offnum: 1,
                chunk_id: 8,
                chunk_seq: 0,
                chunk_data: Bytes::from_static(b"x"),
                lsn: 0x2000,
            }])
            .await
            .is_err()
        );
        r.truncate_mirror(0, 16500)
            .await
            .expect("no mirror to empty, so a TRUNCATE barrier has nothing to do");
        r.rewrite_barrier(0, 16500, 1, 2)
            .await
            .expect("no mirror to tombstone, so a rewrite barrier has nothing to do");
    }

    /// Oversized under a tiny budget: overshoots and stores, never an
    /// error, OOM, or forever-wait
    #[tokio::test(flavor = "current_thread")]
    async fn put_row_refs_oversized_slice_overshoots_under_tiny_budget() {
        let store = Arc::new(MemChunkStore::new());
        let stats = Arc::new(EmitterStats::default());
        let budget = crate::budget::MemoryBudget::new(1 << 10);
        let r = ToastResolver::with_store(store.clone(), stats).with_budget(budget.clone());
        let refs = [ToastRowRef {
            db_oid: 0,
            toast_relid: 16500,
            blkno: 1,
            offnum: 1,
            chunk_id: 7,
            chunk_seq: 0,
            chunk_data: Body::Mem(Bytes::from(vec![0u8; 2 << 10])),
            lsn: 0x1000,
        }];
        r.put_row_refs(None, &refs).await.unwrap();
        r.flush_mirror().await.unwrap();
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 2 << 10).await.unwrap(),
            assembled(&[0u8; 2 << 10])
        );
        assert_eq!(budget.overshoots_total(), 1);
        assert_eq!(budget.resident_bytes(), 0, "nothing leaked");
    }

    #[tokio::test]
    async fn resolver_disabled_fills_on_miss_no_store() {
        let r = ToastResolver::disabled();
        assert!(r.fill_on_miss());
        assert!(!r.stores_chunks());
        assert!(r.fetch_value(0, 1, 2, u64::MAX, 3).await.unwrap().is_none());
        r.put(&[row(2, 0, (1, 1), 0x1000, b"x")]).await.unwrap();
    }

    #[tokio::test]
    async fn resolver_mem_stores_and_fetches() {
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(Arc::new(MemChunkStore::new()), stats.clone());
        assert!(!r.fill_on_miss());
        assert!(r.stores_chunks());

        r.put(&[row(7, 0, (1, 1), 0x2000, b"hi"), tomb((9, 9), 0x2001)])
            .await
            .unwrap();
        assert_eq!(stats.toast_chunks_stored.load(Ordering::Relaxed), 1);
        assert_eq!(stats.toast_tombstones_stored.load(Ordering::Relaxed), 1);

        let got = r.fetch_value(0, 16500, 7, u64::MAX, 2).await.unwrap();
        assert_eq!(got, Some(assembled(b"hi")));
        assert_eq!(stats.toast_values_fetched.load(Ordering::Relaxed), 1);

        let miss = r.fetch_value(0, 16500, 404, u64::MAX, 2).await.unwrap();
        assert_eq!(miss, Some(FetchedValue::Missing));
        assert_eq!(
            stats.toast_values_fetched.load(Ordering::Relaxed),
            1,
            "miss does not count as fetched"
        );
        // Both lookups were one-value fetches, miss included
        let per_fetch = stats.toast_values_per_fetch.snapshot(1.0);
        assert_eq!((per_fetch.count, per_fetch.buckets[0].1), (2, 2));
    }

    #[tokio::test]
    async fn assembler_maps_deviations_per_miss_policy() {
        // Gap: seqs 0,2 (partial collapse can leave any subset)
        let mut asm = ChunkAssembler::new(4);
        asm.push(0, b"ab").unwrap();
        asm.push(2, b"cd").unwrap();
        assert_eq!(asm.finish(), FetchedValue::Mismatch { got: 4 });
        // Dense but short
        let mut asm = ChunkAssembler::new(4);
        asm.push(0, b"ab").unwrap();
        assert_eq!(asm.finish(), FetchedValue::Mismatch { got: 2 });
        // Overrun stops copying, reports full got
        let mut asm = ChunkAssembler::new(3);
        asm.push(0, b"ab").unwrap();
        asm.push(1, b"cd").unwrap();
        assert_eq!(asm.finish(), FetchedValue::Mismatch { got: 4 });
        // Disorder / duplicate is a contract error, not an outcome
        let mut asm = ChunkAssembler::new(4);
        asm.push(1, b"cd").unwrap();
        assert!(asm.push(0, b"ab").is_err());
        let mut asm = ChunkAssembler::new(4);
        asm.push(0, b"ab").unwrap();
        assert!(asm.push(0, b"ab").is_err());
        // Empty is Missing
        assert_eq!(ChunkAssembler::new(4).finish(), FetchedValue::Missing);
        // Exact assembles
        let mut asm = ChunkAssembler::new(4);
        asm.push(0, b"ab").unwrap();
        asm.push(1, b"cd").unwrap();
        assert_eq!(asm.finish(), assembled(b"abcd"));
    }

    /// Fanning one batch across slots spends N part commits to move the
    /// bytes of one
    #[tokio::test]
    async fn one_sealed_batch_is_one_insert() {
        let store = Arc::new(MemChunkStore::new());
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(store.clone(), stats.clone());
        let rows: Vec<ToastRow> = (0..64u32)
            .map(|i| row(7, i, (1, 1 + i as u16), 0x1000 + u64::from(i), b"aa"))
            .collect();

        r.put(&rows).await.unwrap();

        assert_eq!(
            stats.toast_chunk_puts.load(Ordering::Relaxed),
            1,
            "a batch that fits one seal must cost exactly one INSERT",
        );
        assert_eq!(stats.toast_chunks_stored.load(Ordering::Relaxed), 64);
    }

    /// A restore is often one relid, so slots must not be keyed on it
    #[tokio::test]
    async fn chunk_store_slots_are_concurrent_for_one_relid() {
        let store = ClickHouseChunkStore::new(fixed(EmitterConfig {
            inserter_pool_size: 4,
            ..EmitterConfig::default()
        }));
        assert_eq!(store.states.len(), 4);

        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(store.slot().await);
        }
        assert_eq!(held.len(), 4, "every slot handed out without blocking");
        drop(held);

        let pinned = 16505usize % store.states.len();
        let a = store.slot_for(16505).await;
        assert!(
            store.states[pinned].try_lock().is_err(),
            "slot_for must pin a relid to one slot",
        );
        drop(a);
    }

    fn mirror_ref(seq: u32, body: &'static [u8]) -> [ToastRowRef; 1] {
        [ToastRowRef {
            db_oid: 0,
            toast_relid: 16500,
            blkno: 1,
            offnum: 1 + seq as u16,
            chunk_id: 7,
            chunk_seq: seq,
            chunk_data: Body::Mem(Bytes::from_static(body)),
            lsn: 0x1000 + u64::from(seq),
        }]
    }

    #[tokio::test]
    async fn mirror_rows_batch_across_commits_until_a_trigger() {
        let store = Arc::new(MemChunkStore::new());
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(store.clone(), stats.clone());
        let one = |seq| mirror_ref(seq, b"ab");
        for seq in 0..5 {
            r.put_row_refs(None, &one(seq)).await.unwrap();
        }
        assert_eq!(
            stats.toast_chunk_puts.load(Ordering::Relaxed),
            0,
            "five commits well under the limit issue no INSERT"
        );

        assert!(
            r.fetch_values(0, 16500, &[(7, 10)], u64::MAX)
                .await
                .unwrap()
                .is_some(),
            "a store read must see the rows buffered before it"
        );
        assert_eq!(
            stats.toast_chunk_puts.load(Ordering::Relaxed),
            1,
            "the read flushed all five as one INSERT"
        );
        assert_eq!(
            store.fetch(0, 16500, 7, u64::MAX, 10).await.unwrap(),
            assembled(&b"ab".repeat(5))
        );

        r.put_row_refs(None, &one(5)).await.unwrap();
        r.flush_mirror().await.unwrap();
        assert_eq!(
            stats.toast_chunk_puts.load(Ordering::Relaxed),
            2,
            "the floor flush drains the tail"
        );
        r.flush_mirror().await.unwrap();
        assert_eq!(
            stats.toast_chunk_puts.load(Ordering::Relaxed),
            2,
            "flushing an empty buffer issues nothing"
        );
    }

    /// During migration, reads can use a different store from writes
    struct WriteOnly(MemChunkStore);

    #[async_trait]
    impl ChunkStore for WriteOnly {
        fn accepts_writes(&self) -> bool {
            true
        }

        fn reads_own_writes(&self) -> bool {
            false
        }

        async fn put(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
            self.0.put(rows).await
        }

        async fn fetch_many(
            &self,
            db_oid: u32,
            toast_relid: u32,
            values: &[(u32, usize)],
            max_lsn: u64,
        ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
            self.0
                .fetch_many(db_oid, toast_relid, values, max_lsn)
                .await
        }
    }

    #[tokio::test]
    async fn reads_flush_only_rows_they_could_see() {
        let stats = Arc::new(EmitterStats::default());
        let store = Arc::new(MemChunkStore::new());
        let mirrors = [(0, 16500), (0, 16501), (1, 16500)].map(|(db_oid, toast_relid)| ToastRow {
            db_oid,
            toast_relid,
            blkno: 0,
            offnum: 1,
            chunk_id: 99,
            chunk_seq: 0,
            chunk_data: Bytes::from_static(b"x"),
            lsn: 1,
        });
        store.put(&mirrors).await.unwrap();
        let r = ToastResolver::with_store(store, stats.clone());
        let puts = || stats.toast_chunk_puts.load(Ordering::Relaxed);
        r.put_row_refs(None, &mirror_ref(0, b"ab")).await.unwrap();
        for (db, rel, id) in [(0, 16500, 8), (0, 16501, 7), (1, 16500, 7)] {
            r.fetch_values(db, rel, &[(id, 2)], u64::MAX).await.unwrap();
        }
        assert_eq!(
            puts(),
            0,
            "reads for a different value, table or database leave writes queued"
        );

        let death = ToastRowRef::tombstone(&ToastDelete {
            db_oid: 0,
            toast_relid: 16500,
            blkno: 9,
            offnum: 1,
            source_lsn: 0x2000,
        });
        r.put_row_refs(None, &[death]).await.unwrap();
        r.fetch_values(0, 16501, &[(8, 2)], u64::MAX).await.unwrap();
        assert_eq!(puts(), 0);
        r.fetch_values(0, 16500, &[(8, 2)], u64::MAX).await.unwrap();
        assert_eq!(
            puts(),
            1,
            "reading a TOAST table with a pending delete flushes writes"
        );
        r.put_row_refs(None, &mirror_ref(1, b"cd")).await.unwrap();
        r.fetch_values(0, 16500, &[(8, 2)], u64::MAX).await.unwrap();
        assert_eq!(puts(), 1, "the earlier flush cleared the pending delete");

        let write_only = WriteOnly(MemChunkStore::new());
        write_only.put(&mirrors).await.unwrap();
        let r = ToastResolver::with_store(Arc::new(write_only), stats.clone());
        assert!(r.stores_chunks() && !r.reads_own_chunks());
        r.put_row_refs(None, &mirror_ref(0, b"ab")).await.unwrap();
        r.fetch_values(0, 16500, &[(7, 2)], u64::MAX).await.unwrap();
        assert_eq!(puts(), 1, "reads from a separate store leave writes queued");
    }

    #[tokio::test]
    async fn speculative_reads_leave_mirror_rows_pending() {
        let store = Arc::new(MemChunkStore::new());
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(store.clone(), stats.clone())
            .with_budget(crate::budget::MemoryBudget::new(1 << 20))
            .with_read_ahead();
        r.put_row_refs(None, &mirror_ref(0, b"ab")).await.unwrap();
        r.read_ahead(
            0,
            ToastPointer {
                va_rawsize: VARHDRSZ + 2,
                va_extinfo: 2,
                va_valueid: 7,
                va_toastrelid: 16500,
            },
            0x2000,
        );
        // Store read misses within same poll on current_thread runtime
        while stats.toast_values_read_ahead.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 0);
        assert_eq!(
            r.fetch_value(0, 16500, 7, 0x2000, 2).await.unwrap(),
            Some(assembled(b"ab")),
            "foreground read flushes first"
        );
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn leaf_held_by_pending_rows_flushes_instead_of_waiting() {
        const BODY: &[u8] = &[0u8; 768];
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(Arc::new(MemChunkStore::new()), stats.clone())
            .with_budget(crate::budget::MemoryBudget::new(1024));
        r.put_row_refs(None, &mirror_ref(0, BODY)).await.unwrap();
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 0);
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            r.put_row_refs(None, &mirror_ref(1, BODY)),
        )
        .await
        .expect("leaf acquire waited on pending rows")
        .unwrap();
        assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn failed_mirror_flush_stays_failed_and_keeps_rows() {
        let store = Arc::new(GatedStore {
            fail: true,
            ..GatedStore::new()
        });
        store.permits.add_permits(8);
        let budget = crate::budget::MemoryBudget::new(1 << 20);
        let r =
            ToastResolver::with_store(store.clone(), Arc::default()).with_budget(budget.clone());
        r.put_row_refs(None, &mirror_ref(0, b"ab")).await.unwrap();
        let held = budget.resident_bytes();
        assert!(held > 0);
        assert!(r.flush_mirror().await.is_err());
        assert!(r.flush_mirror().await.is_err());
        let puts = store.puts_started.load(Ordering::Relaxed);
        assert_eq!(puts, 1, "no retry after failure");
        assert_eq!(budget.resident_bytes(), held, "rows outlive failed INSERT");
    }

    #[tokio::test]
    async fn put_batched_preserves_order_across_slices() {
        let store = Arc::new(MemChunkStore::new());
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(store.clone(), stats);
        // offnum is u16 and the seal exceeds it; carry into blkno
        let rows: Vec<ToastRow> = (0..CHUNK_PUT_BATCH as u32 + 3)
            .map(|i| {
                let tid = (1 + i / 1000, 1 + (i % 1000) as u16);
                row(7, i, tid, 0x1000 + u64::from(i), b"aa")
            })
            .collect();
        r.put_batched(&rows).await.unwrap();
        let expected = 2 * rows.len();
        let got = store.fetch(0, 16500, 7, u64::MAX, expected).await.unwrap();
        assert_eq!(
            got,
            assembled(&b"aa".repeat(rows.len())),
            "all slices landed, in order"
        );
    }

    #[test]
    fn toast_config_keeps_connections_independent_of_inserters() {
        let cfg = EmitterConfig::from_toml_str(
            "[ch]\ninserter_pool_size = 8\n[toast]\nconnections = 2\n",
        )
        .unwrap();
        assert_eq!(cfg.inserter_pool_size, 8);
        assert_eq!(ClickHouseChunkStore::new(fixed(cfg)).states.len(), 2);
        for key in ["put_batch_rows", "put_batch_bytes", "connections"] {
            assert!(
                EmitterConfig::from_toml_str(&format!("[toast]\n{key} = 0\n")).is_err(),
                "{key} must reject zero"
            );
        }
    }

    #[tokio::test]
    async fn configured_put_limits_preserve_materialized_and_referenced_rows() {
        let refs: Vec<_> = (0..7)
            .map(|seq| ToastRowRef {
                db_oid: 0,
                toast_relid: 16500,
                blkno: 1,
                offnum: 1 + seq as u16,
                chunk_id: 7,
                chunk_seq: seq,
                chunk_data: Body::Mem(Bytes::from_static(b"ab")),
                lsn: 0x1000 + u64::from(seq),
            })
            .collect();
        for (rows, bytes, puts) in [(3, 1024, 3), (100, 3, 4)] {
            let cfg = EmitterConfig::from_toml_str(&format!(
                "[toast]\nput_batch_rows = {rows}\nput_batch_bytes = {bytes}\n"
            ))
            .unwrap();
            for referenced in [false, true] {
                let store = Arc::new(MemChunkStore::new());
                let stats = Arc::new(EmitterStats::default());
                let mut resolver = ToastResolver::from_config(fixed(cfg.clone()), stats.clone());
                resolver.store = Some(store.clone());
                if referenced {
                    resolver.put_row_refs(None, &refs).await.unwrap();
                } else {
                    let rows: Vec<_> = refs.iter().map(|r| r.materialize(None).unwrap()).collect();
                    resolver.put_batched(&rows).await.unwrap();
                }
                resolver.flush_mirror().await.unwrap();
                assert_eq!(stats.toast_chunk_puts.load(Ordering::Relaxed), puts);
                assert_eq!(
                    store.fetch(0, 16500, 7, u64::MAX, 14).await.unwrap(),
                    assembled(&b"ab".repeat(7))
                );
            }
        }
    }

    #[test]
    fn chunk_id_index_stays_selective_at_the_widths_reads_use() {
        let effective = |fp: f64, n: i32| 1.0 - (1.0 - fp).powi(n);

        assert!(effective(0.025, FETCH_QUERY_IDS as i32) > 0.9);
        assert!((effective(0.025, 33) - 0.566).abs() < 0.01);

        for n in [1, 8, 33, FETCH_QUERY_IDS as i32] {
            let e = effective(CHUNK_ID_INDEX_FP, n);
            assert!(
                e < 0.15,
                "fp {CHUNK_ID_INDEX_FP} admits {e:.3} of granules at {n} ids",
            );
        }
    }

    #[test]
    fn mirror_names_parse_back() {
        assert_eq!(
            parse_mirror_name(&mirror_table_name(5, 16401)),
            Some((5, 16401))
        );
        for bad in ["t", "pg_toast_5", "pg_toast_x_1", "pg_toast_1_y"] {
            assert_eq!(parse_mirror_name(bad), None, "{bad}");
        }
    }

    #[test]
    fn ch_store_renders_toast_schema_and_sql() {
        let cfg = EmitterConfig {
            conn: InstanceConfig {
                database: "wh".into(),
                ..Default::default()
            },
            ..Default::default()
        };
        let store = ClickHouseChunkStore::new(fixed(cfg));

        assert_eq!(store.toast_table(5, 16500), "`wh`.`pg_toast_5_16500`");

        assert_eq!(
            store.create_sql(5, 16500),
            "CREATE TABLE IF NOT EXISTS `wh`.`pg_toast_5_16500` (\n  \
             `blkno` UInt32,\n  `offnum` UInt16,\n  `chunk_id` UInt32,\n  `chunk_seq` UInt32,\n  \
             `chunk_data` String,\n  `_lsn` UInt64,\n  `_is_deleted` UInt8,\n  \
             INDEX `idx_chunk_id` `chunk_id` \
             TYPE bloom_filter(0.000001) GRANULARITY 1\n\
             ) ENGINE = ReplacingMergeTree(`_lsn`, `_is_deleted`)\nORDER BY (`blkno`, `offnum`)"
        );

        assert_eq!(
            store.insert_sql(5, 16500),
            "INSERT INTO `wh`.`pg_toast_5_16500` \
             (`blkno`, `offnum`, `chunk_id`, `chunk_seq`, `chunk_data`, `_lsn`, `_is_deleted`) \
             FORMAT Native"
        );

        assert_eq!(
            store.truncate_sql(5, 16500),
            "TRUNCATE TABLE IF EXISTS `wh`.`pg_toast_5_16500`"
        );

        assert_eq!(
            store.rewrite_barrier_sql(5, 16500, 0x2000, 0x4000),
            "INSERT INTO `wh`.`pg_toast_5_16500` (`blkno`, `offnum`, `chunk_id`, `chunk_seq`, \
             `chunk_data`, `_lsn`, `_is_deleted`)\n\
             SELECT `blkno`, `offnum`, 0, 0, '', 16384, 1\n\
             FROM `wh`.`pg_toast_5_16500`\n\
             GROUP BY `blkno`, `offnum`\n\
             HAVING max(`_lsn`) <= 8192 AND argMax(`_is_deleted`, `_lsn`) = 0"
        );

        assert_eq!(
            store.fetch_sql(5, 16500, &[7, 9], 0x2000),
            "SELECT `chunk_id`, `chunk_seq`, \
             argMax(`chunk_data`, (`ver`, `blkno`, `offnum`)) AS `chunk_data`\n\
             FROM (\n  \
             SELECT `blkno`, `offnum`,\n         \
             argMax(`chunk_id`, `_lsn`) AS `chunk_id`,\n         \
             argMax(`chunk_seq`, `_lsn`) AS `chunk_seq`,\n         \
             argMax(`chunk_data`, `_lsn`) AS `chunk_data`,\n         \
             max(`_lsn`) AS `ver`,\n         \
             argMax(`_is_deleted`, `_lsn`) AS `dead`\n  \
             FROM `wh`.`pg_toast_5_16500`\n  \
             WHERE `_lsn` <= 8192\n    \
             AND (`blkno`, `offnum`) IN (\n      \
             SELECT `blkno`, `offnum` FROM `wh`.`pg_toast_5_16500`\n      \
             WHERE `chunk_id` IN (7, 9) AND `_lsn` <= 8192)\n  \
             GROUP BY `blkno`, `offnum`\n\
             )\n\
             WHERE `chunk_id` IN (7, 9) AND `dead` = 0\n\
             GROUP BY `chunk_id`, `chunk_seq`\n\
             ORDER BY `chunk_id`, `chunk_seq`"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reads_ahead_stay_bounded_while_reads_stall() {
        use crate::toast::read_ahead::{AHEAD_QUEUE, AHEAD_READS};
        let store = Arc::new(GatedStore::new());
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(store.clone(), stats.clone())
            .with_budget(crate::budget::MemoryBudget::with_leaf_reserve(
                1 << 30,
                64 << 20,
            ))
            .with_read_ahead();
        let tasks = || {
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks()
        };
        let idle = tasks();
        for id in 1..=10_000 {
            r.read_ahead(
                0,
                ToastPointer {
                    va_rawsize: VARHDRSZ + 1,
                    va_extinfo: 1,
                    va_valueid: id,
                    va_toastrelid: 16500,
                },
                0x100,
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(tasks(), idle + AHEAD_READS + AHEAD_QUEUE);
        assert_eq!(
            stats.toast_values_read_ahead.load(Ordering::Relaxed),
            AHEAD_READS as u64
        );
        store
            .permits
            .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
        let fetched = || stats.toast_values_fetched.load(Ordering::Relaxed);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while tasks() > idle || fetched() < (AHEAD_READS + AHEAD_QUEUE) as u64 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("queued reads finish");
        assert_eq!(fetched(), (AHEAD_READS + AHEAD_QUEUE) as u64);
        assert_eq!(
            stats.toast_value_fetch_batches.load(Ordering::Relaxed),
            fetched()
        );
        assert_eq!(
            stats.toast_values_read_ahead.load(Ordering::Relaxed),
            fetched()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn foreground_admission_reclaims_completed_and_blocked_reads() {
        // Each read reserves 3.5 KiB and retains 2 KiB, so two retained reads
        // leave less than one reservation of 7 KiB admission
        let pointer = |id| ToastPointer {
            va_rawsize: VARHDRSZ + 1024,
            va_extinfo: 1024,
            va_valueid: id,
            va_toastrelid: 16500,
        };
        for blocked in [false, true] {
            let budget = crate::budget::MemoryBudget::with_leaf_reserve(9216, 2048);
            let stats = Arc::new(EmitterStats::default());
            let store = GatedStore::new();
            if !blocked {
                store
                    .permits
                    .add_permits(tokio::sync::Semaphore::MAX_PERMITS);
            }
            let resolver = ToastResolver::with_store(Arc::new(store), stats.clone())
                .with_budget(budget.clone())
                .with_read_ahead();
            for id in 1..=2 {
                resolver.read_ahead(0, pointer(id), 1);
            }
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while stats.toast_values_read_ahead.load(Ordering::Relaxed) != 2
                    || !blocked && stats.toast_values_fetched.load(Ordering::Relaxed) != 2
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert!(budget.resident_bytes() > 0);
            let next = pointer(3);
            resolver.read_ahead(0, next, 2);
            assert!(
                resolver.pending().unwrap().take(0, &next, 2).is_none(),
                "unconsumed slots exhaust admission"
            );
            let leaf = budget.acquire(2048).await;
            let foreground =
                tokio::time::timeout(std::time::Duration::from_secs(1), budget.admit(7168))
                    .await
                    .expect("foreground reclaims speculative admission");
            assert_eq!(budget.resident_bytes(), budget.total() as u64);
            assert_eq!(budget.overshoots_total(), 0);
            drop(foreground);
            drop(leaf);
            assert_eq!(budget.resident_bytes(), 0);
            assert!(budget.peak_bytes() <= budget.total() as u64);
            resolver.read_ahead(0, next, 2);
            tokio::time::timeout(std::time::Duration::from_secs(1), async {
                while stats.toast_values_read_ahead.load(Ordering::Relaxed) != 3 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("read ahead resumes after foreground reclaim");
            assert!(resolver.pending().unwrap().take(0, &next, 2).is_some());
        }
    }

    struct Coalescing {
        body: Vec<u8>,
        gate: tokio::sync::Semaphore,
        replayed: AtomicU64,
        refuse: bool,
        batches: std::sync::Mutex<Vec<Vec<(u32, u64)>>>,
    }

    #[async_trait]
    impl ChunkStore for Coalescing {
        async fn fetch_many(
            &self,
            _: u32,
            _: u32,
            values: &[(u32, usize)],
            _: u64,
        ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
            self.gate.acquire().await.unwrap().forget();
            if self.refuse && values.len() > 1 {
                return Err(ChunkStoreError::Shadow("refused".into()));
            }
            Ok(values.iter().map(|_| assembled(&self.body)).collect())
        }
        fn mixed_bounds(&self) -> bool {
            true
        }
        async fn replayed_through(&self) -> Option<u64> {
            tokio::task::yield_now().await;
            Some(self.replayed.load(Ordering::Relaxed))
        }
        async fn fetch_bounded(
            &self,
            db_oid: u32,
            toast_relid: u32,
            values: &[(u32, usize, u64)],
        ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
            self.batches
                .lock()
                .unwrap()
                .push(values.iter().map(|v| (v.0, v.2)).collect());
            let ids: Vec<(u32, usize)> = values.iter().map(|v| (v.0, v.1)).collect();
            self.fetch_many(db_oid, toast_relid, &ids, 0).await
        }
    }

    fn coalescing(refuse: bool) -> (Arc<Coalescing>, ToastResolver, Vec<u8>) {
        let mut body = 0x5000_0001u32.to_le_bytes().to_vec();
        body.extend_from_slice(&64u32.to_le_bytes());
        body.extend_from_slice(&[1; 64]);
        let store = Arc::new(Coalescing {
            body: body.clone(),
            gate: tokio::sync::Semaphore::new(0),
            replayed: AtomicU64::new(120),
            refuse,
            batches: std::sync::Mutex::default(),
        });
        let r = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()))
            .with_budget(crate::budget::MemoryBudget::with_leaf_reserve(
                8 << 20,
                32 << 10,
            ))
            .with_read_ahead();
        (store, r, body)
    }

    fn coalesced_pointer(body: &[u8], id: u32) -> ToastPointer {
        ToastPointer {
            va_rawsize: body.len() as i32 + VARHDRSZ,
            va_extinfo: body.len() as u32,
            va_valueid: id,
            va_toastrelid: 16500,
        }
    }

    async fn settle_reads() {
        for _ in 0..256 {
            tokio::task::yield_now().await;
        }
    }

    #[test]
    fn batch_fits_one_request_and_a_reservation() {
        let request = |value_id: u32, size| AheadRequest {
            token: value_id.into(),
            value_id,
            size,
            lsn: 100,
            started: Arc::default(),
            tx: tokio::sync::oneshot::channel().0,
        };
        let big = FETCH_REQUEST_BYTES / 2;
        let roomy = AheadFetch::new(crate::budget::MemoryBudget::new(4 * FETCH_REQUEST_BYTES));
        for id in 1..=3 {
            roomy.push((0, 1), request(id, big));
        }
        let (batch, held) = roomy.take((0, 1), 100).unwrap();
        let ids: Vec<u32> = batch.iter().map(|r| r.value_id).collect();
        assert_eq!(ids, vec![1, 2]);
        assert_eq!(held.bytes(), 2 * big as u64);
        assert!(roomy.withdraw((0, 1), 3).is_some());
        let tight = AheadFetch::new(crate::budget::MemoryBudget::new(big - 1));
        tight.push((0, 1), request(1, big));
        assert!(tight.take((0, 1), 100).is_none());
        assert!(tight.withdraw((0, 1), 1).is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn refused_batch_falls_back_to_reads_alone() {
        let (store, r, body) = coalescing(true);
        let pointer = |id: u32| coalesced_pointer(&body, id);
        store.gate.add_permits(1024);
        for id in 1..=4 {
            r.read_ahead(0, pointer(id), 100 + id as u64);
        }
        settle_reads().await;
        for id in 1..=4 {
            let slot = r.pending().unwrap().take(0, &pointer(id), 100 + id as u64);
            assert!(slot.unwrap().take().await.is_some());
        }
        let sizes: Vec<usize> = store.batches.lock().unwrap().iter().map(Vec::len).collect();
        assert_eq!(sizes, vec![4, 1, 1, 1, 1]);
        let cached = r
            .coalesce
            .as_ref()
            .unwrap()
            .replayed
            .load(Ordering::Acquire);
        assert_eq!(cached, 0);
    }

    /// Reads past replay hold every slot while a batched reader waits on one
    async fn read_behind_busy_slots(refuse: bool) -> Vec<usize> {
        let (store, r, body) = coalescing(refuse);
        let pointer = |id: u32| coalesced_pointer(&body, id);
        let total = crate::ops::bridge::MAX_BRIDGE_WORKERS as u32 + 1;
        let lsn = |id: u32| if id + 1 >= total { 100 } else { 200 } + id as u64;
        for id in 1..=total {
            r.read_ahead(0, pointer(id), lsn(id));
        }
        settle_reads().await;
        let free = r.coalesce.as_ref().unwrap().slots.available_permits();
        assert_eq!(free, 0);
        store.gate.add_permits(1024);
        settle_reads().await;
        for id in 1..=total {
            let slot = r.pending().unwrap().take(0, &pointer(id), lsn(id));
            assert!(slot.unwrap().take().await.is_some());
        }
        let batches = store.batches.lock().unwrap();
        batches.iter().map(Vec::len).collect()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reader_waiting_for_a_slot_takes_its_batched_value() {
        let sizes = read_behind_busy_slots(false).await;
        assert_eq!(sizes.iter().filter(|&&n| n == 2).count(), 1);
        assert_eq!(sizes.len(), crate::ops::bridge::MAX_BRIDGE_WORKERS);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reader_waiting_for_a_slot_reads_alone_once_its_batch_fails() {
        let sizes = read_behind_busy_slots(true).await;
        assert_eq!(sizes.iter().filter(|&&n| n == 2).count(), 1);
        assert_eq!(sizes.len(), crate::ops::bridge::MAX_BRIDGE_WORKERS + 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn shared_fetch_keeps_reservation_of_dropped_reader() {
        let (store, r, body) = coalescing(false);
        let pointer = |id: u32| coalesced_pointer(&body, id);
        let budget = r.budget().unwrap().clone();
        for id in 1..=2 {
            r.read_ahead(0, pointer(id), 100 + id as u64);
        }
        settle_reads().await;
        assert_eq!(
            *store.batches.lock().unwrap(),
            vec![vec![(1, 101), (2, 102)]]
        );
        let both = budget.resident_bytes();
        drop(r.pending().unwrap().take(0, &pointer(2), 102));
        settle_reads().await;
        let one = budget.resident_bytes();
        assert_eq!(2 * one - both, 2 * body.len() as u64);
        store.gate.add_permits(1);
        let slot = r.pending().unwrap().take(0, &pointer(1), 101);
        let ReadValue { value, permit } = slot.unwrap().take().await.expect("value read");
        assert_eq!(value, build::bytes(&body));
        drop(permit);
        assert_eq!(budget.resident_bytes(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn batch_stops_once_every_read_is_dropped() {
        let (store, r, body) = coalescing(false);
        for id in 1..=12u32 {
            r.read_ahead(0, coalesced_pointer(&body, id), 100 + id as u64);
        }
        settle_reads().await;
        assert!(!store.batches.lock().unwrap().is_empty());
        r.pending().unwrap().clear();
        settle_reads().await;
        let free = r.coalesce.as_ref().unwrap().slots.available_permits();
        assert_eq!(free, crate::ops::bridge::MAX_BRIDGE_WORKERS);
        assert_eq!(r.budget().unwrap().resident_bytes(), 0);
        assert_eq!(store.gate.available_permits(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn store_without_replay_position_reads_each_value_alone() {
        struct Blind(std::sync::Mutex<Vec<usize>>);
        #[async_trait]
        impl ChunkStore for Blind {
            async fn fetch_many(
                &self,
                _: u32,
                _: u32,
                values: &[(u32, usize)],
                _: u64,
            ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
                self.0.lock().unwrap().push(values.len());
                Err(ChunkStoreError::Shadow("down".into()))
            }
            fn mixed_bounds(&self) -> bool {
                true
            }
        }
        let store = Arc::new(Blind(std::sync::Mutex::default()));
        let r = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()))
            .with_budget(crate::budget::MemoryBudget::with_leaf_reserve(
                8 << 20,
                32 << 10,
            ))
            .with_read_ahead();
        let pointer = |id: u32| coalesced_pointer(&[0; 72], id);
        for id in 1..=3 {
            r.read_ahead(0, pointer(id), 100 + id as u64);
        }
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert_eq!(*store.0.lock().unwrap(), vec![1, 1, 1]);
        for id in 1..=3 {
            let slot = r.pending().unwrap().take(0, &pointer(id), 100 + id as u64);
            assert!(slot.unwrap().take().await.is_none());
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replayed_reads_share_round_trips_and_later_reads_go_alone() {
        let (store, r, body) = coalescing(false);
        let pointer = |id: u32| coalesced_pointer(&body, id);
        let lsn = |id: u32| {
            if id > 20 {
                100 + id as u64
            } else {
                100 + id as u64 / 2
            }
        };
        let total = 24u32;
        for id in 1..=total {
            r.read_ahead(0, pointer(id), lsn(id));
        }
        settle_reads().await;
        store.gate.add_permits(1024);
        settle_reads().await;
        for id in 1..=total {
            let slot = r.pending().unwrap().take(0, &pointer(id), lsn(id));
            let ReadValue { value, .. } = slot.unwrap().take().await.expect("value read");
            assert_eq!(value, build::bytes(&body));
        }
        let batches = store.batches.lock().unwrap();
        let shared: Vec<&Vec<(u32, u64)>> = batches.iter().filter(|b| b.len() > 1).collect();
        assert!(!shared.is_empty());
        assert!(shared.iter().all(|b| b.len() <= AHEAD_BATCH));
        assert!(shared.iter().copied().flatten().all(|&(_, at)| at <= 120));
        let mut seen: Vec<(u32, u64)> = batches.iter().flatten().copied().collect();
        seen.sort_unstable();
        let want: Vec<(u32, u64)> = (1..=total).map(|id| (id, lsn(id))).collect();
        assert_eq!(seen, want);
    }

    /// Reader stuck on a replay probe while another reader's batch takes its value
    async fn batched_while_probing(refuse: bool) -> Vec<Vec<u32>> {
        struct SlowProbe {
            body: Vec<u8>,
            refuse: bool,
            probes: AtomicUsize,
            probe_gate: tokio::sync::Semaphore,
            batches: std::sync::Mutex<Vec<Vec<u32>>>,
        }
        #[async_trait]
        impl ChunkStore for SlowProbe {
            async fn fetch_many(
                &self,
                _: u32,
                _: u32,
                values: &[(u32, usize)],
                _: u64,
            ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
                Ok(values.iter().map(|_| assembled(&self.body)).collect())
            }
            fn mixed_bounds(&self) -> bool {
                true
            }
            async fn replayed_through(&self) -> Option<u64> {
                if self.probes.fetch_add(1, Ordering::Relaxed) == 0 {
                    self.probe_gate.acquire().await.unwrap().forget();
                }
                Some(120)
            }
            async fn fetch_bounded(
                &self,
                db_oid: u32,
                toast_relid: u32,
                values: &[(u32, usize, u64)],
            ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
                self.batches
                    .lock()
                    .unwrap()
                    .push(values.iter().map(|v| v.0).collect());
                if self.refuse && values.len() > 1 {
                    return Err(ChunkStoreError::Shadow("refused".into()));
                }
                let ids: Vec<(u32, usize)> = values.iter().map(|v| (v.0, v.1)).collect();
                self.fetch_many(db_oid, toast_relid, &ids, 0).await
            }
        }
        let mut body = 0x5000_0001u32.to_le_bytes().to_vec();
        body.extend_from_slice(&64u32.to_le_bytes());
        body.extend_from_slice(&[1; 64]);
        let store = Arc::new(SlowProbe {
            body: body.clone(),
            refuse,
            probes: AtomicUsize::new(0),
            probe_gate: tokio::sync::Semaphore::new(0),
            batches: std::sync::Mutex::default(),
        });
        let r = ToastResolver::with_store(store.clone(), Arc::new(EmitterStats::default()))
            .with_budget(crate::budget::MemoryBudget::with_leaf_reserve(
                8 << 20,
                32 << 10,
            ))
            .with_read_ahead();
        let pointer = |id: u32| coalesced_pointer(&body, id);
        r.read_ahead(0, pointer(1), 101);
        settle_reads().await;
        r.read_ahead(0, pointer(2), 102);
        settle_reads().await;
        assert_eq!(store.batches.lock().unwrap()[0], vec![1, 2]);
        let slot = r.pending().unwrap().take(0, &pointer(1), 101).unwrap();
        let planned =
            tokio::time::timeout(std::time::Duration::from_millis(200), slot.take()).await;
        store.probe_gate.add_permits(1);
        let value = planned.expect("planning waits on reader's replay probe");
        assert_eq!(value.unwrap().value, build::bytes(&body));
        store.batches.lock().unwrap().clone()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn batched_value_reaches_planning_while_its_reader_probes_replay() {
        assert_eq!(batched_while_probing(false).await, vec![vec![1, 2]]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reader_probing_replay_reads_alone_once_its_batch_fails() {
        assert_eq!(
            batched_while_probing(true).await,
            vec![vec![1, 2], vec![1], vec![2]]
        );
    }

    /// Values read ahead hold their stored bytes, whatever their type renders to
    #[tokio::test(flavor = "current_thread")]
    async fn read_ahead_holds_stored_bytes() {
        struct Store(Vec<u8>);
        #[async_trait]
        impl ChunkStore for Store {
            async fn fetch_many(
                &self,
                _: u32,
                _: u32,
                values: &[(u32, usize)],
                _: u64,
            ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
                Ok(values.iter().map(|_| assembled(&self.0)).collect())
            }
        }
        let mut body = 0x5000_0001u32.to_le_bytes().to_vec();
        body.extend_from_slice(&4096u32.to_le_bytes());
        body.extend_from_slice(&[1; 4096]);
        let p = ToastPointer {
            va_rawsize: body.len() as i32 + VARHDRSZ,
            va_extinfo: body.len() as u32,
            va_valueid: 1,
            va_toastrelid: 16500,
        };
        let budget = crate::budget::MemoryBudget::with_leaf_reserve(1 << 20, 32 << 10);
        let r = ToastResolver::with_store(
            Arc::new(Store(body.clone())),
            Arc::new(EmitterStats::default()),
        )
        .with_budget(budget.clone())
        .with_read_ahead();
        r.read_ahead(0, p, 1);
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let slot = r.pending().unwrap().take(0, &p, 1);
        let ReadValue { value, permit } = slot.unwrap().take().await.expect("read fits");
        assert_eq!(value, build::bytes(&body));
        assert!(permit.bytes() >= body.len() as u64);
        drop(permit);
        assert_eq!(budget.resident_bytes(), 0);
    }

    /// Value decompressing past its fetch permit tops the permit up, or drops
    /// the read when the budget cannot cover it
    #[tokio::test(flavor = "current_thread")]
    async fn read_ahead_tops_up_permit_for_decompressed_value() {
        struct Store(Vec<u8>);
        #[async_trait]
        impl ChunkStore for Store {
            async fn fetch_many(
                &self,
                _: u32,
                _: u32,
                values: &[(u32, usize)],
                _: u64,
            ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
                Ok(values.iter().map(|_| assembled(&self.0)).collect())
            }
        }
        let raw = vec![b'a'; 64 << 10];
        let mut stored = (raw.len() as u32 | (1 << VARLENA_EXTSIZE_BITS))
            .to_le_bytes()
            .to_vec();
        stored.extend(lz4::block::compress(&raw, None, false).unwrap());
        let p = ToastPointer {
            va_rawsize: raw.len() as i32 + VARHDRSZ,
            va_extinfo: stored.len() as u32 | (1 << VARLENA_EXTSIZE_BITS),
            va_valueid: 1,
            va_toastrelid: 16500,
        };
        let read = async |total: usize| {
            let r = ToastResolver::with_store(
                Arc::new(Store(stored.clone())),
                Arc::new(EmitterStats::default()),
            )
            .with_budget(crate::budget::MemoryBudget::new(total))
            .with_read_ahead();
            r.read_ahead(0, p, 1);
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            let slot = r.pending().unwrap().take(0, &p, 1).expect("read reserved");
            slot.take().await
        };
        let ReadValue { value, permit } = read(1 << 20).await.expect("budget covers top-up");
        assert_eq!(value, build::bytes(&raw));
        assert_eq!(permit.bytes(), retained_bytes(raw.len(), &p));
        assert!(read(100_000).await.is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropping_read_ahead_cancels_blocked_reads() {
        let stats = Arc::new(EmitterStats::default());
        let r = ToastResolver::with_store(Arc::new(GatedStore::new()), stats.clone())
            .with_budget(crate::budget::MemoryBudget::with_leaf_reserve(
                1 << 20,
                64 << 10,
            ))
            .with_read_ahead();
        r.read_ahead(
            0,
            ToastPointer {
                va_rawsize: VARHDRSZ + 1,
                va_extinfo: 1,
                va_valueid: 1,
                va_toastrelid: 16500,
            },
            1,
        );
        while stats.toast_values_read_ahead.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        let budget = r.pending().unwrap().budget().clone();
        assert!(budget.resident_bytes() > 0);
        drop(r);
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while budget.resident_bytes() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("session drop cancels reads and releases bytes");
    }

    #[test]
    fn ch_mode_builds_a_store() {
        let cfg = EmitterConfig::default();
        let r = ToastResolver::from_config(fixed(cfg), Arc::new(EmitterStats::default()));
        assert!(r.stores_chunks());
        assert!(!r.fill_on_miss());
    }
}

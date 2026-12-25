//! Durable descriptor log: append-only relation-shape history, captured at
//! catalog-commit boundaries, read interval-scoped by decode.
//!
//! Decode asks `descriptor(rfn, L)` / `descriptor(oid, L)` — a point-in-time
//! question. The log stores per-key version chains (`valid_from` ascending);
//! lookup binary-searches the last entry at or below `L`. Capture appends one
//! batch per catalog boundary keyed `captured_at` = the commit's EndRecPtr,
//! fsyncs, then publishes to the in-memory index — records reaching decode
//! always have coverage.
//!
//! ## On-disk layout
//!
//! Two files under the spill dir: `desc_log.ckpt` (compacted snapshot,
//! replaced atomically at GC) + `desc_log.tail` (framed appends since).
//! Both open with the same header:
//!
//! ```text
//! [2 "WL"] [u16 LE version] [u32 pg_major] [str system_id] [u32 timeline]
//! [u32 db_oid] [u32 wal_seg_size]
//! ```
//!
//! then frames `[u32 LE len] [u32 LE crc32c(body)] [body]`; `body[0]` tags
//! `0` meta (ckpt only: `covered_through`, `floor_at_write`) or `1` batch.
//! Identity mismatch is fatal (foreign spill dir), version mismatch is fatal
//! (no cross-version compatibility by design).
//!
//! Tail repair: a frame extending past EOF or failing CRC as the final frame
//! is a torn append — truncate + `sync_data`. CRC failure with valid data
//! after is interior corruption — fail closed. GC writes the ckpt first,
//! then truncates the tail; a crash between leaves duplicate batches, which
//! load dedupes by `captured_at` (byte-equal skip, divergent fail-closed).
//!
//! ## Interval semantics
//!
//! `Present` opens an interval at `valid_from` (bias-early: the descriptor is
//! a backward-compatible reader of older tuples, never the reverse).
//! `Dropped` tombstones relation + rfn. `Retired` closes an rfn's interval on
//! filenode rotation without relation-level effects: rewrite/TRUNCATE hold
//! AccessExclusiveLock so no decode query lands past it — the entry exists so
//! GC can drop rotated-away chains and buggy callers fail closed, not open.
//!
//! ## Ambiguity intervals
//!
//! A boundary whose shape change cannot be proven safe for one descriptor
//! records an [`Ambiguity`]: a `[from_lsn, through_lsn)` interval scoped to
//! an rfn, oid, or whole database. Lookup consults ambiguity intervals
//! before the descriptor chain — a covered LSN answers
//! [`LookupResult::Ambiguous`] even when a chain entry exists, so callers
//! fail closed instead of decoding under an unproven layout. The final
//! post-commit `Present` entry stays usable past `through_lsn`
//!
//! Each interval files under exactly one key, and each lookup consults its
//! own key plus the database scope, so producers publish one interval per
//! identity key they can name — capture emits an `Rfn` and an `Oid` interval
//! for the same verdict. Deferred records resolve at the commit's
//! `next_lsn`, past their own interval's end, so the drain fences per record
//! against [`DescriptorLog::ambiguities_intersecting`] rather than relying
//! on the point lookup
//!
//! Identity keys the full physical `RelFileNode`: PG guarantees
//! relfilenumber uniqueness only per database of one tablespace
//! (`GetNewRelFileNumber`, PG `src/backend/catalog/catalog.c`), so
//! `(db_node, rel_node)` alone can alias two live relations after OID
//! wraparound. Capture resolves the `pg_class.reltablespace` 0 sentinel to
//! the database's `dattablespace`, so stored rfns compare directly against
//! WAL locators' physical spcOid. `ALTER DATABASE SET TABLESPACE` moves
//! that default, so capture recaptures the database at the move's commit

use std::collections::BTreeMap;
use std::io::SeekFrom;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, RwLock};

use thiserror::Error;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncSeekExt, AsyncWriteExt};
use tokio_postgres::types::Oid;
use walrus::pg::walparser::RelFileNode;

use crate::ops::bridge::TypeRow;
use crate::pos::{Floor, Pos};
use crate::schema::{DomainElem, MissingDefault, RelAttr, RelDescriptor, RelName, ReplIdent};
use foldhash::{HashMap, HashSet, HashSetExt};

pub const CKPT_FILE: &str = "desc_log.ckpt";
pub const TAIL_FILE: &str = "desc_log.tail";

const MAGIC: &[u8; 2] = b"WL";
/// 3: ambiguity intervals fence per record at the drain. A v2 log's
/// intervals were published for read-identical drift too and span past the
/// layout change, so replaying them under the fence would fail closed on
/// rows v2 decoded fine — reject the log instead
/// 4: descriptors carry partition ancestors. A v3 log decodes with none and
/// is rewritten at open
/// 5: descriptors hold domain base types and end with array-of-domain
/// elements. A v4 log holds domains as captured, resolved at open from given
/// pg_type rows
const VERSION: u16 = 5;
const MIN_VERSION: u16 = 3;
pub const ANCESTRY_VERSION: u16 = 4;
pub const DOMAIN_ELEM_VERSION: u16 = 5;
/// Reject frames past this before allocating: no realistic batch (thousands
/// of descriptors) approaches it, garbage lengths do
const MAX_FRAME: u32 = 256 * 1024 * 1024;
const TAG_META: u8 = 0;
const TAG_BATCH: u8 = 1;

/// GC when this many entries are droppable below the floor
const GC_DEAD_ENTRIES: usize = 512;
/// or when the tail outgrows this
const GC_TAIL_BYTES: u64 = 8 * 1024 * 1024;

pub type Result<T> = std::result::Result<T, DescLogError>;

#[derive(Debug, Error)]
pub enum DescLogError {
    #[error("descriptor log io: {0}")]
    Io(#[from] std::io::Error),
    #[error("unsupported descriptor log version {0} (this build expects {VERSION})")]
    Version(u16),
    #[error("foreign descriptor log: {field} mismatch (log has {log}, this source is {ours})")]
    ForeignLog {
        field: &'static str,
        log: String,
        ours: String,
    },
    #[error("descriptor log corrupt at {file}:{offset}: {detail}")]
    Corrupt {
        file: &'static str,
        offset: u64,
        detail: String,
    },
}

/// Binds log files to one source + shadow pairing; any mismatch at open is
/// fatal, mirroring `ManifestError::ForeignSource`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescLogIdentity {
    pub pg_major: u32,
    pub system_id: String,
    pub timeline: u32,
    pub db_oid: Oid,
    pub wal_seg_size: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub enum LogValue {
    Present(Arc<RelDescriptor>),
    /// Relation dropped: tombstones oid + rfn chains
    Dropped,
    /// Filenode rotated away (rewrite/TRUNCATE/SET TABLESPACE): closes the
    /// rfn chain only, relation lives on under its new rfn
    Retired,
}

impl LogValue {
    pub fn present(&self) -> Option<&Arc<RelDescriptor>> {
        if let Self::Present(d) = self {
            Some(d)
        } else {
            None
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LogEntry {
    pub valid_from: u64,
    pub oid: Oid,
    /// Full physical rfn (tablespace sentinel resolved at capture). For
    /// `Present` this is the descriptor's rfn; for tombstones the chain
    /// being closed
    pub rfn: RelFileNode,
    pub value: LogValue,
}

/// Interval `[from_lsn, through_lsn)` where no single descriptor provably
/// decodes rows in `scope`
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ambiguity {
    pub scope: AmbiguityScope,
    pub from_lsn: u64,
    pub through_lsn: u64,
    pub reason: AmbiguityReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AmbiguityScope {
    Rfn(RelFileNode),
    Oid(Oid),
    /// Conservative fallback when affected relations cannot be enumerated
    Database(Oid),
}

/// Discriminants are the wire tags; only produced variants exist, so an
/// operator never sees a label that cannot fire
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AmbiguityReason {
    /// Descriptor changed in place and the dirty interval's exact mutation
    /// position is unknown (only the first catalog touch is tracked)
    UnknownMutationPosition = 1,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BatchRecord {
    /// Boundary commit EndRecPtr (or seed LSN); the replay-from-log key
    pub captured_at: u64,
    /// Commit record start LSN; 0 for seed batches
    pub commit_lsn: u64,
    /// Evidence the boundary verdict derives from, kept so replay
    /// reproduces the verdict instead of reinferring it from current
    /// catalog. Deterministic order (capture sorts)
    pub observations: Vec<RelationObservation>,
    /// Intervals this boundary could not prove decodable under one
    /// descriptor
    pub ambiguities: Vec<Arc<Ambiguity>>,
    /// Empty = stub: boundary produced no shape change, recorded so boot
    /// replay distinguishes "captured, nothing changed" from "never captured"
    pub entries: Vec<Arc<LogEntry>>,
}

impl BatchRecord {
    /// Digest over the deterministic encoding; divergence diagnostics
    pub fn digest(&self) -> u32 {
        crc32c::crc32c(&encode_batch(self))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RelationObservation {
    pub oid: Option<Oid>,
    pub rfn: Option<RelFileNode>,
    pub first_touch_lsn: u64,
    /// Main-fork smgr create marker: new generation lower bound
    pub smgr_create_lsn: Option<u64>,
    pub kind: ObservationKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObservationKind {
    /// Dirty-tracker pg_class decode or commit relcache inval named the oid
    AffectedOid,
    /// Smgr create marker registered for the filenode
    SmgrCreate,
    /// Enumeration incomplete, capture fell back to full catalog scan
    FullScan,
}

#[derive(Debug, Clone, PartialEq)]
pub enum LookupResult {
    Present(Arc<RelDescriptor>),
    Dropped,
    Retired,
    /// LSN falls inside a recorded ambiguity interval: no descriptor is
    /// proven safe, callers fail closed
    Ambiguous(Arc<Ambiguity>),
    NotCovered,
    /// Foreign `db_node`: preserves the `ForeignDatabase` row-skip control
    /// flow — never a stash or a fatal
    ForeignDb,
}

/// [`LookupResult`] minus `Present` and `ForeignDb`, error side of spanned
/// lookups. Foreign locators return `NotCovered`, counted separately
#[derive(Debug, Clone, PartialEq)]
pub enum LookupMiss {
    Dropped,
    Retired,
    Ambiguous(Arc<Ambiguity>),
    NotCovered,
}

impl From<LookupMiss> for LookupResult {
    fn from(miss: LookupMiss) -> Self {
        match miss {
            LookupMiss::Dropped => Self::Dropped,
            LookupMiss::Retired => Self::Retired,
            LookupMiss::Ambiguous(a) => Self::Ambiguous(a),
            LookupMiss::NotCovered => Self::NotCovered,
        }
    }
}

/// Copy of a filenode's descriptors and ambiguity intervals covering its
/// buffered records. Look up each record by LSN without locking the index.
#[derive(Debug, Clone)]
pub struct RfnHistory {
    chain: Vec<Slot>,
    /// Sorted by `(from_lsn, through_lsn)`.
    fences: Vec<Arc<Ambiguity>>,
}

impl RfnHistory {
    /// Look up the descriptor as in [`DescriptorLog::peek_spanned`], including
    /// ambiguity intervals recorded by relation OID.
    pub fn at(&self, lsn: u64) -> std::result::Result<(Arc<RelDescriptor>, u64), LookupMiss> {
        ambiguity_covering(Some(&self.fences), lsn).map_or_else(
            || lookup_spanned(Some(&self.chain), lsn),
            |a| Err(LookupMiss::Ambiguous(a)),
        )
    }

    /// Build history from descriptors sorted by `valid_from`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn fixture(
        shapes: impl IntoIterator<Item = (u64, Arc<RelDescriptor>)>,
        fences: Vec<Arc<Ambiguity>>,
    ) -> Self {
        let chain = shapes
            .into_iter()
            .map(|(valid_from, desc)| Slot {
                valid_from,
                captured_at: valid_from,
                entry: Arc::new(LogEntry {
                    valid_from,
                    oid: desc.oid,
                    rfn: desc.rfn,
                    value: LogValue::Present(desc),
                }),
            })
            .collect();
        Self { chain, fences }
    }
}

/// One key's version chain slot; `captured_at` denormalized for
/// [`DescriptorLog::predecessor_before`]
#[derive(Debug, Clone)]
struct Slot {
    valid_from: u64,
    captured_at: u64,
    entry: Arc<LogEntry>,
}

#[derive(Debug, Default)]
struct Index {
    by_rfn: HashMap<RelFileNode, Vec<Slot>>,
    by_oid: HashMap<Oid, Vec<Slot>>,
    amb_rfn: HashMap<RelFileNode, Vec<Arc<Ambiguity>>>,
    amb_oid: HashMap<Oid, Vec<Arc<Ambiguity>>>,
    amb_db: HashMap<Oid, Vec<Arc<Ambiguity>>>,
    batches: BTreeMap<u64, Arc<BatchRecord>>,
    covered_through: u64,
    floor_at_write: Pos<Floor>,
    entries_total: usize,
}

impl Index {
    /// Files each ambiguity under exactly the key its scope names. Producers
    /// publish one interval per identity key so the rfn-keyed and oid-keyed
    /// lookups see the same fence without either consulting the other's map
    fn insert_batch(&mut self, batch: Arc<BatchRecord>) {
        for amb in &batch.ambiguities {
            let list = match amb.scope {
                AmbiguityScope::Rfn(rfn) => self.amb_rfn.entry(rfn).or_default(),
                AmbiguityScope::Oid(oid) => self.amb_oid.entry(oid).or_default(),
                AmbiguityScope::Database(db) => self.amb_db.entry(db).or_default(),
            };
            let key = (amb.from_lsn, amb.through_lsn);
            let pos = list.partition_point(|a| (a.from_lsn, a.through_lsn) <= key);
            list.insert(pos, amb.clone());
        }
        for entry in &batch.entries {
            let slot = Slot {
                valid_from: entry.valid_from,
                captured_at: batch.captured_at,
                entry: entry.clone(),
            };
            let rfn_chain = self.by_rfn.entry(entry.rfn).or_default();
            // Retired closes an rfn chain only; the relation lives on under
            // its new rfn, whose Present entry shares this oid + batch — a
            // Retired slot in by_oid would shadow it
            if !matches!(entry.value, LogValue::Retired) {
                let oid_chain = self.by_oid.entry(entry.oid).or_default();
                insert_sorted(oid_chain, slot.clone());
            }
            insert_sorted(rfn_chain, slot);
            self.entries_total += 1;
        }
        self.batches.insert(batch.captured_at, batch);
    }
}

/// Chains stay `(valid_from, captured_at)`-ascending. Appends hit the tail
/// (DDL on one rel serializes under AccessExclusiveLock, so per-key order is
/// total); boot replay re-inserts nothing (batch dedupe upstream).
fn insert_sorted(chain: &mut Vec<Slot>, slot: Slot) {
    let key = (slot.valid_from, slot.captured_at);
    let pos = chain.partition_point(|s| (s.valid_from, s.captured_at) <= key);
    chain.insert(pos, slot);
}

#[derive(Debug)]
struct Writer {
    tail: File,
    tail_len: u64,
    header_len: u64,
    dir: PathBuf,
}

crate::atomic_stats! {
    pub struct DescLogStats {
        pub lookups_present,
        pub lookups_dropped,
        pub lookups_retired,
        pub lookups_ambiguous,
        pub lookups_not_covered,
        pub lookups_foreign_db,
        pub batches_appended,
        pub gc_runs,
        pub gc_dropped_entries,
    }
}

#[derive(Debug)]
pub struct DescriptorLog {
    identity: DescLogIdentity,
    index: RwLock<Index>,
    writer: tokio::sync::Mutex<Writer>,
    /// `tail_len - header_len` mirror, readable without the writer lock
    tail_bytes: AtomicU64,
    stats: Arc<DescLogStats>,
}

impl DescriptorLog {
    /// Load `desc_log.ckpt` + `desc_log.tail` under `dir`, repairing a torn
    /// tail. Creates an empty tail (header only) when absent. Never creates
    /// the ckpt — [`Self::seed`] and GC own it.
    pub async fn open(dir: &Path, identity: DescLogIdentity) -> Result<Self> {
        Self::open_on_branch(dir, identity, &[], None).await
    }

    /// [`open`](Self::open) with the branches a stored header may name: every
    /// timeline the live chain places between the log's origin and
    /// `identity.timeline`. A crossing moves the resume branch without moving
    /// the log, so the header lags until the next GC rewrites it.
    /// `types` resolves domains in logs before [`DOMAIN_ELEM_VERSION`]
    pub async fn open_on_branch(
        dir: &Path,
        identity: DescLogIdentity,
        lineage: &[u32],
        types: Option<&HashMap<Oid, TypeRow>>,
    ) -> Result<Self> {
        let mut index = Index::default();
        let mut legacy = false;
        let ckpt_path = dir.join(CKPT_FILE);
        match tokio::fs::read(&ckpt_path).await {
            Ok(bytes) => {
                let (_, version) = load_frames(
                    &bytes, CKPT_FILE, &identity, lineage, &mut index, false, types,
                )?;
                legacy |= version < VERSION;
                // Older seeds stored their start only on individual entries
                if let Some(entry) = index
                    .batches
                    .get(&index.covered_through)
                    .and_then(|seed| seed.entries.first())
                {
                    index.floor_at_write = index.floor_at_write.max(Pos::new(entry.valid_from));
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }

        let tail_path = dir.join(TAIL_FILE);
        let header = encode_header(&identity);
        let (tail, tail_len) = match tokio::fs::read(&tail_path).await {
            Ok(bytes) => {
                let (good_len, version) = load_frames(
                    &bytes, TAIL_FILE, &identity, lineage, &mut index, true, types,
                )?;
                legacy |= version < VERSION;
                let mut f = OpenOptions::new().write(true).open(&tail_path).await?;
                if good_len < bytes.len() as u64 {
                    f.set_len(good_len).await?;
                    f.sync_data().await?;
                }
                f.seek(SeekFrom::Start(good_len)).await?;
                (f, good_len)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let mut f = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&tail_path)
                    .await?;
                f.write_all(&header).await?;
                f.sync_data().await?;
                crate::fs::fsync_dir(dir).await?;
                (f, header.len() as u64)
            }
            Err(e) => return Err(e.into()),
        };
        let (tail, tail_len) = if legacy {
            let ckpt = encode_ckpt(
                &identity,
                index.covered_through,
                index.floor_at_write,
                index.batches.values(),
            );
            crate::fs::write_atomic(dir, CKPT_FILE, &ckpt).await?;
            drop(tail);
            crate::fs::write_atomic(dir, TAIL_FILE, &header).await?;
            let mut f = OpenOptions::new().write(true).open(&tail_path).await?;
            f.seek(SeekFrom::End(0)).await?;
            (f, header.len() as u64)
        } else {
            (tail, tail_len)
        };

        Ok(Self {
            identity,
            index: RwLock::new(index),
            writer: tokio::sync::Mutex::new(Writer {
                tail,
                tail_len,
                header_len: header.len() as u64,
                dir: dir.to_path_buf(),
            }),
            tail_bytes: AtomicU64::new(tail_len - header.len() as u64),
            stats: Arc::new(DescLogStats::default()),
        })
    }

    /// Remove checkpoint first: startup refuses a tail without its seed, but
    /// cannot tell when a checkpoint lost its tail
    pub async fn discard(dir: &Path) -> Result<()> {
        for file in [CKPT_FILE, TAIL_FILE] {
            if let Err(e) = tokio::fs::remove_file(dir.join(file)).await
                && e.kind() != std::io::ErrorKind::NotFound
            {
                return Err(e.into());
            }
        }
        Ok(())
    }

    /// Whether a log under `dir` is older than `version`. Open rewrites
    /// it without inventing partition ancestors
    pub async fn predates(dir: &Path, version: u16) -> Result<bool> {
        for file in [CKPT_FILE, TAIL_FILE] {
            let mut header = [0u8; 4];
            let read = match File::open(dir.join(file)).await {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                f => tokio::io::AsyncReadExt::read_exact(&mut f?, &mut header).await,
            };
            if read.is_ok()
                && &header[..2] == MAGIC
                && u16::from_le_bytes([header[2], header[3]]) < version
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn publish_tail_bytes(&self, w: &Writer) {
        self.tail_bytes.store(
            w.tail_len - w.header_len,
            std::sync::atomic::Ordering::Relaxed,
        );
    }

    pub fn stats_handle(&self) -> Arc<DescLogStats> {
        self.stats.clone()
    }

    /// Database this log describes; every entry's oid is scoped to it
    pub fn db_oid(&self) -> Oid {
        self.identity.db_oid
    }

    pub fn covered_through(&self) -> u64 {
        self.index.read().unwrap().covered_through
    }

    /// Earliest replay position covered by seed and subsequent GC
    pub fn floor_at_write(&self) -> Pos<Floor> {
        self.index.read().unwrap().floor_at_write
    }

    /// Highest `captured_at`, 0 when empty
    pub fn head(&self) -> u64 {
        self.index
            .read()
            .unwrap()
            .batches
            .keys()
            .next_back()
            .copied()
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        let idx = self.index.read().unwrap();
        idx.batches.is_empty() && idx.covered_through == 0
    }

    pub fn descriptor_at(&self, rfn: RelFileNode, lsn: u64) -> LookupResult {
        if self.refuses_db(rfn.db_node) {
            return LookupResult::ForeignDb;
        }
        match self.descriptor_at_spanned(rfn, lsn) {
            Ok((rel, _)) => LookupResult::Present(rel),
            Err(miss) => miss.into(),
        }
    }

    /// `Present` descriptor plus its entry's `valid_from` under one index
    /// read (two reads could interleave with a bias-early capture append
    /// and pair a stale descriptor with a fresh span). Non-Present outcomes
    /// return the plain lookup for the caller's arms
    pub fn descriptor_at_spanned(
        &self,
        rfn: RelFileNode,
        lsn: u64,
    ) -> std::result::Result<(Arc<RelDescriptor>, u64), LookupMiss> {
        if self.refuses_db(rfn.db_node) {
            return Err(LookupMiss::NotCovered);
        }
        let result = self.peek_spanned(rfn, lsn);
        self.count_spanned(&result);
        result
    }

    /// [`Self::descriptor_at_spanned`] without lookup stats, for a speculative
    /// caller whose answer the counted lookup confirms later
    pub fn peek_spanned(
        &self,
        rfn: RelFileNode,
        lsn: u64,
    ) -> std::result::Result<(Arc<RelDescriptor>, u64), LookupMiss> {
        let idx = self.index.read().unwrap();
        // Ambiguity precedes the chain: a chain entry inside an ambiguous
        // interval is not proven safe for rows there. The db scope keys on
        // the locator's own db_node, so a shared relation (db_node 0) skips
        // this database's Database-scoped intervals — shared catalogs carry
        // no descriptors, so no such interval can name their rows
        ambiguity_covering(idx.amb_rfn.get(&rfn), lsn)
            .or_else(|| ambiguity_covering(idx.amb_db.get(&rfn.db_node), lsn))
            .map_or_else(
                || lookup_spanned(idx.by_rfn.get(&rfn), lsn),
                |a| Err(LookupMiss::Ambiguous(a)),
            )
    }

    /// Oid lookup for a caller that already proved the oid belongs to this
    /// log's database. Production callers take
    /// [`Self::descriptor_by_oid_in_db_at_spanned`] instead, which cannot
    /// be used without supplying a database
    pub fn descriptor_by_oid_at(&self, oid: Oid, lsn: u64) -> LookupResult {
        match self.descriptor_by_oid_at_spanned(oid, lsn) {
            Ok((rel, _)) => LookupResult::Present(rel),
            Err(miss) => miss.into(),
        }
    }

    /// Oid-keyed twin of [`Self::descriptor_at_spanned`], scoped in one
    /// step. Relation OIDs are unique only within one database, and WAL
    /// carrying bare OIDs (`xl_heap_truncate`) names its own: comparing it
    /// with this log's identity before the OID chain is read keeps a
    /// foreign record from resolving a local relation
    pub fn descriptor_by_oid_in_db_at_spanned(
        &self,
        db_oid: Oid,
        oid: Oid,
        lsn: u64,
    ) -> std::result::Result<(Arc<RelDescriptor>, u64), LookupMiss> {
        if db_oid != self.identity.db_oid {
            self.stats
                .lookups_foreign_db
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            return Err(LookupMiss::NotCovered);
        }
        self.descriptor_by_oid_at_spanned(oid, lsn)
    }

    fn descriptor_by_oid_at_spanned(
        &self,
        oid: Oid,
        lsn: u64,
    ) -> std::result::Result<(Arc<RelDescriptor>, u64), LookupMiss> {
        let idx = self.index.read().unwrap();
        let result = ambiguity_covering(idx.amb_oid.get(&oid), lsn)
            .or_else(|| ambiguity_covering(idx.amb_db.get(&self.identity.db_oid), lsn))
            .map_or_else(
                || lookup_spanned(idx.by_oid.get(&oid), lsn),
                |a| Err(LookupMiss::Ambiguous(a)),
            );
        self.count_spanned(&result);
        result
    }

    fn count_spanned(&self, result: &std::result::Result<(Arc<RelDescriptor>, u64), LookupMiss>) {
        use std::sync::atomic::Ordering::Relaxed;
        match result {
            Ok(_) => {
                self.stats.lookups_present.fetch_add(1, Relaxed);
            }
            Err(miss) => self.count(miss),
        }
    }

    fn count(&self, miss: &LookupMiss) {
        use std::sync::atomic::Ordering::Relaxed;
        match miss {
            LookupMiss::Dropped => self.stats.lookups_dropped.fetch_add(1, Relaxed),
            LookupMiss::Retired => self.stats.lookups_retired.fetch_add(1, Relaxed),
            LookupMiss::Ambiguous(_) => self.stats.lookups_ambiguous.fetch_add(1, Relaxed),
            LookupMiss::NotCovered => self.stats.lookups_not_covered.fetch_add(1, Relaxed),
        };
    }

    /// Neither this log's database nor shared catalogs (`db_node` 0),
    /// counted as a foreign-database lookup
    pub fn refuses_db(&self, db_node: Oid) -> bool {
        let foreign = db_node != 0 && db_node != self.identity.db_oid;
        if foreign {
            self.stats
                .lookups_foreign_db
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        foreign
    }

    /// Intervals overlapping `[from, through)` for a relation, under every
    /// key that can name it. The drain's per-record fence: a stashed record
    /// resolves at the commit's `next_lsn`, past its own interval's
    /// `through_lsn`, so the point lookups above cannot see the fence that
    /// covers it.
    ///
    /// Overlap, not containment — an interval opening below `from` still
    /// covers records inside the range, and the caller narrows per record
    pub fn ambiguities_intersecting(
        &self,
        rfn: RelFileNode,
        oid: Option<Oid>,
        from: u64,
        through: u64,
    ) -> Vec<Arc<Ambiguity>> {
        if rfn.db_node != 0 && rfn.db_node != self.identity.db_oid {
            return Vec::new();
        }
        let idx = self.index.read().unwrap();
        let mut out: Vec<Arc<Ambiguity>> = Vec::new();
        let lists = [
            idx.amb_rfn.get(&rfn),
            oid.and_then(|o| idx.amb_oid.get(&o)),
            idx.amb_db.get(&rfn.db_node),
        ];
        for amb in lists.into_iter().flatten().flatten() {
            // Siblings of one verdict are distinct allocations; the same Arc
            // reaches here only when two keys index it
            if amb.from_lsn < through
                && from < amb.through_lsn
                && !out.iter().any(|k| Arc::ptr_eq(k, amb))
            {
                out.push(amb.clone());
            }
        }
        out.sort_unstable_by_key(|a| (a.from_lsn, a.through_lsn));
        out
    }

    /// Copy the entry in effect at `from` and later entries through `through`.
    /// Include overlapping ambiguity intervals for both filenode and OID.
    pub fn rfn_history(&self, rfn: RelFileNode, oid: Oid, from: u64, through: u64) -> RfnHistory {
        let fences = self.ambiguities_intersecting(rfn, Some(oid), from, through);
        let idx = self.index.read().unwrap();
        let chain = idx.by_rfn.get(&rfn).map_or_else(Vec::new, |chain| {
            let lo = chain
                .partition_point(|s| s.valid_from <= from)
                .saturating_sub(1);
            let hi = chain.partition_point(|s| s.valid_from <= through);
            chain[lo..hi].to_vec()
        });
        RfnHistory { chain, fences }
    }

    /// Newest `Present` at or below `lsn` on the rfn chain, skipping
    /// tombstones. Truncate apply resolves the relation an rfn named even
    /// after its own commit retired it: rotation records `Retired` at the
    /// new generation's bias-early valid_from, which precedes the truncate
    /// record itself. Bypasses the ambiguity fence: the caller is applying a
    /// TRUNCATE, which needs the relation's identity, not its tuple layout.
    pub fn present_before(&self, rfn: RelFileNode, lsn: u64) -> Option<Arc<RelDescriptor>> {
        let idx = self.index.read().unwrap();
        let chain = idx.by_rfn.get(&rfn)?;
        let upto = chain.partition_point(|s| s.valid_from <= lsn);
        chain[..upto]
            .iter()
            .rev()
            .find_map(|s| s.entry.value.present().cloned())
    }

    /// Replay-from-log hit test for a boundary at `captured_at`
    pub fn batch_at(&self, captured_at: u64) -> Option<Arc<BatchRecord>> {
        self.index
            .read()
            .unwrap()
            .batches
            .get(&captured_at)
            .cloned()
    }

    /// The oid's entry preceding the batch at `captured_at` in history
    /// order — replay derives events against this, never the loaded head
    /// (boot loads the full log before the WAL re-read). Bypasses the
    /// ambiguity fence by construction: capture compares descriptors here,
    /// it does not read tuples
    pub fn predecessor_before(&self, oid: Oid, captured_at: u64) -> Option<Arc<LogEntry>> {
        let idx = self.index.read().unwrap();
        let chain = idx.by_oid.get(&oid)?;
        let pos = chain.partition_point(|s| s.captured_at < captured_at);
        pos.checked_sub(1).map(|i| chain[i].entry.clone())
    }

    /// Ambiguity intervals recorded for an rfn, `(from_lsn, through_lsn)`
    /// ascending — introspection for diagnostics and tests
    pub fn rfn_ambiguities(&self, rfn: RelFileNode) -> Vec<Arc<Ambiguity>> {
        let idx = self.index.read().unwrap();
        idx.amb_rfn.get(&rfn).cloned().unwrap_or_default()
    }

    /// Oid-keyed twin of [`Self::rfn_ambiguities`]: the sibling interval a
    /// physical in-place verdict files for the same event
    pub fn oid_ambiguities(&self, oid: Oid) -> Vec<Arc<Ambiguity>> {
        let idx = self.index.read().unwrap();
        idx.amb_oid.get(&oid).cloned().unwrap_or_default()
    }

    /// Oids whose newest entry is `Present` — capture-all diffs its SQL
    /// enumeration against this to tombstone vanished relations
    pub fn present_oids(&self) -> Vec<Oid> {
        let idx = self.index.read().unwrap();
        idx.by_oid
            .iter()
            .filter(|(_, chain)| {
                matches!(
                    chain.last().map(|s| &s.entry.value),
                    Some(LogValue::Present(_))
                )
            })
            .map(|(oid, _)| *oid)
            .collect()
    }

    /// Descriptors `Present` at `lsn` — boot Added enumeration. Bypasses the
    /// ambiguity fence: an ambiguous interval says nothing about whether the
    /// relation exists, and the consumer only emits idempotent
    /// `CREATE TABLE IF NOT EXISTS`, never reads a tuple
    pub fn active_present_at(&self, lsn: u64) -> Vec<Arc<RelDescriptor>> {
        let idx = self.index.read().unwrap();
        idx.by_oid
            .values()
            .filter_map(|chain| Some(lookup_spanned(Some(chain), lsn).ok()?.0))
            .collect()
    }

    /// Names of user relations `Present` at `lsn`, TOAST and system schemas
    /// dropped — the catalog a name pattern resolves against
    pub fn user_rel_names_at(&self, lsn: u64, config_schema: Option<&str>) -> Vec<RelName> {
        self.active_present_at(lsn)
            .into_iter()
            .filter(|d| {
                d.kind != b't'
                    && !crate::pg::is_system_namespace(&d.rel_name.namespace, config_schema)
            })
            .map(|d| d.rel_name.clone())
            .collect()
    }

    /// One-time baseline on an empty log: writes the ckpt (meta +
    /// seed batch) so `covered_through` is durable before any tail append.
    /// Boundaries at or below `covered_through` are baked into the seed —
    /// no capture, no event replay.
    pub async fn seed(&self, batch: BatchRecord, floor: Pos<Floor>) -> Result<()> {
        let w = self.writer.lock().await;
        {
            let idx = self.index.read().unwrap();
            if !idx.batches.is_empty() || idx.covered_through != 0 {
                return Err(DescLogError::Corrupt {
                    file: CKPT_FILE,
                    offset: 0,
                    detail: "seed on a non-empty log".into(),
                });
            }
        }
        let covered_through = batch.captured_at;
        let batch = Arc::new(batch);
        let mut bytes = encode_header(&self.identity);
        push_frame(&mut bytes, &encode_meta(covered_through, floor.get()));
        push_frame(&mut bytes, &encode_batch(&batch));
        crate::fs::write_atomic(&w.dir, CKPT_FILE, &bytes).await?;
        let mut idx = self.index.write().unwrap();
        idx.covered_through = covered_through;
        idx.floor_at_write = floor;
        idx.insert_batch(batch);
        Ok(())
    }

    /// Append one boundary batch: frame → `sync_data` → index publish.
    /// Idempotent per `captured_at` (byte-identical replays no-op); a
    /// divergent batch at an existing key fails closed.
    pub async fn append_batch(&self, batch: BatchRecord) -> Result<()> {
        let mut w = self.writer.lock().await;
        {
            let idx = self.index.read().unwrap();
            if let Some(existing) = idx.batches.get(&batch.captured_at) {
                if **existing == batch {
                    return Ok(());
                }
                return Err(DescLogError::Corrupt {
                    file: TAIL_FILE,
                    offset: w.tail_len,
                    detail: format!(
                        "append at captured_at {:#x} diverges from stored batch \
                         (digest {:#010x} vs stored {:#010x})",
                        batch.captured_at,
                        batch.digest(),
                        existing.digest(),
                    ),
                });
            }
        }
        let batch = Arc::new(batch);
        let mut frame = Vec::new();
        push_frame(&mut frame, &encode_batch(&batch));
        w.tail.write_all(&frame).await?;
        w.tail.sync_data().await?;
        w.tail_len += frame.len() as u64;
        self.publish_tail_bytes(&w);
        self.stats
            .batches_appended
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.index.write().unwrap().insert_batch(batch);
        Ok(())
    }

    /// Compact when the tail outgrew `GC_TAIL_BYTES` or at least
    /// `GC_DEAD_ENTRIES` entries are droppable below `floor`. Retention
    /// keeps, per key, the state active at the floor: the last entry at or
    /// below it when `Present`; a `Dropped`/`Retired` there drops the whole
    /// at-or-below history (nothing above can reference it — records
    /// predate the drop, and the floor never exceeds the re-read start).
    /// Batches above the floor survive whole (stubs included) for boot
    /// replay; below it they exist only as carriers of retained entries.
    pub async fn maybe_gc(&self, floor: Pos<Floor>) -> Result<bool> {
        let w = self.writer.lock().await;
        let tail_bytes = w.tail_len - w.header_len;
        let (retained, dropped_entries) = {
            let idx = self.index.read().unwrap();
            // Count before rebuilding: this runs at cursor-write cadence and
            // usually declines, while compute_retained re-sorts every chain
            let dropped = droppable_entries(&idx, floor.get());
            if dropped < GC_DEAD_ENTRIES && tail_bytes < GC_TAIL_BYTES {
                return Ok(false);
            }
            (compute_retained(&idx, floor.get()), dropped)
        };
        self.gc_locked(w, retained, dropped_entries as u64, floor)
            .await?;
        Ok(true)
    }

    #[cfg(test)]
    pub async fn force_gc(&self, floor: Pos<Floor>) -> Result<()> {
        let w = self.writer.lock().await;
        let (retained, dropped) = {
            let idx = self.index.read().unwrap();
            let retained = compute_retained(&idx, floor.get());
            let dropped = idx.entries_total - retained.entries_total;
            (retained, dropped)
        };
        self.gc_locked(w, retained, dropped as u64, floor).await
    }

    async fn gc_locked(
        &self,
        mut w: tokio::sync::MutexGuard<'_, Writer>,
        mut retained: Index,
        dropped_entries: u64,
        floor: Pos<Floor>,
    ) -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        retained.floor_at_write = floor;
        let bytes = encode_ckpt(
            &self.identity,
            retained.covered_through,
            floor,
            retained.batches.values(),
        );
        crate::fs::write_atomic(&w.dir, CKPT_FILE, &bytes).await?;
        // Crash before this truncate leaves ckpt+tail overlapping; load
        // dedupes by captured_at
        let header_len = w.header_len;
        w.tail.set_len(header_len).await?;
        w.tail.seek(SeekFrom::Start(header_len)).await?;
        w.tail.sync_data().await?;
        w.tail_len = w.header_len;
        self.publish_tail_bytes(&w);
        *self.index.write().unwrap() = retained;
        self.stats.gc_runs.fetch_add(1, Relaxed);
        self.stats
            .gc_dropped_entries
            .fetch_add(dropped_entries, Relaxed);
        Ok(())
    }

    /// (entries, bytes-in-tail, batches) gauges. Tail bytes come from the
    /// mirror, not the writer: GC runs off the pump task and would otherwise
    /// dip the gauge to 0 for the length of a compaction
    pub fn gauges(&self) -> (u64, u64, u64) {
        let idx = self.index.read().unwrap();
        let entries = idx.entries_total as u64;
        let batches = idx.batches.len() as u64;
        drop(idx);
        (
            entries,
            self.tail_bytes.load(std::sync::atomic::Ordering::Relaxed),
            batches,
        )
    }
}

/// Newest interval covering `lsn` under `[from_lsn, through_lsn)`. Lists are
/// `(from_lsn, through_lsn)`-sorted, so `partition_point` bounds the search
/// to intervals that opened at or below `lsn` and the reverse walk answers
/// from the newest — GC only drops intervals below the floor, so the list
/// tracks floor lag rather than workload and the prefix skip matters
fn ambiguity_covering(list: Option<&Vec<Arc<Ambiguity>>>, lsn: u64) -> Option<Arc<Ambiguity>> {
    let list = list?;
    let opened = list.partition_point(|a| a.from_lsn <= lsn);
    list[..opened]
        .iter()
        .rev()
        .find(|a| lsn < a.through_lsn)
        .cloned()
}

fn lookup_spanned(
    chain: Option<&Vec<Slot>>,
    lsn: u64,
) -> std::result::Result<(Arc<RelDescriptor>, u64), LookupMiss> {
    let Some(chain) = chain else {
        return Err(LookupMiss::NotCovered);
    };
    let pos = chain.partition_point(|s| s.valid_from <= lsn);
    let Some(slot) = pos.checked_sub(1).map(|i| &chain[i]) else {
        return Err(LookupMiss::NotCovered);
    };
    match &slot.entry.value {
        LogValue::Present(d) => Ok((d.clone(), slot.valid_from)),
        LogValue::Dropped => Err(LookupMiss::Dropped),
        LogValue::Retired => Err(LookupMiss::Retired),
    }
}

/// Per key, the entry whose state is active at `floor`. Entry identity by
/// allocation: each `Arc<LogEntry>` is inserted once and shared between its
/// batch and both chains
fn keep_at_floor(idx: &Index, floor: u64) -> HashSet<*const LogEntry> {
    let mut keep: HashSet<*const LogEntry> = HashSet::new();
    for chain in idx.by_rfn.values().chain(idx.by_oid.values()) {
        let below = &chain[..chain.partition_point(|s| s.valid_from <= floor)];
        if let Some(last) = below.last()
            && matches!(last.entry.value, LogValue::Present(_))
        {
            keep.insert(Arc::as_ptr(&last.entry));
        }
    }
    keep
}

/// Entries [`compute_retained`] would drop at `floor`, without building the
/// retained index — the GC threshold test
fn droppable_entries(idx: &Index, floor: u64) -> usize {
    let keep = keep_at_floor(idx, floor);
    idx.batches
        .range(..=floor)
        .flat_map(|(_, batch)| &batch.entries)
        .filter(|e| e.valid_from <= floor && !keep.contains(&Arc::as_ptr(e)))
        .count()
}

fn compute_retained(idx: &Index, floor: u64) -> Index {
    let keep = keep_at_floor(idx, floor);
    let mut out = Index {
        covered_through: idx.covered_through,
        floor_at_write: idx.floor_at_write,
        ..Default::default()
    };
    for (&captured_at, batch) in &idx.batches {
        if captured_at > floor {
            out.insert_batch(batch.clone());
            continue;
        }
        let entries: Vec<Arc<LogEntry>> = batch
            .entries
            .iter()
            .filter(|e| e.valid_from > floor || keep.contains(&Arc::as_ptr(e)))
            .cloned()
            .collect();
        // Half-open interval: through_lsn == floor covers nothing at or
        // above the floor
        let ambiguities: Vec<Arc<Ambiguity>> = batch
            .ambiguities
            .iter()
            .filter(|a| a.through_lsn > floor)
            .cloned()
            .collect();
        if !entries.is_empty() || !ambiguities.is_empty() {
            out.insert_batch(Arc::new(BatchRecord {
                captured_at,
                commit_lsn: batch.commit_lsn,
                observations: batch.observations.clone(),
                ambiguities,
                entries,
            }));
        }
    }
    out
}

// ── encoding ────────────────────────────────────────────────────────

fn push_u8(out: &mut Vec<u8>, v: u8) {
    out.push(v);
}
fn push_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn push_i16(out: &mut Vec<u8>, v: i16) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn push_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn push_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn push_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn push_str(out: &mut Vec<u8>, s: &str) {
    push_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}
fn push_opt_missing(out: &mut Vec<u8>, m: Option<&MissingDefault>) {
    match m {
        None => push_u8(out, 0),
        Some(MissingDefault::Text(s)) => {
            push_u8(out, 1);
            push_str(out, s);
        }
        Some(MissingDefault::Raw(b)) => {
            push_u8(out, 2);
            push_u32(out, b.len() as u32);
            out.extend_from_slice(b);
        }
    }
}
fn encode_header(id: &DescLogIdentity) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    push_u16(&mut out, VERSION);
    push_u32(&mut out, id.pg_major);
    push_str(&mut out, &id.system_id);
    push_u32(&mut out, id.timeline);
    push_u32(&mut out, id.db_oid);
    push_u32(&mut out, id.wal_seg_size);
    out
}

fn encode_ckpt<'a>(
    id: &DescLogIdentity,
    covered_through: u64,
    floor: Pos<Floor>,
    batches: impl Iterator<Item = &'a Arc<BatchRecord>>,
) -> Vec<u8> {
    let mut out = encode_header(id);
    push_frame(&mut out, &encode_meta(covered_through, floor.get()));
    for batch in batches {
        push_frame(&mut out, &encode_batch(batch));
    }
    out
}

fn encode_meta(covered_through: u64, floor_at_write: u64) -> Vec<u8> {
    let mut out = vec![TAG_META];
    push_u64(&mut out, covered_through);
    push_u64(&mut out, floor_at_write);
    out
}

fn encode_batch(batch: &BatchRecord) -> Vec<u8> {
    let mut out = vec![TAG_BATCH];
    push_u64(&mut out, batch.captured_at);
    push_u64(&mut out, batch.commit_lsn);
    push_u32(&mut out, batch.entries.len() as u32);
    for entry in &batch.entries {
        push_u64(&mut out, entry.valid_from);
        push_u32(&mut out, entry.oid);
        push_u32(&mut out, entry.rfn.spc_node);
        push_u32(&mut out, entry.rfn.db_node);
        push_u32(&mut out, entry.rfn.rel_node);
        match &entry.value {
            LogValue::Present(d) => {
                push_u8(&mut out, 0);
                encode_descriptor(&mut out, d);
            }
            LogValue::Dropped => push_u8(&mut out, 1),
            LogValue::Retired => push_u8(&mut out, 2),
        }
    }
    push_u32(&mut out, batch.ambiguities.len() as u32);
    for amb in &batch.ambiguities {
        match amb.scope {
            AmbiguityScope::Rfn(rfn) => {
                push_u8(&mut out, 0);
                push_u32(&mut out, rfn.spc_node);
                push_u32(&mut out, rfn.db_node);
                push_u32(&mut out, rfn.rel_node);
            }
            AmbiguityScope::Oid(oid) => {
                push_u8(&mut out, 1);
                push_u32(&mut out, oid);
            }
            AmbiguityScope::Database(db) => {
                push_u8(&mut out, 2);
                push_u32(&mut out, db);
            }
        }
        push_u64(&mut out, amb.from_lsn);
        push_u64(&mut out, amb.through_lsn);
        push_u8(&mut out, amb.reason as u8);
    }
    push_u32(&mut out, batch.observations.len() as u32);
    for obs in &batch.observations {
        match obs.oid {
            None => push_u8(&mut out, 0),
            Some(oid) => {
                push_u8(&mut out, 1);
                push_u32(&mut out, oid);
            }
        }
        match obs.rfn {
            None => push_u8(&mut out, 0),
            Some(rfn) => {
                push_u8(&mut out, 1);
                push_u32(&mut out, rfn.spc_node);
                push_u32(&mut out, rfn.db_node);
                push_u32(&mut out, rfn.rel_node);
            }
        }
        push_u64(&mut out, obs.first_touch_lsn);
        match obs.smgr_create_lsn {
            None => push_u8(&mut out, 0),
            Some(lsn) => {
                push_u8(&mut out, 1);
                push_u64(&mut out, lsn);
            }
        }
        push_u8(&mut out, obs.kind as u8);
    }
    out
}

fn encode_descriptor(out: &mut Vec<u8>, d: &RelDescriptor) {
    // Exhaustive destructuring: a new field fails to compile until encoded
    let RelDescriptor {
        rfn,
        oid,
        toast_oid,
        namespace_oid,
        rel_name: RelName { namespace, name },
        kind,
        persistence,
        replident,
        attributes,
        ancestors,
    } = d;
    push_u32(out, rfn.spc_node);
    push_u32(out, rfn.db_node);
    push_u32(out, rfn.rel_node);
    push_u32(out, *oid);
    push_u32(out, *toast_oid);
    push_u32(out, *namespace_oid);
    push_str(out, namespace);
    push_str(out, name);
    push_u8(out, *kind);
    push_u8(out, *persistence);
    match replident {
        ReplIdent::Default { pk_attnums } => {
            push_u8(out, 0);
            encode_opt_attnums(out, pk_attnums.as_deref());
        }
        ReplIdent::Nothing => push_u8(out, 1),
        ReplIdent::Full { pk_attnums } => {
            push_u8(out, 2);
            encode_opt_attnums(out, pk_attnums.as_deref());
        }
        ReplIdent::UsingIndex {
            index_oid,
            key_attnums,
        } => {
            push_u8(out, 3);
            push_u32(out, *index_oid);
            encode_attnums(out, key_attnums);
        }
    }
    push_u32(out, attributes.len() as u32);
    for a in attributes {
        let RelAttr {
            attnum,
            name,
            type_oid,
            typmod,
            not_null,
            dropped,
            type_name,
            type_byval,
            type_len,
            type_align,
            type_storage,
            missing_default,
            domain_elem: _,
        } = a;
        push_i16(out, *attnum);
        push_str(out, name);
        push_u32(out, *type_oid);
        push_i32(out, *typmod);
        push_u8(out, *not_null as u8);
        push_u8(out, *dropped as u8);
        push_str(out, type_name);
        push_u8(out, *type_byval as u8);
        push_i16(out, *type_len);
        push_u8(out, *type_align);
        push_u8(out, *type_storage);
        push_opt_missing(out, missing_default.as_ref());
    }
    push_u32(out, ancestors.len() as u32);
    for a in ancestors {
        encode_descriptor(out, a);
    }
    let elems: Vec<_> = attributes
        .iter()
        .enumerate()
        .filter_map(|(i, a)| Some((i, a.domain_elem.as_ref()?)))
        .collect();
    push_u32(out, elems.len() as u32);
    for (i, e) in elems {
        push_u32(out, i as u32);
        push_u32(out, e.oid);
        push_u32(out, e.base_oid);
        push_i32(out, e.base_typmod);
        push_str(out, &e.base_name);
    }
}

/// Spill descriptor-dictionary reuse: same codec, byte-slice framing
pub(crate) fn encode_descriptor_bytes(out: &mut Vec<u8>, d: &RelDescriptor) {
    encode_descriptor(out, d);
}

/// Returns decoded descriptor + consumed byte count
pub(crate) fn decode_descriptor_bytes(
    buf: &[u8],
) -> std::result::Result<(RelDescriptor, usize), String> {
    let mut cur = Cur::new(buf, "spill", 0);
    let d = decode_descriptor(&mut cur, VERSION).map_err(|e| e.to_string())?;
    Ok((d, cur.pos))
}

fn encode_opt_attnums(out: &mut Vec<u8>, nums: Option<&[i16]>) {
    match nums {
        None => push_u8(out, 0),
        Some(nums) => {
            push_u8(out, 1);
            encode_attnums(out, nums);
        }
    }
}

fn encode_attnums(out: &mut Vec<u8>, nums: &[i16]) {
    push_u32(out, nums.len() as u32);
    for n in nums {
        push_i16(out, *n);
    }
}

fn push_frame(out: &mut Vec<u8>, body: &[u8]) {
    push_u32(out, body.len() as u32);
    push_u32(out, crc32c::crc32c(body));
    out.extend_from_slice(body);
}

// ── decoding ────────────────────────────────────────────────────────

struct Cur<'a> {
    buf: &'a [u8],
    pos: usize,
    file: &'static str,
    base: u64,
}

impl<'a> Cur<'a> {
    fn new(buf: &'a [u8], file: &'static str, base: u64) -> Self {
        Self {
            buf,
            pos: 0,
            file,
            base,
        }
    }

    fn corrupt(&self, detail: impl Into<String>) -> DescLogError {
        DescLogError::Corrupt {
            file: self.file,
            offset: self.base + self.pos as u64,
            detail: detail.into(),
        }
    }

    fn need(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.pos + n > self.buf.len() {
            return Err(self.corrupt(format!(
                "short read: need {n}, have {}",
                self.buf.len() - self.pos
            )));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.need(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.need(2)?.try_into().unwrap()))
    }
    fn i16(&mut self) -> Result<i16> {
        Ok(i16::from_le_bytes(self.need(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.need(4)?.try_into().unwrap()))
    }
    fn i32(&mut self) -> Result<i32> {
        Ok(i32::from_le_bytes(self.need(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.need(8)?.try_into().unwrap()))
    }
    fn string(&mut self) -> Result<String> {
        let n = self.u32()? as usize;
        let bs = self.need(n)?;
        simdutf8::compat::from_utf8(bs)
            .map(str::to_owned)
            .map_err(|e| self.corrupt(format!("utf8: {e}")))
    }
    fn opt_missing(&mut self) -> Result<Option<MissingDefault>> {
        Ok(match self.u8()? {
            0 => None,
            1 => Some(MissingDefault::Text(self.string()?)),
            2 => {
                let n = self.u32()? as usize;
                let bs = self.need(n)?;
                Some(MissingDefault::Raw(bs.to_vec()))
            }
            t => return Err(self.corrupt(format!("missing_default tag {t}"))),
        })
    }
    fn boolish(&mut self) -> Result<bool> {
        Ok(self.u8()? != 0)
    }
}

/// Parse header + frames into `index`. Returns the byte offset after the
/// last good frame and the file's version. `repairable = true` (tail): a frame torn at EOF stops
/// the load there for the caller to truncate; interior corruption still
/// fails. `repairable = false` (ckpt): any malformation fails.
fn load_frames(
    bytes: &[u8],
    file: &'static str,
    identity: &DescLogIdentity,
    lineage: &[u32],
    index: &mut Index,
    repairable: bool,
    types: Option<&HashMap<Oid, TypeRow>>,
) -> Result<(u64, u16)> {
    let mut cur = Cur::new(bytes, file, 0);
    let magic = cur.need(2)?;
    if magic != MAGIC {
        return Err(DescLogError::Corrupt {
            file,
            offset: 0,
            detail: format!("bad magic {magic:02x?}"),
        });
    }
    let version = cur.u16()?;
    if !(MIN_VERSION..=VERSION).contains(&version) {
        return Err(DescLogError::Version(version));
    }
    check_identity(&mut cur, identity, lineage)?;
    let mut good = cur.pos as u64;
    loop {
        let frame_start = cur.pos;
        if frame_start == bytes.len() {
            break;
        }
        let torn = |detail: String| -> Result<(u64, u16)> {
            if repairable {
                Ok((good, version))
            } else {
                Err(DescLogError::Corrupt {
                    file,
                    offset: frame_start as u64,
                    detail,
                })
            }
        };
        if bytes.len() - frame_start < 8 {
            return torn("torn frame header".into());
        }
        let len = u32::from_le_bytes(bytes[frame_start..frame_start + 4].try_into().unwrap());
        let crc = u32::from_le_bytes(bytes[frame_start + 4..frame_start + 8].try_into().unwrap());
        let body_start = frame_start + 8;
        let body_end = body_start as u64 + len as u64;
        if body_end > bytes.len() as u64 {
            return torn(format!("frame len {len} past EOF"));
        }
        if len > MAX_FRAME {
            // Fits in the file yet exceeds any real batch: garbage with
            // data after it, not a torn append
            return Err(DescLogError::Corrupt {
                file,
                offset: frame_start as u64,
                detail: format!("frame len {len} exceeds bound"),
            });
        }
        let body = &bytes[body_start..body_end as usize];
        if crc32c::crc32c(body) != crc {
            if body_end == bytes.len() as u64 {
                return torn("crc mismatch on final frame".into());
            }
            return Err(DescLogError::Corrupt {
                file,
                offset: frame_start as u64,
                detail: "crc mismatch on interior frame".into(),
            });
        }
        let mut body_cur = Cur::new(body, file, body_start as u64);
        match body_cur.u8()? {
            TAG_META => {
                index.covered_through = body_cur.u64()?;
                index.floor_at_write = Pos::new(body_cur.u64()?);
            }
            TAG_BATCH => {
                let mut batch = decode_batch(&mut body_cur, version)?;
                if version < DOMAIN_ELEM_VERSION
                    && let Some(types) = types
                {
                    resolve_domains(&mut batch, types);
                }
                match index.batches.get(&batch.captured_at) {
                    // ckpt/tail overlap from a crash between GC's ckpt
                    // write and tail truncate
                    Some(existing) if **existing == batch => {}
                    Some(existing) => {
                        return Err(DescLogError::Corrupt {
                            file,
                            offset: frame_start as u64,
                            detail: format!(
                                "batch at captured_at {:#x} diverges from earlier copy \
                                 (digest {:#010x} vs {:#010x})",
                                batch.captured_at,
                                batch.digest(),
                                existing.digest(),
                            ),
                        });
                    }
                    None => index.insert_batch(Arc::new(batch)),
                }
            }
            other => {
                return Err(DescLogError::Corrupt {
                    file,
                    offset: body_start as u64,
                    detail: format!("unknown frame tag {other}"),
                });
            }
        }
        cur.pos = body_end as usize;
        good = body_end;
    }
    Ok((good, version))
}

fn check_identity(cur: &mut Cur<'_>, ours: &DescLogIdentity, lineage: &[u32]) -> Result<()> {
    let log = DescLogIdentity {
        pg_major: cur.u32()?,
        system_id: cur.string()?,
        timeline: cur.u32()?,
        db_oid: cur.u32()?,
        wal_seg_size: cur.u32()?,
    };
    let mismatch = |field: &'static str, log: String, ours: String| {
        Err(DescLogError::ForeignLog { field, log, ours })
    };
    if log.pg_major != ours.pg_major {
        return mismatch(
            "pg_major",
            log.pg_major.to_string(),
            ours.pg_major.to_string(),
        );
    }
    if log.system_id != ours.system_id {
        return mismatch("system_id", log.system_id, ours.system_id.clone());
    }
    // Branch, not identity: a crossing moves the resume branch while the log
    // stays where it is, so a header naming an ancestor the live chain places
    // is this cluster's log. Number equality alone is both too strict (refuses
    // that log) and too weak (two standbys promoted independently are both
    // timeline 2), which is why the chain — switchpoints and all — decides
    if log.timeline != ours.timeline && !lineage.contains(&log.timeline) {
        return mismatch(
            "timeline",
            log.timeline.to_string(),
            ours.timeline.to_string(),
        );
    }
    if log.db_oid != ours.db_oid {
        return mismatch("db_oid", log.db_oid.to_string(), ours.db_oid.to_string());
    }
    if log.wal_seg_size != ours.wal_seg_size {
        return mismatch(
            "wal_seg_size",
            log.wal_seg_size.to_string(),
            ours.wal_seg_size.to_string(),
        );
    }
    Ok(())
}

/// ALTER DOMAIN cannot change a base type, so current pg_type resolves
/// every logged domain. Types dropped since capture keep their logged form,
/// their columns are dropped too
fn resolve_domains(batch: &mut BatchRecord, types: &HashMap<Oid, TypeRow>) {
    fn resolve(d: &mut RelDescriptor, types: &HashMap<Oid, TypeRow>) {
        for attr in &mut d.attributes {
            let _ = crate::pg::resolve_type(attr, types);
        }
        for a in &mut d.ancestors {
            resolve(Arc::make_mut(a), types);
        }
    }
    for entry in &mut batch.entries {
        if let LogValue::Present(d) = &mut Arc::make_mut(entry).value {
            resolve(Arc::make_mut(d), types);
        }
    }
}

fn decode_batch(cur: &mut Cur<'_>, version: u16) -> Result<BatchRecord> {
    let captured_at = cur.u64()?;
    let commit_lsn = cur.u64()?;
    let n = cur.u32()? as usize;
    let mut entries = Vec::with_capacity(n);
    for _ in 0..n {
        let valid_from = cur.u64()?;
        let oid = cur.u32()?;
        let rfn = RelFileNode {
            spc_node: cur.u32()?,
            db_node: cur.u32()?,
            rel_node: cur.u32()?,
        };
        let value = match cur.u8()? {
            0 => LogValue::Present(Arc::new(decode_descriptor(cur, version)?)),
            1 => LogValue::Dropped,
            2 => LogValue::Retired,
            other => return Err(cur.corrupt(format!("unknown entry kind {other}"))),
        };
        entries.push(Arc::new(LogEntry {
            valid_from,
            oid,
            rfn,
            value,
        }));
    }
    let n = cur.u32()? as usize;
    let mut ambiguities = Vec::with_capacity(n);
    for _ in 0..n {
        let scope = match cur.u8()? {
            0 => AmbiguityScope::Rfn(RelFileNode {
                spc_node: cur.u32()?,
                db_node: cur.u32()?,
                rel_node: cur.u32()?,
            }),
            1 => AmbiguityScope::Oid(cur.u32()?),
            2 => AmbiguityScope::Database(cur.u32()?),
            other => return Err(cur.corrupt(format!("unknown ambiguity scope {other}"))),
        };
        let from_lsn = cur.u64()?;
        let through_lsn = cur.u64()?;
        let reason = match cur.u8()? {
            1 => AmbiguityReason::UnknownMutationPosition,
            other => return Err(cur.corrupt(format!("unknown ambiguity reason {other}"))),
        };
        ambiguities.push(Arc::new(Ambiguity {
            scope,
            from_lsn,
            through_lsn,
            reason,
        }));
    }
    let n = cur.u32()? as usize;
    let mut observations = Vec::with_capacity(n);
    for _ in 0..n {
        let oid = match cur.u8()? {
            0 => None,
            _ => Some(cur.u32()?),
        };
        let rfn = match cur.u8()? {
            0 => None,
            _ => Some(RelFileNode {
                spc_node: cur.u32()?,
                db_node: cur.u32()?,
                rel_node: cur.u32()?,
            }),
        };
        let first_touch_lsn = cur.u64()?;
        let smgr_create_lsn = match cur.u8()? {
            0 => None,
            _ => Some(cur.u64()?),
        };
        let kind = match cur.u8()? {
            0 => ObservationKind::AffectedOid,
            1 => ObservationKind::SmgrCreate,
            2 => ObservationKind::FullScan,
            other => return Err(cur.corrupt(format!("unknown observation kind {other}"))),
        };
        observations.push(RelationObservation {
            oid,
            rfn,
            first_touch_lsn,
            smgr_create_lsn,
            kind,
        });
    }
    Ok(BatchRecord {
        captured_at,
        commit_lsn,
        observations,
        ambiguities,
        entries,
    })
}

/// Logs written before 0.2.0 hold numeric fast defaults as `numeric_out`
/// text, which replay can't encode into `Decimal`. GC writes them back raw
fn raw_numeric_default(attr: &mut RelAttr) {
    if attr.type_oid == crate::schema::NUMERICOID
        && let Some(MissingDefault::Text(text)) = &attr.missing_default
        && let Some(body) = crate::decode::codecs::numeric_from_text(text)
    {
        let mut elem = ((body.len() as u32 + 4) << 2).to_le_bytes().to_vec();
        elem.extend_from_slice(&body);
        attr.missing_default = Some(MissingDefault::Raw(
            crate::decode::heap_decoder::raw_missing_array(attr.type_oid, &elem),
        ));
    }
}

fn decode_descriptor(cur: &mut Cur<'_>, version: u16) -> Result<RelDescriptor> {
    let rfn = RelFileNode {
        spc_node: cur.u32()?,
        db_node: cur.u32()?,
        rel_node: cur.u32()?,
    };
    let oid = cur.u32()?;
    let toast_oid = cur.u32()?;
    let namespace_oid = cur.u32()?;
    let namespace = cur.string()?;
    let name = cur.string()?;
    let kind = cur.u8()?;
    let persistence = cur.u8()?;
    let replident = match cur.u8()? {
        0 => ReplIdent::Default {
            pk_attnums: decode_opt_attnums(cur)?,
        },
        1 => ReplIdent::Nothing,
        2 => ReplIdent::Full {
            pk_attnums: decode_opt_attnums(cur)?,
        },
        3 => ReplIdent::UsingIndex {
            index_oid: cur.u32()?,
            key_attnums: decode_attnums(cur)?,
        },
        other => return Err(cur.corrupt(format!("unknown replident tag {other}"))),
    };
    let n = cur.u32()? as usize;
    let mut attributes = Vec::with_capacity(n);
    for _ in 0..n {
        let mut attr = RelAttr {
            attnum: cur.i16()?,
            name: cur.string()?,
            type_oid: cur.u32()?,
            typmod: cur.i32()?,
            not_null: cur.boolish()?,
            dropped: cur.boolish()?,
            type_name: cur.string()?,
            type_byval: cur.boolish()?,
            type_len: cur.i16()?,
            type_align: cur.u8()?,
            type_storage: cur.u8()?,
            missing_default: cur.opt_missing()?,
            domain_elem: None,
        };
        raw_numeric_default(&mut attr);
        attributes.push(attr);
    }
    let n = if version < ANCESTRY_VERSION {
        0
    } else {
        cur.u32()? as usize
    };
    let mut ancestors = Vec::with_capacity(n.min(64));
    for _ in 0..n {
        let ancestor = decode_descriptor(cur, version)?;
        if ancestor.is_partition() {
            return Err(cur.corrupt("ancestor carries ancestors of its own"));
        }
        ancestors.push(Arc::new(ancestor));
    }
    let n = if version < DOMAIN_ELEM_VERSION {
        0
    } else {
        cur.u32()?
    };
    for _ in 0..n {
        let i = cur.u32()? as usize;
        let elem = DomainElem {
            oid: cur.u32()?,
            base_oid: cur.u32()?,
            base_typmod: cur.i32()?,
            base_name: cur.string()?,
        };
        let Some(attr) = attributes.get_mut(i) else {
            return Err(cur.corrupt(format!("domain element for attribute {i}")));
        };
        attr.domain_elem = Some(elem);
    }
    Ok(RelDescriptor {
        rfn,
        oid,
        toast_oid,
        namespace_oid,
        rel_name: RelName::new(&namespace, &name),
        kind,
        persistence,
        replident,
        attributes,
        ancestors,
    })
}

fn decode_opt_attnums(cur: &mut Cur<'_>) -> Result<Option<Vec<i16>>> {
    Ok(match cur.u8()? {
        0 => None,
        _ => Some(decode_attnums(cur)?),
    })
}

fn decode_attnums(cur: &mut Cur<'_>) -> Result<Vec<i16>> {
    let n = cur.u32()? as usize;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(cur.i16()?);
    }
    Ok(out)
}

/// Descriptor logs by database: one log per followed database, selected by
/// a record's `RelFileNode::db_node`
#[derive(Clone, Debug, Default)]
pub struct DescriptorLogs {
    by_db: Vec<(Oid, Arc<DescriptorLog>)>,
}

impl DescriptorLogs {
    pub fn new(logs: impl IntoIterator<Item = Arc<DescriptorLog>>) -> Self {
        Self {
            by_db: logs.into_iter().map(|log| (log.db_oid(), log)).collect(),
        }
    }

    pub fn single(log: Arc<DescriptorLog>) -> Self {
        Self::new([log])
    }

    pub fn get(&self, db_oid: Oid) -> Option<&Arc<DescriptorLog>> {
        self.by_db
            .iter()
            .find(|(db, _)| *db == db_oid)
            .map(|(_, log)| log)
    }

    /// Log a record's database resolves to. A miss — a database this daemon
    /// does not follow — counts as a foreign-database lookup, same as one
    /// the log itself would have refused
    pub fn lookup(&self, db_oid: Oid) -> Option<&Arc<DescriptorLog>> {
        let found = self.get(db_oid);
        if found.is_none()
            && let Some((_, log)) = self.by_db.first()
        {
            log.stats
                .lookups_foreign_db
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        found
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ident() -> DescLogIdentity {
        DescLogIdentity {
            pg_major: 17,
            system_id: "7300000000000000001".into(),
            timeline: 1,
            db_oid: 5,
            wal_seg_size: 16 * 1024 * 1024,
        }
    }

    fn rfn(rel_node: u32) -> RelFileNode {
        RelFileNode {
            spc_node: 1663,
            db_node: 5,
            rel_node,
        }
    }

    fn desc(oid: Oid, rel_node: u32, extra_col: bool) -> Arc<RelDescriptor> {
        let mut attributes = vec![
            RelAttr {
                attnum: 1,
                name: "id".into(),
                type_oid: 20,
                typmod: -1,
                not_null: true,
                dropped: false,
                type_name: "int8".into(),
                type_byval: true,
                type_len: 8,
                type_align: b'd',
                type_storage: b'p',
                missing_default: None,
                domain_elem: None,
            },
            // Dropped slot: physical layout retained, type link severed
            RelAttr {
                attnum: 2,
                name: "........pg.dropped.2........".into(),
                type_oid: 0,
                typmod: -1,
                not_null: false,
                dropped: true,
                type_name: String::new(),
                type_byval: false,
                type_len: -1,
                type_align: b'i',
                type_storage: b'x',
                missing_default: None,
                domain_elem: None,
            },
        ];
        if extra_col {
            attributes.push(RelAttr {
                attnum: 3,
                name: "extra".into(),
                type_oid: 23,
                typmod: -1,
                not_null: false,
                dropped: false,
                type_name: "int4".into(),
                type_byval: true,
                type_len: 4,
                type_align: b'i',
                type_storage: b'p',
                missing_default: Some("42".into()),
                domain_elem: None,
            });
        }
        Arc::new(RelDescriptor {
            rfn: rfn(rel_node),
            oid,
            toast_oid: 0,
            namespace_oid: 2200,
            rel_name: RelName::new("public", &format!("t{oid}")),
            kind: b'r',
            persistence: b'p',
            ancestors: Vec::new(),
            replident: if extra_col {
                ReplIdent::UsingIndex {
                    index_oid: 900,
                    key_attnums: vec![1, 3],
                }
            } else {
                ReplIdent::Default {
                    pk_attnums: Some(vec![1]),
                }
            },
            attributes,
        })
    }

    fn present(valid_from: u64, d: &Arc<RelDescriptor>) -> Arc<LogEntry> {
        Arc::new(LogEntry {
            valid_from,
            oid: d.oid,
            rfn: d.rfn,
            value: LogValue::Present(d.clone()),
        })
    }

    fn tombstone(valid_from: u64, oid: Oid, rel_node: u32, value: LogValue) -> Arc<LogEntry> {
        Arc::new(LogEntry {
            valid_from,
            oid,
            rfn: rfn(rel_node),
            value,
        })
    }

    fn batch(captured_at: u64, entries: Vec<Arc<LogEntry>>) -> BatchRecord {
        BatchRecord {
            captured_at,
            commit_lsn: 0,
            observations: Vec::new(),
            ambiguities: Vec::new(),
            entries,
        }
    }

    fn amb(scope: AmbiguityScope, from_lsn: u64, through_lsn: u64) -> Arc<Ambiguity> {
        Arc::new(Ambiguity {
            scope,
            from_lsn,
            through_lsn,
            reason: AmbiguityReason::UnknownMutationPosition,
        })
    }

    async fn open(dir: &Path) -> DescriptorLog {
        DescriptorLog::open(dir, ident()).await.unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn discard_removes_checkpoint_first_and_reports_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        DescriptorLog::discard(dir).await.unwrap();
        std::fs::write(dir.join(CKPT_FILE), []).unwrap();
        std::fs::create_dir(dir.join(TAIL_FILE)).unwrap();
        let err = DescriptorLog::discard(dir).await.unwrap_err();
        assert!(matches!(err, DescLogError::Io(_)), "{err}");
        assert!(!dir.join(CKPT_FILE).exists());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn open_surfaces_unreadable_log_files() {
        for file in [CKPT_FILE, TAIL_FILE] {
            let tmp = tempfile::tempdir().unwrap();
            std::fs::create_dir(tmp.path().join(file)).unwrap();
            let err = DescriptorLog::open(tmp.path(), ident())
                .await
                .err()
                .unwrap();
            assert!(
                matches!(&err, DescLogError::Io(io) if io.kind() == std::io::ErrorKind::IsADirectory),
                "{err}"
            );
        }
    }

    #[test]
    fn partition_ancestors_round_trip_and_nest_one_deep() {
        let root = desc(90, 0, false);
        let mut leaf = (*desc(91, 6091, true)).clone();
        leaf.ancestors = vec![root.as_ancestor()];
        let mut out = Vec::new();
        encode_descriptor_bytes(&mut out, &leaf);
        let (decoded, used) = decode_descriptor_bytes(&out).unwrap();
        assert_eq!(used, out.len());
        assert_eq!(decoded, leaf);

        let mut nested = (*root).clone();
        nested.ancestors = vec![Arc::new(leaf)];
        let mut out = Vec::new();
        encode_descriptor_bytes(
            &mut out,
            &RelDescriptor {
                ancestors: vec![Arc::new(nested)],
                ..(*root).clone()
            },
        );
        let err = decode_descriptor_bytes(&out).unwrap_err();
        assert!(err.contains("ancestors of its own"), "{err}");
    }

    #[test]
    fn domain_elements_round_trip() {
        let mut d = (*desc(92, 6092, true)).clone();
        d.attributes[2].domain_elem = Some(DomainElem {
            oid: 16386,
            base_oid: 23,
            base_typmod: -1,
            base_name: "int4".into(),
        });
        let mut out = Vec::new();
        encode_descriptor_bytes(&mut out, &d);
        let (decoded, used) = decode_descriptor_bytes(&out).unwrap();
        assert_eq!(used, out.len());
        assert_eq!(decoded, d);

        // Index, oid, base oid, typmod, name length, "int4"
        let at = out.len() - 24;
        out[at..at + 4].copy_from_slice(&9u32.to_le_bytes());
        let err = decode_descriptor_bytes(&out).unwrap_err();
        assert!(err.contains("domain element for attribute 9"), "{err}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn round_trip_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let d1 = desc(101, 6001, false);
        let d2 = desc(101, 6001, true);
        {
            let log = open(tmp.path()).await;
            assert!(log.is_empty());
            log.seed(batch(100, vec![present(90, &d1)]), Pos::new(90))
                .await
                .unwrap();
            log.append_batch(batch(200, vec![present(180, &d2)]))
                .await
                .unwrap();
            // Stub: boundary with no shape change
            log.append_batch(batch(300, vec![])).await.unwrap();
        }
        let log = open(tmp.path()).await;
        assert!(!log.is_empty());
        assert_eq!(log.covered_through(), 100);
        assert_eq!(log.head(), 300);
        assert_eq!(
            log.descriptor_at(rfn(6001), 179),
            LookupResult::Present(d1.clone())
        );
        assert_eq!(
            log.descriptor_at(rfn(6001), 180),
            LookupResult::Present(d2.clone())
        );
        assert_eq!(
            log.descriptor_by_oid_at(101, u64::MAX),
            LookupResult::Present(d2.clone())
        );
        assert_eq!(log.descriptor_at(rfn(6001), 89), LookupResult::NotCovered);
        assert!(log.batch_at(300).unwrap().entries.is_empty());
        assert!(log.batch_at(150).is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn rotation_retires_old_rfn_interval() {
        let tmp = tempfile::tempdir().unwrap();
        let old = desc(42, 7000, false);
        let mut new_inner = (*desc(42, 7001, false)).clone();
        new_inner.rfn = rfn(7001);
        let new = Arc::new(new_inner);
        let log = open(tmp.path()).await;
        log.seed(batch(100, vec![present(90, &old)]), Pos::new(90))
            .await
            .unwrap();
        log.append_batch(batch(
            210,
            vec![
                tombstone(200, 42, 7000, LogValue::Retired),
                present(200, &new),
            ],
        ))
        .await
        .unwrap();
        assert!(matches!(
            log.descriptor_at(rfn(7000), 199),
            LookupResult::Present(_)
        ));
        assert_eq!(log.descriptor_at(rfn(7000), 200), LookupResult::Retired);
        assert!(matches!(
            log.descriptor_at(rfn(7001), 200),
            LookupResult::Present(_)
        ));
        assert_eq!(log.descriptor_at(rfn(7001), 199), LookupResult::NotCovered);
        // by_oid stays Present across the rotation
        assert!(matches!(
            log.descriptor_by_oid_at(42, 300),
            LookupResult::Present(_)
        ));
        // Truncate apply reaches past the retirement
        assert_eq!(log.present_before(rfn(7000), 300).unwrap().oid, 42);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropped_tombstone_and_foreign_db() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(55, 8000, false);
        let log = open(tmp.path()).await;
        log.seed(batch(100, vec![present(90, &d)]), Pos::new(90))
            .await
            .unwrap();
        log.append_batch(batch(
            200,
            vec![tombstone(200, 55, 8000, LogValue::Dropped)],
        ))
        .await
        .unwrap();
        assert!(matches!(
            log.descriptor_at(rfn(8000), 150),
            LookupResult::Present(_)
        ));
        assert_eq!(log.descriptor_at(rfn(8000), 200), LookupResult::Dropped);
        assert_eq!(log.descriptor_by_oid_at(55, 200), LookupResult::Dropped);
        let foreign = RelFileNode {
            spc_node: 1663,
            db_node: 999,
            rel_node: 8000,
        };
        assert_eq!(log.descriptor_at(foreign, 150), LookupResult::ForeignDb);
        assert_eq!(
            log.descriptor_at_spanned(foreign, 150),
            Err(LookupMiss::NotCovered)
        );
        let stats = log.stats_handle();
        assert_eq!(
            stats
                .lookups_foreign_db
                .load(std::sync::atomic::Ordering::Relaxed),
            2
        );
        assert_eq!(
            stats
                .lookups_not_covered
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        // Shared-catalog db_node 0 is local, not foreign
        let shared = RelFileNode {
            spc_node: 1664,
            db_node: 0,
            rel_node: 8000,
        };
        assert_eq!(log.descriptor_at(shared, 150), LookupResult::NotCovered);
    }

    /// WAL naming a bare relation OID (`xl_heap_truncate`) carries its own
    /// database; the same OID exists in every database
    #[tokio::test(flavor = "current_thread")]
    async fn scoped_oid_lookup_rejects_foreign_db_before_the_chain() {
        use std::sync::atomic::Ordering::Relaxed;
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(101, 6001, false);
        let log = open(tmp.path()).await;
        log.seed(batch(100, vec![present(90, &d)]), Pos::new(90))
            .await
            .unwrap();
        let stats = log.stats_handle();
        assert!(matches!(
            log.descriptor_by_oid_in_db_at_spanned(5, 101, 200),
            Ok((found, 90)) if found == d
        ));
        assert_eq!(stats.lookups_foreign_db.load(Relaxed), 0);
        assert_eq!(
            log.descriptor_by_oid_in_db_at_spanned(6, 101, 200),
            Err(LookupMiss::NotCovered)
        );
        assert_eq!(stats.lookups_foreign_db.load(Relaxed), 1);
        assert_eq!(
            stats.lookups_present.load(Relaxed),
            1,
            "foreign db never reached the oid chain"
        );
        // Shared-catalog dbid 0 names no per-database relation either
        assert_eq!(
            log.descriptor_by_oid_in_db_at_spanned(0, 101, 200),
            Err(LookupMiss::NotCovered)
        );
        assert_eq!(stats.lookups_foreign_db.load(Relaxed), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn same_db_rel_across_tablespaces_stay_distinct() {
        let tmp = tempfile::tempdir().unwrap();
        // Post-wraparound relfilenumber reuse: two live rels share
        // (db, rel), differ only in tablespace
        let a = desc(42, 7000, false);
        let mut b_inner = (*desc(84, 7000, true)).clone();
        b_inner.rfn.spc_node = 9999;
        let b = Arc::new(b_inner);
        let log = open(tmp.path()).await;
        // One batch, shared valid_from + captured_at: insertion order must
        // not decide which relation a locator resolves to
        log.append_batch(batch(100, vec![present(90, &a), present(90, &b)]))
            .await
            .unwrap();
        assert_eq!(
            log.descriptor_at(a.rfn, 150),
            LookupResult::Present(a.clone())
        );
        assert_eq!(
            log.descriptor_at(b.rfn, 150),
            LookupResult::Present(b.clone())
        );
        // Tombstoning one chain leaves the sibling untouched
        log.append_batch(batch(
            200,
            vec![Arc::new(LogEntry {
                valid_from: 200,
                oid: 84,
                rfn: b.rfn,
                value: LogValue::Dropped,
            })],
        ))
        .await
        .unwrap();
        assert_eq!(log.descriptor_at(b.rfn, 200), LookupResult::Dropped);
        assert_eq!(
            log.descriptor_at(a.rfn, 200),
            LookupResult::Present(a.clone())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn torn_tail_truncates_and_appends_resume() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(60, 8100, false);
        {
            let log = open(tmp.path()).await;
            log.append_batch(batch(100, vec![present(90, &d)]))
                .await
                .unwrap();
            log.append_batch(batch(200, vec![])).await.unwrap();
        }
        let path = tmp.path().join(TAIL_FILE);
        let len = std::fs::metadata(&path).unwrap().len();
        let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        f.set_len(len - 3).unwrap();
        drop(f);
        {
            let log = open(tmp.path()).await;
            assert!(log.batch_at(100).is_some());
            assert!(log.batch_at(200).is_none(), "torn frame dropped");
            log.append_batch(batch(300, vec![])).await.unwrap();
        }
        let log = open(tmp.path()).await;
        assert!(log.batch_at(100).is_some());
        assert!(log.batch_at(300).is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn interior_corruption_fails_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(61, 8200, false);
        {
            let log = open(tmp.path()).await;
            log.append_batch(batch(100, vec![present(90, &d)]))
                .await
                .unwrap();
            log.append_batch(batch(200, vec![])).await.unwrap();
        }
        let path = tmp.path().join(TAIL_FILE);
        let mut bytes = std::fs::read(&path).unwrap();
        // Flip one byte inside the first frame's body (past header + frame
        // header) while the second frame follows intact
        let hdr = encode_header(&ident()).len();
        bytes[hdr + 8 + 4] ^= 0xff;
        std::fs::write(&path, &bytes).unwrap();
        let err = DescriptorLog::open(tmp.path(), ident()).await.unwrap_err();
        assert!(
            matches!(err, DescLogError::Corrupt { .. }),
            "expected Corrupt, got {err:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn identity_and_version_mismatch_fatal() {
        let tmp = tempfile::tempdir().unwrap();
        {
            let log = open(tmp.path()).await;
            log.append_batch(batch(100, vec![])).await.unwrap();
        }
        let mut other = ident();
        other.db_oid = 6;
        let err = DescriptorLog::open(tmp.path(), other).await.unwrap_err();
        assert!(matches!(
            err,
            DescLogError::ForeignLog {
                field: "db_oid",
                ..
            }
        ));

        let path = tmp.path().join(TAIL_FILE);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[2] = 9; // version u16 LE low byte
        std::fs::write(&path, &bytes).unwrap();
        let err = DescriptorLog::open(tmp.path(), ident()).await.unwrap_err();
        assert!(matches!(err, DescLogError::Version(9)));
    }

    /// A crossing moves the resume branch and leaves the log where it is, so a
    /// header naming an ancestor the chain places is this cluster's log. A
    /// branch the chain cannot place stays foreign — two standbys promoted
    /// independently share a timeline number
    #[tokio::test(flavor = "current_thread")]
    async fn a_header_on_an_ancestor_branch_opens_when_the_chain_places_it() {
        let tmp = tempfile::tempdir().unwrap();
        {
            let log = open(tmp.path()).await;
            log.append_batch(batch(100, vec![])).await.unwrap();
        }
        let crossed = DescLogIdentity {
            timeline: ident().timeline + 1,
            ..ident()
        };
        let err = DescriptorLog::open(tmp.path(), crossed.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                DescLogError::ForeignLog {
                    field: "timeline",
                    ..
                }
            ),
            "without a chain the number alone must refuse: {err:?}",
        );
        DescriptorLog::open_on_branch(tmp.path(), crossed.clone(), &[ident().timeline], None)
            .await
            .expect("chain places the log's own branch below the resume branch");
        let err = DescriptorLog::open_on_branch(tmp.path(), crossed, &[99], None)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                DescLogError::ForeignLog {
                    field: "timeline",
                    ..
                }
            ),
            "a chain that never names the log's branch must refuse: {err:?}",
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn append_idempotent_divergent_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(70, 8300, false);
        let log = open(tmp.path()).await;
        log.append_batch(batch(100, vec![present(90, &d)]))
            .await
            .unwrap();
        // Byte-identical replay no-ops
        log.append_batch(batch(100, vec![present(90, &d)]))
            .await
            .unwrap();
        assert_eq!(log.batch_at(100).unwrap().entries.len(), 1);
        let err = log.append_batch(batch(100, vec![])).await.unwrap_err();
        assert!(matches!(err, DescLogError::Corrupt { .. }));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gc_supersede_keeps_active_at_floor() {
        let tmp = tempfile::tempdir().unwrap();
        let d1 = desc(80, 8400, false);
        let d2 = desc(80, 8400, true);
        let log = open(tmp.path()).await;
        log.append_batch(batch(20, vec![present(10, &d1)]))
            .await
            .unwrap();
        log.append_batch(batch(60, vec![present(50, &d2)]))
            .await
            .unwrap();
        log.force_gc(Pos::new(100)).await.unwrap();
        assert_eq!(log.floor_at_write(), 100);
        // Active-at-floor survives, superseded predecessor dropped
        assert_eq!(
            log.descriptor_at(rfn(8400), 150),
            LookupResult::Present(d2.clone())
        );
        assert_eq!(log.descriptor_at(rfn(8400), 20), LookupResult::NotCovered);
        // Batches at/below floor exist only as entry carriers
        assert!(log.batch_at(20).is_none());
        assert!(log.batch_at(60).is_some());
        // Survives reopen from ckpt
        drop(log);
        let log = open(tmp.path()).await;
        assert_eq!(
            log.descriptor_at(rfn(8400), 150),
            LookupResult::Present(d2.clone())
        );
    }

    /// `maybe_gc`'s threshold counts entries compaction would actually drop,
    /// not everything sitting below the floor: a log of live relations
    /// declines, superseding them all trips it and retains one per key
    #[tokio::test(flavor = "current_thread")]
    async fn maybe_gc_counts_only_dead_entries() {
        let tmp = tempfile::tempdir().unwrap();
        let log = open(tmp.path()).await;
        let live: Vec<_> = (0..GC_DEAD_ENTRIES as u32)
            .map(|i| desc(9000 + i, 90000 + i, false))
            .collect();
        log.append_batch(batch(
            20,
            live.iter().map(|d| present(10, d)).collect::<Vec<_>>(),
        ))
        .await
        .unwrap();
        let entries = log.gauges().0;
        assert_eq!(entries, GC_DEAD_ENTRIES as u64);
        assert!(
            !log.maybe_gc(Pos::new(u64::MAX)).await.unwrap(),
            "nothing superseded"
        );
        assert_eq!(log.gauges().0, entries, "declined GC leaves the index");
        log.append_batch(batch(
            40,
            live.iter()
                .map(|d| present(30, &desc(d.oid, d.rfn.rel_node, true)))
                .collect::<Vec<_>>(),
        ))
        .await
        .unwrap();
        assert!(
            log.maybe_gc(Pos::new(u64::MAX)).await.unwrap(),
            "predecessors dead"
        );
        assert_eq!(
            log.gauges().0,
            GC_DEAD_ENTRIES as u64,
            "one active entry per key retained"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gc_drop_before_floor_no_resurrection() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(81, 8500, false);
        let log = open(tmp.path()).await;
        log.append_batch(batch(20, vec![present(10, &d)]))
            .await
            .unwrap();
        log.append_batch(batch(60, vec![tombstone(60, 81, 8500, LogValue::Dropped)]))
            .await
            .unwrap();
        log.force_gc(Pos::new(100)).await.unwrap();
        // Dropped at floor: whole chain gone, absence is inactive — never
        // the earlier Present
        assert_eq!(log.descriptor_at(rfn(8500), 300), LookupResult::NotCovered);
        assert_eq!(log.descriptor_by_oid_at(81, 300), LookupResult::NotCovered);
        drop(log);
        let log = open(tmp.path()).await;
        assert_eq!(log.descriptor_at(rfn(8500), 300), LookupResult::NotCovered);
        // Filenode reuse starts a fresh chain
        let mut reuse_inner = (*desc(82, 8500, false)).clone();
        reuse_inner.rfn = rfn(8500);
        let reuse = Arc::new(reuse_inner);
        log.append_batch(batch(400, vec![present(390, &reuse)]))
            .await
            .unwrap();
        assert!(matches!(
            log.descriptor_at(rfn(8500), 400),
            LookupResult::Present(_)
        ));
        assert_eq!(log.descriptor_at(rfn(8500), 380), LookupResult::NotCovered);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gc_retired_rotation_drops_old_chain() {
        let tmp = tempfile::tempdir().unwrap();
        let old = desc(83, 8600, false);
        let mut new_inner = (*desc(83, 8601, false)).clone();
        new_inner.rfn = rfn(8601);
        let new = Arc::new(new_inner);
        let log = open(tmp.path()).await;
        log.append_batch(batch(20, vec![present(10, &old)]))
            .await
            .unwrap();
        log.append_batch(batch(
            60,
            vec![
                tombstone(50, 83, 8600, LogValue::Retired),
                present(50, &new),
            ],
        ))
        .await
        .unwrap();
        log.force_gc(Pos::new(100)).await.unwrap();
        assert_eq!(log.descriptor_at(rfn(8600), 300), LookupResult::NotCovered);
        assert!(matches!(
            log.descriptor_at(rfn(8601), 300),
            LookupResult::Present(_)
        ));
        assert!(matches!(
            log.descriptor_by_oid_at(83, 300),
            LookupResult::Present(_)
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gc_keeps_batches_above_floor_whole() {
        let tmp = tempfile::tempdir().unwrap();
        let d1 = desc(84, 8700, false);
        let d2 = desc(84, 8700, true);
        let log = open(tmp.path()).await;
        log.append_batch(batch(20, vec![present(10, &d1)]))
            .await
            .unwrap();
        log.append_batch(batch(150, vec![present(140, &d2)]))
            .await
            .unwrap();
        log.append_batch(batch(200, vec![])).await.unwrap();
        log.force_gc(Pos::new(100)).await.unwrap();
        // Above floor: batch + stub retained for boot replay
        assert_eq!(log.batch_at(150).unwrap().entries.len(), 1);
        assert!(log.batch_at(200).unwrap().entries.is_empty());
        // At-floor active entry retained below
        assert_eq!(
            log.descriptor_at(rfn(8700), 100),
            LookupResult::Present(d1.clone())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn predecessor_before_uses_history_not_head() {
        let tmp = tempfile::tempdir().unwrap();
        let v1 = desc(85, 8800, false);
        let v2 = desc(85, 8800, true);
        let mut v3_inner = (*desc(85, 8800, true)).clone();
        v3_inner.rel_name = RelName::new("public", "renamed");
        let v3 = Arc::new(v3_inner);
        let log = open(tmp.path()).await;
        log.append_batch(batch(100, vec![present(90, &v1)]))
            .await
            .unwrap();
        log.append_batch(batch(200, vec![present(190, &v2)]))
            .await
            .unwrap();
        log.append_batch(batch(300, vec![present(290, &v3)]))
            .await
            .unwrap();
        // Replaying the middle boundary diffs against v1 even though the
        // loaded head is v3
        let pred = log.predecessor_before(85, 200).unwrap();
        assert_eq!(pred.value, LogValue::Present(v1.clone()));
        assert!(log.predecessor_before(85, 100).is_none());
        let pred = log.predecessor_before(85, 300).unwrap();
        assert_eq!(pred.value, LogValue::Present(v2.clone()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recover_seed_floor_from_old_checkpoint() {
        let tmp = tempfile::tempdir().unwrap();
        let seed = batch(100, vec![present(90, &desc(101, 6001, false))]);
        let bytes = encode_ckpt(&ident(), 100, Pos::ZERO, std::iter::once(&Arc::new(seed)));
        std::fs::write(tmp.path().join(CKPT_FILE), bytes).unwrap();
        let log = open(tmp.path()).await;
        assert_eq!(log.floor_at_write(), 90);
        log.force_gc(Pos::new(150)).await.unwrap();
        drop(log);
        assert_eq!(open(tmp.path()).await.floor_at_write(), 150);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn seed_rules() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(86, 8900, false);
        let log = open(tmp.path()).await;
        log.seed(batch(500, vec![present(400, &d)]), Pos::new(400))
            .await
            .unwrap();
        assert_eq!(log.covered_through(), 500);
        // Seed entry answers the aligned-prefix re-read
        assert!(matches!(
            log.descriptor_at(rfn(8900), 400),
            LookupResult::Present(_)
        ));
        let err = log
            .seed(batch(600, vec![]), Pos::new(600))
            .await
            .unwrap_err();
        assert!(matches!(err, DescLogError::Corrupt { .. }));
        drop(log);
        let log = open(tmp.path()).await;
        assert_eq!(log.covered_through(), 500);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn oversize_frame_len_fails_when_interior() {
        let tmp = tempfile::tempdir().unwrap();
        {
            let log = open(tmp.path()).await;
            log.append_batch(batch(100, vec![])).await.unwrap();
        }
        let path = tmp.path().join(TAIL_FILE);
        let mut bytes = std::fs::read(&path).unwrap();
        let hdr = encode_header(&ident()).len();
        // Claimed len fits nothing sane but extends past EOF → torn, repaired
        bytes[hdr..hdr + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        std::fs::write(&path, &bytes).unwrap();
        let log = open(tmp.path()).await;
        assert!(log.batch_at(100).is_none());
        drop(log);
        // Oversize len with enough trailing bytes to "fit" → interior garbage
        let mut bytes = std::fs::read(&path).unwrap();
        bytes.truncate(hdr);
        let huge = (MAX_FRAME + 1) as usize;
        bytes.extend_from_slice(&(MAX_FRAME + 1).to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.resize(hdr + 8 + huge, 0);
        std::fs::write(&path, &bytes).unwrap();
        let err = DescriptorLog::open(tmp.path(), ident()).await.unwrap_err();
        assert!(matches!(err, DescLogError::Corrupt { .. }));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ckpt_tail_overlap_dedupes_divergent_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(87, 9000, false);
        let b = batch(100, vec![present(90, &d)]);
        {
            let log = open(tmp.path()).await;
            log.append_batch(b.clone()).await.unwrap();
            log.force_gc(Pos::ZERO).await.unwrap();
        }
        // Simulate crash between GC's ckpt write and tail truncate: the
        // batch reappears in the tail
        let path = tmp.path().join(TAIL_FILE);
        let mut bytes = std::fs::read(&path).unwrap();
        push_frame(&mut bytes, &encode_batch(&Arc::new(b)));
        std::fs::write(&path, &bytes).unwrap();
        {
            let log = open(tmp.path()).await;
            assert_eq!(log.batch_at(100).unwrap().entries.len(), 1);
        }
        // Divergent duplicate fails closed
        let mut bytes = std::fs::read(&path).unwrap();
        push_frame(&mut bytes, &encode_batch(&Arc::new(batch(100, vec![]))));
        std::fs::write(&path, &bytes).unwrap();
        let err = DescriptorLog::open(tmp.path(), ident()).await.unwrap_err();
        assert!(matches!(err, DescLogError::Corrupt { .. }));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn present_oids_and_active_set() {
        let tmp = tempfile::tempdir().unwrap();
        let d1 = desc(88, 9100, false);
        let d2 = desc(89, 9101, false);
        let log = open(tmp.path()).await;
        log.append_batch(batch(100, vec![present(90, &d1), present(90, &d2)]))
            .await
            .unwrap();
        log.append_batch(batch(
            200,
            vec![tombstone(200, 89, 9101, LogValue::Dropped)],
        ))
        .await
        .unwrap();
        let mut oids = log.present_oids();
        oids.sort_unstable();
        assert_eq!(oids, [88]);
        assert_eq!(log.active_present_at(150).len(), 2);
        assert_eq!(log.active_present_at(250).len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ambiguity_precedes_chain_half_open() {
        let tmp = tempfile::tempdir().unwrap();
        let d1 = desc(90, 9200, false);
        let d2 = desc(90, 9200, true);
        let log = open(tmp.path()).await;
        log.append_batch(batch(100, vec![present(90, &d1)]))
            .await
            .unwrap();
        // Uncertain in-place change over [200, 300): final version Present
        // at commit next_lsn for future rows
        let mut b = batch(300, vec![present(300, &d2)]);
        b.ambiguities
            .push(amb(AmbiguityScope::Rfn(rfn(9200)), 200, 300));
        log.append_batch(b).await.unwrap();
        assert_eq!(
            log.descriptor_at(rfn(9200), 199),
            LookupResult::Present(d1.clone())
        );
        // [from, through): from covered, through not
        assert!(matches!(
            log.descriptor_at(rfn(9200), 200),
            LookupResult::Ambiguous(_)
        ));
        assert!(matches!(
            log.descriptor_at(rfn(9200), 299),
            LookupResult::Ambiguous(_)
        ));
        assert_eq!(
            log.descriptor_at(rfn(9200), 300),
            LookupResult::Present(d2.clone())
        );
        // Chain entry inside the interval stays shadowed even though it
        // exists: ambiguity wins over Present
        assert!(matches!(
            log.descriptor_at(rfn(9200), 250),
            LookupResult::Ambiguous(_)
        ));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ambiguity_scopes_oid_and_database() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(91, 9300, false);
        let log = open(tmp.path()).await;
        let mut b = batch(100, vec![present(90, &d)]);
        b.ambiguities.push(amb(AmbiguityScope::Oid(91), 200, 250));
        b.ambiguities
            .push(amb(AmbiguityScope::Database(5), 400, 450));
        log.append_batch(b).await.unwrap();
        // Oid scope hits by-oid lookup only
        assert!(matches!(
            log.descriptor_by_oid_at(91, 220),
            LookupResult::Ambiguous(_)
        ));
        assert!(matches!(
            log.descriptor_at(rfn(9300), 220),
            LookupResult::Present(_)
        ));
        // Database scope hits both
        assert!(matches!(
            log.descriptor_at(rfn(9300), 420),
            LookupResult::Ambiguous(_)
        ));
        assert!(matches!(
            log.descriptor_by_oid_at(91, 420),
            LookupResult::Ambiguous(_)
        ));
        // Shared-catalog db_node 0 skips database-scoped ambiguity
        let shared = RelFileNode {
            spc_node: 1664,
            db_node: 0,
            rel_node: 9300,
        };
        assert_eq!(log.descriptor_at(shared, 420), LookupResult::NotCovered);
        // Foreign db answers before ambiguity
        let foreign = RelFileNode {
            spc_node: 1663,
            db_node: 999,
            rel_node: 9300,
        };
        assert_eq!(log.descriptor_at(foreign, 420), LookupResult::ForeignDb);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn ambiguity_round_trip_and_idempotent_append() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(92, 9400, false);
        let mut b = batch(100, vec![present(90, &d)]);
        b.ambiguities
            .push(amb(AmbiguityScope::Rfn(rfn(9400)), 50, 100));
        {
            let log = open(tmp.path()).await;
            log.append_batch(b.clone()).await.unwrap();
            // Byte-identical replay no-ops
            log.append_batch(b.clone()).await.unwrap();
            // Same entries, divergent ambiguities fail closed
            let mut divergent = b.clone();
            divergent.ambiguities = vec![amb(AmbiguityScope::Rfn(rfn(9400)), 50, 120)];
            let err = log.append_batch(divergent).await.unwrap_err();
            assert!(matches!(err, DescLogError::Corrupt { .. }));
        }
        let log = open(tmp.path()).await;
        assert!(matches!(
            log.descriptor_at(rfn(9400), 60),
            LookupResult::Ambiguous(a) if a.through_lsn == 100
        ));
        assert_eq!(
            log.stats_handle()
                .lookups_ambiguous
                .load(std::sync::atomic::Ordering::Relaxed),
            1,
        );
        assert!(matches!(
            log.descriptor_at(rfn(9400), 100),
            LookupResult::Present(_)
        ));
        assert_eq!(log.batch_at(100).unwrap().ambiguities.len(), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn gc_keeps_ambiguity_spanning_floor() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(93, 9500, false);
        let log = open(tmp.path()).await;
        let mut b = batch(60, vec![present(10, &d)]);
        // Wholly below floor: dead, no lookup lands under it
        b.ambiguities
            .push(amb(AmbiguityScope::Rfn(rfn(9500)), 20, 40));
        // Spans floor: still answers lookups at/above it
        b.ambiguities
            .push(amb(AmbiguityScope::Rfn(rfn(9500)), 80, 150));
        log.append_batch(b).await.unwrap();
        log.force_gc(Pos::new(100)).await.unwrap();
        assert!(matches!(
            log.descriptor_at(rfn(9500), 120),
            LookupResult::Ambiguous(a) if a.from_lsn == 80
        ));
        assert_eq!(log.batch_at(60).unwrap().ambiguities.len(), 1);
        drop(log);
        let log = open(tmp.path()).await;
        assert!(matches!(
            log.descriptor_at(rfn(9500), 120),
            LookupResult::Ambiguous(_)
        ));
        assert_eq!(
            log.descriptor_at(rfn(9500), 160),
            LookupResult::Present(d.clone())
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn intersecting_is_overlap_under_every_key() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(96, 9800, false);
        let log = open(tmp.path()).await;
        let mut b = batch(400, vec![present(400, &d)]);
        // Sibling pair one physical verdict publishes
        b.ambiguities
            .push(amb(AmbiguityScope::Rfn(rfn(9800)), 200, 400));
        b.ambiguities.push(amb(AmbiguityScope::Oid(96), 200, 400));
        b.ambiguities
            .push(amb(AmbiguityScope::Database(5), 900, 950));
        log.append_batch(b).await.unwrap();
        let hits = |from, through| {
            log.ambiguities_intersecting(rfn(9800), Some(96), from, through)
                .len()
        };
        // Both keys answer; the caller narrows per record
        assert_eq!(hits(250, 500), 2, "rfn + oid siblings");
        assert_eq!(
            log.ambiguities_intersecting(rfn(9800), None, 250, 500)
                .len(),
            1,
            "oid omitted: rfn key only",
        );
        // Interval opening below the range still covers records inside it
        assert_eq!(hits(300, 500), 2);
        // Half-open both sides: touching at an endpoint is not overlap
        assert_eq!(hits(400, 500), 0, "range starts at through_lsn");
        assert_eq!(hits(100, 200), 0, "range ends at from_lsn");
        assert_eq!(hits(900, 910), 1, "database scope reaches the rfn path");
        // Foreign db never fences
        let foreign = RelFileNode {
            spc_node: 1663,
            db_node: 999,
            rel_node: 9800,
        };
        assert!(
            log.ambiguities_intersecting(foreign, Some(96), 0, u64::MAX)
                .is_empty()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sibling_scopes_survive_gc_and_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(97, 9900, false);
        {
            let log = open(tmp.path()).await;
            let mut b = batch(300, vec![present(300, &d)]);
            b.ambiguities
                .push(amb(AmbiguityScope::Rfn(rfn(9900)), 100, 300));
            b.ambiguities.push(amb(AmbiguityScope::Oid(97), 100, 300));
            log.append_batch(b).await.unwrap();
            log.force_gc(Pos::new(200)).await.unwrap();
            assert_eq!(log.rfn_ambiguities(rfn(9900)).len(), 1);
            assert_eq!(log.oid_ambiguities(97).len(), 1);
        }
        let log = open(tmp.path()).await;
        assert!(matches!(
            log.descriptor_at(rfn(9900), 250),
            LookupResult::Ambiguous(_)
        ));
        assert!(matches!(
            log.descriptor_by_oid_at(97, 250),
            LookupResult::Ambiguous(_)
        ));
        assert_eq!(log.batch_at(300).unwrap().ambiguities.len(), 2);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn covering_scan_answers_past_stale_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(98, 10000, false);
        let log = open(tmp.path()).await;
        let mut b = batch(5000, vec![present(5000, &d)]);
        // Long run of intervals that closed before the query point
        for i in 0..64u64 {
            b.ambiguities.push(amb(
                AmbiguityScope::Rfn(rfn(10000)),
                100 + i * 10,
                105 + i * 10,
            ));
        }
        b.ambiguities
            .push(amb(AmbiguityScope::Rfn(rfn(10000)), 2000, 3000));
        // Opens after the query point: prefix bound must exclude it
        b.ambiguities
            .push(amb(AmbiguityScope::Rfn(rfn(10000)), 4000, 4500));
        log.append_batch(b).await.unwrap();
        assert!(matches!(
            log.descriptor_at(rfn(10000), 2500),
            LookupResult::Ambiguous(a) if a.from_lsn == 2000
        ));
        assert_eq!(
            log.descriptor_at(rfn(10000), 3500),
            LookupResult::NotCovered
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn old_format_rejected_both_files() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(95, 9700, false);
        {
            let log = open(tmp.path()).await;
            log.append_batch(batch(100, vec![present(90, &d)]))
                .await
                .unwrap();
            log.force_gc(Pos::ZERO).await.unwrap();
        }
        // Pre-ambiguity v1 and pre-fence v2 dirs both reject at open, ckpt or
        // tail alike; the explicit epoch reset (--ignore-cursor /
        // re-bootstrap) is the only way forward, never silent translation —
        // a v2 interval was published for read-identical drift too and would
        // fence rows v2 decoded fine
        for file in [TAIL_FILE, CKPT_FILE] {
            let path = tmp.path().join(file);
            let orig = std::fs::read(&path).unwrap();
            for stale in [1u8, 2] {
                let mut bytes = orig.clone();
                bytes[2] = stale; // version u16 LE low byte
                std::fs::write(&path, &bytes).unwrap();
                let err = DescriptorLog::open(tmp.path(), ident()).await.unwrap_err();
                assert!(
                    matches!(err, DescLogError::Version(v) if v == u16::from(stale)),
                    "{file} v{stale}"
                );
            }
            std::fs::write(&path, &orig).unwrap();
        }
        let log = open(tmp.path()).await;
        assert!(!log.is_empty());
    }

    /// v3 frame: descriptors end before ancestor and domain element counts
    fn v3_frame(b: &BatchRecord) -> Vec<u8> {
        let mut body = encode_batch(b);
        for entry in b.entries.iter().rev() {
            if let LogValue::Present(d) = &entry.value {
                let mut enc = Vec::new();
                encode_descriptor(&mut enc, d);
                let at = body.windows(enc.len()).rposition(|w| w == enc).unwrap();
                body.drain(at + enc.len() - 8..at + enc.len());
            }
        }
        body
    }

    fn v3_header() -> Vec<u8> {
        let mut out = encode_header(&ident());
        out[2] = 3;
        out
    }

    #[tokio::test(flavor = "current_thread")]
    async fn v3_log_upgrades_in_place() {
        let tmp = tempfile::tempdir().unwrap();
        let (d0, d1) = (desc(95, 9700, false), desc(96, 9800, true));
        let mut ckpt = v3_header();
        push_frame(&mut ckpt, &encode_meta(100, 50));
        push_frame(&mut ckpt, &v3_frame(&batch(100, vec![present(90, &d0)])));
        std::fs::write(tmp.path().join(CKPT_FILE), &ckpt).unwrap();
        let mut tail = v3_header();
        let dropped = tombstone(195, 95, 9700, LogValue::Dropped);
        push_frame(
            &mut tail,
            &v3_frame(&batch(200, vec![present(190, &d1), dropped])),
        );
        std::fs::write(tmp.path().join(TAIL_FILE), &tail).unwrap();
        assert!(
            DescriptorLog::predates(tmp.path(), ANCESTRY_VERSION)
                .await
                .unwrap()
        );

        let log = open(tmp.path()).await;
        assert!(
            !DescriptorLog::predates(tmp.path(), ANCESTRY_VERSION)
                .await
                .unwrap()
        );
        assert_eq!(log.covered_through(), 100);
        let d2 = desc(97, 9900, false);
        log.append_batch(batch(300, vec![present(290, &d2)]))
            .await
            .unwrap();
        drop(log);

        let log = open(tmp.path()).await;
        for (d, lsn) in [(&d0, 95), (&d1, 195), (&d2, 295)] {
            assert_eq!(
                log.descriptor_at(d.rfn, lsn),
                LookupResult::Present(d.clone()),
            );
        }
        assert_eq!(log.descriptor_at(d0.rfn, 196), LookupResult::Dropped);
    }

    /// v4 frame: descriptors and their ancestors end before domain element
    /// counts
    fn v4_frame(b: &BatchRecord) -> Vec<u8> {
        let mut body = encode_batch(b);
        for entry in b.entries.iter().rev() {
            if let LogValue::Present(d) = &entry.value {
                for d in std::iter::once(d).chain(&d.ancestors) {
                    let mut enc = Vec::new();
                    encode_descriptor(&mut enc, d);
                    let at = body.windows(enc.len()).rposition(|w| w == enc).unwrap();
                    body.drain(at + enc.len() - 4..at + enc.len());
                }
            }
        }
        body
    }

    #[tokio::test(flavor = "current_thread")]
    async fn v4_log_resolves_domains_at_open() {
        let with_ancestor = |d: RelDescriptor, a: RelDescriptor| {
            Arc::new(RelDescriptor {
                ancestors: vec![Arc::new(a)],
                ..d
            })
        };
        let counter = |d: Arc<RelDescriptor>| {
            let mut d = (*d).clone();
            d.attributes[2].type_oid = 16386;
            d.attributes[2].type_name = "counter".into();
            d
        };
        let logged = with_ancestor(counter(desc(98, 9980, true)), counter(desc(99, 9990, true)));
        let want = with_ancestor(
            (*desc(98, 9980, true)).clone(),
            (*desc(99, 9990, true)).clone(),
        );
        let tmp = tempfile::tempdir().unwrap();
        let mut tail = encode_header(&ident());
        tail[2] = 4;
        push_frame(
            &mut tail,
            &v4_frame(&batch(
                100,
                vec![
                    present(90, &logged),
                    tombstone(90, 97, 9970, LogValue::Dropped),
                ],
            )),
        );
        std::fs::write(tmp.path().join(TAIL_FILE), &tail).unwrap();
        assert!(
            DescriptorLog::predates(tmp.path(), DOMAIN_ELEM_VERSION)
                .await
                .unwrap()
        );

        let types = [(20, "int8", 0), (23, "int4", 0), (16386, "counter", 23)]
            .into_iter()
            .map(|(oid, typname, typbasetype)| {
                let row = TypeRow {
                    oid,
                    typname: typname.into(),
                    typbasetype,
                    typtypmod: -1,
                    typelem: 0,
                };
                (oid, row)
            })
            .collect();
        let log = DescriptorLog::open_on_branch(tmp.path(), ident(), &[], Some(&types))
            .await
            .unwrap();
        assert_eq!(
            log.descriptor_at(want.rfn, 95),
            LookupResult::Present(want.clone())
        );
        drop(log);
        assert!(
            !DescriptorLog::predates(tmp.path(), DOMAIN_ELEM_VERSION)
                .await
                .unwrap()
        );
        let log = open(tmp.path()).await;
        assert_eq!(log.descriptor_at(want.rfn, 95), LookupResult::Present(want));
        assert_eq!(log.descriptor_at(rfn(9970), 95), LookupResult::Dropped);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn evidence_round_trip_divergence_fails() {
        let tmp = tempfile::tempdir().unwrap();
        let d = desc(94, 9600, false);
        let mut b = batch(200, vec![present(190, &d)]);
        b.commit_lsn = 180;
        b.observations = vec![
            RelationObservation {
                oid: Some(94),
                rfn: None,
                first_touch_lsn: 185,
                smgr_create_lsn: None,
                kind: ObservationKind::AffectedOid,
            },
            RelationObservation {
                oid: None,
                rfn: Some(rfn(9600)),
                first_touch_lsn: 185,
                smgr_create_lsn: Some(186),
                kind: ObservationKind::SmgrCreate,
            },
        ];
        {
            let log = open(tmp.path()).await;
            log.append_batch(b.clone()).await.unwrap();
            // Identical evidence no-ops
            log.append_batch(b.clone()).await.unwrap();
        }
        let log = open(tmp.path()).await;
        let stored = log.batch_at(200).unwrap();
        assert_eq!(*stored, b);
        assert_eq!(stored.digest(), b.digest());
        // Same final entries, divergent evidence fails closed
        let mut divergent = b.clone();
        divergent.observations[0].first_touch_lsn = 184;
        assert_ne!(divergent.digest(), b.digest());
        let err = log.append_batch(divergent).await.unwrap_err();
        assert!(matches!(err, DescLogError::Corrupt { .. }));
        let mut divergent = b.clone();
        divergent.commit_lsn = 181;
        let err = log.append_batch(divergent).await.unwrap_err();
        assert!(matches!(err, DescLogError::Corrupt { .. }));
    }

    fn load(bytes: &[u8], repairable: bool) -> Result<(u64, u16)> {
        load_frames(
            bytes,
            TAIL_FILE,
            &ident(),
            &[],
            &mut Index::default(),
            repairable,
            None,
        )
    }

    fn corrupt_detail(r: Result<impl std::fmt::Debug>) -> String {
        let msg = r.unwrap_err().to_string();
        let (head, detail) = msg.split_once(": ").unwrap();
        assert!(head.starts_with("descriptor log corrupt at "), "{msg}");
        detail.to_owned()
    }

    #[test]
    fn foreign_headers_name_the_mismatched_field() {
        let cases = [
            (
                "pg_major",
                DescLogIdentity {
                    pg_major: 16,
                    ..ident()
                },
            ),
            (
                "system_id",
                DescLogIdentity {
                    system_id: "1".into(),
                    ..ident()
                },
            ),
            (
                "wal_seg_size",
                DescLogIdentity {
                    wal_seg_size: 1 << 30,
                    ..ident()
                },
            ),
        ];
        for (want, id) in cases {
            let err = load(&encode_header(&id), false).unwrap_err().to_string();
            let prefix = format!("foreign descriptor log: {want} mismatch");
            assert!(err.starts_with(&prefix), "{err}");
        }
        let mut bytes = encode_header(&ident());
        bytes[0] = b'X';
        assert!(corrupt_detail(load(&bytes, true)).starts_with("bad magic"));
    }

    #[test]
    fn torn_frames_repair_only_in_tail() {
        let header = encode_header(&ident());
        let mut torn = header.clone();
        torn.extend_from_slice(&[1, 0, 0]);
        assert_eq!(load(&torn, true).unwrap(), (header.len() as u64, VERSION));
        assert_eq!(corrupt_detail(load(&torn, false)), "torn frame header");

        let mut bad_crc = header.clone();
        push_frame(&mut bad_crc, &encode_meta(1, 2));
        let last = bad_crc.len() - 1;
        bad_crc[last] ^= 0xff;
        assert_eq!(load(&bad_crc, true).unwrap().0, header.len() as u64);

        let mut unknown = header;
        push_frame(&mut unknown, &[9]);
        assert_eq!(corrupt_detail(load(&unknown, true)), "unknown frame tag 9");
    }

    fn decode_body(body: &[u8]) -> Result<BatchRecord> {
        assert_eq!(body[0], TAG_BATCH);
        decode_batch(&mut Cur::new(&body[1..], TAIL_FILE, 1), VERSION)
    }

    #[test]
    fn batch_decode_rejects_unknown_tags() {
        let retired = encode_batch(&batch(1, vec![tombstone(1, 7, 7, LogValue::Retired)]));
        let mut scoped = batch(2, Vec::new());
        scoped.ambiguities = vec![amb(AmbiguityScope::Database(5), 1, 2)];
        let scoped = encode_batch(&scoped);
        let mut observed = batch(3, Vec::new());
        observed.observations = vec![RelationObservation {
            oid: None,
            rfn: None,
            first_touch_lsn: 1,
            smgr_create_lsn: None,
            kind: ObservationKind::FullScan,
        }];
        let observed_body = encode_batch(&observed);
        assert_eq!(decode_body(&observed_body).unwrap(), observed);
        let observed = observed_body;
        let present = encode_batch(&batch(4, vec![present(1, &desc(16400, 16400, false))]));
        // Wire order: rfn, oids, names, kind, persistence, replident
        let replident = 46 + 24 + (4 + 6) + (4 + 6) + 2;
        assert_eq!(present[replident], 0);
        let cases = [
            (&retired, retired.len() - 9, 2, "unknown entry kind 9"),
            (&scoped, scoped.len() - 26, 2, "unknown ambiguity scope 9"),
            (&scoped, scoped.len() - 5, 1, "unknown ambiguity reason 9"),
            (
                &observed,
                observed.len() - 1,
                2,
                "unknown observation kind 9",
            ),
            (&present, replident, 0, "unknown replident tag 9"),
        ];
        for (body, at, was, want) in cases {
            assert_eq!(body[at], was, "{want}");
            let mut bad = body.clone();
            bad[at] = 9;
            assert_eq!(corrupt_detail(decode_body(&bad)), want);
        }
        assert_eq!(
            corrupt_detail(decode_body(&retired[..retired.len() - 1])),
            "short read: need 4, have 3"
        );
        let mut bad = present.clone();
        let name = bad.windows(4).position(|w| w == b"int8").unwrap();
        bad[name] = 0xff;
        assert!(corrupt_detail(decode_body(&bad)).starts_with("utf8: "));
    }

    #[test]
    fn raw_missing_default_round_trips() {
        let mut d = (*desc(16401, 16401, true)).clone();
        let raw = vec![0xab, 0xcd, 0xef, 0x12];
        d.attributes[2].missing_default = Some(MissingDefault::Raw(raw.clone()));
        let rec = batch(5, vec![present(1, &Arc::new(d))]);
        let body = encode_batch(&rec);
        assert_eq!(decode_body(&body).unwrap(), rec);
        let at = body.windows(4).position(|w| w == raw).unwrap() - 5;
        assert_eq!(body[at], 2);
        let mut bad = body.clone();
        bad[at] = 7;
        assert_eq!(corrupt_detail(decode_body(&bad)), "missing_default tag 7");
    }

    #[test]
    fn numeric_text_default_decodes_as_live_capture() {
        let mut d = (*desc(16401, 16401, true)).clone();
        let base = d.attributes[2].clone();
        let numeric = |text: &str| RelAttr {
            type_oid: crate::schema::NUMERICOID,
            missing_default: Some(text.into()),
            ..base.clone()
        };
        d.attributes = vec![numeric("12.50"), numeric("pi"), base];
        d.attributes[2].missing_default = Some("12.50".into());
        let rec = batch(5, vec![present(1, &Arc::new(d))]);
        let got = decode_body(&encode_batch(&rec)).unwrap();
        let desc = got.entries[0].value.present().unwrap();
        // anyarray_send(attmissingval) for numeric default 12.50
        let hex = "0000000100000000000006a400000001000000010000000c0002000000000002000c1388";
        let send: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let live = crate::backfill::tuple::missing_from_send(crate::schema::NUMERICOID, &send);
        let defaults: Vec<_> = desc.attributes.iter().map(|a| &a.missing_default).collect();
        assert_eq!(
            defaults,
            [
                &live.map(MissingDefault::Raw),
                &Some("pi".into()),
                &Some("12.50".into())
            ]
        );
    }
}

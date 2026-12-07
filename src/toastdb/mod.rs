//! TOAST chunk history in append-only log segments, indexed by a
//! log-structured merge tree of slot and value entries. Same as-of model as
//! the ClickHouse mirror. Puts append without syncing and [`ToastDb::cover`]
//! makes them durable before a resume floor is persisted. A flusher thread
//! writes full memtables as sorted runs, and a merger thread merges runs of
//! similar size and drops versions the durable release floor supersedes.
//! Compaction copies live bodies out of sparse sealed segments

mod bits;
#[cfg(test)]
mod full;
mod index;
mod log;
mod merge;
pub mod migration;
#[cfg(feature = "rocksdb")]
mod rocks;
mod run;
mod state;

use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard, OnceLock, RwLock, Weak};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use foldhash::HashMap;

use crate::emitter_config::ToastSettings;
use crate::manifest::SourceIdentity;
use crate::pos::{Floor, Gate, Pos};
use crate::toast::fetched::FetchedValue;
use crate::toast::{ChunkStore, ChunkStoreError, ToastRow};
use crate::xact::spill::ToastDelete;
use index::{
    BIRTH, Body, Mem, Meta, Op, Tid, View, address, file_of, offset_of, slot_key, slot_parts,
};
use log::{Entry, Manifest, Scanned};
use merge::{MEMTABLE, Unlinked};
use run::{Run, SK, SLOT_PREFIX, VALUE_PREFIX, distinct};
use state::LocalState;

#[cfg(feature = "rocksdb")]
pub use rocks::RocksStats;

const MANIFEST: &str = "toast.manifest";
/// Held while open, so two processes never share a store
const LOCK: &str = "toast.lock";
/// Present once a RocksDB index replaced the built-in one
const ROCKS_INDEX: &str = "toast.rocks";
/// Active log rolls into a sealed segment past this offset
const SEGMENT_BYTES: u64 = if cfg!(test) { 4096 } else { 256 << 20 };
/// Log growth between body compactions
const COMPACT_EVERY: u64 = if cfg!(test) { 1 } else { 256 << 20 };
/// Live bytes one compaction copies at most
const COMPACT_BYTES: u64 = if cfg!(test) { 64 } else { 256 << 20 };
/// Body bytes one relocation batch appends
const RELOCATE_BATCH: u64 = if cfg!(test) { 256 } else { 4 << 20 };
/// Memtables waiting for the flusher before puts wait too
const MAX_FROZEN: usize = 2;
/// Least log growth a RocksDB index may see without a compaction releasing
/// versions, larger indexes wait for 64 times their size
#[cfg(feature = "rocksdb")]
const RELEASE_EVERY: u64 = if cfg!(test) { 1 << 20 } else { 4 << 30 };
/// Retry delay when compaction fails and the floor hasn't moved
const RETRY_MIN: Duration = Duration::from_millis(if cfg!(test) { 1 } else { 1000 });
const RETRY_MAX: Duration = Duration::from_secs(60);

/// One handle per directory: bootstrap, backfills and the live pipeline
/// each build a resolver, and the log has one writer
static OPEN: LazyLock<Mutex<HashMap<PathBuf, Weak<Owner>>>> = LazyLock::new(Default::default);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Log,
    Run,
}

fn file_name(id: u64, kind: Kind) -> String {
    match kind {
        Kind::Log => format!("toast.{id}.log"),
        Kind::Run => format!("toast.{id}.run"),
    }
}

fn parse_name(name: &str) -> Option<(u64, Kind)> {
    let (id, ext) = name.strip_prefix("toast.")?.split_once('.')?;
    let kind = match ext {
        "log" => Kind::Log,
        "run" => Kind::Run,
        _ => return None,
    };
    Some((id.parse().ok()?, kind))
}

fn log_name(id: u32) -> String {
    file_name(id.into(), Kind::Log)
}

fn run_name(id: u64) -> String {
    file_name(id, Kind::Run)
}

struct Writer {
    active: Arc<File>,
    /// Next batch position in the active log
    len: u64,
    next_id: u32,
    /// Log bytes appended since the last body compaction
    grown: u64,
    /// Log position the newest frozen memtable covers
    frozen: u64,
}

/// Unreadable batch where replay stopped. Keep it until restart checks
/// confirm the intact log is enough or the store is cleared.
struct Damage {
    why: String,
    /// Later segments to remove along with the unreadable tail
    later: Vec<u32>,
}

/// Memtable handed to the flusher with the log state it covers
struct Frozen {
    mem: Arc<RwLock<Mem>>,
    covered: u64,
    meta: Meta,
    /// Log holding `covered`, synced before a manifest names it
    log: Arc<File>,
    epoch: u64,
}

/// Live birth a compaction copies
struct Move {
    key: [u8; SK],
    generation: u32,
    tid: Tid,
    id: u32,
    seq: u32,
    lsn: u64,
    body: Body,
}

/// Sealed log segment a compaction empties: id, handle, size
type Victim = (u32, Arc<File>, u64);

type SeedGate = Arc<tokio::sync::Mutex<()>>;

pub struct Inner {
    dir: PathBuf,
    _lock: File,
    writer: Mutex<Writer>,
    /// State the newest manifest holds, locked while one is written
    published: Mutex<Manifest>,
    meta: RwLock<Meta>,
    view: RwLock<Arc<View>>,
    /// Open logs by id. Readers hold it while planning, so a compaction
    /// drops a file only once no plan can name it
    files: RwLock<HashMap<u32, Arc<File>>>,
    /// Gate per `(db, rel)`, held by each seed page or heap copy and each
    /// migrating mirror rewrite, so rows read before a rewrite land before it
    seeding: Mutex<HashMap<(u32, u32), SeedGate>>,
    /// Frozen memtables not yet written
    pending: Mutex<usize>,
    /// Puts other than a seed's that wait for or hold the writer. Changes
    /// to zero happen under `pending` and notify `flushed`
    urgent_puts: AtomicUsize,
    flushed: Condvar,
    flush_tx: Mutex<Option<Sender<Arc<Frozen>>>>,
    poked: Mutex<bool>,
    poke: Condvar,
    /// Keep merge inputs published and prevent merges from dropping
    /// versions between checking and copying them.
    merging: Mutex<()>,
    /// Prevent concurrent compactions from removing the same segments
    compacting: Mutex<()>,
    /// Segments marked for deletion in the synced log
    doomed: Mutex<Vec<u32>>,
    /// Block writes until the unreadable batch is removed
    damage: Mutex<Option<Damage>>,
    next_run: AtomicU64,
    /// Bumped by a clear, cancelling background work begun before it
    epoch: AtomicU64,
    stop: AtomicBool,
    /// First background failure, writes and syncs refuse after it
    failed: OnceLock<String>,
    /// Held across each log fsync and its latch, see [`Inner::sync_log`]
    syncing: Mutex<()>,
    /// Slot versions merges dropped
    released: AtomicU64,
    index_written: AtomicU64,
    #[cfg(feature = "rocksdb")]
    shadow: OnceLock<rocks::Rocks>,
    /// Log bytes appended since open, and the compaction count and
    /// appended bytes when the index last released
    #[cfg(feature = "rocksdb")]
    appended: AtomicU64,
    #[cfg(feature = "rocksdb")]
    release_seen: Mutex<(u64, u64)>,
}

/// Owner of the background threads, joined on drop
struct Owner {
    core: Arc<Inner>,
    workers: Vec<JoinHandle<()>>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.core.stop.store(true, Relaxed);
        self.core
            .flush_tx
            .lock()
            .expect("toastdb flusher poisoned")
            .take();
        self.core.wake();
        for t in self.workers.drain(..) {
            drop(t.join());
        }
        #[cfg(all(test, feature = "rocksdb"))]
        if !std::thread::panicking()
            && let Some(shadow) = self.core.shadow_stats()
        {
            assert!(!shadow.broken, "rocks index stopped");
            assert_eq!(shadow.mismatches, 0, "rocks index disagrees");
        }
    }
}

/// Shared handle, see [`ToastDb::open`]
#[derive(Clone)]
pub struct ToastDb {
    owner: Arc<Owner>,
    /// Puts yield to other handles' puts, see [`ToastDb::seeding`]
    seed: bool,
}

impl std::ops::Deref for ToastDb {
    type Target = Inner;

    fn deref(&self) -> &Inner {
        &self.owner.core
    }
}

fn missing(what: String) -> ChunkStoreError {
    ChunkStoreError::Local(what)
}

fn missing_file(id: u32) -> ChunkStoreError {
    missing(format!("toastdb file {id} is missing"))
}

impl ToastDb {
    /// Shared handle to the store under `dir`, created empty when absent.
    /// Replays logs past the manifest, drops a torn tail and removes files
    /// nothing references
    pub fn open(dir: &Path) -> Result<Self, ChunkStoreError> {
        #[cfg(all(test, feature = "rocksdb"))]
        return Self::open_indexed(
            dir,
            &crate::emitter_config::RocksSettings {
                cache_bytes: std::num::NonZeroUsize::new(8 << 20),
                write_buffer_bytes: std::num::NonZeroUsize::new(64 << 10),
                shadow: true,
                ..Default::default()
            },
        );
        #[cfg(not(all(test, feature = "rocksdb")))]
        Self::open_with(dir, Inner::refuse_rocks_index)
    }

    /// [`Self::open`] with a RocksDB index, attached before any memtable
    /// freezes so replayed entries reach it
    #[cfg(feature = "rocksdb")]
    pub fn open_indexed(
        dir: &Path,
        rocks: &crate::emitter_config::RocksSettings,
    ) -> Result<Self, ChunkStoreError> {
        Self::open_with(dir, |core| core.shadow_rocks(rocks))
    }

    fn open_with(
        dir: &Path,
        attach: impl FnOnce(&Inner) -> Result<(), ChunkStoreError>,
    ) -> Result<Self, ChunkStoreError> {
        std::fs::create_dir_all(dir)?;
        let dir = std::fs::canonicalize(dir)?;
        let mut open = OPEN.lock().expect("toastdb stores poisoned");
        if let Some(owner) = open.get(&dir).and_then(Weak::upgrade) {
            attach(&owner.core)?;
            return Ok(Self { owner, seed: false });
        }
        let (core, rx) = Inner::open(dir.clone())?;
        let core = Arc::new(core);
        let flusher = core.clone();
        let merger = core.clone();
        let workers = vec![
            std::thread::Builder::new()
                .name("toastdb flush".into())
                .spawn(move || flusher.flusher(rx))?,
            std::thread::Builder::new()
                .name("toastdb merge".into())
                .spawn(move || merger.merger())?,
        ];
        let owner = Arc::new(Owner { core, workers });
        attach(&owner.core)?;
        if !owner.core.damaged() {
            owner.core.maybe_freeze(&mut owner.core.writer(), false);
        }
        open.insert(dir, Arc::downgrade(&owner));
        Ok(Self { owner, seed: false })
    }

    /// Make every completed put durable and return intact log position
    pub async fn sync(&self) -> Result<u64, ChunkStoreError> {
        self.blocking(|s| {
            let w = s.writer();
            s.sync_active(&w)?;
            Ok::<_, io::Error>(w.len)
        })
        .await
    }

    /// Seal an ordered WAL prefix after its mirror effects have been submitted
    pub async fn cover(
        &self,
        source: &SourceIdentity,
        floor: Pos<Floor>,
    ) -> Result<(), ChunkStoreError> {
        let source = source.clone();
        self.blocking(move |s| {
            s.healthy()?;
            let mut w = s.writer();
            let through = s
                .meta
                .read()
                .expect("toastdb meta poisoned")
                .coverage
                .through(&source);
            if through.is_some_and(|lsn| lsn >= floor.get()) {
                return Ok(());
            }
            let cover = Entry::Cover {
                source: &source,
                floor,
            };
            s.append_apply(&mut w, &[cover])?;
            s.sync_active(&w)
        })
        .await
    }

    pub fn check_resume(
        &self,
        source: &SourceIdentity,
        floor: Pos<Floor>,
    ) -> Result<(), ChunkStoreError> {
        if self.state()? != LocalState::Ready {
            return Err(ChunkStoreError::Local(format!(
                "{} is not ready: bootstrap with mode = \"local\", or migrate with \
                 mode = \"shadow\" and new_mode = \"local\" until it reports caught up",
                self.dir.display()
            )));
        }
        self.check_coverage(source, floor)?;
        Ok(self.repair()?)
    }

    /// Check whether the intact log covers the requested restart position
    fn check_coverage(
        &self,
        source: &SourceIdentity,
        floor: Pos<Floor>,
    ) -> Result<(), ChunkStoreError> {
        let meta = self.meta.read().expect("toastdb meta poisoned");
        let through = meta.coverage.through(source);
        let retained = meta.retained;
        if retained <= floor.get() && through.is_some_and(|lsn| floor.get() <= lsn) {
            return Ok(());
        }
        Err(ChunkStoreError::Local(format!(
            "toastdb cannot resume at {floor} on timeline {} of system {}. \
             Oldest retained position is {}. Last covered position is {}{}. \
             Restore a matching store and cursor or bootstrap again.",
            source.timeline,
            source.system_id,
            Pos::<Floor>::new(retained),
            through.map_or_else(
                || "unknown".into(),
                |lsn| Pos::<Floor>::new(lsn).to_string()
            ),
            self.damage_note(),
        )))
    }

    /// Identity the last clear gave this store
    pub fn id(&self) -> io::Result<Option<u64>> {
        state::read_id(&self.dir)
    }

    /// Check that store `id` holds the `bytes` an extraction synced
    pub fn check_extracted(&self, id: u64, bytes: u64) -> Result<(), ChunkStoreError> {
        let len = self.writer().len;
        let found = self.id()?;
        if found == Some(id) && len >= bytes && self.state()? == LocalState::Ready {
            return Ok(self.repair()?);
        }
        Err(ChunkStoreError::Local(format!(
            "toastdb extraction needs {bytes} intact log bytes of store {id}. \
             Found {len} in store {}{}. Restore a matching store.",
            found.map_or_else(|| "without identity".into(), |f| f.to_string()),
            self.damage_note()
        )))
    }

    /// Keep the intact log if it covers `floor` and includes any recorded
    /// seed rows. Otherwise, restart migration while the old mode serves reads.
    pub async fn recover_migration(
        &self,
        source: &SourceIdentity,
        floor: Pos<Floor>,
    ) -> Result<(), ChunkStoreError> {
        let state = self.state()?;
        let len = self.writer().len;
        let covered = self.check_coverage(source, floor).is_ok();
        let lost_seed = matches!(state, LocalState::Seeded { end, .. } if end > len);
        if state == LocalState::Empty || (covered && !lost_seed) {
            return Ok(self.repair()?);
        }
        tracing::warn!(
            target: "walshadow::toast",
            dir = %self.dir.display(),
            "restarting toastdb migration{}",
            self.damage_note(),
        );
        self.blocking(Inner::clear).await
    }

    /// Sync the log and write the index as of its end
    pub async fn checkpoint(&self) -> Result<(), ChunkStoreError> {
        self.blocking(Inner::checkpoint).await
    }

    async fn blocking<T: Send + 'static, E: Into<ChunkStoreError> + Send + 'static>(
        &self,
        f: impl FnOnce(&Inner) -> Result<T, E> + Send + 'static,
    ) -> Result<T, ChunkStoreError> {
        let core = self.owner.core.clone();
        tokio::task::spawn_blocking(move || f(&core))
            .await
            .map_err(io::Error::other)?
            .map_err(Into::into)
    }

    /// Record a mirror even when its relation holds no chunks
    pub async fn register(&self, db: u32, rel: u32) -> Result<(), ChunkStoreError> {
        self.blocking(move |s| s.write(&[Entry::Register { db, rel }]))
            .await
    }

    /// Record the floor and compact the log if it has grown enough
    pub async fn reclaim(&self, floor: Pos<Floor>) -> Result<(), ChunkStoreError> {
        self.record_floor(floor).await?;
        self.compact_due().await
    }

    /// Merges can release data below the floor once it is in the manifest
    async fn record_floor(&self, floor: Pos<Floor>) -> Result<(), ChunkStoreError> {
        self.blocking(move |s| {
            let mut w = s.writer();
            if floor.get() > s.meta.read().expect("toastdb meta poisoned").retained {
                s.append_apply(&mut w, &[Entry::Done(floor.get())])?;
            }
            drop(w);
            s.wake();
            Ok::<_, io::Error>(())
        })
        .await
    }

    /// Keep compaction due after a failure even if the log stops growing
    async fn compact_due(&self) -> Result<(), ChunkStoreError> {
        self.blocking(|s| {
            #[cfg(feature = "rocksdb")]
            s.release_index()?;
            let grown = s.writer().grown;
            if grown >= COMPACT_EVERY {
                s.compact()?;
                let mut w = s.writer();
                w.grown = w.grown.saturating_sub(grown);
            }
            Ok::<_, io::Error>(())
        })
        .await
    }

    /// Reclaim space as the floor advances. Retry failed compactions
    /// with increasing delays while the floor stays put.
    pub async fn release_on(self, floor: Gate<Floor>) {
        let Err(e) = self.release_each(floor).await;
        tracing::error!(target: "walshadow::toast", error = %e, "toastdb release stopped");
    }

    async fn release_each(
        &self,
        floor: Gate<Floor>,
    ) -> Result<std::convert::Infallible, ChunkStoreError> {
        let mut seen = floor.current();
        let mut backoff = RETRY_MIN;
        loop {
            self.record_floor(seen).await?;
            tracing::debug!(
                target: "walshadow::toast",
                floor = %seen,
                released = self.released.load(Relaxed),
                "toastdb release floor recorded",
            );
            let retry = if let Err(e) = self.compact_due().await {
                // A compaction failure alone doesn't stop reads or writes.
                self.healthy()?;
                tracing::warn!(
                    target: "walshadow::toast",
                    error = %e,
                    retry_ms = backoff.as_millis() as u64,
                    "toastdb compaction failed, retrying",
                );
                let wait = backoff;
                backoff = (backoff * 2).min(RETRY_MAX);
                Some(wait)
            } else {
                backoff = RETRY_MIN;
                None
            };
            seen = next_floor(&floor, seen, retry).await?;
        }
    }
}

/// Wait for the floor to advance or the retry delay to end
async fn next_floor(
    floor: &Gate<Floor>,
    seen: Pos<Floor>,
    retry: Option<Duration>,
) -> Result<Pos<Floor>, ChunkStoreError> {
    let advance = floor.advance(seen);
    let next = match retry {
        None => advance.await,
        Some(wait) => tokio::select! {
            next = advance => next,
            () = tokio::time::sleep(wait) => Ok(seen),
        },
    };
    next.map_err(|e| ChunkStoreError::Local(e.to_string()))
}

impl Inner {
    /// Open state of `dir` and the receiver its flusher drains
    fn open(dir: PathBuf) -> Result<(Self, Receiver<Arc<Frozen>>), ChunkStoreError> {
        let started = Instant::now();
        let lock = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCK))?;
        lock.try_lock().map_err(io::Error::from)?;
        if state::read(&dir)? == Some(LocalState::Empty) {
            wipe(&dir)?;
        }
        let mut logs_on_disk = BTreeSet::new();
        let mut runs_on_disk = Vec::new();
        for entry in std::fs::read_dir(&dir)? {
            match entry?.file_name().to_str().and_then(parse_name) {
                Some((id, Kind::Log)) => {
                    logs_on_disk.insert(id as u32);
                }
                Some((id, Kind::Run)) => runs_on_disk.push(id),
                None => {}
            }
        }
        let mut published = log::read_manifest(&dir.join(MANIFEST))?;
        let mut runs = Vec::with_capacity(published.runs.len());
        for &id in &published.runs {
            let run = Run::open(&dir.join(run_name(id)), id)
                .map_err(|e| missing(format!("toastdb run {id}: {e}")))?;
            runs.push(Arc::new(run));
        }
        for &id in runs_on_disk
            .iter()
            .filter(|id| !published.runs.contains(id))
        {
            std::fs::remove_file(dir.join(run_name(id)))?;
        }
        let mut meta = published.meta.clone();
        let covered = published.covered;
        let first = file_of(covered);
        let mut logs: Vec<u32> = logs_on_disk.range(first..).copied().collect();
        if logs.is_empty() && covered == 0 {
            logs.push(first);
        }
        // Replay needs every segment from the manifest's starting position onward.
        let gap = (first..).zip(&logs).find(|&(want, &id)| want != id);
        if let Some(id) = gap
            .map(|(want, _)| want)
            .or(logs.is_empty().then_some(first))
        {
            return Err(missing(format!(
                "{} is missing. Log replay needs this segment.",
                dir.join(log_name(id)).display()
            )));
        }
        let mut mem = Mem::default();
        let mut files = HashMap::default();
        let mut len = covered;
        let mut replayed = 0;
        let mut damage = None;
        for (i, &id) in logs.iter().enumerate() {
            let path = dir.join(log_name(id));
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&path)?;
            let size = file.metadata()?.len();
            let start = if id == first { covered } else { address(id, 0) };
            if offset_of(start) > size {
                return Err(missing(format!(
                    "{} ends at {size}, before its manifest at {covered}",
                    path.display()
                )));
            }
            let end = address(id, size);
            let Scanned { end, broken } =
                log::scan(&file, start, end, |op| meta.apply(&mut mem, op))?;
            len = end;
            replayed += len - start;
            files.insert(id, Arc::new(file));
            if let Some(why) = broken {
                let why = format!("{} has an unreadable batch ({why})", path.display());
                tracing::warn!(target: "walshadow::toast", "{why}. Waiting for a resume check.");
                let later = logs[i + 1..].to_vec();
                damage = Some(Damage { why, later });
                break;
            }
        }
        let active = files[&file_of(len)].clone();
        active.sync_data()?;
        for &id in logs_on_disk.range(..first) {
            let path = dir.join(log_name(id));
            if meta.added.contains_key(&id) {
                files.insert(id, Arc::new(File::open(&path)?));
            } else {
                std::fs::remove_file(&path)?;
            }
        }
        if let Some(id) = meta.added.keys().find(|id| !files.contains_key(id)) {
            return Err(missing_file(*id));
        }
        File::open(&dir)?.sync_all()?;
        File::open(dir.parent().unwrap_or(&dir))?.sync_all()?;
        published.freed.retain(|f, _| files.contains_key(f));
        tracing::info!(
            target: "walshadow::toast",
            dir = %dir.display(),
            files = files.len(),
            runs = runs.len(),
            replayed_bytes = replayed,
            memtable = mem.len(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "toastdb opened",
        );
        let (tx, rx) = channel();
        let core = Inner {
            dir,
            _lock: lock,
            writer: Mutex::new(Writer {
                active,
                len,
                next_id: logs_on_disk
                    .iter()
                    .chain(&logs)
                    .max()
                    .map_or(0, |id| id + 1),
                grown: replayed,
                frozen: covered,
            }),
            published: Mutex::new(published),
            meta: RwLock::new(meta),
            view: RwLock::new(Arc::new(View {
                active: Arc::new(RwLock::new(mem)),
                frozen: Vec::new(),
                runs,
            })),
            files: RwLock::new(files),
            seeding: Mutex::default(),
            pending: Mutex::new(0),
            urgent_puts: AtomicUsize::new(0),
            flushed: Condvar::new(),
            flush_tx: Mutex::new(Some(tx)),
            // Merges append to the log, so wait for repair.
            poked: Mutex::new(damage.is_none()),
            poke: Condvar::new(),
            merging: Mutex::new(()),
            compacting: Mutex::new(()),
            doomed: Mutex::default(),
            damage: Mutex::new(damage),
            next_run: AtomicU64::new(runs_on_disk.iter().max().map_or(0, |id| id + 1)),
            epoch: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            failed: OnceLock::new(),
            syncing: Mutex::new(()),
            released: AtomicU64::new(0),
            index_written: AtomicU64::new(0),
            #[cfg(feature = "rocksdb")]
            shadow: OnceLock::new(),
            #[cfg(feature = "rocksdb")]
            appended: AtomicU64::new(0),
            #[cfg(feature = "rocksdb")]
            release_seen: Mutex::default(),
        };
        Ok((core, rx))
    }

    pub fn state(&self) -> io::Result<LocalState> {
        Ok(state::read(&self.dir)?.unwrap_or(LocalState::Empty))
    }

    /// Empty the store for a bootstrap to fill, ready to serve
    pub fn reset(&self) -> Result<(), ChunkStoreError> {
        self.clear_to(LocalState::Ready)
    }

    /// Empty the store and drop its bootstrap or migration state
    pub fn clear(&self) -> Result<(), ChunkStoreError> {
        self.clear_to(LocalState::Empty)
    }

    fn clear_to(&self, next: LocalState) -> Result<(), ChunkStoreError> {
        self.epoch.fetch_add(1, Relaxed);
        let _compacting = self.compacting.lock().expect("toastdb compaction poisoned");
        let _merging = self.merging.lock().expect("toastdb merging poisoned");
        let mut w = self.writer();
        // Cancel memtables frozen while this waited for the writer, and let
        // flushes finish before wiping their runs
        self.epoch.fetch_add(1, Relaxed);
        self.drain();
        let mut published = self.published();
        let mut files = self.files.write().expect("toastdb files poisoned");
        state::write(&self.dir, LocalState::Empty)?;
        wipe(&self.dir)?;
        // Segment IDs restart, so leave no stale ID for a later compaction
        self.doomed.lock().expect("toastdb doomed poisoned").clear();
        *self.damage.lock().expect("toastdb damage poisoned") = None;
        files.clear();
        let active = Arc::new(
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(self.dir.join(log_name(0)))?,
        );
        active.sync_all()?;
        files.insert(0, active.clone());
        *self.meta.write().expect("toastdb meta poisoned") = Meta::default();
        *published = Manifest::default();
        *self.view.write().expect("toastdb view poisoned") = Arc::default();
        *w = Writer {
            active,
            len: 0,
            next_id: 1,
            grown: 0,
            frozen: 0,
        };
        state::renew_id(&self.dir)?;
        #[cfg(feature = "rocksdb")]
        if let Some(shadow) = self.shadow.get() {
            shadow.clear(state::read_id(&self.dir)?.unwrap_or(0))?;
            shadow.set_durable(&Meta::default());
        }
        Ok(state::write(&self.dir, next)?)
    }

    /// Refuse a store whose index lives in RocksDB, the built-in index of
    /// such a store is empty
    fn refuse_rocks_index(&self) -> Result<(), ChunkStoreError> {
        if !self.dir.join(ROCKS_INDEX).exists() {
            return Ok(());
        }
        Err(ChunkStoreError::Local(format!(
            "{} keeps its index in RocksDB. Set `[toast.rocksdb]` without `shadow`, or remove the directory and bootstrap again.",
            self.dir.display()
        )))
    }

    /// Fence and bloom bytes, memtable entries and runs of the index
    pub fn index_ram(&self) -> (usize, usize, usize) {
        self.view().ram()
    }

    /// Slot versions merges dropped since open
    pub fn released(&self) -> u64 {
        #[cfg(feature = "rocksdb")]
        let rocks = self.rocks().map_or(0, rocks::Rocks::released);
        #[cfg(not(feature = "rocksdb"))]
        let rocks = 0;
        self.released.load(Relaxed) + rocks
    }

    pub fn index_written(&self) -> u64 {
        self.index_written.load(Relaxed)
    }

    #[cfg(feature = "rocksdb")]
    fn shadow_rocks(
        &self,
        cfg: &crate::emitter_config::RocksSettings,
    ) -> Result<(), ChunkStoreError> {
        let _merging =
            (!cfg.shadow).then(|| self.merging.lock().expect("toastdb merging poisoned"));
        let w = self.writer();
        if self.shadow.get().is_some() {
            return Ok(());
        }
        if cfg.shadow {
            self.refuse_rocks_index()?;
        } else {
            self.drain();
            self.healthy()?;
        }
        let mut published = self.published();
        let attached = rocks::Rocks::attach(
            &self.dir.join("index.rocksdb"),
            cfg,
            state::read_id(&self.dir)?.unwrap_or(0),
            published.covered,
            w.len,
            &self.view(),
        );
        let rocks = match attached {
            Err(e) if cfg.shadow => {
                tracing::warn!(target: "walshadow::toast", error = %e, "toastdb rocks shadow index not attached");
                return Ok(());
            }
            attached => attached?,
        };
        rocks.set_durable(&published.meta);
        self.shadow
            .set(rocks)
            .map_err(|_| ChunkStoreError::Local("toastdb already has a rocks index".into()))?;
        if !cfg.shadow {
            File::create(self.dir.join(ROCKS_INDEX))?.sync_all()?;
            File::open(&self.dir)?.sync_all()?;
            let next = published.clone();
            self.publish(&mut published, next, Vec::new(), None)?;
            self.swap_view(|v| v.active = Arc::default());
        }
        Ok(())
    }

    /// Compact a RocksDB index whose own compactions have not run while
    /// the log grew, so a small store still releases versions
    #[cfg(feature = "rocksdb")]
    fn release_index(&self) -> io::Result<()> {
        let Some(rocks) = self.rocks() else {
            return Ok(());
        };
        let appended = self.appended.load(Relaxed);
        let mut seen = self.release_seen.lock().expect("toastdb release poisoned");
        if rocks.compactions() != seen.0 {
            *seen = (rocks.compactions(), appended);
            return Ok(());
        }
        if appended - seen.1 < RELEASE_EVERY.max(64 * rocks.disk_bytes()) {
            return Ok(());
        }
        self.checkpoint()?;
        rocks.compact();
        *seen = (rocks.compactions(), appended);
        drop(seen);
        let mut published = self.published();
        let mut next = published.clone();
        let held = self.files.read().expect("toastdb files poisoned");
        for (file, bytes) in rocks.take_freed() {
            if held.contains_key(&file) {
                *next.freed.entry(file).or_default() += bytes;
            }
        }
        drop(held);
        let runs = self.view().runs.clone();
        self.publish(&mut published, next, runs, None)
    }

    #[cfg(feature = "rocksdb")]
    fn rocks(&self) -> Option<&rocks::Rocks> {
        self.shadow.get().filter(|r| r.primary())
    }

    #[cfg(feature = "rocksdb")]
    pub fn shadow_stats(&self) -> Option<RocksStats> {
        self.shadow.get().map(rocks::Rocks::stats)
    }

    fn count_run(&self, run: &Run) -> io::Result<()> {
        self.index_written
            .fetch_add(run.file.metadata()?.len(), Relaxed);
        Ok(())
    }

    fn writer(&self) -> MutexGuard<'_, Writer> {
        self.writer.lock().expect("toastdb writer poisoned")
    }

    fn published(&self) -> MutexGuard<'_, Manifest> {
        self.published.lock().expect("toastdb manifest poisoned")
    }

    fn view(&self) -> Arc<View> {
        self.view.read().expect("toastdb view poisoned").clone()
    }

    fn swap_view(&self, f: impl FnOnce(&mut View)) {
        let mut cur = self.view.write().expect("toastdb view poisoned");
        let mut v = View::clone(&cur);
        f(&mut v);
        *cur = Arc::new(v);
    }

    fn wake(&self) {
        *self.poked.lock().expect("toastdb poke poisoned") = true;
        self.poke.notify_all();
    }

    fn damaged(&self) -> bool {
        self.damage
            .lock()
            .expect("toastdb damage poisoned")
            .is_some()
    }

    fn damage_note(&self) -> String {
        let damage = self.damage.lock().expect("toastdb damage poisoned");
        damage
            .as_ref()
            .map_or_else(String::new, |d| format!(". {}", d.why))
    }

    /// Delete later segments, newest first, then truncate at the unreadable
    /// batch. Callers first check that the intact log is enough to resume.
    fn repair(&self) -> io::Result<()> {
        let mut w = self.writer();
        let mut damage = self.damage.lock().expect("toastdb damage poisoned");
        let Some(d) = damage.as_ref() else {
            return Ok(());
        };
        for &id in d.later.iter().rev() {
            remove_present(&self.dir.join(log_name(id)))?;
        }
        File::open(&self.dir)?.sync_all()?;
        w.active.set_len(offset_of(w.len))?;
        w.active.sync_all()?;
        w.next_id = file_of(w.len) + 1;
        tracing::warn!(target: "walshadow::toast", "{}. Removed this batch and everything after it.", d.why);
        *damage = None;
        drop((damage, w));
        self.wake();
        Ok(())
    }

    /// Get the writer if the store hasn't been cleared since `epoch`
    fn writer_in(&self, epoch: u64) -> io::Result<MutexGuard<'_, Writer>> {
        let w = self.writer();
        if self.epoch.load(Relaxed) != epoch {
            return Err(io::ErrorKind::Interrupted.into());
        }
        Ok(w)
    }

    fn healthy(&self) -> io::Result<()> {
        if let Some(d) = &*self.damage.lock().expect("toastdb damage poisoned") {
            return Err(io::Error::other(format!(
                "{}. Check the resume position before writing.",
                d.why
            )));
        }
        self.check_failed()
    }

    fn check_failed(&self) -> io::Result<()> {
        self.failed
            .get()
            .map_or(Ok(()), |e| Err(io::Error::other(e.clone())))
    }

    fn sync_active(&self, w: &Writer) -> io::Result<()> {
        self.sync_log(&w.active)
    }

    /// Linux reports a writeback error to one fsync per open file and may
    /// drop the dirty pages, so a later fsync can succeed without them.
    /// Latch the failure before another fsync can run
    fn sync_log(&self, log: &File) -> io::Result<()> {
        let _syncing = self.syncing.lock().expect("toastdb sync poisoned");
        self.check_failed()?;
        log.sync_data().inspect_err(|e| self.fail("log sync", e))
    }

    fn fail(&self, what: &str, e: &io::Error) {
        tracing::error!(target: "walshadow::toast", error = %e, "toastdb {what} failed");
        self.failed
            .get_or_init(|| format!("toastdb {what} failed: {e}"));
    }

    /// Write the index as of the log end and wait for it
    fn checkpoint(&self) -> io::Result<()> {
        self.healthy()?;
        self.maybe_freeze(&mut self.writer(), true);
        self.drain();
        #[cfg(feature = "rocksdb")]
        if let Some(shadow) = self.shadow.get()
            && !shadow.primary()
        {
            shadow.flush();
        }
        self.healthy()
    }

    /// Wait until flusher has written every frozen memtable
    fn drain(&self) {
        let mut pending = self.pending.lock().expect("toastdb flusher poisoned");
        while *pending > 0 {
            pending = self
                .flushed
                .wait(pending)
                .expect("toastdb flusher poisoned");
        }
    }

    /// Stop further writes if an append fails, since the log may end
    /// with a partial batch.
    fn append(&self, w: &mut Writer, entries: &[Entry<'_>]) -> io::Result<Vec<u64>> {
        self.healthy()?;
        self.append_unchecked(w, entries)
            .inspect_err(|e| self.fail("log append", e))
    }

    /// Append one batch, rolling the active log into a sealed segment first
    /// once it is full. A sealed segment is durable before the next opens
    fn append_unchecked(&self, w: &mut Writer, entries: &[Entry<'_>]) -> io::Result<Vec<u64>> {
        if offset_of(w.len) >= SEGMENT_BYTES {
            self.sync_active(w)?;
            let id = w.next_id;
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(self.dir.join(log_name(id)))?;
            File::open(&self.dir)?.sync_all()?;
            w.active = Arc::new(file);
            self.files
                .write()
                .expect("toastdb files poisoned")
                .insert(id, w.active.clone());
            w.next_id += 1;
            w.len = address(id, 0);
        }
        #[cfg(test)]
        full::spend(&self.dir, full::Site::Log)?;
        let before = w.len;
        let ats = log::append(&w.active, &mut w.len, entries)?;
        w.grown += w.len - before;
        #[cfg(feature = "rocksdb")]
        self.appended.fetch_add(w.len - before, Relaxed);
        Ok(ats)
    }

    /// Append entries and index them while holding the writer, so equal
    /// versions resolve in put order
    fn append_apply(&self, w: &mut Writer, entries: &[Entry<'_>]) -> io::Result<()> {
        let mut ats = self.append(w, entries)?.into_iter();
        #[cfg(feature = "rocksdb")]
        let mut staged = self
            .shadow
            .get()
            .map(|s| (s, rust_rocksdb::WriteBatch::default()));
        {
            let mut meta = self.meta.write().expect("toastdb meta poisoned");
            let view = self.view();
            let mut mem = view.active.write().expect("toastdb memtable poisoned");
            #[cfg(feature = "rocksdb")]
            let mut scratch = Mem::default();
            for e in entries {
                let op = log::op(e, &mut ats);
                #[cfg(feature = "rocksdb")]
                if let Some((shadow, batch)) = &mut staged {
                    shadow.stage(batch, &meta, &op);
                    if shadow.primary() {
                        meta.apply(&mut scratch, op);
                        continue;
                    }
                }
                meta.apply(&mut mem, op);
            }
            #[cfg(feature = "rocksdb")]
            if let Some((shadow, batch)) = staged {
                shadow
                    .write(batch, w.len)
                    .inspect_err(|e| self.fail("rocks index write", e))?;
            }
        }
        self.maybe_freeze(w, false);
        Ok(())
    }

    fn write(&self, entries: &[Entry<'_>]) -> io::Result<()> {
        self.append_apply(&mut self.writer(), entries)
    }

    /// Seed puts take the writer only while no other put wants it and the
    /// flusher has room. Only the writer raises `pending`, so a seed's
    /// freeze never waits and other puts never queue behind backpressure
    fn put(&self, seed: bool, entries: &[Entry<'_>]) -> io::Result<()> {
        if seed {
            loop {
                let mut w = self.writer();
                let pending = self.pending.lock().expect("toastdb flusher poisoned");
                if self.urgent_puts.load(Relaxed) == 0 && *pending < MAX_FROZEN {
                    drop(pending);
                    return self.append_apply(&mut w, entries);
                }
                drop(w);
                drop(
                    self.flushed
                        .wait(pending)
                        .expect("toastdb flusher poisoned"),
                );
            }
        }
        self.urgent_puts.fetch_add(1, Relaxed);
        let put = self.write(entries);
        let _pending = self.pending.lock().expect("toastdb flusher poisoned");
        self.urgent_puts.fetch_sub(1, Relaxed);
        self.flushed.notify_all();
        put
    }

    /// Hand a full memtable to the flusher, or with `force` any log no
    /// frozen memtable covers yet. Waits while too many are unwritten
    fn maybe_freeze(&self, w: &mut Writer, force: bool) {
        let view = self.view();
        let full = view.active.read().expect("toastdb memtable poisoned").len() >= MEMTABLE;
        #[cfg(feature = "rocksdb")]
        let full = full || self.rocks().is_some_and(rocks::Rocks::full);
        if !full && !(force && w.len > w.frozen) {
            return;
        }
        let mut pending = self.pending.lock().expect("toastdb flusher poisoned");
        while *pending >= MAX_FROZEN {
            pending = self
                .flushed
                .wait(pending)
                .expect("toastdb flusher poisoned");
        }
        *pending += 1;
        drop(pending);
        #[cfg(feature = "rocksdb")]
        if let Some(rocks) = self.rocks()
            && let Err(e) = self.sync_active(w).and_then(|()| rocks.switch())
        {
            self.fail("rocks index flush", &e);
        }
        let frozen = Arc::new(Frozen {
            mem: view.active.clone(),
            covered: w.len,
            meta: self.meta.read().expect("toastdb meta poisoned").clone(),
            log: w.active.clone(),
            epoch: self.epoch.load(Relaxed),
        });
        w.frozen = w.len;
        self.swap_view(|v| {
            v.active = Arc::default();
            v.frozen.insert(0, frozen.mem.clone());
        });
        let tx = self.flush_tx.lock().expect("toastdb flusher poisoned");
        // Shutdown takes the sender, the log still holds the memtable
        drop(tx.as_ref().map(|tx| tx.send(frozen)));
    }

    fn flusher(&self, rx: Receiver<Arc<Frozen>>) {
        for f in rx {
            if let Err(e) = self.flush(&f) {
                self.fail("flush", &e);
            }
            *self.pending.lock().expect("toastdb flusher poisoned") -= 1;
            self.flushed.notify_all();
        }
    }

    /// Write a frozen memtable as the newest run and publish a manifest
    /// covering its log position
    fn flush(&self, f: &Frozen) -> io::Result<()> {
        self.sync_log(&f.log)?;
        #[cfg(feature = "rocksdb")]
        let mut freed = HashMap::default();
        #[cfg(feature = "rocksdb")]
        if let Some(rocks) = self.rocks() {
            rocks.settle()?;
            freed = rocks.take_freed();
        }
        let run = {
            let mem = f.mem.read().expect("toastdb memtable poisoned");
            let counts = [
                distinct(mem.slot.keys(), SLOT_PREFIX),
                distinct(mem.value.keys(), VALUE_PREFIX),
            ];
            let bloom = !self.view().runs.is_empty();
            (mem.len() > 0)
                .then(|| {
                    let id = self.next_run.fetch_add(1, Relaxed);
                    run::write_run(&self.dir.join(run_name(id)), id, bloom, counts, |w| {
                        for (k, (t, v)) in &mem.slot {
                            w.slot(*k, *t, v)?;
                        }
                        for (k, (t, _)) in &mem.value {
                            w.value(*k, *t)?;
                        }
                        Ok(())
                    })
                })
                .transpose()?
        };
        if let Some(run) = &run {
            self.count_run(run)?;
        }
        let mut published = self.published();
        if f.epoch != self.epoch.load(Relaxed) {
            run.map_or(Ok(()), |r| {
                std::fs::remove_file(self.dir.join(run_name(r.id)))
            })?;
            return Ok(());
        }
        let mut runs = self.view().runs.clone();
        runs.splice(0..0, run.map(Arc::new));
        let total = published.freed.clone();
        #[cfg(feature = "rocksdb")]
        let total = {
            let mut total = total;
            let held = self.files.read().expect("toastdb files poisoned");
            for (file, bytes) in freed {
                if held.contains_key(&file) {
                    *total.entry(file).or_default() += bytes;
                }
            }
            total
        };
        let next = Manifest {
            covered: f.covered,
            meta: f.meta.clone(),
            freed: total,
            ..Manifest::default()
        };
        self.publish(&mut published, next, runs, Some(&f.mem))?;
        drop(published);
        self.wake();
        Ok(())
    }

    /// Write `next` naming `runs`, then show readers `runs` without
    /// `flushed`. Keep the previous manifest after a failure so restart
    /// replays log entries whose index run may be missing
    fn publish(
        &self,
        published: &mut Manifest,
        mut next: Manifest,
        runs: Vec<Arc<Run>>,
        flushed: Option<&Arc<RwLock<Mem>>>,
    ) -> io::Result<()> {
        self.healthy()?;
        next.runs = runs.iter().map(|r| r.id).collect();
        log::write_manifest(&self.dir, MANIFEST, &next)?;
        *published = next;
        #[cfg(feature = "rocksdb")]
        if let Some(shadow) = self.shadow.get() {
            shadow.set_durable(&published.meta);
        }
        self.swap_view(|v| {
            v.runs = runs;
            if let Some(mem) = flushed {
                v.frozen.retain(|m| !Arc::ptr_eq(m, mem));
            }
        });
        Ok(())
    }

    fn merger(&self) {
        loop {
            {
                let mut poked = self.poked.lock().expect("toastdb poke poisoned");
                while !*poked {
                    poked = self.poke.wait(poked).expect("toastdb poke poisoned");
                }
                *poked = false;
            }
            if self.stop.load(Relaxed) {
                return;
            }
            self.merge_logged();
        }
    }

    fn merge_logged(&self) {
        if let Err(e) = self.merge_due()
            && e.kind() != io::ErrorKind::Interrupted
        {
            self.fail("merge", &e);
        }
    }

    /// Merge runs while a size tier is full, letting compaction in between
    fn merge_due(&self) -> io::Result<()> {
        loop {
            let _merging = self.merging.lock().expect("toastdb merging poisoned");
            let runs = self.view().runs.clone();
            let Some(range) = merge::pick(&runs) else {
                return Ok(());
            };
            self.merge(&runs[range.clone()], range.end == runs.len())?;
        }
    }

    /// Merge `inputs` into one run in their place, releasing versions at the
    /// durable floor. Caller holds `merging`
    fn merge(&self, inputs: &[Arc<Run>], bottom: bool) -> io::Result<()> {
        let epoch = self.epoch.load(Relaxed);
        let durable = self.published().meta.clone();
        let id = self.next_run.fetch_add(1, Relaxed);
        let cancel = || self.stop.load(Relaxed) || self.epoch.load(Relaxed) != epoch;
        let (run, merged) = merge::merge_runs(
            (&self.dir.join(run_name(id)), id),
            inputs,
            bottom,
            &durable,
            &cancel,
            &mut |u| self.unlink(u, epoch),
        )?;
        self.count_run(&run)?;
        let mut published = self.published();
        let mut runs = self.view().runs.clone();
        let at = runs
            .iter()
            .position(|r| r.id == inputs[0].id)
            .expect("merge inputs stay published");
        runs.splice(at..at + inputs.len(), [Arc::new(run)]);
        let mut freed = published.freed.clone();
        for (file, bytes) in merged.freed {
            *freed.entry(file).or_default() += bytes;
        }
        let held = self.files.read().expect("toastdb files poisoned");
        freed.retain(|f, _| held.contains_key(f));
        drop(held);
        let next = Manifest {
            freed,
            ..published.clone()
        };
        self.publish(&mut published, next, runs, None)?;
        drop(published);
        self.released.fetch_add(merged.released, Relaxed);
        for r in inputs {
            std::fs::remove_file(self.dir.join(run_name(r.id)))?;
        }
        Ok(())
    }

    /// Log value unlinks of births a merge begun in `epoch` dropped. Reads
    /// at or above the floor never pick those births, so unlinking ahead of
    /// the merge publishing is safe
    fn unlink(&self, unlinks: &mut Vec<Unlinked>, epoch: u64) -> io::Result<()> {
        let mut w = self.writer_in(epoch)?;
        let entries: Vec<_> = unlinks
            .drain(..)
            .map(|(tid, generation, id, seq, lsn)| Entry::Unlink {
                tid,
                generation,
                id,
                seq,
                lsn,
            })
            .collect();
        self.append_apply(&mut w, &entries)
    }

    /// Retry pending deletions, then reclaim sealed segments with less than
    /// half their bytes still in use by copying live chunks to the active log.
    fn compact(&self) -> io::Result<()> {
        let _compacting = self.compacting.lock().expect("toastdb compaction poisoned");
        self.remove_forgotten()?;
        let started = Instant::now();
        let epoch = self.epoch.load(Relaxed);
        let victims = self.sparse_segments()?;
        if victims.is_empty() {
            return Ok(());
        }
        let moves = self.live_bodies(&victims)?;
        let bytes: u64 = moves.iter().map(|m| u64::from(m.body.len)).sum();
        ensure_room(&self.writer().active, bytes)?;
        let moved = self.relocate(&victims, &moves, epoch)?;
        // Clearing the store can reuse segment IDs.
        let mut w = self.writer_in(epoch)?;
        let forget: Vec<_> = victims.iter().map(|v| Entry::Forget(v.0)).collect();
        self.append_apply(&mut w, &forget)?;
        self.sync_active(&w)?;
        drop(w);
        let mut files = self.files.write().expect("toastdb files poisoned");
        for v in &victims {
            files.remove(&v.0);
        }
        drop(files);
        let doomed = victims.iter().map(|v| v.0);
        self.doomed
            .lock()
            .expect("toastdb doomed poisoned")
            .extend(doomed);
        self.remove_forgotten()?;
        tracing::info!(
            target: "walshadow::toast",
            files = victims.len(),
            moved,
            freed_bytes = victims.iter().map(|v| v.2).sum::<u64>(),
            elapsed_ms = started.elapsed().as_millis() as u64,
            "toastdb compacted",
        );
        Ok(())
    }

    /// Delete segments already marked for deletion in the synced log.
    /// Treat missing files as already deleted.
    fn remove_forgotten(&self) -> io::Result<()> {
        let mut doomed = self.doomed.lock().expect("toastdb doomed poisoned");
        while let Some(&id) = doomed.last() {
            remove_present(&self.dir.join(log_name(id)))?;
            doomed.pop();
        }
        File::open(&self.dir)?.sync_all()
    }

    /// Sparsest sealed segments within the copy budget whose entries a
    /// published manifest already covers
    fn sparse_segments(&self) -> io::Result<Vec<Victim>> {
        let (first, freed) = {
            let published = self.published();
            (file_of(published.covered), published.freed.clone())
        };
        let meta = self.meta.read().expect("toastdb meta poisoned");
        let mut sparse = Vec::new();
        for (&id, file) in self.files.read().expect("toastdb files poisoned").iter() {
            let size = file.metadata()?.len();
            let added = meta.added.get(&id).copied().unwrap_or(0);
            let live = added.saturating_sub(freed.get(&id).copied().unwrap_or(0));
            if id < first && 2 * live < size {
                sparse.push((live, id, file.clone(), size));
            }
        }
        sparse.sort_unstable_by_key(|s| (s.0, s.1));
        let mut victims = Vec::new();
        let mut budget = COMPACT_BYTES;
        for (live, id, file, size) in sparse {
            if live > budget && !victims.is_empty() {
                break;
            }
            budget = budget.saturating_sub(live);
            victims.push((id, file, size));
        }
        Ok(victims)
    }

    /// Chunks still referenced by the index, in log address order
    fn live_bodies(&self, victims: &[Victim]) -> io::Result<Vec<Move>> {
        let view = self.view();
        let meta = self.meta.read().expect("toastdb meta poisoned").clone();
        let mut births = Vec::new();
        for (file_id, file, size) in victims {
            let (from, end) = (address(*file_id, 0), address(*file_id, *size));
            let scanned = log::scan(file, from, end, |op| {
                if let Op::Chunk {
                    tid,
                    id,
                    seq,
                    lsn,
                    body,
                } = op
                    && id != 0
                {
                    let generation = meta.generation(tid.0, tid.1);
                    births.push(Move {
                        key: slot_key(tid, generation, lsn),
                        generation,
                        tid,
                        id,
                        seq,
                        lsn,
                        body,
                    });
                }
            })?;
            if let Some(why) = scanned.broken {
                return Err(run::corrupt(format!("{}: {why}", log_name(*file_id))));
            }
        }
        births.sort_unstable_by_key(|m| m.key);
        let mut live = Vec::new();
        for m in births {
            if self.names_body(&view, &m)? {
                live.push(m);
            }
        }
        live.sort_unstable_by_key(|m| m.body.at);
        Ok(live)
    }

    /// Check whether the latest slot entry still points to this chunk
    fn names_body(&self, view: &View, m: &Move) -> io::Result<bool> {
        #[cfg(feature = "rocksdb")]
        if let Some(rocks) = self.rocks() {
            let found = rocks.slot(&m.key)?;
            return Ok(found.is_some_and(|(tag, v)| tag == BIRTH && slot_parts(&v).2 == m.body));
        }
        let found = view.slot(&m.key)?;
        Ok(found.is_some_and(|(tag, v)| tag == BIRTH && slot_parts(&v).2 == m.body))
    }

    /// Read chunks before taking locks. For each batch, pause merges
    /// while checking and copying chunks still referenced by the index
    /// in the current generation.
    fn relocate(&self, victims: &[Victim], moves: &[Move], epoch: u64) -> io::Result<usize> {
        let sources: HashMap<u32, &Arc<File>> = victims.iter().map(|(id, f, _)| (*id, f)).collect();
        let mut moved = 0;
        let mut rest = moves;
        while !rest.is_empty() {
            let mut bytes = 0;
            let n = rest
                .iter()
                .take_while(|m| {
                    bytes += u64::from(m.body.len);
                    bytes <= RELOCATE_BATCH
                })
                .count()
                .max(1);
            let (batch, tail) = rest.split_at(n);
            rest = tail;
            let mut rows = Vec::with_capacity(batch.len());
            for m in batch {
                let mut body = vec![0; m.body.len as usize];
                sources[&file_of(m.body.at)].read_exact_at(&mut body, offset_of(m.body.at))?;
                log::verify(&body, &m.body)?;
                rows.push(ToastRow {
                    db_oid: m.tid.0,
                    toast_relid: m.tid.1,
                    blkno: m.tid.2,
                    offnum: m.tid.3,
                    chunk_id: m.id,
                    chunk_seq: m.seq,
                    chunk_data: Bytes::from(body),
                    lsn: m.lsn,
                });
            }
            let _merging = self.merging.lock().expect("toastdb merging poisoned");
            let mut w = self.writer_in(epoch)?;
            let view = self.view();
            let meta = self.meta.read().expect("toastdb meta poisoned");
            let mut keep = Vec::with_capacity(rows.len());
            for (m, row) in batch.iter().zip(&rows) {
                if self.names_body(&view, m)? && meta.generation(m.tid.0, m.tid.1) == m.generation {
                    keep.push(Entry::Chunk(row));
                }
            }
            drop(meta);
            moved += keep.len();
            self.append_apply(&mut w, &keep)?;
        }
        Ok(moved)
    }
}

/// Delete manifest, log segments and runs
fn wipe(dir: &Path) -> io::Result<()> {
    remove_present(&dir.join(MANIFEST))?;
    for entry in std::fs::read_dir(dir)? {
        let name = entry?.file_name();
        if name.to_str().and_then(parse_name).is_some() {
            std::fs::remove_file(dir.join(name))?;
        }
    }
    File::open(dir)?.sync_all()
}

fn remove_present(path: &Path) -> io::Result<()> {
    match std::fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}

/// Old and new copies of moved bodies coexist until the old segment goes
fn ensure_room(file: &File, bytes: u64) -> io::Result<()> {
    let free = crate::fs::available_bytes(file)?;
    if free < bytes {
        return Err(io::Error::other(format!(
            "toastdb compaction needs {bytes} bytes, {free} free"
        )));
    }
    Ok(())
}

#[async_trait]
impl ChunkStore for ToastDb {
    fn accepts_writes(&self) -> bool {
        true
    }

    async fn put(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        if rows.is_empty() {
            return Ok(());
        }
        let rows = rows.to_vec();
        let seed = self.seed;
        self.blocking(move |s| s.put(seed, &rows.iter().map(Entry::Chunk).collect::<Vec<_>>()))
            .await
    }

    async fn sync(&self) -> Result<(), ChunkStoreError> {
        ToastDb::sync(self).await.map(drop)
    }

    async fn fetch_many(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        let values = values.to_vec();
        let rel = (db_oid, toast_relid);
        self.blocking(move |s| {
            let held = s.files.read().expect("toastdb files poisoned");
            let view = s.view();
            #[cfg(feature = "rocksdb")]
            let retained;
            let bounds = {
                let meta = s.meta.read().expect("toastdb meta poisoned");
                if !meta.mirrors.contains(&rel) {
                    return Err(ChunkStoreError::MissingMirror {
                        db_oid,
                        toast_relid,
                    });
                }
                #[cfg(feature = "rocksdb")]
                {
                    retained = meta.retained;
                }
                meta.bounds(rel, max_lsn)
            };
            #[cfg(feature = "rocksdb")]
            let started = Instant::now();
            #[cfg(feature = "rocksdb")]
            let plans = if let Some(rocks) = s.rocks() {
                rocks.plan(rel, bounds, &values, max_lsn)?
            } else {
                view.plan(rel, bounds, &values, max_lsn)?
            };
            #[cfg(not(feature = "rocksdb"))]
            let plans = view.plan(rel, bounds, &values, max_lsn)?;
            #[cfg(feature = "rocksdb")]
            if let Some(shadow) = s.shadow.get()
                && !shadow.primary()
                && max_lsn >= retained
            {
                shadow.compare(rel, bounds, &values, max_lsn, &plans, started.elapsed());
            }
            let mut files = HashMap::default();
            for id in plans.iter().flatten().map(|(_, b)| file_of(b.at)) {
                let file = held.get(&id).ok_or_else(|| missing_file(id))?;
                files.insert(id, file.clone());
            }
            drop(held);
            log::read_plans(&files, &plans, &values)
        })
        .await
    }

    async fn truncate_mirror(&self, db: u32, rel: u32) -> Result<(), ChunkStoreError> {
        self.blocking(move |s| {
            s.write(&[Entry::Truncate { db, rel }])?;
            s.sync_active(&s.writer())
        })
        .await
    }

    async fn truncate_mirror_at(&self, db: u32, rel: u32, lsn: u64) -> Result<(), ChunkStoreError> {
        self.blocking(move |s| s.write(&[Entry::TruncateAt { db, rel, lsn }]))
            .await
    }

    async fn rewrite_barrier(
        &self,
        db_oid: u32,
        toast_relid: u32,
        marker_lsn: u64,
        commit_lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        let rel = (db_oid, toast_relid);
        self.blocking(move |s| {
            let view = s.view();
            let bounds = s
                .meta
                .read()
                .expect("toastdb meta poisoned")
                .bounds(rel, marker_lsn);
            #[cfg(feature = "rocksdb")]
            let slots = if let Some(rocks) = s.rocks() {
                rocks.residuals(rel, bounds, marker_lsn)?
            } else {
                view.residuals(rel, bounds, marker_lsn)?
            };
            #[cfg(not(feature = "rocksdb"))]
            let slots = view.residuals(rel, bounds, marker_lsn)?;
            let residual: Vec<ToastRow> = slots
                .into_iter()
                .map(|(blkno, offnum)| {
                    ToastRow::tombstone(&ToastDelete {
                        db_oid,
                        toast_relid,
                        blkno,
                        offnum,
                        source_lsn: commit_lsn,
                    })
                })
                .collect();
            s.write(&residual.iter().map(Entry::Chunk).collect::<Vec<_>>())
        })
        .await
    }
}

/// Store for `mode = "local"` or a migration to it, `None` under other modes
pub fn open_configured(toast: &ToastSettings) -> Result<Option<ToastDb>, ChunkStoreError> {
    if !toast.uses_local() {
        return Ok(None);
    }
    let dir = toast
        .local_dir
        .as_deref()
        .ok_or_else(|| ChunkStoreError::Local("[toast] local store needs `local_dir`".into()))?;
    #[cfg(feature = "rocksdb")]
    if let Some(rocks) = &toast.rocksdb {
        return ToastDb::open_indexed(dir, rocks).map(Some);
    }
    ToastDb::open(dir).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pos::{Durable, Monotone, Pos};
    use crate::toast::MemChunkStore;
    use std::os::unix::fs::FileExt;

    const LOG: &str = "toast.0.log";

    fn birth(blkno: u32, offnum: u16, chunk_id: u32, chunk_seq: u32, lsn: u64) -> ToastRow {
        ToastRow {
            db_oid: 1,
            toast_relid: 2,
            blkno,
            offnum,
            chunk_id,
            chunk_seq,
            chunk_data: Bytes::from(vec![chunk_id as u8, chunk_seq as u8, lsn as u8, 0]),
            lsn,
        }
    }

    fn death(blkno: u32, offnum: u16, lsn: u64) -> ToastRow {
        ToastRow::tombstone(&ToastDelete {
            db_oid: 1,
            toast_relid: 2,
            blkno,
            offnum,
            source_lsn: lsn,
        })
    }

    async fn fetch(store: &dyn ChunkStore, id: u32, size: usize, max_lsn: u64) -> FetchedValue {
        store.fetch(1, 2, id, max_lsn, size).await.unwrap()
    }

    fn open_err(dir: &Path) -> String {
        ToastDb::open(dir).err().expect("open refused").to_string()
    }

    impl Inner {
        /// Publish the release floor and merge every run under it
        fn settle(&self) {
            self.checkpoint().unwrap();
            let _merging = self.merging.lock().unwrap();
            let runs = self.view().runs.clone();
            self.merge(&runs, true).unwrap();
        }

        /// Slot versions the index holds
        fn versions(&self) -> usize {
            let mut n = 0;
            let (lo, hi) = ([0; SK], [0xff; SK]);
            let view = self.view();
            view.slots(&lo, &hi, |_, _, _| n += 1).unwrap();
            n
        }
    }

    async fn release(db: &ToastDb, floor: u64) {
        db.reclaim(floor.into()).await.unwrap();
        db.blocking(|s| {
            s.settle();
            Ok::<_, io::Error>(())
        })
        .await
        .unwrap();
    }

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    async fn same_reads(db: &ToastDb, mem: &MemChunkStore, from: u64, what: &str) {
        for max_lsn in (from..=1400).step_by(35) {
            for id in 1..=4 {
                for size in [4, 8, 12] {
                    assert_eq!(
                        fetch(db, id, size, max_lsn).await,
                        fetch(mem, id, size, max_lsn).await,
                        "{what} id {id} size {size} at {max_lsn}",
                    );
                }
            }
        }
    }

    /// Random births, deaths, overwrites and late puts read the same as the
    /// mirror's as-of algorithm after release, reopen and checkpoint
    #[tokio::test]
    async fn matches_mirror_as_of_reads() {
        for seed in 1..=8u64 {
            let dir = tempfile::tempdir().unwrap();
            let db = ToastDb::open(dir.path()).unwrap();
            let mem = MemChunkStore::new();
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
            let mut lsns = Vec::new();
            let mut tids: Vec<(u32, u16, u64)> = Vec::new();
            for step in 1..=120u64 {
                let (blk, off) = (rng.below(3) as u32, 1 + rng.below(3) as u16);
                let lsn = match rng.below(10) {
                    // Late put below newer history
                    0 if step > 2 => 10 * rng.below(step - 1) + 5,
                    // Equal version at one TID keeps the later insert
                    1 if let Some(&(b, o, l)) = tids.last() => {
                        let row = birth(b, o, 1 + rng.below(4) as u32, rng.below(3) as u32, l);
                        db.put(std::slice::from_ref(&row)).await.unwrap();
                        mem.put(&[row]).await.unwrap();
                        continue;
                    }
                    _ => 10 * step,
                };
                if lsns.contains(&lsn) {
                    continue;
                }
                lsns.push(lsn);
                tids.push((blk, off, lsn));
                let row = if rng.below(4) == 0 {
                    death(blk, off, lsn)
                } else {
                    birth(blk, off, 1 + rng.below(4) as u32, rng.below(3) as u32, lsn)
                };
                db.put(std::slice::from_ref(&row)).await.unwrap();
                mem.put(&[row]).await.unwrap();
            }
            if seed % 2 == 0 {
                db.rewrite_barrier(1, 2, 600, 1300).await.unwrap();
                mem.rewrite_barrier(1, 2, 600, 1300).await.unwrap();
            }
            same_reads(&db, &mem, 0, &format!("seed {seed}")).await;
            let floor = 400 + 100 * seed;
            release(&db, floor).await;
            same_reads(&db, &mem, floor, &format!("seed {seed} released")).await;
            db.sync().await.unwrap();
            drop(db);
            let db = ToastDb::open(dir.path()).unwrap();
            same_reads(&db, &mem, floor, &format!("seed {seed} reopened")).await;
        }
    }

    /// Enough churn for background flushes and merges, which drop released
    /// versions and the value entries they unlink
    #[tokio::test]
    async fn background_merges_keep_reads() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let mem = MemChunkStore::new();
        let mut rng = Rng(7);
        for step in 1..=1500u64 {
            let (blk, off) = (rng.below(8) as u32, 1 + rng.below(4) as u16);
            let row = if rng.below(5) == 0 {
                death(blk, off, 10 * step)
            } else {
                birth(
                    blk,
                    off,
                    1 + rng.below(40) as u32,
                    rng.below(2) as u32,
                    10 * step,
                )
            };
            db.put(std::slice::from_ref(&row)).await.unwrap();
            mem.put(&[row]).await.unwrap();
            if step % 100 == 0 {
                db.reclaim((10 * step - 500).into()).await.unwrap();
            }
        }
        let same = async |db: &ToastDb, what: &str| {
            for max_lsn in [14_500, 14_900, 15_000] {
                for id in 1..=40 {
                    assert_eq!(
                        fetch(db, id, 8, max_lsn).await,
                        fetch(&mem, id, 8, max_lsn).await,
                        "{what} id {id} at {max_lsn}",
                    );
                }
            }
        };
        same(&db, "live").await;
        release(&db, 14_500).await;
        same(&db, "merged").await;
        let (ram, _, runs) = db.index_ram();
        assert!(ram > 0 && runs > 0, "{ram} bytes in {runs} runs");
        assert!(db.released() > 0);
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        same(&db, "reopened").await;
    }

    #[tokio::test]
    async fn releases_only_versions_a_newer_one_below_floor_holds() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[
            birth(0, 1, 7, 0, 10),
            death(0, 1, 20),
            birth(0, 1, 8, 0, 30),
        ])
        .await
        .unwrap();
        release(&db, 15).await;
        assert_eq!(db.versions(), 3);
        assert_eq!(
            fetch(&db, 7, 4, 15).await,
            FetchedValue::Assembled(vec![7, 0, 10, 0])
        );
        release(&db, 30).await;
        assert_eq!(db.versions(), 1);
        assert_eq!(
            fetch(&db, 8, 4, 30).await,
            FetchedValue::Assembled(vec![8, 0, 30, 0])
        );
        // A truncate ends the generation of versions on either side of it
        db.put(&[birth(1, 1, 9, 0, 40)]).await.unwrap();
        db.put(&[birth(1, 1, 9, 0, 35)]).await.unwrap();
        db.truncate_mirror(1, 2).await.unwrap();
        db.put(&[birth(1, 1, 9, 0, 35)]).await.unwrap();
        release(&db, 50).await;
        assert_eq!(db.versions(), 1);
        // Generations come back from the manifest
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(
            fetch(&db, 9, 4, 50).await,
            FetchedValue::Assembled(vec![9, 0, 35, 0])
        );
    }

    /// A late put between two versions and a repeat of one in a newer run
    #[tokio::test]
    async fn releases_late_and_repeated_versions() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[birth(0, 1, 1, 0, 10), birth(0, 1, 1, 0, 30)])
            .await
            .unwrap();
        db.checkpoint().await.unwrap();
        db.put(&[birth(0, 1, 1, 0, 20), birth(0, 1, 1, 0, 30)])
            .await
            .unwrap();
        release(&db, 30).await;
        assert_eq!(db.versions(), 1);
        assert_eq!(
            fetch(&db, 1, 4, 30).await,
            FetchedValue::Assembled(vec![1, 0, 30, 0])
        );
    }

    #[tokio::test]
    async fn equal_versions_keep_the_later_insert() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.put(&[birth(0, 1, 8, 0, 10)]).await.unwrap();
        assert_eq!(fetch(&db, 7, 4, 10).await, FetchedValue::Missing);
        assert_eq!(
            fetch(&db, 8, 4, 10).await,
            FetchedValue::Assembled(vec![8, 0, 10, 0])
        );
        db.put(&[death(0, 1, 10)]).await.unwrap();
        assert_eq!(fetch(&db, 8, 4, 10).await, FetchedValue::Missing);
    }

    #[tokio::test]
    async fn fetch_picks_latest_live_chunk_per_sequence() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[
            ToastRow {
                chunk_data: Bytes::from_static(b"high"),
                ..birth(2, 1, 7, 0, 10)
            },
            birth(1, 2, 7, 0, 10),
            birth(0, 1, 7, 1, 9),
        ])
        .await
        .unwrap();
        db.checkpoint().await.unwrap();
        db.put(&[birth(0, 2, 7, 0, 11), death(0, 2, 12)])
            .await
            .unwrap();
        for (lsn, first) in [(10, *b"high"), (11, [7, 0, 11, 0]), (12, *b"high")] {
            assert_eq!(
                fetch(&db, 7, 8, lsn).await,
                FetchedValue::Assembled([first, [7, 1, 9, 0]].concat())
            );
        }
    }

    #[tokio::test]
    async fn absent_mirror_is_an_error_and_registration_creates_it() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let err = db.fetch(1, 2, 7, 100, 4).await.unwrap_err();
        assert!(
            matches!(err, ChunkStoreError::MissingMirror { .. }),
            "{err}"
        );
        // Nothing lived: no tombstones
        db.rewrite_barrier(1, 2, 10, 20).await.unwrap();
        assert!(db.fetch(1, 2, 7, 100, 4).await.is_err());
        db.register(1, 2).await.unwrap();
        db.put(&[]).await.unwrap();
        assert!(db.accepts_writes() && db.reads_own_writes());
        db.sync().await.unwrap();
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(fetch(&db, 7, 4, 100).await, FetchedValue::Missing);
    }

    #[tokio::test]
    async fn rewrite_tombstones_unreplaced_births_only() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[
            birth(0, 1, 1, 0, 10),
            birth(0, 2, 2, 0, 11),
            death(0, 3, 12),
            birth(0, 4, 4, 0, 30),
        ])
        .await
        .unwrap();
        db.rewrite_barrier(1, 2, 20, 40).await.unwrap();
        for (id, want) in [
            (1, FetchedValue::Missing),
            (2, FetchedValue::Missing),
            (4, FetchedValue::Assembled(vec![4, 0, 30, 0])),
        ] {
            assert_eq!(fetch(&db, id, 4, 40).await, want, "id {id}");
        }
        assert_eq!(
            fetch(&db, 1, 4, 39).await,
            FetchedValue::Assembled(vec![1, 0, 10, 0])
        );
    }

    /// Opening a store keeps an unreadable tail until a restart check
    /// confirms the intact log is enough. A corrupt manifest prevents open.
    #[tokio::test]
    async fn restart_keeps_intact_prefix_and_refuses_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join(LOG);
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        let id = db.id().unwrap().unwrap();
        db.put(&[birth(0, 1, 1, 0, 10)]).await.unwrap();
        let again = ToastDb::open(dir.path()).unwrap();
        assert!(
            Arc::ptr_eq(&db.owner, &again.owner),
            "one handle per directory"
        );
        drop((db, again));
        let intact = std::fs::metadata(&log).unwrap().len();
        let file = OpenOptions::new().write(true).open(&log).unwrap();
        file.write_all_at(&[7; 20], intact).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(std::fs::metadata(&log).unwrap().len(), intact + 20);
        let err = db.put(&[birth(0, 2, 2, 0, 20)]).await.unwrap_err();
        assert!(err.to_string().contains("invalid batch signature"), "{err}");
        assert!(db.checkpoint().await.is_err());
        db.check_extracted(id, intact).unwrap();
        assert_eq!(std::fs::metadata(&log).unwrap().len(), intact);
        db.put(&[birth(0, 2, 2, 0, 20)]).await.unwrap();
        db.checkpoint().await.unwrap();
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        for id in [1, 2] {
            assert!(matches!(
                fetch(&db, id, 4, 20).await,
                FetchedValue::Assembled(_)
            ));
        }
        drop(db);

        let batch = |body: &[u8]| {
            let len = (body.len() as u32).to_le_bytes();
            let crc = crc32c::crc32c_append(crc32c::crc32c(&len), body);
            [
                &0x7462_6c32u32.to_le_bytes()[..],
                &len,
                &crc.to_le_bytes(),
                body,
            ]
            .concat()
        };
        let mut unknown = [0; 35];
        unknown[0] = 9;
        let mut short_chunk = [0; 35];
        short_chunk[31] = 1;
        let mut torn = batch(&[0; 35]);
        torn[8] ^= 1;
        let end = std::fs::metadata(&log).unwrap().len();
        for (bytes, want) in [
            (batch(&unknown), "invalid entry of kind 9"),
            (batch(&[0; 10]), "incomplete entry header"),
            (batch(&short_chunk), "incomplete entry data"),
            (batch(&[]), "invalid batch body length 0"),
            (torn, "batch checksum mismatch"),
            (vec![1; 3], "incomplete batch header"),
        ] {
            file.write_all_at(&bytes, end).unwrap();
            let db = ToastDb::open(dir.path()).unwrap();
            let err = db.check_extracted(id, end + 1).unwrap_err().to_string();
            assert!(err.contains(&format!("{want} at {end}")), "{err}");
            drop(db);
            file.set_len(end).unwrap();
        }
        file.set_len(0).unwrap();
        assert!(open_err(dir.path()).contains("before its manifest"));

        let manifest = dir.path().join(MANIFEST);
        let layout = |magic: &[u8], tail: &[u8]| {
            let mut layout = magic.to_vec();
            layout.extend_from_slice(&[0; 16]);
            layout.extend_from_slice(tail);
            let crc = crc32c::crc32c(&layout);
            layout.extend_from_slice(&crc.to_le_bytes());
            layout
        };
        let current = |tail: &[u8]| layout(b"TOAD\0\0", tail);
        // Overflowing run count, then empty sections with a byte left over
        for (bytes, want) in [
            (vec![1u8, 2], "corrupt"),
            (vec![0; 40], "corrupt"),
            (layout(b"TOXX\0\0", &[0; 56]), "corrupt"),
            (current(&u64::MAX.to_le_bytes()), "corrupt"),
            (current(&[0; 57]), "corrupt"),
            (layout(b"TOAD\0\x01", &[0; 56]), "unsupported version 256"),
        ] {
            std::fs::write(&manifest, bytes).unwrap();
            let err = open_err(dir.path());
            assert!(err.contains(want), "{err}");
        }
        std::fs::remove_file(&manifest).unwrap();
        std::fs::create_dir(&manifest).unwrap();
        assert!(!open_err(dir.path()).is_empty());
        std::fs::remove_dir(&manifest).unwrap();
    }

    pub(super) fn source() -> SourceIdentity {
        SourceIdentity {
            system_id: 5,
            timeline: 1,
            timeline_begin: Pos::ZERO,
        }
    }

    #[tokio::test]
    async fn cover_retry_requires_a_successful_sync() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        // /dev/null accepts pwrite but rejects fdatasync.
        let file = OpenOptions::new().write(true).open("/dev/null").unwrap();
        db.writer().active = Arc::new(file);
        let source = source();
        db.cover(&source, 10.into()).await.unwrap_err();
        assert!(
            db.cover(&source, 10.into()).await.is_err(),
            "retry accepted coverage after a failed sync"
        );
    }

    #[tokio::test]
    async fn sync_refuses_after_failure() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.fail("flush", &io::Error::other("lost pages"));
        let err = db.sync().await.unwrap_err().to_string();
        assert!(err.contains("lost pages"), "{err}");
    }

    /// Restarting beyond the intact log fails and leaves files alone.
    /// Restarting within it discards the unreadable batch and everything after it.
    #[tokio::test]
    async fn bad_checksum_after_covered_prefix_recovers_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.cover(&source(), 10.into()).await.unwrap();
        let bad = db.sync().await.unwrap();
        db.put(&[birth(0, 2, 8, 0, 20)]).await.unwrap();
        db.cover(&source(), 20.into()).await.unwrap();
        db.put(&[birth(0, 3, 9, 0, 30)]).await.unwrap();
        drop(db);

        let path = dir.path().join(LOG);
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        let mut checksum = [0];
        file.read_exact_at(&mut checksum, bad + 8).unwrap();
        checksum[0] ^= 1;
        file.write_all_at(&checksum, bad + 8).unwrap();
        let damaged = std::fs::read(&path).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let err = db
            .check_resume(&source(), 20.into())
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!("batch checksum mismatch at {bad}")),
            "{err}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), damaged);

        db.check_resume(&source(), 10.into()).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().len(), bad);
        db.check_resume(&source(), 10.into()).unwrap();
        assert_eq!(
            fetch(&db, 7, 4, 30).await,
            FetchedValue::Assembled(vec![7, 0, 10, 0])
        );
        assert_eq!(fetch(&db, 9, 4, 30).await, FetchedValue::Missing);
        db.put(&[birth(0, 2, 8, 0, 20)]).await.unwrap();
        assert_eq!(
            fetch(&db, 8, 4, 30).await,
            FetchedValue::Assembled(vec![8, 0, 20, 0])
        );
    }

    /// Extraction requires valid log batches for its seed rows.
    /// A zero-filled tail can make the file long enough without those rows.
    #[tokio::test]
    async fn zero_filled_tail_fails_extraction_check() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        let id = db.id().unwrap().unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        let prefix = db.sync().await.unwrap();
        db.put(&[birth(0, 2, 8, 0, 20)]).await.unwrap();
        let extracted = db.sync().await.unwrap();
        drop(db);

        let file = OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG))
            .unwrap();
        file.set_len(prefix).unwrap();
        file.set_len(extracted).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let err = db.check_extracted(id, extracted).unwrap_err().to_string();
        assert!(err.contains(&format!("Found {prefix}")), "{err}");
        assert_eq!(file.metadata().unwrap().len(), extracted);
    }

    /// Extraction belongs to the store that synced it, so a reset store or
    /// one put in its place fails the check however long its log grows
    #[tokio::test]
    async fn extraction_check_refuses_another_store() {
        let dir = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        let id = db.id().unwrap().unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        let extracted = db.sync().await.unwrap();
        db.check_extracted(id, extracted).unwrap();
        let replaced = ToastDb::open(other.path()).unwrap();
        replaced.reset().unwrap();
        db.reset().unwrap();
        for db in [&db, &replaced] {
            for lsn in 1..=4 {
                db.put(&[birth(0, 1, 7, 0, lsn)]).await.unwrap();
            }
            assert!(db.sync().await.unwrap() >= extracted);
            let err = db.check_extracted(id, extracted).unwrap_err().to_string();
            assert!(err.contains(&format!("of store {id}")), "{err}");
        }
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert_ne!(db.id().unwrap(), Some(id), "reset renews identity");
        std::fs::write(dir.path().join("toast.id"), b"short").unwrap();
        assert!(db.id().is_err());
    }

    #[tokio::test]
    async fn coverage_survives_replay_and_checkpoint_for_both_sides_of_fork() {
        let dir = tempfile::tempdir().unwrap();
        let source = SourceIdentity {
            system_id: 5,
            timeline: 1,
            timeline_begin: Pos::ZERO,
        };
        let descendant = SourceIdentity {
            timeline: 2,
            timeline_begin: Pos::new(25),
            ..source.clone()
        };
        let sibling = SourceIdentity {
            timeline_begin: Pos::new(26),
            ..descendant.clone()
        };
        let mut db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.cover(&source, 20.into()).await.unwrap();
        db.cover(&source, 10.into()).await.unwrap();
        let id = db.id().unwrap().unwrap();
        db.check_extracted(id, db.sync().await.unwrap()).unwrap();
        // Cross a WAL range without chunk writes
        db.cover(&descendant, 30.into()).await.unwrap();
        for checkpoint in [false, true] {
            if checkpoint {
                db.checkpoint().await.unwrap();
            }
            drop(db);
            db = ToastDb::open(dir.path()).unwrap();
            db.check_resume(&source, 20.into()).unwrap();
            db.check_resume(&descendant, 30.into()).unwrap();
            assert!(db.check_resume(&sibling, 30.into()).is_err());
            assert!(db.check_resume(&source, 21.into()).is_err());
        }
        // Floor alone moves past the manifest, which holds no new run
        db.reclaim(20.into()).await.unwrap();
        db.checkpoint().await.unwrap();
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert!(db.check_resume(&source, 19.into()).is_err());
        db.check_resume(&source, 20.into()).unwrap();
    }

    #[tokio::test]
    async fn torn_coverage_cannot_authorize_restart() {
        let dir = tempfile::tempdir().unwrap();
        let source = SourceIdentity {
            system_id: 5,
            timeline: 1,
            timeline_begin: Pos::ZERO,
        };
        let db = ToastDb::open(dir.path()).unwrap();
        let err = db.check_resume(&source, Pos::ZERO).unwrap_err();
        assert!(err.to_string().contains("not ready"), "{err}");
        db.reset().unwrap();
        let id = db.id().unwrap().unwrap();
        db.cover(&source, 10.into()).await.unwrap();
        let prefix = db.sync().await.unwrap();
        db.cover(&source, 20.into()).await.unwrap();
        let end = db.sync().await.unwrap();
        drop(db);
        let file = OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG))
            .unwrap();
        file.set_len(end - 1).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(db.sync().await.unwrap(), prefix);
        db.check_resume(&source, 10.into()).unwrap();
        assert!(db.check_resume(&source, 20.into()).is_err());
        assert!(db.check_extracted(id, end).is_err());
    }

    #[tokio::test]
    async fn truncate_ahead_of_restart_preserves_old_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.truncate_mirror_at(1, 2, 20).await.unwrap();
        db.put(&[birth(0, 2, 8, 0, 21)]).await.unwrap();
        db.checkpoint().await.unwrap();
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(
            fetch(&db, 7, 4, 19).await,
            FetchedValue::Assembled(vec![7, 0, 10, 0])
        );
        assert_eq!(fetch(&db, 7, 4, 21).await, FetchedValue::Missing);
        assert_eq!(
            fetch(&db, 8, 4, 21).await,
            FetchedValue::Assembled(vec![8, 0, 21, 0])
        );
        release(&db, 20).await;
        assert_eq!(db.versions(), 1);
        assert_eq!(fetch(&db, 7, 4, 19).await, FetchedValue::Missing);
    }

    #[test]
    fn refuses_a_store_indexed_by_rocksdb() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(ROCKS_INDEX), []).unwrap();
        assert!(open_err(dir.path()).contains("keeps its index in RocksDB"));
    }

    #[tokio::test]
    async fn checkpoint_counts_index_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(db.index_written(), 0);
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.checkpoint().await.unwrap();
        assert!(db.index_written() > 0);
    }

    #[tokio::test]
    async fn reset_empties_and_marks_ready() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Empty);
        db.put(&[birth(0, 1, 1, 0, 10)]).await.unwrap();
        db.checkpoint().await.unwrap();
        db.reset().unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Ready);
        assert!(db.fetch(1, 2, 1, 10, 4).await.is_err(), "emptied");
        db.reset().unwrap();
        std::fs::create_dir(dir.path().join(MANIFEST)).unwrap();
        assert!(db.reset().is_err());
    }

    #[tokio::test]
    async fn records_floor_as_it_moves_until_its_cell_drops() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let floor = Monotone::<Floor>::new(Pos::new(5));
        let task = tokio::spawn(db.clone().release_on(floor.watch()));
        floor.publish(Durable::new(Pos::new(20)));
        let retained = || db.meta.read().unwrap().retained;
        while retained() != 20 {
            tokio::task::yield_now().await;
        }
        drop(floor);
        task.await.unwrap();
        // Nothing to record or compact
        db.reclaim(20.into()).await.unwrap();
        // The floor replays from the log
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(db.meta.read().unwrap().retained, 20);
    }

    /// 200-byte body at slot `(0, tid)`, 17 single-row puts fill a test segment
    fn wide(tid: u16, id: u32, lsn: u64) -> ToastRow {
        ToastRow {
            chunk_data: Bytes::from(vec![tid as u8; 200]),
            ..birth(0, tid, id, 0, lsn)
        }
    }

    async fn seal_sparse_first_segment(db: &ToastDb) {
        for (tid, lsn) in (0..17u16).map(|t| (t, 1)).chain((1..17).map(|t| (t, 2))) {
            db.put(&[wide(tid, u32::from(tid) + 1, lsn)]).await.unwrap();
        }
        release(db, 2).await;
    }

    fn logs(dir: &Path) -> BTreeSet<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| parse_name(n).is_some_and(|(_, k)| k == Kind::Log))
            .collect()
    }

    fn names(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    async fn same_wide(db: &ToastDb, mem: &MemChunkStore, at: u64) {
        for id in 1..=80 {
            assert_eq!(
                fetch(db, id, 200, at).await,
                fetch(mem, id, 200, at).await,
                "id {id} at {at}"
            );
        }
    }

    /// Dead sealed segments go without a copy and sparse ones move their
    /// live bodies to the active one first
    #[tokio::test]
    async fn compaction_frees_sparse_files_and_keeps_reads() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let mem = MemChunkStore::new();
        let put = async |row: ToastRow| {
            db.put(std::slice::from_ref(&row)).await.unwrap();
            mem.put(&[row]).await.unwrap();
        };
        // Segment 0 holds slots 0..17 and segment 1 slots 17..34, then every
        // slot but 20 is overwritten into later segments
        for tid in 0..34u16 {
            put(wide(tid, u32::from(tid) + 1, u64::from(tid) + 1)).await;
        }
        for tid in (0..33u16).filter(|&t| t != 20) {
            put(wide(tid, u32::from(tid) + 41, u64::from(tid) + 101)).await;
        }
        put(death(0, 33, 134)).await;
        assert_eq!(
            logs(dir.path()),
            names(&["toast.0.log", "toast.1.log", "toast.2.log", "toast.3.log"])
        );
        release(&db, 1000).await;
        same_wide(&db, &mem, 1000).await;

        // Budget takes the dead segment and stops before the sparse one
        db.compact().unwrap();
        assert!(!dir.path().join(LOG).exists());
        assert!(dir.path().join("toast.1.log").exists());
        db.compact().unwrap();
        assert!(!dir.path().join("toast.1.log").exists());
        same_wide(&db, &mem, 1000).await;

        // Strays nothing references go at the next open
        drop(db);
        for stray in ["toast.77.run", "toast.1.log"] {
            std::fs::write(dir.path().join(stray), b"x").unwrap();
        }
        let db = ToastDb::open(dir.path()).unwrap();
        assert!(!dir.path().join("toast.77.run").exists());
        assert!(!logs(dir.path()).contains("toast.1.log"));
        same_wide(&db, &mem, 1000).await;
    }

    /// A version replaced between the snapshot and the copy keeps its newer
    /// body
    #[tokio::test]
    async fn compaction_skips_versions_replaced_meanwhile() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        seal_sparse_first_segment(&db).await;
        let victims = db.sparse_segments().unwrap();
        let moves = db.live_bodies(&victims).unwrap();
        assert_eq!(moves.len(), 1, "slot 0 is the only live slot in segment 0");
        let newer = ToastRow {
            chunk_data: Bytes::from(vec![9; 200]),
            ..wide(0, 1, 1)
        };
        db.put(std::slice::from_ref(&newer)).await.unwrap();
        let epoch = db.epoch.load(Relaxed);
        assert_eq!(db.relocate(&victims, &moves, epoch).unwrap(), 0);
        assert_eq!(
            fetch(&db, 1, 200, 2).await,
            FetchedValue::Assembled(vec![9; 200])
        );
    }

    #[tokio::test]
    async fn compaction_skips_version_released_after_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        seal_sparse_first_segment(&db).await;
        let victims = db.sparse_segments().unwrap();
        let moves = db.live_bodies(&victims).unwrap();
        assert_eq!(moves.len(), 1);
        let key = slot_key((1, 2, 0, 0), 0, 1);
        assert_eq!(moves[0].key, key);

        db.put(&[death(0, 0, 3)]).await.unwrap();
        db.write(&[Entry::Done(3)]).unwrap();
        db.settle();
        assert!(db.view().slot(&key).unwrap().is_none());

        let epoch = db.epoch.load(Relaxed);
        assert_eq!(db.relocate(&victims, &moves, epoch).unwrap(), 0);
        drop((victims, db));
        let db = ToastDb::open(dir.path()).unwrap();
        assert!(db.view().slot(&key).unwrap().is_none());
        assert_eq!(fetch(&db, 1, 200, 3).await, FetchedValue::Missing);
    }

    /// Compaction checks batches before planning copies and verifies chunk
    /// data again when it reads it for copying.
    #[tokio::test]
    async fn compaction_refuses_corrupt_victims() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        seal_sparse_first_segment(&db).await;
        let victims = db.sparse_segments().unwrap();
        let moves = db.live_bodies(&victims).unwrap();
        let log = OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG))
            .unwrap();
        log.write_all_at(&[9], offset_of(moves[0].body.at)).unwrap();
        let epoch = db.epoch.load(Relaxed);
        let err = db.relocate(&victims, &moves, epoch).unwrap_err();
        assert!(
            err.to_string().contains("chunk data checksum mismatch"),
            "{err}"
        );
        log.write_all_at(&[0], 0).unwrap();
        let err = db.live_bodies(&victims).err().unwrap().to_string();
        assert!(
            err.contains("toast.0.log: invalid batch signature at 0"),
            "{err}"
        );
    }

    #[tokio::test]
    async fn compaction_retries_victim_removal_without_stopping_release() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        seal_sparse_first_segment(&db).await;
        let victims = db.sparse_segments().unwrap();
        assert_eq!(victims.iter().map(|v| v.0).collect::<Vec<_>>(), [0]);
        drop(victims);
        let path = dir.path().join(LOG);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        db.compact().unwrap_err();
        assert_eq!(*db.doomed.lock().unwrap(), [0]);
        assert!(!db.files.read().unwrap().contains_key(&0));

        // Recording floor 4 confirms the failed deletion at floor 3 returned.
        let floor = Monotone::<Floor>::new(Pos::new(2));
        let task = tokio::spawn(db.clone().release_on(floor.watch()));
        let retained = || db.meta.read().unwrap().retained;
        for at in [3, 4] {
            floor.publish(Durable::new(Pos::new(at)));
            while retained() != at {
                tokio::task::yield_now().await;
            }
        }
        std::fs::remove_dir(&path).unwrap();
        while !db.doomed.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            fetch(&db, 1, 200, 4).await,
            FetchedValue::Assembled(vec![0; 200])
        );
        drop(floor);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn clear_removes_pending_victims() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        seal_sparse_first_segment(&db).await;
        let path = dir.path().join(LOG);
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        db.compact().unwrap_err();
        assert_eq!(*db.doomed.lock().unwrap(), [0]);
        std::fs::remove_dir(&path).unwrap();
        db.clear().unwrap();
        assert!(db.doomed.lock().unwrap().is_empty());
        db.compact().unwrap();
        assert!(path.is_file());
    }

    #[tokio::test]
    async fn interrupted_clear_can_reopen_after_compacting_segment_zero() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        seal_sparse_first_segment(&db).await;
        db.compact().unwrap();
        assert!(!dir.path().join(LOG).exists());

        let active = dir.path().join(log_name(file_of(db.writer().len)));
        let saved = dir.path().join("saved.log");
        std::fs::rename(&active, &saved).unwrap();
        std::fs::create_dir(&active).unwrap();
        db.clear().unwrap_err();
        drop(db);
        std::fs::remove_dir(&active).unwrap();
        std::fs::rename(&saved, &active).unwrap();

        let db = ToastDb::open(dir.path()).expect("reopen after interrupted clear");
        db.clear().unwrap();
        assert_eq!(logs(dir.path()), names(&[LOG]));
    }

    #[test]
    fn clear_retries_after_segment_removal_fails() {
        let dir = tempfile::tempdir().unwrap();
        File::create(dir.path().join(LOG)).unwrap();
        std::fs::write(dir.path().join(log_name(1)), b"x").unwrap();
        let blocked = dir.path().join(log_name(2));
        File::create(&blocked).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert!(db.damaged());

        std::fs::remove_file(&blocked).unwrap();
        std::fs::create_dir(&blocked).unwrap();
        assert!(matches!(
            db.clear(),
            Err(ChunkStoreError::Io(e)) if e.kind() == io::ErrorKind::IsADirectory
        ));
        std::fs::remove_dir(&blocked).unwrap();
        File::create(&blocked).unwrap();

        db.clear().expect("retry clear on same handle");
        assert_eq!(logs(dir.path()), names(&[LOG]));
    }

    #[tokio::test]
    async fn retry_wait_ends_on_timer_or_floor() {
        let floor = Monotone::<Floor>::new(Pos::new(2));
        let gate = floor.watch();
        let wait = Some(Duration::from_millis(1));
        assert_eq!(
            next_floor(&gate, Pos::new(2), wait).await.unwrap(),
            Pos::new(2)
        );
        floor.publish(Durable::new(Pos::new(3)));
        let hour = Some(Duration::from_secs(3600));
        assert_eq!(
            next_floor(&gate, Pos::new(2), hour).await.unwrap(),
            Pos::new(3)
        );
        drop(floor);
        assert!(next_floor(&gate, Pos::new(3), None).await.is_err());
    }

    #[tokio::test]
    async fn open_rejects_missing_files_and_defers_torn_log_repair() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        for tid in 0..40u16 {
            db.put(&[wide(tid, u32::from(tid) + 1, u64::from(tid) + 1)])
                .await
                .unwrap();
        }
        db.checkpoint().await.unwrap();
        drop(db);
        let stored = |dir: &Path| -> Vec<String> {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().file_name().into_string().unwrap())
                .filter(|n| parse_name(n).is_some() || n == MANIFEST)
                .collect()
        };
        let saved = tempfile::tempdir().unwrap();
        for n in stored(dir.path()) {
            std::fs::copy(dir.path().join(&n), saved.path().join(&n)).unwrap();
        }
        let restore = || {
            for n in stored(saved.path()) {
                std::fs::copy(saved.path().join(&n), dir.path().join(&n)).unwrap();
            }
        };
        std::fs::remove_file(dir.path().join(LOG)).unwrap();
        assert!(open_err(dir.path()).contains("file 0 is missing"));
        restore();
        std::fs::remove_file(dir.path().join("toast.2.log")).unwrap();
        assert!(
            open_err(dir.path()).contains("toast.2.log is missing. Log replay needs this segment.")
        );
        restore();
        let run = stored(dir.path())
            .into_iter()
            .find(|n| n.ends_with(".run"))
            .unwrap();
        std::fs::remove_file(dir.path().join(run)).unwrap();
        assert!(open_err(dir.path()).contains("toastdb run"));
        restore();
        std::fs::remove_file(dir.path().join(MANIFEST)).unwrap();
        let log = OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG))
            .unwrap();
        log.set_len(log.metadata().unwrap().len() - 10).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let err = db.check_extracted(0, 0).unwrap_err().to_string();
        assert!(err.contains("toast.0.log has an unreadable batch"), "{err}");
        drop(db);
        // An interrupted clear leaves the oldest segments for replay.
        restore();
        std::fs::remove_file(dir.path().join(MANIFEST)).unwrap();
        std::fs::remove_file(dir.path().join("toast.2.log")).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert!(matches!(
            fetch(&db, 1, 200, 100).await,
            FetchedValue::Assembled(_)
        ));
        drop(db);
        std::fs::remove_file(dir.path().join(LOG)).unwrap();
        assert!(open_err(dir.path()).contains("file 0 is missing"));
    }

    /// Both a successful restart check and a reset discard segments after
    /// the unreadable batch.
    #[tokio::test]
    async fn broken_segment_drops_later_segments() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        db.cover(&source(), 1.into()).await.unwrap();
        // Keep the write count below the threshold for flushing a memtable.
        for tid in 0..10u16 {
            let row = ToastRow {
                chunk_data: Bytes::from(vec![0; 1000]),
                ..wide(tid, u32::from(tid) + 1, 2)
            };
            db.put(&[row]).await.unwrap();
        }
        drop(db);
        let all = names(&["toast.0.log", "toast.1.log", "toast.2.log"]);
        assert_eq!(logs(dir.path()), all);
        let seg = OpenOptions::new()
            .write(true)
            .open(dir.path().join("toast.1.log"))
            .unwrap();
        seg.write_all_at(&[0], 0).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.check_resume(&source(), 1.into()).unwrap();
        assert_eq!(logs(dir.path()), names(&["toast.0.log", "toast.1.log"]));
        assert_eq!(seg.metadata().unwrap().len(), 0);
        assert_eq!(db.writer().next_id, 2);
        db.put(&[wide(0, 99, 3)]).await.unwrap();
        drop(db);

        seg.write_all_at(&[0], 0).unwrap();
        std::fs::write(dir.path().join("toast.2.log"), b"x").unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        assert_eq!(logs(dir.path()), names(&["toast.0.log"]));
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[wide(0, 99, 3)]).await.unwrap();
    }

    #[tokio::test]
    async fn repair_retries_after_removing_only_some_segments() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        db.cover(&source(), 10.into()).await.unwrap();
        let end = db.sync().await.unwrap();
        drop(db);

        let log = OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG))
            .unwrap();
        log.write_all_at(&[0; 12], offset_of(end)).unwrap();
        let blocked = dir.path().join(log_name(1));
        let newest = dir.path().join(log_name(2));
        File::create(&blocked).unwrap();
        File::create(&newest).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        std::fs::remove_file(&blocked).unwrap();
        std::fs::create_dir(&blocked).unwrap();
        db.check_resume(&source(), 10.into()).unwrap_err();
        assert!(!newest.exists());

        std::fs::remove_dir(&blocked).unwrap();
        File::create(&blocked).unwrap();
        db.check_resume(&source(), 10.into())
            .expect("retry after clearing the deletion error");
        assert_eq!(logs(dir.path()), names(&[LOG]));
        assert_eq!(log.metadata().unwrap().len(), offset_of(end));
    }

    #[tokio::test]
    async fn migration_recovery_keeps_covered_prefix_or_starts_over() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.begin_migration(&source(), 5.into()).await.unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.cover(&source(), 10.into()).await.unwrap();
        let end = db.sync().await.unwrap();
        db.recover_migration(&source(), 10.into()).await.unwrap();
        drop(db);
        let log = OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG))
            .unwrap();
        log.write_all_at(&[7; 20], end).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.recover_migration(&source(), 10.into()).await.unwrap();
        assert_eq!(log.metadata().unwrap().len(), end);
        assert_eq!(
            fetch(&db, 7, 4, 10).await,
            FetchedValue::Assembled(vec![7, 0, 10, 0])
        );

        // Losing any seed rows forces the migration to start over.
        db.put(&[birth(0, 2, 8, 0, 20)]).await.unwrap();
        db.mark_seeded(9).await.unwrap();
        let seeded = db.sync().await.unwrap();
        drop(db);
        log.set_len(seeded - 1).unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.recover_migration(&source(), 10.into()).await.unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Empty);
        assert!(db.fetch(1, 2, 7, 10, 4).await.is_err(), "store was cleared");
    }

    /// A crash can drop unsynced puts whole, leaving an intact log that
    /// stops short of the restart floor
    #[tokio::test]
    async fn migration_restarts_past_last_cover() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.recover_migration(&source(), 5.into()).await.unwrap();
        db.begin_migration(&source(), 5.into()).await.unwrap();
        db.recover_migration(&source(), 5.into()).await.unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Migrating { from: 5 });
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.recover_migration(&source(), 10.into()).await.unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Empty);
    }

    #[tokio::test]
    async fn migration_restarts_after_losing_a_complete_seed_batch() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.begin_migration(&source(), 10.into()).await.unwrap();
        let before_seed = db.sync().await.unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.mark_seeded(10).await.unwrap();
        drop(db);

        OpenOptions::new()
            .write(true)
            .open(dir.path().join(LOG))
            .unwrap()
            .set_len(offset_of(before_seed))
            .unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.recover_migration(&source(), 10.into()).await.unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Empty);
    }

    /// A later coverage record may count chunks in a missing segment.
    #[tokio::test]
    async fn missing_replay_segment_refuses_open() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.reset().unwrap();
        for id in [1, 2] {
            let row = ToastRow {
                chunk_data: Bytes::from(vec![id as u8; SEGMENT_BYTES as usize]),
                ..birth(0, id as u16, id, 0, u64::from(id))
            };
            db.put(&[row]).await.unwrap();
            if id == 1 {
                db.checkpoint().await.unwrap();
            }
        }
        db.cover(&source(), 3.into()).await.unwrap();
        drop(db);

        std::fs::remove_file(dir.path().join(log_name(1))).unwrap();
        let err = open_err(dir.path());
        assert!(err.contains("toast.1.log is missing"), "{err}");
    }

    #[tokio::test]
    async fn fetch_refuses_corrupt_checkpointed_body() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[birth(0, 1, 7, 0, 10)]).await.unwrap();
        db.checkpoint().await.unwrap();
        let key = slot_key((1, 2, 0, 1), 0, 10);
        let (_, slot) = db.view().slot(&key).unwrap().unwrap();
        let (_, _, body) = slot_parts(&slot);
        drop(db);

        OpenOptions::new()
            .write(true)
            .open(dir.path().join(log_name(file_of(body.at))))
            .unwrap()
            .write_all_at(&[99], offset_of(body.at))
            .unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let err = db.fetch(1, 2, 7, 10, 4).await.unwrap_err().to_string();
        assert!(err.contains("chunk data checksum mismatch"), "{err}");
    }

    #[test]
    fn names_parse_back_to_ids() {
        for (id, kind) in [(0, Kind::Log), (3, Kind::Log), (4, Kind::Run)] {
            assert_eq!(parse_name(&file_name(id, kind)), Some((id, kind)));
        }
        let tmp = "toast.manifest.tmp";
        for other in [
            MANIFEST,
            state::STATE,
            LOCK,
            tmp,
            "toast.state.tmp",
            "toast.x.log",
        ] {
            assert_eq!(parse_name(other), None, "{other}");
        }
    }

    /// Truncates replay from the log
    #[tokio::test]
    async fn truncates_replay_from_the_log() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[birth(0, 1, 7, 0, 10), birth(0, 1, 7, 0, 20)])
            .await
            .unwrap();
        release(&db, 30).await;
        db.truncate_mirror(1, 2).await.unwrap();
        db.put(&[birth(0, 2, 8, 0, 40)]).await.unwrap();
        db.truncate_mirror_at(1, 2, 50).await.unwrap();
        db.sync().await.unwrap();
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(fetch(&db, 7, 4, 30).await, FetchedValue::Missing);
        assert_eq!(
            fetch(&db, 8, 4, 45).await,
            FetchedValue::Assembled(vec![8, 0, 40, 0])
        );
        assert_eq!(fetch(&db, 8, 4, 50).await, FetchedValue::Missing);
    }

    /// The flusher blocked on publishing holds puts back once two memtables
    /// wait for it
    #[test]
    fn puts_wait_while_two_memtables_are_unwritten() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let held = db.published.lock().unwrap();
        let writer = {
            let db = db.clone();
            std::thread::spawn(move || {
                for i in 0..3 * MEMTABLE as u32 {
                    let row = birth(i, 1, i + 1, 0, u64::from(i) + 1);
                    db.write(&[Entry::Chunk(&row)]).unwrap();
                }
            })
        };
        // A full active memtable behind two frozen ones means the writer is
        // on its way into the wait
        let active = || db.view().active.read().unwrap().len();
        while *db.pending.lock().unwrap() < MAX_FROZEN || active() < MEMTABLE {
            std::thread::yield_now();
        }
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(!writer.is_finished());
        drop(held);
        writer.join().unwrap();
        Inner::checkpoint(&db).unwrap();
        assert_eq!(db.versions(), 3 * MEMTABLE);
    }

    /// Failed background writes stop later writes
    #[tokio::test]
    async fn failed_flush_refuses_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let next = db.next_run.load(Relaxed);
        std::fs::create_dir(dir.path().join(run_name(next))).unwrap();
        db.put(&[birth(0, 1, 1, 0, 10)]).await.unwrap();
        assert!(db.checkpoint().await.is_err());
        assert!(db.put(&[birth(0, 2, 2, 0, 20)]).await.is_err());
    }

    /// A failed flush blocks later checkpoints so restart replays both
    /// memtables from the log.
    #[tokio::test]
    async fn failed_flush_holds_back_later_checkpoints() {
        let dir = tempfile::tempdir().unwrap();
        let (db, rx) = Inner::open(dir.path().to_owned()).unwrap();
        state::write(&db.dir, LocalState::Ready).unwrap();
        let blocked = dir.path().join(run_name(db.next_run.load(Relaxed)));
        std::fs::create_dir(&blocked).unwrap();
        db.write(&[Entry::Chunk(&birth(0, 1, 7, 0, 10))]).unwrap();
        db.maybe_freeze(&mut db.writer(), true);
        db.write(&[
            Entry::Chunk(&birth(0, 2, 8, 0, 20)),
            Entry::Cover {
                source: &source(),
                floor: 20.into(),
            },
        ])
        .unwrap();
        db.maybe_freeze(&mut db.writer(), true);
        db.flush_tx.lock().unwrap().take();
        db.flusher(rx);
        assert!(db.healthy().is_err());
        assert!(!dir.path().join(MANIFEST).exists());
        drop(db);
        std::fs::remove_dir(blocked).unwrap();

        let db = ToastDb::open(dir.path()).unwrap();
        db.check_resume(&source(), 20.into()).unwrap();
        for (id, lsn) in [(7, 10), (8, 20)] {
            assert_eq!(
                fetch(&db, id, 4, 20).await,
                FetchedValue::Assembled(vec![id as u8, 0, lsn, 0])
            );
        }
    }

    #[test]
    fn failed_append_fails_the_store() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.writer().active = Arc::new(File::open(dir.path().join(LOG)).unwrap());
        assert!(db.write(&[Entry::Chunk(&birth(0, 1, 1, 0, 10))]).is_err());
        let err = db.healthy().unwrap_err().to_string();
        assert!(err.contains("log append failed"), "{err}");
    }

    #[test]
    fn failed_merge_refuses_writes() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let merging = db.merging.lock().unwrap();
        for lsn in 1..=4 {
            db.write(&[Entry::Chunk(&birth(0, 1, 1, 0, lsn))]).unwrap();
            Inner::checkpoint(&db).unwrap();
        }
        let next = db.next_run.load(Relaxed);
        std::fs::create_dir(dir.path().join(run_name(next))).unwrap();
        drop(merging);
        db.merge_logged();
        assert!(db.healthy().is_err());
    }

    /// Work begun before a clear lands nowhere
    #[test]
    fn work_from_before_a_clear_is_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let mut mem = Mem::default();
        let chunk = Op::Chunk {
            tid: (1, 2, 0, 1),
            id: 7,
            seq: 0,
            lsn: 10,
            body: Body {
                at: 0,
                len: 0,
                crc: 0,
            },
        };
        Meta::default().apply(&mut mem, chunk);
        let stale = db.epoch.load(Relaxed) + 1;
        let frozen = Frozen {
            mem: Arc::new(RwLock::new(mem)),
            covered: 0,
            meta: Meta::default(),
            log: db.writer().active.clone(),
            epoch: stale,
        };
        db.flush(&frozen).unwrap();
        assert!(!dir.path().join(MANIFEST).exists());
        let runs = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| e.as_ref().unwrap().path().extension() == Some("run".as_ref()));
        assert_eq!(runs.count(), 0);
        let mut unlinks = vec![((1, 2, 0, 1), 0, 7, 0, 10)];
        let err = db.unlink(&mut unlinks, stale).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Interrupted);
    }

    #[test]
    fn clear_discards_memtable_frozen_while_waiting_for_writer() {
        let dir = tempfile::tempdir().unwrap();
        let (db, rx) = Inner::open(dir.path().to_owned()).unwrap();
        db.write(&[Entry::Chunk(&birth(0, 1, 7, 0, 10))]).unwrap();
        let cleared = db.epoch.load(Relaxed) + 2;

        std::thread::scope(|scope| {
            let mut writer = db.writer();
            let clear = scope.spawn(|| db.clear());
            let deadline = Instant::now() + Duration::from_secs(5);
            while db.compacting.try_lock().is_ok() {
                assert!(
                    Instant::now() < deadline,
                    "clear never took compaction lock"
                );
                std::thread::yield_now();
            }
            db.maybe_freeze(&mut writer, true);
            drop(writer);
            while db.epoch.load(Relaxed) < cleared {
                assert!(Instant::now() < deadline, "clear never took writer");
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_millis(20));
            assert!(!clear.is_finished(), "clear wiped under a flush");
            db.flush_tx.lock().unwrap().take();
            db.flusher(rx);
            clear.join().unwrap().unwrap();
        });

        db.healthy().unwrap();
        assert_eq!(
            db.versions(),
            0,
            "flush restored versions from before clear"
        );
    }

    /// A cancelled merge stops at its next block, in either section, and
    /// leaves no run behind
    #[tokio::test]
    async fn cancelled_merge_leaves_no_run() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[birth(0, 1, 1, 0, 10)]).await.unwrap();
        db.checkpoint().await.unwrap();
        let path = dir.path().join(run_name(999));
        let runs = db.view().runs.clone();
        for blocks in [0, 1] {
            let loads = std::cell::Cell::new(0);
            let cancel = || loads.replace(loads.get() + 1) >= blocks;
            let mut unlink = |_: &mut Vec<Unlinked>| Ok(());
            let durable = Meta::default();
            let merged =
                merge::merge_runs((&path, 999), &runs, true, &durable, &cancel, &mut unlink);
            assert_eq!(merged.err().unwrap().kind(), io::ErrorKind::Interrupted);
            assert!(!path.exists());
        }
    }

    /// Relocated copies replay without the forget that would follow them,
    /// and the next compaction finds nothing left to move
    #[tokio::test]
    async fn relocation_survives_a_crash_before_its_forget() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        let mem = MemChunkStore::new();
        for (tid, lsn) in (0..17u16).map(|t| (t, 1)).chain((1..17).map(|t| (t, 2))) {
            let row = wide(tid, u32::from(tid) + 1, lsn);
            db.put(std::slice::from_ref(&row)).await.unwrap();
            mem.put(&[row]).await.unwrap();
        }
        release(&db, 2).await;
        let victims = db.sparse_segments().unwrap();
        let moves = db.live_bodies(&victims).unwrap();
        let epoch = db.epoch.load(Relaxed);
        assert_eq!(db.relocate(&victims, &moves, epoch).unwrap(), 1);
        drop((victims, db));
        let db = ToastDb::open(dir.path()).unwrap();
        same_wide(&db, &mem, 2).await;
        // The relocated copy supersedes the old one, so compaction forgets
        // the segment without moving anything
        assert!(dir.path().join(LOG).exists());
        release(&db, 2).await;
        assert!(!dir.path().join(LOG).exists());
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        same_wide(&db, &mem, 2).await;
    }

    /// Disk fills while a merge writes, after it logged some or all of its
    /// unlinks. Reopened, the store resumes at its floor and reads the same
    /// at and past it, before and after merging again
    #[tokio::test]
    async fn merge_out_of_room_keeps_reads_at_floor() {
        for (site, writes) in [(full::Site::Log, 1), (full::Site::Merge, 0)] {
            let dir = tempfile::tempdir().unwrap();
            let db = ToastDb::open(dir.path()).unwrap();
            db.reset().unwrap();
            let mut rows = Vec::new();
            let end = {
                let _merging = db.merging.lock().unwrap();
                for lsn in [100, 200, 300, 400] {
                    let batch: Vec<_> = (1..=4).map(|o| birth(0, o, o.into(), 0, lsn)).collect();
                    db.write(&batch.iter().map(Entry::Chunk).collect::<Vec<_>>())
                        .unwrap();
                    if lsn == 300 {
                        let floor = 300.into();
                        let source = source();
                        let cover = Entry::Cover {
                            source: &source,
                            floor,
                        };
                        db.write(&[cover, Entry::Done(300)]).unwrap();
                    }
                    Inner::checkpoint(&db).unwrap();
                    rows.extend(batch);
                }
                full::fill(&db.dir, site, writes);
                // Checkpoints poked the merger, which may log unlinks once
                // `merging` drops
                db.writer().len
            };
            db.merge_logged();
            assert!(db.healthy().is_err(), "{site:?}");
            assert!(db.writer().len > end, "{site:?} logged no unlinks");
            assert_eq!(db.view().runs.len(), 4, "{site:?}");
            let store = db.dir.clone();
            drop(db);
            full::free(&store);
            let runs = std::fs::read_dir(dir.path())
                .unwrap()
                .filter(|e| e.as_ref().unwrap().path().extension() == Some("run".as_ref()));
            assert_eq!(runs.count(), 4, "{site:?} left its output");

            let mem = MemChunkStore::new();
            mem.put(&rows).await.unwrap();
            let db = ToastDb::open(dir.path()).unwrap();
            db.check_resume(&source(), 300.into()).unwrap();
            same_reads(&db, &mem, 300, "reopened").await;
            release(&db, 300).await;
            assert!(db.released() > 0, "{site:?}");
            same_reads(&db, &mem, 300, "merged").await;
            drop(db);
            let db = ToastDb::open(dir.path()).unwrap();
            same_reads(&db, &mem, 300, "merged and reopened").await;
        }
    }

    /// Disk fills after compaction relocated some live bodies, or all of
    /// them before its forget. Reopened, the store keeps the victim and
    /// reads the same at its floor, and the next compaction removes it
    #[tokio::test]
    async fn compaction_out_of_room_keeps_victims() {
        for writes in [1, 3] {
            let dir = tempfile::tempdir().unwrap();
            let db = ToastDb::open(dir.path()).unwrap();
            db.reset().unwrap();
            let mem = MemChunkStore::new();
            for (tid, lsn) in (0..17u16).map(|t| (t, 1)).chain((3..17).map(|t| (t, 2))) {
                let row = wide(tid, u32::from(tid) + 1, lsn);
                db.put(std::slice::from_ref(&row)).await.unwrap();
                mem.put(&[row]).await.unwrap();
            }
            db.cover(&source(), 2.into()).await.unwrap();
            db.record_floor(2.into()).await.unwrap();
            db.blocking(|s| {
                s.settle();
                Ok::<_, io::Error>(())
            })
            .await
            .unwrap();
            let victims = db.sparse_segments().unwrap();
            assert_eq!(victims.iter().map(|v| v.0).collect::<Vec<_>>(), [0]);
            assert_eq!(db.live_bodies(&victims).unwrap().len(), 3);
            drop(victims);
            let before = logs(dir.path());
            full::fill(&db.dir, full::Site::Log, writes);
            let err = db.compact().unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::StorageFull, "{writes}");
            assert!(db.healthy().is_err(), "{writes}");
            assert!(logs(dir.path()).is_superset(&before), "{writes}");
            let store = db.dir.clone();
            drop(db);
            full::free(&store);

            let db = ToastDb::open(dir.path()).unwrap();
            db.check_resume(&source(), 2.into()).unwrap();
            same_wide(&db, &mem, 2).await;
            db.compact().unwrap();
            assert!(!dir.path().join(LOG).exists(), "{writes}");
            same_wide(&db, &mem, 2).await;
            drop(db);
            let db = ToastDb::open(dir.path()).unwrap();
            same_wide(&db, &mem, 2).await;
        }
    }

    /// A clear drops runs and logs, and the store fills again from empty
    #[tokio::test]
    async fn clear_drops_runs_and_refills() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        for lsn in 1..=200 {
            db.put(&[birth(0, 1, 1, 0, lsn)]).await.unwrap();
        }
        db.checkpoint().await.unwrap();
        assert!(db.index_ram().2 > 0);
        db.reset().unwrap();
        let runs = || {
            std::fs::read_dir(dir.path())
                .unwrap()
                .filter(|e| e.as_ref().unwrap().path().extension() == Some("run".as_ref()))
                .count()
        };
        assert_eq!(runs(), 0);
        db.put(&[birth(0, 2, 2, 0, 5)]).await.unwrap();
        db.checkpoint().await.unwrap();
        drop(db);
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(fetch(&db, 1, 4, 300).await, FetchedValue::Missing);
        assert_eq!(
            fetch(&db, 2, 4, 5).await,
            FetchedValue::Assembled(vec![2, 0, 5, 0])
        );
        assert_eq!(runs(), 1);
    }

    /// Residuals read slot histories split across runs and the memtable
    #[tokio::test]
    async fn rewrite_reads_history_across_runs() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.put(&[birth(0, 1, 1, 0, 10), birth(0, 2, 2, 0, 11)])
            .await
            .unwrap();
        db.checkpoint().await.unwrap();
        db.put(&[death(0, 1, 12), birth(0, 3, 3, 0, 13)])
            .await
            .unwrap();
        db.checkpoint().await.unwrap();
        db.put(&[birth(0, 2, 4, 0, 30)]).await.unwrap();
        db.rewrite_barrier(1, 2, 20, 40).await.unwrap();
        for (id, at, want) in [
            (2, 29, Some(vec![2, 0, 11, 0])),
            (3, 39, Some(vec![3, 0, 13, 0])),
            (3, 40, None),
            (4, 40, Some(vec![4, 0, 30, 0])),
        ] {
            let want = want.map_or(FetchedValue::Missing, FetchedValue::Assembled);
            assert_eq!(fetch(&db, id, 4, at).await, want, "id {id} at {at}");
        }
    }

    #[test]
    fn compaction_needs_room_for_both_copies() {
        let file = tempfile::tempfile().unwrap();
        ensure_room(&file, 0).unwrap();
        assert!(ensure_room(&file, u64::MAX).is_err());
    }
}

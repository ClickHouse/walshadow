//! Client for the pgext bridge worker.
//!
//! `walshadow.so` exposes no SQL surface. It registers a background worker
//! through `shared_preload_libraries`, which walshadow writes
//! ([`Shadow::write_base_conf`](crate::catalog::shadow::Shadow::write_base_conf)).
//! Worker serves a unix socket, so it needs no `pg_proc` row on a shadow
//! standby whose catalog is a read-only physical copy of source's.
//!
//! Wire contract lives in `pgext/walshadow.h`

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use backon::{ExponentialBuilder, Retryable};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::Mutex;

use crate::atomic_stats::Histogram;
use crate::toast::fetched::FetchedValue;

/// Frame and op layouts. Must equal `WS_PROTO_VERSION` in `pgext/walshadow.h`
pub const PROTO_VERSION: u32 = 9;
/// Catalog column plans. Must equal `WS_PROJECTION_VERSION`
pub const PROJECTION_VERSION: u32 = 3;

/// Match `WS_MAX_REQUEST_BYTES`
pub const MAX_REQUEST_BYTES: usize = 256 * 1024 * 1024;
/// `len: u32be` then `op: u8`. Request builders reserve this much leading
/// room so the bridge patches the prefix in place and one `write_all` ships
/// the frame, rather than reallocating and copying the whole payload
pub const FRAME_PREFIX_BYTES: usize = 5;
/// Whole-catalog `pg_type` text output is the largest response in practice
const MAX_RESPONSE_BYTES: usize = 256 * 1024 * 1024;
/// Matches `WS_MAX_SCAN_OIDS`. A longer list is the caller's to chunk, since
/// only the caller knows whether the chunks share a replay position
pub const MAX_SCAN_OIDS: usize = 65536;
/// Matches `WS_MAX_WORKERS`, the per-database ceiling on
/// `walshadow.bridge_workers`
pub const MAX_BRIDGE_WORKERS: usize = 8;
/// Must match `WS_MAX_FETCH_VALUES`
pub const MAX_FETCH_VALUES: usize = 1024;
/// Matches `WS_MAX_DATABASES`, the ceiling on `walshadow.databases`
pub const MAX_BRIDGE_DATABASES: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Op {
    Hello = 0x01,
    EncodeNative = 0x02,
    Scan = 0x03,
    ReplayLsn = 0x04,
    FetchToast = 0x05,
}

pub const OP_LABELS: [&str; 5] = [
    "hello",
    "encode_native",
    "scan",
    "replay_lsn",
    "fetch_toast",
];
pub const OP_COUNT: usize = OP_LABELS.len();

impl Op {
    /// Index into the per-op stat arrays, parallel to [`OP_LABELS`]
    pub(crate) fn slot(self) -> usize {
        self as usize - 1
    }

    /// Catalog reads pin to worker 0. `SCAN` answers off a replay position
    /// it reports back, and `HELLO` establishes the identity every other
    /// worker is then checked against, so neither may drift between sockets
    fn pinned(self) -> bool {
        matches!(self, Op::Hello | Op::Scan)
    }
}

/// Catalogs the overlay scan covers. Ids are wire values; never renumber
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Catalog {
    Class = 1,
    Attribute = 2,
    Index = 3,
    Namespace = 4,
    Type = 5,
    Inherits = 6,
}

impl Catalog {
    /// Wire id back to the catalog, for a row source that carries the id
    /// beside the row rather than in a request it framed itself
    pub fn from_id(id: u8) -> Option<Self> {
        match id {
            1 => Some(Catalog::Class),
            2 => Some(Catalog::Attribute),
            3 => Some(Catalog::Index),
            4 => Some(Catalog::Namespace),
            5 => Some(Catalog::Type),
            6 => Some(Catalog::Inherits),
            _ => None,
        }
    }

    /// Columns the worker projects. Bump [`PROJECTION_VERSION`] on any change
    pub fn ncols(self) -> usize {
        match self {
            Catalog::Class => 10,
            Catalog::Attribute => 12,
            Catalog::Index => 5,
            Catalog::Namespace | Catalog::Inherits => 2,
            Catalog::Type => 5,
        }
    }
}

#[derive(Debug, Error)]
pub enum BridgeError {
    /// Connection failed before the full request was sent
    #[error("bridge io: {0}")]
    Io(#[from] io::Error),
    /// Could not read a full reply after sending the request
    #[error("bridge lost request: {0}")]
    Lost(io::Error),
    /// Malformed frame or truncated payload
    #[error("bridge protocol: {0}")]
    Protocol(String),
    /// Worker reported a different `HELLO` after reconnecting
    #[error("worker identity changed across reconnect: {was:?} then {now:?}")]
    IdentityChanged { was: Hello, now: Hello },
    /// Worker answered with status 1
    #[error("bridge worker: {0}")]
    Remote(String),
    /// Refused before reaching the socket, so the connection is still good
    #[error("bridge request of {len} bytes over the {cap} cap")]
    RequestTooLarge { len: usize, cap: usize },
    #[error(
        "bridge speaks proto {proto}/projection {projection}, client wants {want_proto}/{want_projection}"
    )]
    Version {
        proto: u32,
        projection: u32,
        want_proto: u32,
        want_projection: u32,
    },
    /// Replay moved off the boundary the caller parked it at, so the overlay
    /// rows describe a different point in WAL than the caller asked about
    #[error("bridge replayed to {start:X}..{end:X}, expected boundary {expected:X}")]
    ReplayMismatch { expected: u64, start: u64, end: u64 },
}

impl BridgeError {
    /// Return whether socket can no longer carry requests
    pub fn is_transport(&self) -> bool {
        matches!(self, Self::Io(_) | Self::Lost(_) | Self::Protocol(_))
    }
}

/// Worker identity, captured by `HELLO` and re-verified on every reconnect
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hello {
    pub proto: u32,
    pub projection: u32,
    pub pg_version_num: u32,
    pub in_recovery: bool,
    /// Worker database OID, used to reject connections to another database
    pub datid: u32,
}

/// Response body a worker answered with, on loan from the bridge's pool.
/// Parsers borrow it, then it goes back on drop
#[derive(Debug)]
pub struct Response<'a> {
    body: Vec<u8>,
    len: usize,
    pool: &'a BufPool,
}

impl std::ops::Deref for Response<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.body[..self.len]
    }
}

impl Drop for Response<'_> {
    fn drop(&mut self) {
        self.pool.give(std::mem::take(&mut self.body));
    }
}

/// Response bodies return here instead of to the allocator. A 32 MiB
/// `ENCODE_NATIVE` answer otherwise costs a fresh mapping plus a full zeroing
/// pass per batch, and the daemon asks for one such answer per sealed block.
/// A pooled body keeps its length, so only the bytes a longer answer adds
/// ever get zeroed
#[derive(Debug)]
struct BufPool {
    free: std::sync::Mutex<Vec<Vec<u8>>>,
    /// One body per worker in flight, so a deeper free list only holds
    /// peak-sized allocations nothing is going to claim
    cap: usize,
}

impl BufPool {
    fn new(cap: usize) -> Self {
        Self {
            free: std::sync::Mutex::new(Vec::new()),
            cap,
        }
    }

    fn take(&self) -> Vec<u8> {
        self.lock().pop().unwrap_or_default()
    }

    fn give(&self, buf: Vec<u8>) {
        let mut free = self.lock();
        if free.len() < self.cap {
            free.push(buf);
        }
    }

    /// Held across `pop`/`push` only, so a panicking caller cannot poison it
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<Vec<u8>>> {
        self.free.lock().expect("bridge response pool")
    }
}

/// Native block, borrowed out of the response body it arrived in
#[derive(Debug)]
pub struct NativeResponse<'a> {
    frame: Response<'a>,
}

impl NativeResponse<'_> {
    pub fn bytes(&self) -> &[u8] {
        &self.frame[1..]
    }
}

/// Stored bytes `[offset, offset + len)` of a value of `size` bytes
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToastRange {
    pub value_id: u32,
    pub size: usize,
    pub offset: usize,
    pub len: usize,
}

impl ToastRange {
    pub fn whole(value_id: u32, size: usize) -> Self {
        Self {
            value_id,
            size,
            offset: 0,
            len: size,
        }
    }
}

/// One value range as shadow holds it now
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FetchedChunks {
    pub value: FetchedValue,
    /// Newest normal chunk `xmin`, zero if no chunk has one
    pub xmin: u32,
}

#[derive(Clone, Debug)]
pub struct ScanResult {
    /// `GetXLogReplayRecPtr` before the scan
    pub replay_lsn_start: u64,
    /// ... and after. Both equal the parked boundary on a correct read
    pub replay_lsn_end: u64,
    /// Tuples `SnapshotAny` returned, before the visibility predicate
    pub scanned: u32,
    /// Writers whose parentage did not resolve to the requested top xid
    pub subtrans_mismatch: u32,
    pub ncols: usize,
    pub rows: Vec<Vec<Option<String>>>,
}

/// Bridge request latency in nanoseconds: 25us doubling to 819.2ms, which
/// spans a local socket round trip through a caller queued behind a stalled
/// worker. Slower requests land in `+Inf`
pub type RequestLatency = Histogram<25_000, 16>;

crate::atomic_stats! {
    pub struct BridgeStats {
        /// 1 while the last transport attempt succeeded
        pub up,
        /// Sockets redialled after a worker exit or transport error
        pub reconnects,
        pub scan_rows,
        pub scan_subtrans_mismatch,
        /// Scans that found replay off the position the read pinned. Committed
        /// reads answer these off SQL instead; overlay reads fail
        pub scan_replay_moved,
        pub native_bytes,
        /// Bridge sockets the pool holds, one per shadow-side worker
        pub pool_size,
        /// Per-op, indexed by [`OP_LABELS`]
        pub requests: [AtomicU64; OP_COUNT],
        pub errors: [AtomicU64; OP_COUNT],
        pub request_nanos: [AtomicU64; OP_COUNT],
        /// Distribution behind `request_nanos`
        pub request_latency: [RequestLatency; OP_COUNT],
        /// Queued behind another caller's request on the one socket. Against
        /// `service_nanos` this is what says whether the worker is the
        /// limiter or the funnel in front of it is
        pub lock_wait_nanos: [AtomicU64; OP_COUNT],
        /// Wire time with the socket held: worker conversion plus transfer
        pub service_nanos: [AtomicU64; OP_COUNT],
        pub request_bytes: [AtomicU64; OP_COUNT],
        pub response_bytes: [AtomicU64; OP_COUNT],
    }
}

impl BridgeStats {
    pub fn summary(&self) -> String {
        use std::fmt::Write as _;
        let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut s = String::from(if ld(&self.up) == 1 { "up" } else { "down" });
        for (label, n) in OP_LABELS.iter().zip(&self.requests) {
            let n = ld(n);
            if n > 0 {
                write!(&mut s, " {label}={n}").unwrap();
            }
        }
        let pairs: [(&str, u64); 4] = [
            ("err", self.errors.iter().map(ld).sum()),
            ("reconn", ld(&self.reconnects)),
            ("mismatch", ld(&self.scan_subtrans_mismatch)),
            ("replay_moved", ld(&self.scan_replay_moved)),
        ];
        for (label, n) in pairs {
            if n > 0 {
                write!(&mut s, " {label}={n}").unwrap();
            }
        }
        s
    }
}

/// One shadow-side worker's socket. A worker serves one request at a time,
/// so the mutex is the worker, not an artefact of sharing
#[derive(Debug)]
struct Slot {
    path: PathBuf,
    conn: Mutex<Option<UnixStream>>,
}

#[derive(Debug)]
pub struct Bridge {
    /// Slot 0 is `walshadow.socket_path`, slot `i` is `socket_path.i`.
    /// Stateless ops round-robin; [`Op::pinned`] ops stay on slot 0
    slots: Vec<Slot>,
    next: AtomicUsize,
    /// Slot 0's `HELLO`; later dials, on any slot, must match it. A worker
    /// that came back a different build means a mixed install and must fail
    /// closed
    info: Hello,
    bufs: BufPool,
    restart_wait: Duration,
    pub stats: Arc<BridgeStats>,
}

impl Bridge {
    /// Connect and gate on the worker's proto and projection versions. A
    /// mismatch is refused rather than negotiated: the daemon would misparse
    /// the projections
    pub async fn connect(path: impl AsRef<Path>) -> Result<Self, BridgeError> {
        Self::connect_pooled(path, 1).await
    }

    /// One socket per shadow-side worker, matching
    /// `walshadow.bridge_workers`. Every slot must answer: a pool short of
    /// the configured width is a half-started shadow, and silently running
    /// narrower would hide it
    pub async fn connect_pooled(
        path: impl AsRef<Path>,
        workers: usize,
    ) -> Result<Self, BridgeError> {
        Self::connect_database(path, 0, workers).await
    }

    /// Connect to one database's workers, numbered in `walshadow.databases` order
    /// Start at socket `db_index * workers`, reserve first worker for catalog reads
    pub async fn connect_database(
        path: impl AsRef<Path>,
        db_index: usize,
        workers: usize,
    ) -> Result<Self, BridgeError> {
        let base = path.as_ref();
        let workers = workers.clamp(1, MAX_BRIDGE_WORKERS);
        let slots: Vec<Slot> = (0..workers)
            .map(|i| Slot {
                path: slot_path(base, db_index * workers + i),
                conn: Mutex::new(None),
            })
            .collect();
        let stats = Arc::new(BridgeStats::default());
        let (first, info) = Self::hello(&stats, &slots[0]).await?;
        *slots[0].conn.lock().await = Some(first);
        let bridge = Self {
            bufs: BufPool::new(slots.len()),
            slots,
            next: AtomicUsize::new(0),
            info,
            restart_wait: WORKER_RESTART_WAIT,
            stats,
        };
        for slot in &bridge.slots[1..] {
            let stream = bridge.dial(slot).await?;
            *slot.conn.lock().await = Some(stream);
        }
        bridge
            .stats
            .pool_size
            .store(bridge.slots.len() as u64, Ordering::Relaxed);
        Ok(bridge)
    }

    /// How long a call redials a worker that stopped listening
    pub fn with_restart_wait(mut self, wait: Duration) -> Self {
        self.restart_wait = wait;
        self
    }

    /// `walshadow.socket_path`, ie slot 0
    pub fn path(&self) -> &Path {
        &self.slots[0].path
    }

    pub fn pool_size(&self) -> usize {
        self.slots.len()
    }

    pub fn info(&self) -> Hello {
        self.info
    }

    pub fn is_up(&self) -> bool {
        self.stats.up.load(Ordering::Relaxed) == 1
    }

    /// `pg_last_wal_replay_lsn` by shared-memory read, one round trip
    pub async fn replay_lsn(&self) -> Result<u64, BridgeError> {
        let body = self.call(Op::ReplayLsn, request_frame(0)).await?;
        Cursor::at(&body, 1).u64()
    }

    /// Read stored TOAST chunks from one shadow relation in one round trip.
    /// `values` contains unique `(value_id, expected stored size)` pairs;
    /// results come back one per value, in request order
    pub async fn fetch_toast(
        &self,
        toast_relid: u32,
        values: &[(u32, usize)],
        min_replay_lsn: u64,
    ) -> Result<Vec<FetchedChunks>, BridgeError> {
        let ranges: Vec<ToastRange> = values
            .iter()
            .map(|&(id, size)| ToastRange::whole(id, size))
            .collect();
        self.fetch_toast_ranges(toast_relid, &ranges, min_replay_lsn)
            .await
    }

    /// Results come back one per range, in request order. Mismatch reports
    /// value position where chunk run broke.
    ///
    /// `min_replay_lsn` is minimum replay position. Value chunks precede
    /// referring record, so replay only needs to reach referrer. Returned bytes
    /// remain compressed for daemon to decode.
    ///
    /// Include newest chunk `xmin` for comparison with shadow store's xid ceiling
    pub async fn fetch_toast_ranges(
        &self,
        toast_relid: u32,
        values: &[ToastRange],
        min_replay_lsn: u64,
    ) -> Result<Vec<FetchedChunks>, BridgeError> {
        if values.is_empty() || values.len() > MAX_FETCH_VALUES {
            return Err(BridgeError::Protocol(format!(
                "toast fetch of {} values, want 1..{MAX_FETCH_VALUES}",
                values.len()
            )));
        }
        let mut frame = request_frame(16 + values.len() * 16);
        frame.extend_from_slice(&min_replay_lsn.to_be_bytes());
        frame.extend_from_slice(&toast_relid.to_be_bytes());
        frame.extend_from_slice(&(values.len() as u32).to_be_bytes());
        for r in values {
            for field in [r.value_id as usize, r.size, r.offset, r.len] {
                frame.extend_from_slice(&(field as u32).to_be_bytes());
            }
        }

        let body = self.call(Op::FetchToast, frame).await?;
        let mut c = Cursor::at(&body, 1);
        let n = c.u32()? as usize;
        if n != values.len() {
            return Err(BridgeError::Protocol(format!(
                "toast fetch answered {n} values for {} asked",
                values.len()
            )));
        }
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let tag = c.u8()?;
            let xmin = c.u32()?;
            let len = c.u32()? as usize;
            let value = match tag {
                0 => FetchedValue::Assembled(c.take(len)?.to_vec()),
                1 => FetchedValue::Missing,
                2 => FetchedValue::Mismatch { got: len },
                other => {
                    return Err(BridgeError::Protocol(format!(
                        "toast fetch result tag {other}"
                    )));
                }
            };
            out.push(FetchedChunks { value, xmin });
        }
        Ok(out)
    }

    /// Return response remainder as one locally framed Native block.
    /// `frame` carries [`FRAME_PREFIX_BYTES`] of unwritten leading room
    pub async fn encode_native(&self, frame: Vec<u8>) -> Result<NativeResponse<'_>, BridgeError> {
        let frame = self.call(Op::EncodeNative, frame).await?;
        self.stats
            .native_bytes
            .fetch_add((frame.len() - 1) as u64, Ordering::Relaxed);
        Ok(NativeResponse { frame })
    }

    /// Read `cat` as transaction `top_xid` sees it, or the committed view when
    /// `top_xid` is 0. `oids` scopes `pg_class`, `pg_attribute` and `pg_index`
    /// to relations that transaction holds AccessExclusiveLock on; empty reads
    /// the whole catalog, which is the only mode `pg_namespace` and `pg_type`
    /// have. Losing the oid list loses the lock argument with it, so an
    /// uncommitted whole-catalog read fails rather than guess at a writer whose
    /// parentage standby `pg_subtrans` cannot resolve
    ///
    /// Unpinned: the worker locks the catalog the ordinary way. Callers holding
    /// replay still use [`scan_at`](Self::scan_at)
    pub async fn scan(
        &self,
        cat: Catalog,
        top_xid: u32,
        oids: &[u32],
    ) -> Result<ScanResult, BridgeError> {
        self.scan_inner(cat, top_xid, oids, 0).await
    }

    /// `boundary` is the replay position the caller has parked the shadow at,
    /// or `0` when it has not parked one. Naming it licenses the worker to read
    /// a catalog whose lock replay is holding — necessary because that lock's
    /// release can be in the WAL the caller is withholding — so the worker
    /// re-checks the position before doing so.
    async fn scan_inner(
        &self,
        cat: Catalog,
        top_xid: u32,
        oids: &[u32],
        boundary: u64,
    ) -> Result<ScanResult, BridgeError> {
        let mut frame = request_frame(17 + oids.len() * 4);
        frame.push(cat as u8);
        frame.extend_from_slice(&top_xid.to_be_bytes());
        frame.extend_from_slice(&boundary.to_be_bytes());
        frame.extend_from_slice(&(oids.len() as u32).to_be_bytes());
        for oid in oids {
            frame.extend_from_slice(&oid.to_be_bytes());
        }

        let body = self.call(Op::Scan, frame).await?;
        let mut c = Cursor::at(&body, 1);
        let replay_lsn_start = c.u64()?;
        let replay_lsn_end = c.u64()?;
        let scanned = c.u32()?;
        let subtrans_mismatch = c.u32()?;
        let nrows = c.u32()? as usize;
        let ncols = c.u16()? as usize;
        if ncols != cat.ncols() {
            return Err(BridgeError::Protocol(format!(
                "{cat:?} projected {ncols} columns, client expects {}",
                cat.ncols()
            )));
        }
        // Every value costs at least its 4-byte length prefix, so a row count
        // the rest of the frame cannot hold is a desync, not an allocation
        if nrows.saturating_mul(ncols).saturating_mul(4) > body.len() {
            return Err(BridgeError::Protocol(format!(
                "{nrows} rows do not fit a {}-byte frame",
                body.len()
            )));
        }
        let mut rows = Vec::with_capacity(nrows);
        for _ in 0..nrows {
            let mut row = Vec::with_capacity(ncols);
            for _ in 0..ncols {
                row.push(c.opt_str()?);
            }
            rows.push(row);
        }

        self.stats
            .scan_rows
            .fetch_add(nrows as u64, Ordering::Relaxed);
        self.stats
            .scan_subtrans_mismatch
            .fetch_add(u64::from(subtrans_mismatch), Ordering::Relaxed);
        Ok(ScanResult {
            replay_lsn_start,
            replay_lsn_end,
            scanned,
            subtrans_mismatch,
            ncols,
            rows,
        })
    }

    /// [`scan`](Self::scan) plus the assertion that replay never left
    /// `boundary`. Equal but wrong is unreachable: replay cannot rewind and the
    /// daemon holds the successor bytes
    pub async fn scan_at(
        &self,
        cat: Catalog,
        top_xid: u32,
        oids: &[u32],
        boundary: u64,
    ) -> Result<ScanResult, BridgeError> {
        let res = self.scan_inner(cat, top_xid, oids, boundary).await?;
        self.pinned(res, boundary)
    }

    /// First scan of a read with no boundary of its own: whatever position it
    /// reports becomes the pin for the rest, so only a move inside this one
    /// scan fails here. Sent unpinned — the caller has nothing to assert yet,
    /// so the worker keeps normal locking for it
    pub async fn scan_pinning(
        &self,
        cat: Catalog,
        top_xid: u32,
        oids: &[u32],
    ) -> Result<ScanResult, BridgeError> {
        let res = self.scan_inner(cat, top_xid, oids, 0).await?;
        let boundary = res.replay_lsn_start;
        self.pinned(res, boundary)
    }

    fn pinned(&self, res: ScanResult, boundary: u64) -> Result<ScanResult, BridgeError> {
        if res.replay_lsn_start != boundary || res.replay_lsn_end != boundary {
            self.stats.scan_replay_moved.fetch_add(1, Ordering::Relaxed);
            return Err(BridgeError::ReplayMismatch {
                expected: boundary,
                start: res.replay_lsn_start,
                end: res.replay_lsn_end,
            });
        }
        Ok(res)
    }

    /// Fresh socket plus `HELLO`. Takes no connection lock, so
    /// [`call`](Self::call) may hold one across it
    async fn dial(&self, slot: &Slot) -> Result<UnixStream, BridgeError> {
        let (stream, info) = Self::hello(&self.stats, slot).await?;
        // A worker that came back a different build must not be trusted to
        // answer requests the daemon framed against the old one
        if info != self.info {
            return Err(BridgeError::IdentityChanged {
                was: self.info,
                now: info,
            });
        }
        Ok(stream)
    }

    /// [`dial`](Self::dial) until a restarting worker listens again. Recovery
    /// conflicts end workers too, as `ALTER DATABASE SET TABLESPACE` replay does
    async fn redial(&self, slot: &Slot) -> Result<UnixStream, BridgeError> {
        let deadline = tokio::time::Instant::now() + self.restart_wait;
        (|| self.dial(slot))
            .retry(
                ExponentialBuilder::default()
                    .with_min_delay(Duration::from_millis(100))
                    .with_max_delay(Duration::from_secs(1))
                    .without_max_times(),
            )
            .when(move |e| worker_absent(e) && tokio::time::Instant::now() < deadline)
            .await
    }

    async fn hello(stats: &BridgeStats, slot: &Slot) -> Result<(UnixStream, Hello), BridgeError> {
        let mut stream = UnixStream::connect(&slot.path).await?;
        widen_sockbufs(&stream);
        let started = Instant::now();
        let mut hello = request_frame(0);
        patch_frame(&mut hello, Op::Hello);
        let mut body = Vec::new();
        let res = match round_trip(&mut stream, &hello, &mut body).await {
            // Treat `HELLO` as part of connecting
            Err(BridgeError::Lost(e)) => Err(BridgeError::Io(e)),
            res => res,
        };
        record(stats, Op::Hello, started, &res);
        let len = res?;

        let mut c = Cursor::at(&body[..len], 1);
        // Older workers send shorter responses, report version mismatch first
        let (proto, projection) = (c.u32()?, c.u32()?);
        if proto != PROTO_VERSION || projection != PROJECTION_VERSION {
            return Err(BridgeError::Version {
                proto,
                projection,
                want_proto: PROTO_VERSION,
                want_projection: PROJECTION_VERSION,
            });
        }
        let info = Hello {
            proto,
            projection,
            pg_version_num: c.u32()?,
            in_recovery: c.u8()? != 0,
            datid: c.u32()?,
        };
        Ok((stream, info))
    }

    /// `frame` carries [`FRAME_PREFIX_BYTES`] of unwritten leading room,
    /// patched here rather than copied into a second buffer
    async fn call(&self, op: Op, mut frame: Vec<u8>) -> Result<Response<'_>, BridgeError> {
        let started = Instant::now();
        // Refuse before the socket sees it: the worker answers a frame this
        // size by closing, and a healthy connection must not pay for that
        let len = frame.len() - FRAME_PREFIX_BYTES + 1;
        if len > MAX_REQUEST_BYTES {
            let res = Err(BridgeError::RequestTooLarge {
                len,
                cap: MAX_REQUEST_BYTES,
            });
            self.record(op, started, &res);
            return res;
        }
        patch_frame(&mut frame, op);
        let stat = op.slot();
        self.stats.request_bytes[stat].fetch_add(frame.len() as u64, Ordering::Relaxed);
        let slot = self.pick(op);
        let mut body = self.bufs.take();
        let mut guard = slot.conn.lock().await;
        let held = Instant::now();
        self.stats.lock_wait_nanos[stat].fetch_add(
            held.duration_since(started).as_nanos() as u64,
            Ordering::Relaxed,
        );
        // Out of the slot until answered: a caller dropped mid-call closes the
        // socket, else its answer would wait there for the next request
        let mut res = match guard.take() {
            Some(mut stream) => {
                let res = round_trip(&mut stream, &frame, &mut body).await;
                if !is_transport_error(&res) {
                    *guard = Some(stream);
                }
                res
            }
            None => Err(BridgeError::Io(io::Error::new(
                io::ErrorKind::NotConnected,
                "bridge disconnected",
            ))),
        };
        // PostgreSQL restarts workers after `bgw_restart_time`. Resend
        // read-only requests after reconnecting. Let Oracle limit retries
        // for a lost `ENCODE_NATIVE`, which may have crashed the worker
        let replay = match &res {
            Err(BridgeError::Io(_)) => true,
            Err(BridgeError::Lost(_)) => op != Op::EncodeNative,
            _ => false,
        };
        if replay {
            self.stats.reconnects.fetch_add(1, Ordering::Relaxed);
            let replay = match self.redial(slot).await {
                Ok(mut stream) => {
                    let res = round_trip(&mut stream, &frame, &mut body).await;
                    if !is_transport_error(&res) {
                        *guard = Some(stream);
                    }
                    res
                }
                Err(e) => Err(e),
            };
            // Keep the lost-request error if reconnecting also fails
            let lost = matches!(res, Err(BridgeError::Lost(_)));
            if !(lost && matches!(replay, Err(BridgeError::Io(_)))) {
                res = replay;
            }
        }
        drop(guard);
        self.stats.service_nanos[stat]
            .fetch_add(held.elapsed().as_nanos() as u64, Ordering::Relaxed);
        if let Ok(len) = &res {
            self.stats.response_bytes[stat].fetch_add(*len as u64, Ordering::Relaxed);
        }
        self.record(op, started, &res);
        match res {
            Ok(len) => Ok(Response {
                body,
                len,
                pool: &self.bufs,
            }),
            Err(e) => {
                self.bufs.give(body);
                Err(e)
            }
        }
    }

    /// Round-robin over the pool, except for ops pinned to worker 0.
    /// `ENCODE_NATIVE` is stateless and read-only, so any worker answers any
    /// request
    fn pick(&self, op: Op) -> &Slot {
        if op.pinned() || self.slots.len() == 1 {
            return &self.slots[0];
        }
        let i = self.next.fetch_add(1, Ordering::Relaxed) % self.slots.len();
        &self.slots[i]
    }

    fn record<T>(&self, op: Op, started: Instant, res: &Result<T, BridgeError>) {
        record(&self.stats, op, started, res);
    }
}

fn record<T>(stats: &BridgeStats, op: Op, started: Instant, res: &Result<T, BridgeError>) {
    let slot = op.slot();
    stats.requests[slot].fetch_add(1, Ordering::Relaxed);
    let nanos = started.elapsed().as_nanos() as u64;
    stats.request_nanos[slot].fetch_add(nanos, Ordering::Relaxed);
    stats.request_latency[slot].observe(nanos);
    if res.is_err() {
        stats.errors[slot].fetch_add(1, Ordering::Relaxed);
    }
    // A worker that answered with an error status is still up. A frame
    // this side refused never reached it, so it says nothing either way
    if !matches!(res, Err(BridgeError::RequestTooLarge { .. })) {
        let up =
            !is_transport_error(res) && !matches!(res, Err(BridgeError::IdentityChanged { .. }));
        stats.up.store(u64::from(up), Ordering::Relaxed);
    }
}

fn is_transport_error<T>(res: &Result<T, BridgeError>) -> bool {
    matches!(res, Err(e) if e.is_transport())
}

/// Postmaster restarts an exited worker after its 5 s `bgw_restart_time`,
/// see `pgext/worker.c`
const WORKER_RESTART_WAIT: Duration = Duration::from_secs(15);

/// Socket gone or not yet listening, as while a worker restarts
fn worker_absent(e: &BridgeError) -> bool {
    matches!(e, BridgeError::Io(e) if matches!(
        e.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
    ))
}

/// Matches `WS_SOCKBUF_BYTES` in `pgext/worker.c`. A multi-megabyte frame
/// against default socket buffers costs hundreds of `EAGAIN` round trips
/// on each side, so both ends ask for a wide window
const SOCKBUF_BYTES: libc::c_int = 4 * 1024 * 1024;

/// Advisory: a kernel that refuses leaves the default, which only costs
/// more wakeups. The worker widens its own end on accept
fn widen_sockbufs(stream: &UnixStream) {
    use std::os::fd::AsRawFd;
    let fd = stream.as_raw_fd();
    let want = SOCKBUF_BYTES;
    for opt in [libc::SO_RCVBUF, libc::SO_SNDBUF] {
        // SAFETY: `fd` is owned by `stream` and outlives the call; `want` is
        // a live `c_int` of the length passed
        unsafe {
            libc::setsockopt(
                fd,
                libc::SOL_SOCKET,
                opt,
                (&raw const want).cast(),
                std::mem::size_of_val(&want) as libc::socklen_t,
            );
        }
    }
}

/// Leading room for the length + opcode prefix, unwritten until the bridge
/// knows both
pub fn request_frame(payload_capacity: usize) -> Vec<u8> {
    let mut v = Vec::with_capacity(FRAME_PREFIX_BYTES + payload_capacity);
    v.resize(FRAME_PREFIX_BYTES, 0);
    v
}

fn patch_frame(frame: &mut [u8], op: Op) {
    let len = (frame.len() - FRAME_PREFIX_BYTES + 1) as u32;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    frame[4] = op as u8;
}

/// The worker's `io_timeout_ms` limits how long it waits for a partial frame
/// Return this reply's length. Keep `body` sized for the largest reply so far
async fn round_trip(
    stream: &mut UnixStream,
    frame: &[u8],
    body: &mut Vec<u8>,
) -> Result<usize, BridgeError> {
    stream.write_all(frame).await?;
    stream.flush().await?;

    let mut hdr = [0u8; 4];
    stream
        .read_exact(&mut hdr)
        .await
        .map_err(BridgeError::Lost)?;
    let len = u32::from_be_bytes(hdr) as usize;
    if len == 0 || len > MAX_RESPONSE_BYTES {
        return Err(BridgeError::Protocol(format!(
            "response frame of {len} bytes"
        )));
    }
    if body.len() < len {
        body.resize(len, 0);
    }
    let body = &mut body[..len];
    stream.read_exact(body).await.map_err(BridgeError::Lost)?;

    match body[0] {
        0 => Ok(len),
        1 => Err(BridgeError::Remote(Cursor::at(body, 1).lenstr()?)),
        s => Err(BridgeError::Protocol(format!("response status {s}"))),
    }
}

/// Keep socket 0 at `walshadow.socket_path` for existing clients
pub fn slot_path(base: &Path, i: usize) -> PathBuf {
    if i == 0 {
        base.to_owned()
    } else {
        PathBuf::from(format!("{}.{i}", base.display()))
    }
}

/// Connect with a wall-clock budget while shadow reaches consistency.
/// Matches catalog's
/// [`with_transient_retry`](crate::catalog::shadow_catalog::with_transient_retry) shape
pub async fn connect_with_budget(
    path: &Path,
    workers: usize,
    budget: Duration,
) -> Result<Bridge, BridgeError> {
    connect_database_with_budget(path, 0, workers, budget).await
}

/// [`connect_with_budget`] for one source database's slice of the sockets.
/// Each database counts into its own [`BridgeStats`], which `database=`
/// labels on the metric surface
pub async fn connect_database_with_budget(
    path: &Path,
    db_index: usize,
    workers: usize,
    budget: Duration,
) -> Result<Bridge, BridgeError> {
    let deadline = tokio::time::Instant::now() + budget;
    (|| Bridge::connect_database(path, db_index, workers))
        .retry(
            ExponentialBuilder::default()
                .with_min_delay(Duration::from_millis(100))
                .with_max_delay(Duration::from_secs(1))
                .without_max_times(),
        )
        // Version skew will not resolve by waiting
        .when(move |e: &BridgeError| {
            !matches!(e, BridgeError::Version { .. }) && tokio::time::Instant::now() < deadline
        })
        .await
}

// ----- projections ---------------------------------------------------------

/// One row of a catalog projection. Column order must match `pgext/overlay.c`
pub trait ScanRow: Sized {
    const CATALOG: Catalog;
    fn parse(row: &[Option<String>]) -> Result<Self, BridgeError>;
}

impl ScanResult {
    pub fn parse<T: ScanRow>(&self) -> Result<Vec<T>, BridgeError> {
        if self.ncols != T::CATALOG.ncols() {
            return Err(BridgeError::Protocol(format!(
                "{:?} rows have {} columns",
                T::CATALOG,
                self.ncols
            )));
        }
        self.rows.iter().map(|r| T::parse(r)).collect()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClassRow {
    pub oid: u32,
    pub relnamespace: u32,
    pub relname: String,
    pub relkind: u8,
    pub relpersistence: u8,
    pub relreplident: u8,
    pub reltoastrelid: u32,
    /// `0` means database default, which the daemon resolves against
    /// `pg_database` as its SQL already does
    pub reltablespace: u32,
    /// The column, not `pg_relation_filenode()`: that goes through relcache and
    /// would not see the overlay. User relations are never mapped
    pub relfilenode: u32,
    pub relispartition: bool,
}

impl ScanRow for ClassRow {
    const CATALOG: Catalog = Catalog::Class;

    fn parse(row: &[Option<String>]) -> Result<Self, BridgeError> {
        Ok(Self {
            oid: field(row, 0)?.parse().map_err(|_| bad(row, 0))?,
            relnamespace: field(row, 1)?.parse().map_err(|_| bad(row, 1))?,
            relname: field(row, 2)?.to_owned(),
            relkind: only_char(row, 3)?,
            relpersistence: only_char(row, 4)?,
            relreplident: only_char(row, 5)?,
            reltoastrelid: field(row, 6)?.parse().map_err(|_| bad(row, 6))?,
            reltablespace: field(row, 7)?.parse().map_err(|_| bad(row, 7))?,
            relfilenode: field(row, 8)?.parse().map_err(|_| bad(row, 8))?,
            relispartition: pg_bool(row, 9)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttributeRow {
    pub attrelid: u32,
    pub attnum: i16,
    pub attname: String,
    pub atttypid: u32,
    pub atttypmod: i32,
    pub attnotnull: bool,
    pub attisdropped: bool,
    pub attbyval: bool,
    pub attlen: i16,
    pub attalign: u8,
    pub attstorage: u8,
    /// `anyarray_out` form, `None` unless `atthasmissing`
    pub attmissingval: Option<String>,
}

impl ScanRow for AttributeRow {
    const CATALOG: Catalog = Catalog::Attribute;

    fn parse(row: &[Option<String>]) -> Result<Self, BridgeError> {
        Ok(Self {
            attrelid: field(row, 0)?.parse().map_err(|_| bad(row, 0))?,
            attnum: field(row, 1)?.parse().map_err(|_| bad(row, 1))?,
            attname: field(row, 2)?.to_owned(),
            atttypid: field(row, 3)?.parse().map_err(|_| bad(row, 3))?,
            atttypmod: field(row, 4)?.parse().map_err(|_| bad(row, 4))?,
            attnotnull: pg_bool(row, 5)?,
            attisdropped: pg_bool(row, 6)?,
            attbyval: pg_bool(row, 7)?,
            attlen: field(row, 8)?.parse().map_err(|_| bad(row, 8))?,
            attalign: only_char(row, 9)?,
            attstorage: only_char(row, 10)?,
            attmissingval: row.get(11).and_then(|v| v.clone()),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexRow {
    pub indexrelid: u32,
    pub indrelid: u32,
    pub indisprimary: bool,
    pub indisreplident: bool,
    /// `int2vectorout` form parsed out: attnums in index order, `0` for an
    /// expression column
    pub indkey: Vec<i16>,
}

impl ScanRow for IndexRow {
    const CATALOG: Catalog = Catalog::Index;

    fn parse(row: &[Option<String>]) -> Result<Self, BridgeError> {
        let indkey = field(row, 4)?
            .split_whitespace()
            .map(|t| t.parse::<i16>().map_err(|_| bad(row, 4)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            indexrelid: field(row, 0)?.parse().map_err(|_| bad(row, 0))?,
            indrelid: field(row, 1)?.parse().map_err(|_| bad(row, 1))?,
            indisprimary: pg_bool(row, 2)?,
            indisreplident: pg_bool(row, 3)?,
            indkey,
        })
    }
}

/// `pg_inherits` row; a partition has exactly one
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InheritsRow {
    pub inhrelid: u32,
    pub inhparent: u32,
}

impl ScanRow for InheritsRow {
    const CATALOG: Catalog = Catalog::Inherits;

    fn parse(row: &[Option<String>]) -> Result<Self, BridgeError> {
        Ok(Self {
            inhrelid: field(row, 0)?.parse().map_err(|_| bad(row, 0))?,
            inhparent: field(row, 1)?.parse().map_err(|_| bad(row, 1))?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespaceRow {
    pub oid: u32,
    pub nspname: String,
}

impl ScanRow for NamespaceRow {
    const CATALOG: Catalog = Catalog::Namespace;

    fn parse(row: &[Option<String>]) -> Result<Self, BridgeError> {
        Ok(Self {
            oid: field(row, 0)?.parse().map_err(|_| bad(row, 0))?,
            nspname: field(row, 1)?.to_owned(),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeRow {
    pub oid: u32,
    pub typname: String,
    pub typbasetype: u32,
    pub typtypmod: i32,
    pub typelem: u32,
}

impl ScanRow for TypeRow {
    const CATALOG: Catalog = Catalog::Type;

    fn parse(row: &[Option<String>]) -> Result<Self, BridgeError> {
        Ok(Self {
            oid: field(row, 0)?.parse().map_err(|_| bad(row, 0))?,
            typname: field(row, 1)?.to_owned(),
            typbasetype: field(row, 2)?.parse().map_err(|_| bad(row, 2))?,
            typtypmod: field(row, 3)?.parse().map_err(|_| bad(row, 3))?,
            typelem: field(row, 4)?.parse().map_err(|_| bad(row, 4))?,
        })
    }
}

fn field(row: &[Option<String>], i: usize) -> Result<&str, BridgeError> {
    match row.get(i) {
        Some(Some(v)) => Ok(v),
        Some(None) => Err(BridgeError::Protocol(format!("column {i} is null"))),
        None => Err(BridgeError::Protocol(format!("column {i} missing"))),
    }
}

fn bad(row: &[Option<String>], i: usize) -> BridgeError {
    let got = row.get(i).and_then(|v| v.as_deref()).unwrap_or("");
    BridgeError::Protocol(format!("column {i} unparsable: {got:?}"))
}

/// `boolout` renders `t` / `f`
fn pg_bool(row: &[Option<String>], i: usize) -> Result<bool, BridgeError> {
    match field(row, i)? {
        "t" => Ok(true),
        "f" => Ok(false),
        _ => Err(bad(row, i)),
    }
}

/// `"char"` sent as one raw byte by `ws_put_char`
fn only_char(row: &[Option<String>], i: usize) -> Result<u8, BridgeError> {
    let &[c] = field(row, i)?.as_bytes() else {
        return Err(bad(row, i));
    };
    Ok(c)
}

// ----- framing -------------------------------------------------------------

struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn at(buf: &'a [u8], pos: usize) -> Self {
        Self { buf, pos }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], BridgeError> {
        let end = self.pos.checked_add(n).ok_or_else(|| self.short(n))?;
        let out = self.buf.get(self.pos..end).ok_or_else(|| self.short(n))?;
        self.pos = end;
        Ok(out)
    }

    fn short(&self, n: usize) -> BridgeError {
        BridgeError::Protocol(format!(
            "want {n} bytes at offset {}, frame is {}",
            self.pos,
            self.buf.len()
        ))
    }

    fn u8(&mut self) -> Result<u8, BridgeError> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, BridgeError> {
        let b: [u8; 2] = self.take(2)?.try_into().expect("take yields 2");
        Ok(u16::from_be_bytes(b))
    }

    fn u32(&mut self) -> Result<u32, BridgeError> {
        let b: [u8; 4] = self.take(4)?.try_into().expect("take yields 4");
        Ok(u32::from_be_bytes(b))
    }

    fn u64(&mut self) -> Result<u64, BridgeError> {
        let b: [u8; 8] = self.take(8)?.try_into().expect("take yields 8");
        Ok(u64::from_be_bytes(b))
    }

    fn lenstr(&mut self) -> Result<String, BridgeError> {
        let n = self.u32()? as usize;
        text(self.take(n)?)
    }

    /// Column value: `i32` length, `-1` null
    fn opt_str(&mut self) -> Result<Option<String>, BridgeError> {
        let n = self.u32()? as i32;
        if n < 0 {
            return Ok(None);
        }
        Ok(Some(text(self.take(n as usize)?)?))
    }
}

/// Shadow is always initdb'd UTF8, and the SQL path constrains the same way.
/// `ws_put_char` ignores encoding, so a high-bit `"char"` fails here
fn text(b: &[u8]) -> Result<String, BridgeError> {
    simdutf8::basic::from_utf8(b)
        .map(str::to_owned)
        .map_err(|_| BridgeError::Protocol("non-UTF8 payload".to_string()))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::task_scope;
    use tokio::net::UnixListener;

    #[test]
    fn cursor_rejects_truncation() {
        let buf = [0u8, 0, 0, 4, 1, 2];
        let mut c = Cursor::at(&buf, 0);
        assert_eq!(c.u32().unwrap(), 4);
        assert!(matches!(c.take(4), Err(BridgeError::Protocol(_))));
    }

    #[test]
    fn cursor_reads_null_column() {
        let mut buf = (-1i32).to_be_bytes().to_vec();
        buf.extend_from_slice(&2u32.to_be_bytes());
        buf.extend_from_slice(b"hi");
        let mut c = Cursor::at(&buf, 0);
        assert_eq!(c.opt_str().unwrap(), None);
        assert_eq!(c.opt_str().unwrap().as_deref(), Some("hi"));
    }

    #[test]
    fn class_row_parses_projection_order() {
        let row: Vec<Option<String>> = [
            "16384", "2200", "t", "r", "p", "d", "16387", "0", "16384", "f",
        ]
        .iter()
        .map(|s| Some((*s).to_string()))
        .collect();
        let parsed = ClassRow::parse(&row).unwrap();
        assert_eq!(parsed.oid, 16384);
        assert_eq!(parsed.relname, "t");
        assert_eq!(parsed.relkind, b'r');
        assert_eq!(parsed.relreplident, b'd');
        assert_eq!(parsed.reltablespace, 0);
    }

    #[test]
    fn attribute_row_keeps_missingval_null() {
        let mut row: Vec<Option<String>> =
            ["16384", "1", "id", "23", "-1", "t", "f", "t", "4", "i", "p"]
                .iter()
                .map(|s| Some((*s).to_string()))
                .collect();
        row.push(None);
        let parsed = AttributeRow::parse(&row).unwrap();
        assert_eq!(parsed.attnum, 1);
        assert!(parsed.attnotnull && parsed.attbyval && !parsed.attisdropped);
        assert_eq!(parsed.attalign, b'i');
        assert_eq!(parsed.attmissingval, None);
    }

    #[test]
    fn index_row_parses_int2vector_form() {
        let row: Vec<Option<String>> = ["16390", "16384", "t", "f", "1 3"]
            .iter()
            .map(|s| Some((*s).to_string()))
            .collect();
        let parsed = IndexRow::parse(&row).unwrap();
        assert_eq!(parsed.indkey, [1, 3]);
        assert!(parsed.indisprimary && !parsed.indisreplident);
    }

    #[test]
    fn catalog_ids_round_trip() {
        for cat in [
            Catalog::Class,
            Catalog::Attribute,
            Catalog::Index,
            Catalog::Namespace,
            Catalog::Type,
            Catalog::Inherits,
        ] {
            assert_eq!(Catalog::from_id(cat as u8), Some(cat));
        }
        assert_eq!(Catalog::from_id(0), None);
        assert_eq!(Catalog::from_id(7), None);
    }

    #[test]
    fn scan_result_refuses_wrong_projection_width() {
        let res = ScanResult {
            replay_lsn_start: 0,
            replay_lsn_end: 0,
            scanned: 0,
            subtrans_mismatch: 0,
            ncols: 2,
            rows: vec![],
        };
        assert!(res.parse::<ClassRow>().is_err());
    }

    #[test]
    fn stats_summary_skips_zero_buckets() {
        let s = BridgeStats::default();
        s.up.store(1, Ordering::Relaxed);
        s.requests[Op::Scan.slot()].store(3, Ordering::Relaxed);
        s.reconnects.store(1, Ordering::Relaxed);
        let out = s.summary();
        assert!(out.starts_with("up"));
        assert!(out.contains("scan=3"));
        assert!(out.contains("reconn=1"));
        assert!(!out.contains("decode="));
    }

    /// Frames a canned response body, matching the worker's `u32 len | u8
    /// status | payload`
    pub(crate) fn frame(body: Vec<u8>) -> Vec<u8> {
        let mut out = (body.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(&body);
        out
    }

    /// Standby worker's `HELLO`
    pub(crate) fn hello_body(proto: u32, projection: u32) -> Vec<u8> {
        let mut b = vec![0u8];
        b.extend_from_slice(&proto.to_be_bytes());
        b.extend_from_slice(&projection.to_be_bytes());
        b.extend_from_slice(&170004u32.to_be_bytes());
        b.push(1);
        b.extend_from_slice(&16384u32.to_be_bytes());
        b
    }

    pub(crate) fn lsn_body(lsn: u64) -> Vec<u8> {
        let mut b = vec![0u8];
        b.extend_from_slice(&lsn.to_be_bytes());
        b
    }

    /// Error status, as the worker answers any request it refuses
    pub(crate) fn remote_body(msg: &str) -> Vec<u8> {
        let mut b = vec![1u8];
        b.extend_from_slice(&(msg.len() as u32).to_be_bytes());
        b.extend_from_slice(msg.as_bytes());
        b
    }

    /// `FETCH_TOAST` answer of whole values without chunk `xmin`
    pub(crate) fn fetch_body(values: &[&[u8]]) -> Vec<u8> {
        let mut b = vec![0u8];
        b.extend_from_slice(&(values.len() as u32).to_be_bytes());
        for v in values {
            b.push(0);
            b.extend_from_slice(&0u32.to_be_bytes());
            b.extend_from_slice(&(v.len() as u32).to_be_bytes());
            b.extend_from_slice(v);
        }
        b
    }

    /// Reads one request frame, writes the next canned response. `None` closes
    /// the connection instead, standing in for a worker exit
    pub(crate) async fn fake_worker(listener: UnixListener, script: Vec<Option<Vec<u8>>>) {
        let mut script = script.into_iter();
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut hdr = [0u8; 4];
            while sock.read_exact(&mut hdr).await.is_ok() {
                let mut body = vec![0u8; u32::from_be_bytes(hdr) as usize];
                if sock.read_exact(&mut body).await.is_ok()
                    && let Some(Some(resp)) = script.next()
                    && sock.write_all(&frame(resp)).await.is_ok()
                {
                    continue;
                }
                break;
            }
        }
    }

    pub(crate) fn spawn_worker(script: Vec<Option<Vec<u8>>>) -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bridge.sock");
        let listener = UnixListener::bind(&path).unwrap();
        task_scope::detach(fake_worker(listener, script));
        (tmp, path)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn connect_refuses_projection_skew() {
        let (_tmp, path) = spawn_worker(vec![Some(hello_body(PROTO_VERSION, 99))]);
        let err = Bridge::connect(&path).await.unwrap_err();
        assert!(
            matches!(err, BridgeError::Version { projection: 99, .. }),
            "got {err:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn encode_native_returns_the_frame_past_the_status() {
        let native = b"native-block-bytes".to_vec();
        let mut body = vec![0u8];
        body.extend_from_slice(&native);
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(body),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        let mut req = request_frame(8);
        req.extend_from_slice(&[0u8; 8]);
        let out = bridge.encode_native(req).await.unwrap();
        assert_eq!(out.bytes(), &native[..]);
        assert_eq!(
            bridge.stats.native_bytes.load(Ordering::Relaxed),
            native.len() as u64
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn pooled_body_carries_a_shorter_answer_after_a_longer_one() {
        let long = vec![b'L'; 4096];
        let short = vec![b'S'; 7];
        let framed = |payload: &[u8]| {
            let mut b = vec![0u8];
            b.extend_from_slice(payload);
            b
        };
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(framed(&long)),
            Some(framed(&short)),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        for want in [&long, &short] {
            let out = bridge.encode_native(request_frame(0)).await.unwrap();
            assert_eq!(out.bytes(), &want[..], "answer of {} bytes", want.len());
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scan_at_rejects_moved_replay() {
        let mut body = vec![0u8];
        body.extend_from_slice(&0x1000u64.to_be_bytes());
        body.extend_from_slice(&0x2000u64.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&2u16.to_be_bytes());
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(body),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        let err = bridge
            .scan_at(Catalog::Namespace, 700, &[], 0x1000)
            .await
            .unwrap_err();
        assert!(
            matches!(err, BridgeError::ReplayMismatch { end: 0x2000, .. }),
            "got {err:?}"
        );
    }

    /// Header shape only; `scan_pinning` never reaches the row bytes here
    fn scan_body(start: u64, end: u64) -> Vec<u8> {
        let mut b = vec![0u8];
        b.extend_from_slice(&start.to_be_bytes());
        b.extend_from_slice(&end.to_be_bytes());
        b.extend_from_slice(&0u32.to_be_bytes());
        b.extend_from_slice(&0u32.to_be_bytes());
        b.extend_from_slice(&0u32.to_be_bytes());
        b.extend_from_slice(&2u16.to_be_bytes());
        b
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scan_pinning_takes_the_position_it_finds() {
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(scan_body(0x4000, 0x4000)),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        let res = bridge
            .scan_pinning(Catalog::Namespace, 0, &[])
            .await
            .expect("start == end pins");
        assert_eq!(res.replay_lsn_end, 0x4000);
        assert_eq!(bridge.stats.scan_replay_moved.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn scan_pinning_rejects_a_move_inside_one_scan() {
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(scan_body(0x4000, 0x5000)),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        let err = bridge
            .scan_pinning(Catalog::Namespace, 0, &[])
            .await
            .unwrap_err();
        assert!(
            matches!(err, BridgeError::ReplayMismatch { .. }),
            "got {err:?}"
        );
        assert_eq!(
            err.to_string(),
            "bridge replayed to 4000..5000, expected boundary 4000"
        );
        assert_eq!(bridge.stats.scan_replay_moved.load(Ordering::Relaxed), 1);
    }

    /// A frame this side refuses never reaches the worker, so it must not read
    /// as a dead socket and cost a redial
    #[tokio::test(flavor = "current_thread")]
    async fn oversize_request_keeps_the_connection() {
        let (_tmp, path) = spawn_worker(vec![Some(hello_body(PROTO_VERSION, PROJECTION_VERSION))]);

        let bridge = Bridge::connect(&path).await.unwrap();
        let mut huge = request_frame(MAX_REQUEST_BYTES);
        huge.resize(FRAME_PREFIX_BYTES + MAX_REQUEST_BYTES, 0);
        let err = bridge.encode_native(huge).await.unwrap_err();
        assert!(
            matches!(err, BridgeError::RequestTooLarge { .. }),
            "got {err:?}"
        );
        assert!(bridge.is_up());
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn remote_error_status_keeps_bridge_up() {
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(remote_body("nope!")),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        let err = bridge.replay_lsn().await.unwrap_err();
        assert!(matches!(err, BridgeError::Remote(m) if m == "nope!"));
        assert!(bridge.is_up());
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn dropped_connection_reconnects_and_retries() {
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            // worker exits mid-request
            None,
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(lsn_body(0xdead)),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        assert_eq!(bridge.replay_lsn().await.unwrap(), 0xdead);
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 1);
        assert!(bridge.is_up());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn lost_encode_is_not_resent() {
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            None,
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(vec![0]),
        ]);
        let bridge = Bridge::connect(&path).await.unwrap();
        let err = bridge.encode_native(request_frame(0)).await.err();
        assert!(matches!(err, Some(BridgeError::Lost(_))), "{err:?}");
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
    }

    /// Reconnect and resend when a worker has closed an idle connection
    #[tokio::test(flavor = "current_thread")]
    async fn idle_socket_closed_by_worker_replays() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bridge.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let worker = async {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut hello_req = [0u8; 5];
            sock.read_exact(&mut hello_req).await.unwrap();
            let hello = hello_body(PROTO_VERSION, PROJECTION_VERSION);
            sock.write_all(&frame(hello)).await.unwrap();
        };
        let (bridge, ()) = tokio::join!(Bridge::connect(&path), worker);
        task_scope::detach(fake_worker(
            listener,
            vec![
                Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
                Some(vec![0]),
            ],
        ));
        let bridge = bridge.unwrap();
        assert!(bridge.encode_native(request_frame(0)).await.is_ok());
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 1);
    }

    /// Worker answers the daemon cannot frame: each a protocol error
    #[tokio::test(flavor = "current_thread")]
    async fn malformed_answers_are_protocol_errors() {
        let ok = |parts: &[&[u8]]| [&[0u8][..], &parts.concat()].concat();
        let scan_head = |nrows: u32, ncols: u16| {
            ok(&[
                &0u64.to_be_bytes(),
                &0u64.to_be_bytes(),
                &0u32.to_be_bytes(),
                &0u32.to_be_bytes(),
                &nrows.to_be_bytes(),
                &ncols.to_be_bytes(),
            ])
        };
        let one_value = |tag: u8| ok(&[&1u32.to_be_bytes(), &[tag], &[0; 8]]);
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(ok(&[&2u32.to_be_bytes()])),
            Some(one_value(9)),
            Some(scan_head(0, 3)),
            Some(scan_head(1000, 10)),
        ]);
        let bridge = Bridge::connect(&path).await.unwrap();
        fn protocol<T>(r: Result<T, BridgeError>) -> String {
            r.err().unwrap().to_string()
        }
        let fetch = || bridge.fetch_toast(1, &[(7, 1)], 0);
        assert!(protocol(fetch().await).contains("answered 2 values for 1 asked"));
        assert!(protocol(fetch().await).contains("result tag 9"));
        let scan = || bridge.scan(Catalog::Class, 0, &[]);
        assert!(protocol(scan().await).contains("projected 3 columns, client expects 10"));
        assert!(protocol(scan().await).contains("1000 rows do not fit"));
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn bad_frame_fails_without_replay() {
        for (answer, want) in [
            (Vec::new(), "response frame of 0 bytes"),
            (vec![7], "response status 7"),
        ] {
            let (_tmp, path) = spawn_worker(vec![
                Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
                Some(answer),
            ]);
            let bridge = Bridge::connect(&path).await.unwrap();
            let err = bridge.replay_lsn().await.unwrap_err();
            assert!(
                matches!(&err, BridgeError::Protocol(m) if m == want),
                "{err:?}"
            );
            assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
            assert!(!bridge.is_up());
        }
    }

    /// Report a lost reply even if reconnecting also fails
    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn lost_request_outlives_failed_redial() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bridge.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let (gone_tx, gone) = tokio::sync::oneshot::channel();
        let sock_path = path.clone();
        task_scope::detach(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut hdr = [0u8; 4];
            for answer in [Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)), None] {
                sock.read_exact(&mut hdr).await.unwrap();
                let mut body = vec![0u8; u32::from_be_bytes(hdr) as usize];
                sock.read_exact(&mut body).await.unwrap();
                if let Some(resp) = answer {
                    sock.write_all(&frame(resp)).await.unwrap();
                }
            }
            drop(listener);
            std::fs::remove_file(sock_path).unwrap();
            let _ = gone_tx.send(());
        });
        let bridge = Bridge::connect(&path).await.unwrap();
        let err = bridge.replay_lsn().await.unwrap_err();
        assert!(matches!(err, BridgeError::Lost(_)), "{err:?}");
        gone.await.unwrap();
        let err = bridge.replay_lsn().await.unwrap_err();
        assert!(matches!(err, BridgeError::Io(_)), "{err:?}");
    }

    /// Worker exits and its socket goes with it until postmaster restarts it
    #[tokio::test(flavor = "current_thread")]
    async fn call_waits_out_a_worker_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("bridge.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let gone = path.clone();
        task_scope::detach(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut hdr = [0u8; 4];
            for answer in [Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)), None] {
                sock.read_exact(&mut hdr).await.unwrap();
                let mut body = vec![0u8; u32::from_be_bytes(hdr) as usize];
                sock.read_exact(&mut body).await.unwrap();
                if let Some(resp) = answer {
                    sock.write_all(&frame(resp)).await.unwrap();
                }
            }
            drop(listener);
            std::fs::remove_file(gone).unwrap();
        });
        let bridge = Bridge::connect(&path).await.unwrap();
        let restart = async {
            // Current-thread runtime: the first redial has failed by now
            while bridge.stats.reconnects.load(Ordering::Relaxed) == 0 {
                tokio::task::yield_now().await;
            }
            let listener = UnixListener::bind(&path).unwrap();
            task_scope::detach(fake_worker(
                listener,
                vec![
                    Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
                    Some(lsn_body(0x2000)),
                ],
            ));
        };
        let (lsn, ()) = tokio::join!(bridge.replay_lsn(), restart);
        assert_eq!(lsn.unwrap(), 0x2000);
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn reconnect_refuses_changed_worker_identity() {
        let mut other_db = hello_body(PROTO_VERSION, PROJECTION_VERSION);
        let n = other_db.len();
        other_db[n - 4..].copy_from_slice(&16385u32.to_be_bytes());
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            None,
            Some(other_db),
        ]);
        let bridge = Bridge::connect(&path).await.unwrap();
        let err = bridge.replay_lsn().await.unwrap_err();
        assert!(err.to_string().contains("worker identity changed"), "{err}");
        assert!(!bridge.is_up());
    }

    #[test]
    fn row_parsers_name_the_bad_column() {
        let row = |cols: &[Option<&str>]| -> Vec<Option<String>> {
            cols.iter().map(|c| c.map(str::to_owned)).collect()
        };
        let class = |cols: &[Option<&str>]| ClassRow::parse(&row(cols)).unwrap_err().to_string();
        let good = ["1", "2", "t", "r", "p", "d", "0", "0", "1", "f"].map(Some);
        let with = |i: usize, v: Option<&'static str>| {
            let mut r = good;
            r[i] = v;
            r
        };
        assert!(class(&good[..3]).contains("column 3 missing"));
        assert!(class(&with(0, None)).contains("column 0 is null"));
        assert!(class(&with(0, Some("x"))).contains(r#"column 0 unparsable: "x""#));
        assert!(class(&with(3, Some("rr"))).contains("column 3 unparsable"));
        assert!(class(&with(9, Some("y"))).contains("column 9 unparsable"));
        let index = row(&["1", "2", "t", "f", "1 x"].map(Some));
        let err = IndexRow::parse(&index).unwrap_err().to_string();
        assert!(err.contains(r#"column 4 unparsable: "1 x""#), "{err}");
        let mut buf = 2u32.to_be_bytes().to_vec();
        buf.extend_from_slice(&[0xff, 0xfe]);
        let err = Cursor::at(&buf, 0).opt_str().unwrap_err();
        assert!(err.to_string().contains("non-UTF8"), "{err}");
    }

    /// One poll sends the request, then the call drops before its answer
    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_call_leaves_no_answer_for_the_next() {
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(lsn_body(0x1000)),
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(lsn_body(0x2000)),
        ]);

        let bridge = Bridge::connect(&path).await.unwrap();
        let mut call = Box::pin(bridge.replay_lsn());
        std::future::poll_fn(|cx| {
            assert!(call.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        drop(call);
        assert_eq!(bridge.replay_lsn().await.unwrap(), 0x2000);
        assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 1);
    }
}

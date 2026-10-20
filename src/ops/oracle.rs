//! Encode sealed-batch columns through shadow PG

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use backon::Retryable;
use clickhouse_c::{Allocator, Block, BlockOpts, BlockReader, Column, Kind, SliceIo, TypeRef};

use crate::ch::types;
use crate::mimalloc;
use crate::ops::bridge::{Bridge, BridgeError, MAX_REQUEST_BYTES, request_frame};
use tokio_postgres::types::Oid;
use tokio_util::sync::CancellationToken;

/// Cell tags, matching `WS_CELL_*` in `pgext/walshadow.h`
const CELL_DEFAULT: u8 = 0x00;
const CELL_DISK_RAW: u8 = 0x01;
const CELL_TEXT: u8 = 0x02;
const CELL_LITERAL: u8 = 0x03;
const CELL_BINARY: u8 = 0x04;

crate::atomic_stats! {
    pub struct OracleStats {
        pub blocks,
        pub rows,
        pub cells,
        pub conversion_errors,
        pub errors,
        /// Retries scheduled after a connection to shadow fails
        pub retries,
        /// Pending conversions, including time spent waiting to retry
        pub waits: crate::atomic_stats::Waits,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum OracleError {
    #[error("oracle bridge: {0}")]
    Bridge(#[from] BridgeError),
    #[error("oracle absent: {0}")]
    Absent(String),
    #[error("oracle response: {0}")]
    Response(String),
    /// Pipeline stopped while waiting for shadow
    #[error("oracle retry stopped after: {0}")]
    Stopped(String),
}

impl OracleError {
    /// Retry connection failures and lost replies
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::Bridge(BridgeError::Io(_) | BridgeError::Lost(_))
        )
    }

    /// Connection failed while reading the reply
    pub fn lost_request(&self) -> bool {
        matches!(self, Self::Bridge(BridgeError::Lost(_)))
    }
}

/// Cell tags must match `WS_CELL_*`
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OracleCell {
    /// SQL NULL, absent field, or unlogged tombstone field
    Default,
    /// On-disk Datum body, varlena header stripped
    DiskRaw(Vec<u8>),
    /// Attribute-default input text
    TextInput(Vec<u8>),
    /// Pre-rendered text bypassing source type
    Literal(Vec<u8>),
    /// `typsend` bytes for `typreceive`
    BinaryInput(Vec<u8>),
}

impl OracleCell {
    /// Tag plus optional length-prefixed body
    pub fn wire_bytes(&self) -> usize {
        let (tag, body) = self.tagged();
        if tag == CELL_DEFAULT {
            1
        } else {
            5 + body.len()
        }
    }

    /// Wire tag and body, empty for `Default`
    fn tagged(&self) -> (u8, &[u8]) {
        match self {
            Self::Default => (CELL_DEFAULT, &[]),
            Self::DiskRaw(b) => (CELL_DISK_RAW, b),
            Self::TextInput(b) => (CELL_TEXT, b),
            Self::Literal(b) => (CELL_LITERAL, b),
            Self::BinaryInput(b) => (CELL_BINARY, b),
        }
    }
}

#[derive(Debug)]
pub struct OracleColumnBuf {
    pub source_type_oid: u32,
    pub source_typmod: i32,
    cells: Vec<OracleCell>,
    wire_bytes: usize,
    payload_capacity: usize,
    /// PostgreSQL hands a String target its literal back unchanged, so such
    /// a column resolves in the daemon while every cell is one
    string_target: bool,
    nullable_target: bool,
    /// Cells no local conversion covers. One is enough to send the whole
    /// column, literals included
    remote_cells: usize,
    /// Wire cost of the literals held so far, owed to the request estimate
    /// the moment a cell strands them
    literal_bytes: usize,
}

impl OracleColumnBuf {
    pub fn new(source_type_oid: u32, source_typmod: i32, target_type: TypeRef<'_>) -> Self {
        Self::with_target(
            source_type_oid,
            source_typmod,
            types::strip_nullable(target_type).kind() == Some(Kind::String),
            target_type.kind() == Some(Kind::Nullable),
        )
    }

    /// Buffer rendering into a non-nullable `String`
    pub fn string(source_type_oid: u32, source_typmod: i32) -> Self {
        Self::with_target(source_type_oid, source_typmod, true, false)
    }

    fn with_target(
        source_type_oid: u32,
        source_typmod: i32,
        string_target: bool,
        nullable_target: bool,
    ) -> Self {
        Self {
            source_type_oid,
            source_typmod,
            cells: Vec::new(),
            wire_bytes: 0,
            payload_capacity: 0,
            string_target,
            nullable_target,
            remote_cells: 0,
            literal_bytes: 0,
        }
    }

    /// Empty buffer for the same column
    pub fn empty_like(&self) -> Self {
        Self::with_target(
            self.source_type_oid,
            self.source_typmod,
            self.string_target,
            self.nullable_target,
        )
    }

    pub fn push(&mut self, cell: OracleCell) {
        self.payload_capacity += match &cell {
            OracleCell::Default => 0,
            OracleCell::DiskRaw(v)
            | OracleCell::TextInput(v)
            | OracleCell::Literal(v)
            | OracleCell::BinaryInput(v) => v.capacity(),
        };
        let bytes = cell.wire_bytes();
        self.wire_bytes += bytes;
        if self.resolves_locally(&cell) {
            self.literal_bytes += bytes;
        } else {
            self.remote_cells += 1;
        }
        self.cells.push(cell);
    }

    /// Whether appending `cell` keeps the column off the request
    pub fn resolves_locally(&self, cell: &OracleCell) -> bool {
        self.string_target
            && self.remote_cells == 0
            && matches!(cell, OracleCell::Literal(_) | OracleCell::Default)
    }

    /// Literal bytes a remote cell would drag onto the request, since the
    /// column then travels whole
    pub fn stranded_bytes(&self) -> usize {
        if self.remote_cells == 0 {
            self.literal_bytes
        } else {
            0
        }
    }

    /// Column carries `n_rows` cells the daemon can render itself
    pub fn resolves_batch_locally(&self, n_rows: usize) -> bool {
        self.string_target && self.remote_cells == 0 && self.cells.len() == n_rows
    }

    pub fn nullable_target(&self) -> bool {
        self.nullable_target
    }

    pub fn cells(&self) -> &[OracleCell] {
        &self.cells
    }

    pub(crate) fn allocated_bytes(&self) -> usize {
        self.payload_capacity + self.cells.capacity() * std::mem::size_of::<OracleCell>()
    }

    pub fn approx_size(&self) -> usize {
        self.wire_bytes
    }

    /// Request bytes once `other`'s cells follow these
    pub fn request_bytes_with(&self, other: &Self) -> usize {
        if self.remote_cells + other.remote_cells == 0 {
            0
        } else {
            self.wire_bytes + other.wire_bytes
        }
    }

    /// Same source type and target, so cells of both share one request column
    pub fn same_column(&self, other: &Self) -> bool {
        (
            self.source_type_oid,
            self.source_typmod,
            self.string_target,
            self.nullable_target,
        ) == (
            other.source_type_oid,
            other.source_typmod,
            other.string_target,
            other.nullable_target,
        )
    }

    /// Append `other`'s cells, which must target the same column
    pub fn append(&mut self, other: Self) {
        self.cells.reserve(other.cells.len());
        for cell in other.cells {
            self.push(cell);
        }
    }

    pub(crate) fn encode_into(&self, out: &mut Vec<u8>) {
        use crate::xact::spill::{push_bytes, push_i32, push_u8, push_u32};
        push_u32(out, self.source_type_oid);
        push_i32(out, self.source_typmod);
        push_u8(out, u8::from(self.string_target));
        push_u8(out, u8::from(self.nullable_target));
        push_u32(out, self.cells.len() as u32);
        for cell in &self.cells {
            let (tag, body) = cell.tagged();
            push_u8(out, tag);
            if tag != CELL_DEFAULT {
                push_bytes(out, body);
            }
        }
    }

    pub(crate) fn decode(
        c: &mut crate::xact::spill::Cursor<'_>,
    ) -> Result<Self, crate::xact::spill::SpillError> {
        let mut buf = Self::with_target(c.u32()?, c.i32()?, c.u8()? != 0, c.u8()? != 0);
        let n = c.u32()? as usize;
        buf.cells.reserve(n.min(1 << 20));
        for _ in 0..n {
            buf.push(match c.u8()? {
                CELL_DEFAULT => OracleCell::Default,
                CELL_DISK_RAW => OracleCell::DiskRaw(c.bytes()?),
                CELL_TEXT => OracleCell::TextInput(c.bytes()?),
                CELL_LITERAL => OracleCell::Literal(c.bytes()?),
                CELL_BINARY => OracleCell::BinaryInput(c.bytes()?),
                tag => {
                    return Err(crate::xact::spill::SpillError::Format {
                        offset: 0,
                        detail: format!("unknown oracle cell tag {tag}"),
                    });
                }
            });
        }
        Ok(buf)
    }
}

pub struct OracleRequestColumn<'a> {
    /// Position in destination batch
    pub ordinal: u32,
    pub name: &'a str,
    /// Canonical CH type expected in response
    pub target_type: &'a str,
    pub buf: &'a OracleColumnBuf,
}

/// Own block backing columns borrowed across ClickHouse retries
pub struct OracleBlock {
    block: Block,
    ordinals: Vec<u32>,
}

impl std::fmt::Debug for OracleBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OracleBlock")
            .field("rows", &self.block.n_rows())
            .field("ordinals", &self.ordinals)
            .finish()
    }
}

impl OracleBlock {
    pub fn column(&self, ordinal: u32) -> Option<Column<'_>> {
        let i = self.ordinals.iter().position(|&o| o == ordinal)?;
        self.block.column(i)
    }
}

/// Time for pending conversions to finish, leaving room in systemd's
/// default 90-second stop timeout to stop backfills and PostgreSQL
pub(crate) const STOP_GRACE: Duration = Duration::from_secs(30);

/// Initial and maximum delay between retries
pub(crate) const RETRY_BACKOFF: (Duration, Duration) =
    (Duration::from_millis(250), Duration::from_secs(10));

/// Retry limit for requests sent without a reply
const LOST_RETRIES: u32 = 1;

/// Share a deadline for conversions when a pipeline stops.
/// [`cancel`](Self::cancel) sets it immediately. Cancellation through the
/// parent token sets it when a conversion first sees the signal
#[derive(Clone, Debug, Default)]
pub struct OracleStop {
    token: CancellationToken,
    deadline: Arc<OnceLock<tokio::time::Instant>>,
    /// Session stop, which can shorten this pipeline's deadline
    parent: Option<Arc<OracleStop>>,
}

impl OracleStop {
    pub fn new(token: CancellationToken) -> Self {
        Self {
            token,
            deadline: Arc::default(),
            parent: None,
        }
    }

    /// Let one pipeline stop on its own or when the session stops
    pub fn child(&self) -> Self {
        Self {
            token: self.token.child_token(),
            deadline: Arc::default(),
            parent: Some(Arc::new(self.clone())),
        }
    }

    pub(crate) fn token(&self) -> &CancellationToken {
        &self.token
    }

    /// Stop retries now and let pending conversions finish by the deadline
    pub fn cancel(&self) {
        self.deadline();
        self.token.cancel();
    }

    fn deadline(&self) -> tokio::time::Instant {
        let drain = self
            .parent
            .as_ref()
            .filter(|p| p.token.is_cancelled())
            .map(|p| p.deadline());
        match (self.deadline.get(), drain) {
            (Some(own), Some(drain)) => (*own).min(drain),
            (None, Some(drain)) => drain,
            _ => *self
                .deadline
                .get_or_init(|| tokio::time::Instant::now() + STOP_GRACE),
        }
    }

    pub(crate) async fn expired(&self) {
        self.token.cancelled().await;
        tokio::time::sleep_until(self.deadline()).await;
    }
}

pub struct Oracle {
    /// One bridge per followed database: `typoutput` is not a pure function
    /// of the bytes, so a value converts against its own database's catalog.
    /// A lone entry answers for any database — single-database pipelines and
    /// the greenfield throwaway have exactly one shadow to ask
    bridges: Vec<(Oid, Arc<Bridge>)>,
    xid_ceiling: Arc<crate::toast::xid_ceiling::XidCeiling>,
    replay_wake: Option<crate::pos::Gate<crate::pos::AppliedWake>>,
    stop: OracleStop,
    /// Walshadow restarts this shadow automatically
    supervised: bool,
    pub stats: Arc<OracleStats>,
}

impl Oracle {
    /// Database argument for a single-shadow oracle, which answers for
    /// whatever database it was pointed at
    pub const ANY_DATABASE: Oid = 0;

    pub fn new(bridge: Arc<Bridge>) -> Self {
        Self::per_database(vec![(0, bridge)])
    }

    pub fn per_database(bridges: Vec<(Oid, Arc<Bridge>)>) -> Self {
        Self {
            bridges,
            xid_ceiling: Arc::default(),
            replay_wake: None,
            stop: OracleStop::default(),
            supervised: false,
            stats: Arc::new(OracleStats::default()),
        }
    }

    /// Share pump's xid ceilings with shadow TOAST store
    pub fn with_xid_ceiling(mut self, ceiling: Arc<crate::toast::xid_ceiling::XidCeiling>) -> Self {
        self.xid_ceiling = ceiling;
        self
    }

    pub fn xid_ceiling(&self) -> Arc<crate::toast::xid_ceiling::XidCeiling> {
        self.xid_ceiling.clone()
    }

    pub fn with_replay_wake(mut self, wake: crate::pos::Gate<crate::pos::AppliedWake>) -> Self {
        self.replay_wake = Some(wake);
        self
    }

    pub fn replay_wake(&self) -> Option<crate::pos::Gate<crate::pos::AppliedWake>> {
        self.replay_wake.clone()
    }

    pub fn with_stop(mut self, stop: OracleStop) -> Self {
        self.stop = stop;
        self
    }

    pub fn stop(&self) -> &OracleStop {
        &self.stop
    }

    /// Keep trying to connect while walshadow restarts shadow
    pub fn supervised(mut self) -> Self {
        self.supervised = true;
        self
    }

    /// Retry a lost request at most once because it may have crashed the
    /// worker. After the bridge's reconnect timeout, keep trying to connect
    /// only if walshadow manages restarts. Stop retrying on `stop` and give
    /// pending conversions until its deadline
    pub async fn retrying<T, Fut>(
        &self,
        stop: &OracleStop,
        op: impl Fn() -> Fut,
    ) -> Result<T, OracleError>
    where
        Fut: Future<Output = Result<T, OracleError>>,
    {
        let _waiting = self.stats.waits.enter();
        let failed = &std::sync::Mutex::new(None);
        let lost = &AtomicU32::new(0);
        let op = &op;
        let retrying = (move || async move {
            // Backon would retry when cancellation ends the sleep
            if stop.token().is_cancelled()
                && let Some(e) = failed.lock().unwrap().take()
            {
                return Err(OracleError::Stopped(e));
            }
            op().await
        })
        .retry(
            backon::ExponentialBuilder::default()
                .with_min_delay(RETRY_BACKOFF.0)
                .with_max_delay(RETRY_BACKOFF.1)
                .without_max_times(),
        )
        .when(|e: &OracleError| {
            let budget = if e.lost_request() {
                lost.load(Ordering::Relaxed) < LOST_RETRIES
            } else {
                self.supervised
            };
            e.retryable() && budget && !stop.token().is_cancelled()
        })
        .sleep({
            let token = stop.token().clone();
            move |delay| {
                token
                    .clone()
                    .run_until_cancelled_owned(tokio::time::sleep(delay))
            }
        })
        .notify(|e, _| {
            *failed.lock().unwrap() = Some(e.to_string());
            if e.lost_request() {
                lost.fetch_add(1, Ordering::Relaxed);
            }
            self.stats.retries.fetch_add(1, Ordering::Relaxed);
        });
        // Check the deadline before sending a request
        tokio::select! {
            biased;
            () = stop.expired() => Err(OracleError::Stopped("shadow conversion timed out".into())),
            res = retrying => res,
        }
    }

    fn bridge(&self, db: Oid) -> Result<&Arc<Bridge>, OracleError> {
        if let [(_, only)] = &self.bridges[..] {
            return Ok(only);
        }
        self.bridges
            .iter()
            .find(|(oid, _)| *oid == db)
            .map(|(_, bridge)| bridge)
            .ok_or_else(|| OracleError::Absent(format!("no shadow oracle for database {db}")))
    }

    /// Requests the shadow answers at once, ie one database's pool width.
    /// One worker serves one request per loop iteration
    pub fn concurrency(&self) -> usize {
        self.bridges
            .first()
            .map_or(1, |(_, bridge)| bridge.pool_size())
    }

    /// Bridge the shadow TOAST store reads through. Its reads carry no
    /// database, so the store is refused above one followed database and
    /// this answers off the only entry
    pub fn toast_bridge(&self) -> Arc<Bridge> {
        self.bridges
            .first()
            .map(|(_, bridge)| bridge.clone())
            .expect("oracle holds at least one bridge")
    }

    /// Round-trip cost of resolution: the request bytes and worker service
    /// time behind [`OracleStats`]. Pools share one stats handle, so any
    /// bridge reports the total
    pub fn bridge_stats(&self) -> Arc<crate::ops::bridge::BridgeStats> {
        self.bridges
            .first()
            .map(|(_, bridge)| bridge.stats.clone())
            .unwrap_or_default()
    }

    pub async fn encode_batch(
        &self,
        db: Oid,
        columns: &[OracleRequestColumn<'_>],
        n_rows: usize,
        alloc: Allocator,
    ) -> Result<OracleBlock, OracleError> {
        // Cells are positional, require one per row
        for c in columns {
            if c.buf.cells().len() != n_rows {
                self.stats.errors.fetch_add(1, Ordering::Relaxed);
                return Err(OracleError::Response(format!(
                    "column {:?} holds {} cells for a {n_rows}-row batch",
                    c.name,
                    c.buf.cells().len()
                )));
            }
        }
        let response = match self
            .bridge(db)?
            .encode_native(encode_request(columns, n_rows))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                if matches!(e, BridgeError::Remote(_)) {
                    self.stats.conversion_errors.fetch_add(1, Ordering::Relaxed);
                }
                self.stats.errors.fetch_add(1, Ordering::Relaxed);
                return Err(e.into());
            }
        };
        let native = response.bytes();
        let block = match decode_block(native, columns, n_rows, alloc) {
            Ok(b) => b,
            Err(e) => {
                self.stats.errors.fetch_add(1, Ordering::Relaxed);
                return Err(e);
            }
        };
        let cells = (columns.len() * n_rows) as u64;
        self.stats.blocks.fetch_add(1, Ordering::Relaxed);
        self.stats.rows.fetch_add(n_rows as u64, Ordering::Relaxed);
        self.stats.cells.fetch_add(cells, Ordering::Relaxed);
        Ok(OracleBlock {
            block,
            ordinals: columns.iter().map(|c| c.ordinal).collect(),
        })
    }

    /// Render one datum as PG text for SQL literals
    pub async fn text_value(
        &self,
        db: Oid,
        source_type_oid: u32,
        source_typmod: i32,
        cell: OracleCell,
    ) -> Result<String, OracleError> {
        let mut buf = OracleColumnBuf::string(source_type_oid, source_typmod);
        buf.push(cell);
        let columns = [OracleRequestColumn {
            ordinal: 0,
            name: "value",
            target_type: "String",
            buf: &buf,
        }];
        let block = self
            .encode_batch(db, &columns, 1, Allocator::global(&mimalloc::MiMalloc))
            .await?;
        // Single-row String data spans entire slab
        let (_, data) = block
            .column(0)
            .and_then(|c| c.string())
            .expect("decode_block pinned column 0 to String");
        Ok(String::from_utf8_lossy(data).into_owned())
    }
}

/// Fixed wire cost before column cells
pub fn request_column_bytes(name: &str, target_type: &str) -> usize {
    4 + 4 + (4 + name.len()) + (4 + target_type.len())
}

/// Opcode, row count, and column count
pub const REQUEST_FRAME_BYTES: usize = 1 + 4 + 4;

/// Soft batch threshold, `MAX_REQUEST_BYTES` remains hard frame cap
pub const ORACLE_BATCH_SEAL_BYTES: usize = 32 << 20;

const _: () = assert!(ORACLE_BATCH_SEAL_BYTES <= MAX_REQUEST_BYTES);

/// Encode all column metadata before row-major cells, past the bridge's
/// unwritten frame prefix. Seal bytes reach 32 MiB, so building into the
/// frame rather than into a payload the bridge then copies saves one
/// allocation and one memcpy of the whole request
fn encode_request(columns: &[OracleRequestColumn<'_>], n_rows: usize) -> Vec<u8> {
    let size: usize = columns
        .iter()
        .map(|c| request_column_bytes(c.name, c.target_type) + c.buf.approx_size())
        .sum();
    let mut out = request_frame(8 + size);
    out.extend_from_slice(&(n_rows as u32).to_be_bytes());
    out.extend_from_slice(&(columns.len() as u32).to_be_bytes());
    for c in columns {
        out.extend_from_slice(&c.buf.source_type_oid.to_be_bytes());
        out.extend_from_slice(&c.buf.source_typmod.to_be_bytes());
        put_lenstr(&mut out, c.name.as_bytes());
        put_lenstr(&mut out, c.target_type.as_bytes());
    }
    for row in 0..n_rows {
        for c in columns {
            let (tag, body) = c.buf.cells()[row].tagged();
            out.push(tag);
            if tag != CELL_DEFAULT {
                put_lenstr(&mut out, body);
            }
        }
    }
    out
}

fn put_lenstr(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
}

/// Validate exactly one block against requested shape
fn decode_block(
    native: &[u8],
    columns: &[OracleRequestColumn<'_>],
    n_rows: usize,
    alloc: Allocator,
) -> Result<Block, OracleError> {
    let bad = |m: String| OracleError::Response(m);
    let mut io = SliceIo::new(native);
    let mut reader = BlockReader::new(io.as_mut(), alloc, BlockOpts::default())
        .map_err(|e| bad(format!("reader: {e}")))?;
    let block = reader
        .read()
        .map_err(|e| bad(format!("block read: {e}")))?
        .ok_or_else(|| bad("empty Native response".into()))?;
    if reader
        .read()
        .map_err(|e| bad(format!("trailing read: {e}")))?
        .is_some()
    {
        return Err(bad("more than one Native block".into()));
    }
    drop(reader);
    block
        .validate()
        .map_err(|e| bad(format!("block validate: {e}")))?;
    if block.n_rows() != n_rows || block.n_columns() != columns.len() {
        return Err(bad(format!(
            "block is {}x{}, requested {}x{}",
            block.n_columns(),
            block.n_rows(),
            columns.len(),
            n_rows
        )));
    }
    for (i, want) in columns.iter().enumerate() {
        if block.column_name(i) != Some(want.name.as_bytes()) {
            return Err(bad(format!(
                "column {i} is {:?}, requested {:?}",
                block.column_name(i).map(String::from_utf8_lossy),
                want.name
            )));
        }
        // Canonical type bytes must match across pinned libraries
        let got = block.column_type(i).and_then(|t| t.name());
        if got != Some(want.target_type.as_bytes()) {
            return Err(bad(format!(
                "column {:?} is {:?}, requested {:?}",
                want.name,
                got.map(String::from_utf8_lossy),
                want.target_type
            )));
        }
    }
    Ok(block)
}

/// GSERIALIZED 2-D point, as [`point_wkt`] reads it
#[cfg(test)]
pub(crate) fn point_body(x: f64, y: f64) -> Vec<u8> {
    let mut raw = vec![0u8, 0, 0, 0, 1, 0, 0, 0];
    raw.extend_from_slice(&x.to_le_bytes());
    raw.extend_from_slice(&y.to_le_bytes());
    raw
}

/// PostGIS on-disk GSERIALIZED → `POINT(x y)` for 2-D points. Layout:
/// `[srid(3) + gflags(1)][geomtype u32-le][…]`; POINT has geomtype 1 and its
/// two `f64`-LE coordinates are the trailing 16 bytes. `None` for non-points.
pub(crate) fn point_wkt(raw: &[u8]) -> Option<String> {
    if raw.len() < 16 {
        return None;
    }
    let geomtype = u32::from_le_bytes(raw[4..8].try_into().ok()?);
    if geomtype != 1 {
        return None;
    }
    let n = raw.len();
    let x = f64::from_le_bytes(raw[n - 16..n - 8].try_into().ok()?);
    let y = f64::from_le_bytes(raw[n - 8..n].try_into().ok()?);
    Some(format!("POINT({x} {y})"))
}

impl OracleStats {
    pub fn summary(&self) -> String {
        use std::fmt::Write as _;
        let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut s = format!(
            "oracle blocks={} cells={}",
            ld(&self.blocks),
            ld(&self.cells)
        );
        let pairs: [(&str, u64); 2] = [
            ("conv_err", ld(&self.conversion_errors)),
            ("err", ld(&self.errors)),
        ];
        for (label, n) in pairs {
            if n > 0 {
                write!(&mut s, " {label}={n}").unwrap();
            }
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ops::bridge::{FRAME_PREFIX_BYTES, Hello};
    use crate::schema::RelAttr;
    use clickhouse_c::TypeAst;

    fn col<'a>(
        ordinal: u32,
        name: &'a str,
        ty: &'a str,
        buf: &'a OracleColumnBuf,
    ) -> OracleRequestColumn<'a> {
        OracleRequestColumn {
            ordinal,
            name,
            target_type: ty,
            buf,
        }
    }

    #[test]
    fn request_frames_metadata_then_row_major_cells() {
        let mut a = OracleColumnBuf::new(
            1007,
            -1,
            TypeAst::parse("Array(Int32)", Allocator::global(&mimalloc::MiMalloc))
                .unwrap()
                .view(),
        );
        a.push(OracleCell::DiskRaw(vec![9, 9]));
        a.push(OracleCell::Default);
        let mut b = OracleColumnBuf::new(
            3802,
            -1,
            TypeAst::parse("JSON", Allocator::global(&mimalloc::MiMalloc))
                .unwrap()
                .view(),
        );
        b.push(OracleCell::Literal(b"x".to_vec()));
        b.push(OracleCell::TextInput(b"{}".to_vec()));
        let mut e = OracleColumnBuf::string(16_400, -1);
        e.push(OracleCell::BinaryInput(b"ok".to_vec()));
        e.push(OracleCell::Default);
        let cols = [
            col(0, "t", "Array(Int32)", &a),
            col(3, "j", "JSON", &b),
            col(4, "e", "String", &e),
        ];

        let out = encode_request(&cols, 2);
        let mut c = FRAME_PREFIX_BYTES;
        let u32_at = |c: &mut usize| {
            let v = u32::from_be_bytes(out[*c..*c + 4].try_into().unwrap());
            *c += 4;
            v
        };
        assert_eq!(u32_at(&mut c), 2, "n_rows");
        assert_eq!(u32_at(&mut c), 3, "n_columns");
        // First column's metadata, then the second's, before any cell
        assert_eq!(u32_at(&mut c), 1007, "source oid");
        assert_eq!(u32_at(&mut c) as i32, -1, "typmod");
        c += 4 + 1 + 4 + "Array(Int32)".len();
        assert_eq!(u32_at(&mut c), 3802, "second source oid");
        c += 4 + 4 + 1 + 4 + "JSON".len();
        assert_eq!(u32_at(&mut c), 16_400, "third source oid");
        c += 4 + 4 + 1 + 4 + "String".len();
        assert_eq!(
            &out[c..],
            &[
                CELL_DISK_RAW,
                0,
                0,
                0,
                2,
                9,
                9,
                CELL_LITERAL,
                0,
                0,
                0,
                1,
                b'x',
                CELL_BINARY,
                0,
                0,
                0,
                2,
                b'o',
                b'k',
                CELL_DEFAULT,
                CELL_TEXT,
                0,
                0,
                0,
                2,
                b'{',
                b'}',
                CELL_DEFAULT,
            ]
        );
    }

    /// Every cell kind survives the spill encoding
    #[test]
    fn column_cells_round_trip_through_spill() {
        let mut buf = OracleColumnBuf::string(16_400, 7);
        for cell in [
            OracleCell::Default,
            OracleCell::DiskRaw(vec![1, 2]),
            OracleCell::TextInput(b"{}".to_vec()),
            OracleCell::Literal(b"x".to_vec()),
            OracleCell::BinaryInput(vec![0, 0, 0, 1]),
            OracleCell::BinaryInput(Vec::new()),
        ] {
            buf.push(cell);
        }
        let mut out = Vec::new();
        buf.encode_into(&mut out);
        let back = OracleColumnBuf::decode(&mut crate::xact::spill::Cursor::new(&out)).unwrap();
        assert_eq!(back.cells(), buf.cells());
        assert_eq!(back.approx_size(), buf.approx_size());
        assert!(back.same_column(&buf));
        let mut lone = OracleColumnBuf::string(16_400, 7);
        lone.push(OracleCell::Default);
        out.clear();
        lone.encode_into(&mut out);
        // Default cell is its bare tag, last byte of frame
        *out.last_mut().unwrap() = u8::MAX;
        let err = OracleColumnBuf::decode(&mut crate::xact::spill::Cursor::new(&out)).unwrap_err();
        assert!(
            err.to_string().contains("unknown oracle cell tag 255"),
            "{err}"
        );
    }

    #[test]
    fn request_column_bytes_matches_framed_size() {
        let mut buf = OracleColumnBuf::new(
            114,
            -1,
            TypeAst::parse("Nullable(JSON)", Allocator::global(&mimalloc::MiMalloc))
                .unwrap()
                .view(),
        );
        buf.push(OracleCell::Default);
        buf.push(OracleCell::DiskRaw(vec![1, 2, 3]));
        let cols = [col(7, "payload", "Nullable(JSON)", &buf)];
        assert_eq!(
            encode_request(&cols, 2).len() + 1 - FRAME_PREFIX_BYTES,
            REQUEST_FRAME_BYTES
                + request_column_bytes("payload", "Nullable(JSON)")
                + buf.approx_size()
        );
    }

    #[test]
    fn gserialized_2d_point_renders_wkt() {
        // [srid+gflags:4][geomtype=1:4][X f64le][Y f64le]
        let mut raw = vec![0u8, 0, 0, 0, 1, 0, 0, 0];
        raw.extend_from_slice(&30.5_f64.to_le_bytes());
        raw.extend_from_slice(&81.25_f64.to_le_bytes());
        assert_eq!(point_wkt(&raw).as_deref(), Some("POINT(30.5 81.25)"));
        // non-point geomtype → None
        raw[4] = 2;
        assert_eq!(point_wkt(&raw), None);
    }

    #[tokio::test(flavor = "current_thread", start_paused = true)]
    async fn child_stops_alone_and_drain_bounds_all() {
        let root = OracleStop::default();
        let (leg, live) = (root.child(), root.child());
        leg.cancel();
        assert!(!live.token().is_cancelled() && !root.token().is_cancelled());
        tokio::time::advance(Duration::from_secs(10)).await;
        root.cancel();
        assert!(live.token().is_cancelled());
        let t0 = tokio::time::Instant::now() - Duration::from_secs(10);
        leg.expired().await;
        assert_eq!(tokio::time::Instant::now(), t0 + STOP_GRACE);
        live.expired().await;
        assert_eq!(
            tokio::time::Instant::now(),
            t0 + Duration::from_secs(10) + STOP_GRACE
        );
    }

    #[test]
    fn only_broken_sockets_retry() {
        let eof = || std::io::Error::from(std::io::ErrorKind::UnexpectedEof);
        let lost = OracleError::Bridge(BridgeError::Lost(eof()));
        assert!(lost.retryable() && lost.lost_request());
        assert!(!OracleError::Bridge(BridgeError::Io(eof())).lost_request());
        let hello = Hello {
            proto: 1,
            projection: 1,
            pg_version_num: 170000,
            in_recovery: true,
            datid: 1,
        };
        let cases = [
            (
                OracleError::Bridge(BridgeError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "gone",
                ))),
                true,
            ),
            (
                OracleError::Bridge(BridgeError::Protocol("short frame".into())),
                false,
            ),
            (
                OracleError::Bridge(BridgeError::RequestTooLarge { len: 2, cap: 1 }),
                false,
            ),
            (
                OracleError::Bridge(BridgeError::Version {
                    proto: 1,
                    projection: 1,
                    want_proto: 2,
                    want_projection: 1,
                }),
                false,
            ),
            (
                OracleError::Bridge(BridgeError::Remote("row 1: bad datum".into())),
                false,
            ),
            (
                OracleError::Bridge(BridgeError::IdentityChanged {
                    was: hello,
                    now: Hello { datid: 2, ..hello },
                }),
                false,
            ),
            (OracleError::Response("wrong column".into()), false),
            (OracleError::Absent("t".into()), false),
        ];
        for (err, want) in cases {
            assert_eq!(err.retryable(), want, "{err}");
        }
    }

    fn uvarint(out: &mut Vec<u8>, mut v: usize) {
        while v >= 0x80 {
            out.push(v as u8 | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    /// Build an uncompressed Native block with String columns
    fn native(columns: &[(&str, &str)], rows: &[&str]) -> Vec<u8> {
        let mut out = Vec::new();
        uvarint(&mut out, columns.len());
        uvarint(&mut out, rows.len());
        for (name, ty) in columns {
            for s in [name, ty] {
                uvarint(&mut out, s.len());
                out.extend_from_slice(s.as_bytes());
            }
            for row in rows {
                uvarint(&mut out, row.len());
                out.extend_from_slice(row.as_bytes());
            }
        }
        out
    }

    fn decode_err(native: &[u8], columns: &[OracleRequestColumn<'_>], n_rows: usize) -> String {
        let alloc = Allocator::global(&mimalloc::MiMalloc);
        let err = decode_block(native, columns, n_rows, alloc).err();
        err.expect("decode accepted a mismatched response")
            .to_string()
    }

    #[test]
    fn decode_block_checks_response_shape() {
        let buf = OracleColumnBuf::string(25, -1);
        let want = [col(3, "v", "String", &buf)];
        let one = native(&[("v", "String")], &["x"]);
        let block = decode_block(&one, &want, 1, Allocator::global(&mimalloc::MiMalloc)).unwrap();
        let block = OracleBlock {
            block,
            ordinals: vec![3],
        };
        assert_eq!(
            format!("{block:?}"),
            "OracleBlock { rows: 1, ordinals: [3] }"
        );
        assert_eq!(block.column(3).and_then(|c| c.string()).unwrap().1, b"x");
        assert!(block.column(0).is_none());

        let long = "x".repeat(200);
        let wide = native(&[("v", "String")], &[&long]);
        let block = decode_block(&wide, &want, 1, Allocator::global(&mimalloc::MiMalloc)).unwrap();
        let (_, data) = block.column(0).and_then(|c| c.string()).unwrap();
        assert_eq!(data, long.as_bytes(), "multi-byte varint length");

        let cases: [(Vec<u8>, usize, &str); 7] = [
            (Vec::new(), 1, "empty Native response"),
            (vec![1, 1, 1], 1, "block read"),
            ([one.clone(), one.clone()].concat(), 1, "more than one"),
            ([one.clone(), vec![1, 1, 1]].concat(), 1, "trailing read"),
            (one.clone(), 2, "block is 1x1, requested 1x2"),
            (native(&[("w", "String")], &["x"]), 1, "column 0 is"),
            (
                native(&[("v", "Nullable(String)")], &[]),
                0,
                "requested \"String\"",
            ),
        ];
        for (bytes, n_rows, want_err) in cases {
            let err = decode_err(&bytes, &want, n_rows);
            assert!(err.contains(want_err), "{want_err}: {err}");
        }

        // Array offsets running backwards parse, then fail validation
        let mut backwards = native(&[("v", "Array(String)")], &[]);
        backwards[1] = 2;
        backwards.extend([1u64, 0].map(u64::to_le_bytes).concat());
        let err = decode_err(&backwards, &want, 2);
        assert!(err.contains("block validate: "), "{err}");
    }

    /// Reader struct allocates, its read buffer does not
    #[test]
    fn decode_block_surfaces_reader_allocation_failure() {
        use std::alloc::{GlobalAlloc, Layout, System};
        use std::sync::atomic::{AtomicBool, Ordering};
        struct FirstOnly(AtomicBool);
        // SAFETY: forwards to System or refuses with null
        unsafe impl GlobalAlloc for FirstOnly {
            unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
                let refused = self.0.swap(true, Ordering::Relaxed);
                // SAFETY: caller upholds GlobalAlloc contract
                if refused {
                    std::ptr::null_mut()
                } else {
                    unsafe { System.alloc(layout) }
                }
            }
            unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
                // SAFETY: ptr came from System.alloc with this layout
                unsafe { System.dealloc(ptr, layout) }
            }
        }
        static FIRST_ONLY: FirstOnly = FirstOnly(AtomicBool::new(false));
        let buf = OracleColumnBuf::string(25, -1);
        let want = [col(3, "v", "String", &buf)];
        let one = native(&[("v", "String")], &["x"]);
        let err = decode_block(&one, &want, 1, Allocator::global(&FIRST_ONLY)).err();
        let err = err.unwrap().to_string();
        assert!(err.contains("reader: "), "{err}");
    }

    #[test]
    fn ext_columns_render_only_geo_points() {
        let attr = |attnum: i16, type_name: &str, dropped: bool| RelAttr {
            attnum,
            name: format!("c{attnum}"),
            type_oid: 0,
            typmod: -1,
            not_null: false,
            dropped,
            type_name: type_name.into(),
            type_byval: false,
            type_len: -1,
            type_align: b'd',
            type_storage: b'm',
            missing_default: None,
            domain_elem: None,
        };
        use crate::emit::column::Codec;
        for (type_name, wkt) in [("geometry", true), ("geography", true), ("bytea", false)] {
            let codec = Codec::choose(&attr(1, type_name, false));
            assert_eq!(matches!(codec, Codec::Wkt), wkt, "{type_name}");
        }
        let point = point_body(1.5, -2.0);
        assert_eq!(point_wkt(&point).as_deref(), Some("POINT(1.5 -2)"));
        assert_eq!(point_wkt(&point[..8]), None);
    }

    /// Answer that fails to decode counts as an oracle error
    #[tokio::test(flavor = "current_thread")]
    async fn undecodable_native_answer_counts_an_error() {
        use crate::ops::bridge::tests::{hello_body, spawn_worker};
        use crate::ops::bridge::{PROJECTION_VERSION, PROTO_VERSION};
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(vec![0]),
        ]);
        let oracle = Oracle::new(Arc::new(Bridge::connect(&path).await.unwrap()));
        let cell = OracleCell::DiskRaw(7i32.to_le_bytes().to_vec());
        let err = oracle.text_value(0, 23, -1, cell).await.unwrap_err();
        assert!(err.to_string().contains("empty Native response"), "{err}");
        assert_eq!(oracle.stats.errors.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn stats_summary_skips_zero_buckets() {
        let s = OracleStats::default();
        s.blocks.store(4, Ordering::Relaxed);
        s.cells.store(40, Ordering::Relaxed);
        s.errors.store(2, Ordering::Relaxed);
        let out = s.summary();
        assert!(out.contains("blocks=4"));
        assert!(out.contains("cells=40"));
        assert!(out.contains("err=2"));
        assert!(!out.contains("conv_err"));
    }
}

//! Shared in-process scaffolding for inline DML/DDL drill tests.
//!
//! Mirrors the harness `pipeline_e2e.rs` builds inline: source PG +
//! basebackup-cloned shadow PG in standby mode, a CH server, the
//! walshadow WAL pipeline driven from the source's replication
//! protocol, and a workload driver. Test bodies wire schema +
//! mapping + workload + assertions; this module owns the bootstrap +
//! pump loop.
//!
//! Included via `#[path = "common/inproc_harness.rs"]` rather than
//! `tests/common/mod.rs` so cargo doesn't build it as a free-standing
//! test binary.
//!
//! Scope: in-process pipeline only. The daemon-binary-spawn drills
//! (bootstrap_*_ch, kill_restart, pgbench_acceptance) keep their
//! own `bootstrap_ch_fixture.rs`.

#![allow(dead_code)]

#[path = "tools.rs"]
pub mod tools;

#[path = "ports.rs"]
mod ports;
#[allow(unused_imports)]
pub use ports::{PG_SHADOW_PORT, PG_SOURCE_PORT, Ports, pg_cfg, reserve_port, reserve_span};

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::TcpStream;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use tokio::sync::Mutex;

use walshadow::bridge::Bridge;
use walshadow::ch::CompressionChoice;
use walshadow::ch_ddl::{DdlApplicator, DdlConfig};
use walshadow::emit::stats::EmitterStats;
use walshadow::emitter_config::{EmitterConfig, InstanceConfig};
use walshadow::mapping::{
    ColumnMapping, DropTableStrategy, NamespaceMapping, TableMapping, TableTarget,
};
use walshadow::pg::socket_conninfo;
use walshadow::pipeline::reorder::ReorderSink;
use walshadow::pipeline::{PipelineConfig, PipelineHandle, TailKind};
use walshadow::pos::{EmitterAck, Floor, Monotone, Pos};
use walshadow::record::{
    BoundaryKind, MetricsRecordSink, Record, RecordSink, SinkError, WAL_SEG_SIZE,
};
use walshadow::schema::RelName;
use walshadow::segment_sink::DirSegmentSink;
use walshadow::shadow::{Shadow, ShadowConfig};
use walshadow::shadow_catalog::{ParkedAt, ShadowCatalog};
use walshadow::source_feed::{SourceEvent, SourceFeed, StandbyStatus};
use walshadow::wal_stream::WalStream;
use walshadow::xact_buffer::{BufferingDecoderSink, SubxactTracker, XactBuffer, XactBufferConfig};

// ---------------------------------------------------------------------------
// PG fixture helpers
// ---------------------------------------------------------------------------

pub fn make_pg(tmp: &tempfile::TempDir, name: &str, port: u16) -> Shadow {
    let mut cfg = ShadowConfig::new(
        tmp.path().join(format!("{name}-data")),
        tmp.path().join(format!("{name}-filtered")),
    );
    cfg.port = port;
    cfg.socket_dir = tmp.path().join(format!("{name}-sock"));
    cfg.ctl_timeout = Duration::from_secs(60);
    fs::create_dir_all(&cfg.filter_out_dir).unwrap();
    fs::create_dir_all(&cfg.socket_dir).unwrap();
    Shadow::new(cfg)
}

/// Add `wal_level=logical` + `max_wal_senders` so basebackup +
/// START_REPLICATION can attach.
pub fn append_source_conf(sh: &Shadow) {
    let path = sh.config().data_dir.join("postgresql.conf");
    let mut f = fs::OpenOptions::new().append(true).open(&path).unwrap();
    writeln!(f, "\n# walshadow inproc source overrides").unwrap();
    writeln!(f, "wal_level = logical").unwrap();
    writeln!(f, "max_wal_senders = 4").unwrap();
    // 2PC coverage (COMMIT PREPARED drains under the prepared xid)
    writeln!(f, "max_prepared_transactions = 4").unwrap();
}

pub struct StopOnDrop<'a> {
    pub sh: &'a Shadow,
}

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        let _ = self.sh.stop();
    }
}

pub fn pg_basebackup(source: &Shadow, dest: &Path) -> Result<()> {
    let cfg = source.config();
    let out = Command::new("pg_basebackup")
        .args([
            "-h",
            cfg.socket_dir.to_str().context("source sock not utf8")?,
            "-p",
            &cfg.port.to_string(),
            "-U",
            "postgres",
            "-D",
            dest.to_str().context("dest not utf8")?,
            "-X",
            "stream",
            "-c",
            "fast",
            "-w",
            "--no-sync",
        ])
        .output()
        .context("spawn pg_basebackup")?;
    if !out.status.success() {
        bail!(
            "pg_basebackup failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    Ok(())
}

/// Append shadow-side overrides to a basebackup-cloned data dir's conf.
/// Last-wins overrides the source's settings inherited via basebackup.
pub fn rewrite_for_shadow(data_dir: &Path, port: u16, socket_dir: &Path) -> Result<()> {
    let conf = data_dir.join("postgresql.conf");
    let mut f = fs::OpenOptions::new().append(true).open(&conf)?;
    writeln!(f, "\n# walshadow inproc shadow overrides")?;
    writeln!(f, "port = {port}")?;
    writeln!(f, "unix_socket_directories = '{}'", socket_dir.display())?;
    writeln!(f, "listen_addresses = ''")?;
    writeln!(f, "hot_standby = on")?;
    writeln!(f, "autovacuum = off")?;
    writeln!(f, "fsync = off")?;
    writeln!(f, "wal_retrieve_retry_interval = '100ms'")?;
    Ok(())
}

pub fn enable_recovery(data_dir: &Path, restore_from: &Path, walsender_port: u16) -> Result<()> {
    fs::write(data_dir.join("standby.signal"), b"")?;
    let conf = data_dir.join("postgresql.conf");
    let mut f = fs::OpenOptions::new().append(true).open(&conf)?;
    writeln!(f, "\n# walshadow inproc recovery")?;
    writeln!(
        f,
        "primary_conninfo = 'host=127.0.0.1 port={walsender_port} user=walshadow application_name=shadow sslmode=disable'",
    )?;
    writeln!(f, "restore_command = 'cp {}/%f %p'", restore_from.display())?;
    writeln!(f, "recovery_target_timeline = 'latest'")?;
    Ok(())
}

// ---------------------------------------------------------------------------
// ClickHouse server harness
// ---------------------------------------------------------------------------

pub struct ChServer {
    child: Child,
    pub port: u16,
    http_port: u16,
    #[allow(dead_code)]
    tmp: tempfile::TempDir,
}

impl ChServer {
    pub fn spawn(tmp: tempfile::TempDir, tcp_port: u16, http_port: u16) -> Result<Self> {
        let data_dir = tmp.path().join("ch");
        fs::create_dir_all(&data_dir)?;
        let log_dir = tmp.path().join("ch-logs");
        fs::create_dir_all(&log_dir)?;
        // Default-profile users config that also enables CH `Time64` for
        // tests creating tables through `ChServer::query`; walshadow sends it
        // with its own DDL, which user `no_time64` checks.
        // Replaces the built-in users config, so the passwordless default
        // user is restated here.
        let users_xml = tmp.path().join("users.xml");
        fs::write(
            &users_xml,
            "<clickhouse>\
                <profiles><default>\
                    <enable_time_time64_type>1</enable_time_time64_type>\
                </default><no_time64>\
                    <enable_time_time64_type>0</enable_time_time64_type>\
                </no_time64></profiles>\
                <users><default>\
                    <password></password>\
                    <networks><ip>::/0</ip></networks>\
                    <profile>default</profile>\
                    <quota>default</quota>\
                    <access_management>1</access_management>\
                </default><no_time64>\
                    <password></password>\
                    <networks><ip>::/0</ip></networks>\
                    <profile>no_time64</profile>\
                    <quota>default</quota>\
                </no_time64></users>\
                <quotas><default/></quotas>\
            </clickhouse>",
        )?;
        let child = Command::new("clickhouse")
            .args([
                "server",
                "--",
                &format!("--tcp_port={tcp_port}"),
                &format!("--http_port={http_port}"),
                &format!("--interserver_http_port={}", http_port + 1),
                "--mysql_port=",
                "--postgresql_port=",
                "--grpc_port=",
                "--listen_host=127.0.0.1",
                &format!("--path={}/", data_dir.display()),
                &format!("--logger.log={}/server.log", log_dir.display()),
                &format!("--logger.errorlog={}/error.log", log_dir.display()),
                "--logger.level=warning",
                &format!("--users_config={}", users_xml.display()),
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .context("spawn clickhouse server")?;
        let s = Self {
            child,
            port: tcp_port,
            http_port,
            tmp,
        };
        s.wait_for_listen(Duration::from_secs(60))?;
        Ok(s)
    }

    fn wait_for_listen(&self, deadline: Duration) -> Result<()> {
        let start = Instant::now();
        let addr = format!("127.0.0.1:{}", self.port);
        while start.elapsed() < deadline {
            if TcpStream::connect_timeout(&addr.parse().unwrap(), Duration::from_millis(200))
                .is_ok()
                && self.query("SELECT 1").is_ok()
            {
                return Ok(());
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        bail!("clickhouse server failed to accept queries within {deadline:?}");
    }

    /// Over HTTP, since each `clickhouse client` spawn loads the binary's
    /// symbol index, costing ~40 ms of CPU. HTTP/1.0 so the server closes
    /// after an unchunked body. Default output format is TabSeparated, as with
    /// `clickhouse client --query`
    pub fn query(&self, sql: &str) -> Result<String> {
        let mut s =
            TcpStream::connect(("127.0.0.1", self.http_port)).context("connect clickhouse http")?;
        write!(
            s,
            "POST / HTTP/1.0\r\nContent-Length: {}\r\n\r\n{sql}",
            sql.len()
        )?;
        let mut resp = String::new();
        s.read_to_string(&mut resp)
            .context("read clickhouse http")?;
        let (head, body) = resp.split_once("\r\n\r\n").unwrap_or((&resp, ""));
        if !head.starts_with("HTTP/1.0 200") {
            bail!("clickhouse query failed: {sql} ({})", body.trim());
        }
        Ok(body.trim().to_string())
    }
}

impl Drop for ChServer {
    fn drop(&mut self) {
        let _ = self.query("SYSTEM SHUTDOWN");
        for _ in 0..50 {
            match self.child.try_wait() {
                Ok(Some(_)) => return,
                Ok(None) => std::thread::sleep(Duration::from_millis(100)),
                Err(_) => break,
            }
        }
        let pgid = self.child.id() as i32;
        let _ = Command::new("kill")
            .args(["-KILL", &format!("-{pgid}")])
            .stderr(Stdio::null())
            .status();
        let _ = self.child.wait();
    }
}

// ---------------------------------------------------------------------------
// Bootstrap orchestrator. Returns the source + shadow pair + the
// `ShadowStreamState` the walsender listener is hosting.
// ---------------------------------------------------------------------------

pub struct BootstrappedClusters {
    pub source: ClusterGuard,
    pub shadow: ClusterGuard,
    pub shadow_filter_dir: PathBuf,
}

/// A started cluster, stopped when the test lets go of it. Nothing else asks
/// the postmaster to exit, so without this the tempdir is unlinked under a
/// live one, and the bridge worker's gcov profile, written only at a clean
/// backend exit, is lost with it
pub struct ClusterGuard(Shadow);

impl std::ops::Deref for ClusterGuard {
    type Target = Shadow;

    fn deref(&self) -> &Shadow {
        &self.0
    }
}

impl Drop for ClusterGuard {
    fn drop(&mut self) {
        let _ = self.0.stop();
    }
}

/// Build tree holding `walshadow.so`, fed to shadow as `dynamic_library_path`.
/// Shadow preloads the bridge worker, so an unbuilt module is a failure, not a
/// reason to skip
pub fn pgext_dir() -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("pgext");
    assert!(
        dir.join("walshadow.so").is_file(),
        "pgext/walshadow.so missing, run `make -C pgext`"
    );
    dir
}

pub async fn bootstrap_clusters(
    tmp: &tempfile::TempDir,
    schema_sql: &str,
    source_port: u16,
    shadow_port: u16,
    walsender_port: u16,
) -> (
    BootstrappedClusters,
    Arc<Mutex<walshadow::shadow_stream::ShadowStreamState>>,
) {
    bootstrap_clusters_inner(
        tmp,
        schema_sql,
        source_port,
        shadow_port,
        walsender_port,
        true,
    )
    .await
}

/// Same, plus the preloaded bridge worker on shadow. Reach its socket through
/// [`Shadow::bridge_socket`].
pub async fn bootstrap_clusters_with_bridge(
    tmp: &tempfile::TempDir,
    schema_sql: &str,
    source_port: u16,
    shadow_port: u16,
    walsender_port: u16,
) -> (
    BootstrappedClusters,
    Arc<Mutex<walshadow::shadow_stream::ShadowStreamState>>,
) {
    bootstrap_clusters_inner(
        tmp,
        schema_sql,
        source_port,
        shadow_port,
        walsender_port,
        true,
    )
    .await
}

async fn bootstrap_clusters_inner(
    tmp: &tempfile::TempDir,
    schema_sql: &str,
    source_port: u16,
    shadow_port: u16,
    walsender_port: u16,
    with_bridge: bool,
) -> (
    BootstrappedClusters,
    Arc<Mutex<walshadow::shadow_stream::ShadowStreamState>>,
) {
    let source = make_pg(tmp, "source", source_port);
    source.initdb().expect("initdb source");
    source.write_base_conf().expect("source base conf");
    append_source_conf(&source);
    source.start().expect("start source");

    source
        .apply_schema_dump(schema_sql)
        .expect("bootstrap source schema");

    let shadow_data = tmp.path().join("shadow-data");
    pg_basebackup(&source, &shadow_data).expect("pg_basebackup source → shadow");

    // No rotate here: the backup ends on a segment boundary and the clone
    // resumes at the next segment. A rotate past a segment holding
    // post-backup writes (a hint-bit FPI, say) moves the head, and with it
    // this walsender's seed, one segment on, so the standby never gets the
    // segment it asks for and PANICs on the hole
    let shadow_filter_dir = tmp.path().join("filtered");
    fs::create_dir_all(&shadow_filter_dir).unwrap();
    let shadow_sock = tmp.path().join("shadow-sock");
    fs::create_dir_all(&shadow_sock).unwrap();
    rewrite_for_shadow(&shadow_data, shadow_port, &shadow_sock).expect("retarget conf");
    enable_recovery(&shadow_data, &shadow_filter_dir, walsender_port)
        .expect("standby.signal + restore_command");

    let sysid = source
        .psql_one("SELECT system_identifier::text FROM pg_control_system()")
        .expect("read source sysid");
    let xlogpos_str = source
        .psql_one("SELECT pg_current_wal_lsn()::text")
        .expect("read source xlogpos");
    let xlogpos = walshadow::pg::parse_pg_lsn(&xlogpos_str).expect("parse xlogpos");
    let aligned = WalStream::align_down(xlogpos, WAL_SEG_SIZE);
    let shadow_stream_state = Arc::new(Mutex::new(
        walshadow::shadow_stream::ShadowStreamState::new(1, sysid, aligned, 64 * 1024 * 1024),
    ));
    let walsender_task = walshadow::shadow_stream::spawn_listener(
        walshadow::shadow_stream::WalSenderAddr::Tcp(
            format!("127.0.0.1:{walsender_port}").parse().unwrap(),
        ),
        shadow_stream_state.clone(),
        Duration::from_millis(5),
    )
    .await
    .expect("spawn walsender");
    walsender_task.detach();

    let mut shadow_cfg = ShadowConfig::new(shadow_data.clone(), shadow_filter_dir.clone());
    shadow_cfg.port = shadow_port;
    shadow_cfg.socket_dir = shadow_sock.clone();
    shadow_cfg.ctl_timeout = Duration::from_secs(60);
    if with_bridge {
        let mut bridge = walshadow::shadow::BridgeConf::in_dir(&shadow_sock);
        bridge.library_dir = Some(pgext_dir());
        // basebackup-cloned conf, so append rather than materialize
        let conf = shadow_data.join("postgresql.conf");
        fs::OpenOptions::new()
            .append(true)
            .open(&conf)
            .expect("open shadow conf")
            .write_all(bridge.conf_text(&shadow_cfg.dbname).as_bytes())
            .expect("append bridge conf");
        shadow_cfg.bridge = Some(bridge);
    }
    let shadow = Shadow::new(shadow_cfg);
    if let Err(e) = shadow.start() {
        let log = fs::read_to_string(shadow_data.join("startup.log"))
            .unwrap_or_else(|_| "<no startup.log>".into());
        panic!("start shadow standby failed: {e}\nstartup.log:\n{log}");
    }
    assert!(
        shadow.is_in_recovery().expect("probe in-recovery"),
        "shadow must boot into recovery from the basebackup + standby.signal",
    );

    (
        BootstrappedClusters {
            source: ClusterGuard(source),
            shadow: ClusterGuard(shadow),
            shadow_filter_dir,
        },
        shadow_stream_state,
    )
}

// ---------------------------------------------------------------------------
// Pipeline builder + pump loop. `build_pipeline` wires SourceFeed →
// WalStream → the parallel decode+insert pipeline (`src/pipeline`:
// reorder → decode pool → batcher → inserter pool, the same wiring
// `bin/stream/session.rs` stands up behind `--ch-config`) → DirSegmentSink against
// a pre-bootstrapped PG pair + CH server. `pump_segments` runs the inner
// loop until `segments_needed` segments ship or `deadline` elapses; tests
// then `pipeline.shutdown().await` to drain the tail before asserting CH
// state (the tail batches, so rows aren't durable until the drain).
// ---------------------------------------------------------------------------

pub struct TableMappingSpec {
    pub source_table: RelName,
    pub target_table: TableTarget,
    pub columns: Vec<ColumnMapping>,
}

pub struct BuildPipelineArgs<'a> {
    pub tmp: &'a tempfile::TempDir,
    pub source: &'a Shadow,
    pub shadow: &'a Shadow,
    pub shadow_filter_dir: &'a Path,
    pub shadow_stream_state: Arc<Mutex<walshadow::shadow_stream::ShadowStreamState>>,
    pub ch_database: &'a str,
    pub ch_tcp_port: u16,
    pub mappings: Vec<TableMappingSpec>,
    pub app_name: &'a str,
    /// DDL replication — when set, the pipeline wires a CH DDL applicator on a
    /// second TCP connection + subscribes the decoder to the catalog's
    /// schema-event channel. Auto-create namespaces flagged in
    /// `namespaces` get `CREATE TABLE` on first sight; per-table
    /// mappings still win as overrides.
    pub ddl: Option<DdlPipelineArgs>,
}

#[derive(Default)]
pub struct DdlPipelineArgs {
    pub namespaces: foldhash::HashMap<String, NamespaceMapping>,
    pub drop_table_strategy: Option<DropTableStrategy>,
    /// Source-PG schema holding the `config_*` runtime-config overlay tables
    /// (TOML `[runtime_config] schema`). `Some` diverts their heap writes into
    /// `ConfigEvent`s (never CH) and enables per-table opt-in dispatch —
    /// same wiring `bin/stream/session.rs` stands up when the schema is configured.
    /// Install the tables on source via `sql/runtime_config_install.sql`
    /// inside the bootstrap `schema_sql`.
    pub config_schema: Option<String>,
    /// Database a cluster backup does not cover, so backup loads refuse
    pub non_primary: bool,
}

// ---------------------------------------------------------------------------
// `build_pipeline` wires the feed/catalog bootstrap and the `src/pipeline`
// fan-out (decode pool → batcher → inserter pool, reorder coordinator) — the
// same wiring `bin/stream/session.rs` stands up behind `--ch-config`.
//
// `TRUNCATE` rides the reorder barrier as a `HeapOp::Truncate` heap and so
// needs no extra wiring (the applicator is always built below). Schema-
// evolution DDL (ALTER/CREATE/DROP) flows as reorder `ordered_events`, which
// only surface when the decoder is subscribed to the catalog's schema-event
// channel — so `ddl: Some(..)` wires that subscription + the pg_class delete
// epoch + baseline seeding. `ddl: None` leaves the DML-only path untouched.
// ---------------------------------------------------------------------------

/// Stands in for the COPY backfiller when no runtime config schema is set:
/// opt-ins stream from their opt-in LSN only
struct NoBackfill;

#[async_trait::async_trait]
impl walshadow::opt_in::Backfiller for NoBackfill {
    async fn note_opt_in(
        self: Arc<Self>,
        _: Arc<walshadow::schema::RelDescriptor>,
        _: walshadow::mapping::InitialLoadMode,
        _: u64,
    ) {
    }

    async fn note_opt_out(&self, _: &walshadow::schema::RelName) {}

    fn refuses(&self, _: walshadow::mapping::InitialLoadMode) -> Option<&'static str> {
        None
    }
}

/// Record-sink chain feeding the parallel pipeline: `metrics → decoder
/// (heaps → xact buffer) → reorder (commit → dispatch to decode pool)`.
/// Clone of `bin/stream/sinks.rs`'s `DaemonSinks` with the reorder coordinator
/// as the drain half.
pub struct PipelineSinks {
    pub metrics: MetricsRecordSink,
    pub decoder: BufferingDecoderSink,
    pub reorder: ReorderSink,
    /// Descriptor capture at catalog boundaries. The daemon runs it inside
    /// the boundary hold; the synchronous harness has no gate, so
    /// [`wait_for_replay`] stands in before capturing (nothing past the
    /// commit has been pumped yet — serial record cadence)
    pub capture: walshadow::catalog_capture::CaptureSet,
    pub bridge: Arc<Bridge>,
}

/// Poll bridge worker until shadow replay reaches `target`. Worker reads
/// replay position from shared memory, so polling never blocks behind a
/// catalog AccessExclusiveLock replay holds
async fn wait_for_replay(bridge: &Bridge, target: u64) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let lsn = bridge.replay_lsn().await?;
        if lsn != 0 && lsn >= target {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!("timed out waiting for shadow replay ≥ {target:#X}, last {lsn:#X}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

impl RecordSink for PipelineSinks {
    fn on_record<'a>(
        &'a mut self,
        record: &'a Record<'a>,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<(), SinkError>> + Send + 'a>,
    > {
        Box::pin(async move {
            if let Some(members) = &record.aborted_tree {
                self.capture.forget_aborted(members);
            }
            if let Some(info) = &record.boundary_info {
                if self.capture.admits(info, record.next_lsn) {
                    wait_for_replay(&self.bridge, record.next_lsn)
                        .await
                        .map_err(|e| SinkError::Other(format!("harness boundary wait: {e}")))?;
                    self.capture.count_hold(info, std::time::Duration::ZERO);
                    // Harness pump withholds successors while this runs
                    let parked = ParkedAt::assume_for_test(record.next_lsn);
                    self.capture
                        .capture_boundary(info, record.source_lsn, &parked)
                        .await?;
                } else if matches!(info.kind, BoundaryKind::Commit) {
                    // Save an empty batch without waiting, as daemon does
                    self.capture
                        .cover_unparked(info, record.source_lsn, record.next_lsn)
                        .await?;
                }
            }
            self.metrics.on_record(record).await?;
            self.decoder.on_record(record).await?;
            self.reorder.on_record(record).await?;
            Ok(())
        })
    }
}

pub struct Pipeline {
    pub feed: SourceFeed,
    pub stream: WalStream,
    pub sinks: PipelineSinks,
    pub segment_sink: DirSegmentSink,
    pub xact_buffer: Arc<Mutex<XactBuffer>>,
    pub chunk_buf: Vec<u8>,
    pub handle: PipelineHandle,
    pub ack: Arc<Monotone<EmitterAck>>,
    /// Persisted-resolved-floor stand-in gating deferred toast-mirror
    /// retires; the daemon's status loop advances it after each manifest
    /// persist, tests advance it explicitly. Seeds at the boot head, so
    /// retires queued by this run defer until a test advances it.
    pub resume_floor: Arc<Monotone<Floor>>,
    /// Same `EmitterStats` Arc the daemon exports to Prometheus; lets tests
    /// assert the parallel path keeps the emitter counters live.
    pub stats: Arc<EmitterStats>,
    /// Live descriptor-log handle: interval-semantics assertions against
    /// real captured history.
    pub desc_log: Arc<walshadow::desc_log::DescriptorLog>,
}

impl Pipeline {
    /// Drop the sink chain (closing the reorder coordinator's job + row
    /// channels) and await the drain cascade: decoders finish → batcher
    /// final-flushes → inserters drain to `EndOfStream` → ack collector
    /// exits. Surfaces any pipeline-fatal error.
    pub async fn shutdown(self) -> std::result::Result<(), String> {
        let Pipeline { sinks, handle, .. } = self;
        drop(sinks);
        handle.join().await
    }
}

/// Resource caps tests shrink to reach spill and admission-wait paths
/// without a large workload
#[derive(Default)]
pub struct PipelineKnobs {
    pub xact_buffer_max: Option<usize>,
    /// Replaces the pool `build_budget` sizes from the emitter config
    pub budget: Option<walshadow::budget::MemoryBudget>,
}

pub async fn build_pipeline(args: BuildPipelineArgs<'_>) -> Pipeline {
    build_pipeline_inner(args, |_| {}, None, PipelineKnobs::default()).await
}

/// `build_pipeline` with final say over the emitter config (eg `[toast]`
/// mode); `tune` runs after mappings + DDL overrides are folded in, before
/// anything reads the config.
pub async fn build_pipeline_with(
    args: BuildPipelineArgs<'_>,
    tune: impl FnOnce(&mut EmitterConfig),
) -> Pipeline {
    build_pipeline_inner(args, tune, None, PipelineKnobs::default()).await
}

/// `build_pipeline_with` under shrunken resource caps
pub async fn build_pipeline_knobs(
    args: BuildPipelineArgs<'_>,
    tune: impl FnOnce(&mut EmitterConfig),
    knobs: PipelineKnobs,
) -> Pipeline {
    build_pipeline_inner(args, tune, None, knobs).await
}

/// `build_pipeline` with the oracle wired in, so oracle-routed columns convert
/// to Native through the shadow's `walshadow` module (architecture/values.md),
/// and with final say over the emitter config — `[toast] mode = "shadow"`
/// wants both, since it reads values through the oracle's bridge
pub async fn build_pipeline_tuned(
    args: BuildPipelineArgs<'_>,
    tune: impl FnOnce(&mut EmitterConfig),
    oracle: Option<Arc<walshadow::oracle::Oracle>>,
) -> Pipeline {
    build_pipeline_inner(args, tune, oracle, PipelineKnobs::default()).await
}

async fn build_pipeline_inner(
    args: BuildPipelineArgs<'_>,
    tune: impl FnOnce(&mut EmitterConfig),
    oracle: Option<Arc<walshadow::oracle::Oracle>>,
    knobs: PipelineKnobs,
) -> Pipeline {
    let BuildPipelineArgs {
        tmp,
        source,
        shadow,
        shadow_filter_dir,
        shadow_stream_state,
        ch_database,
        ch_tcp_port,
        mappings,
        app_name,
        ddl,
    } = args;
    let pgcfg = pg_cfg(source, app_name);
    let mut feed = SourceFeed::connect(&pgcfg)
        .await
        .expect("source feed connect")
        .with_status_interval(Duration::from_millis(500));
    let ident = feed.identify_system().await.expect("IDENTIFY_SYSTEM");
    let aligned = WalStream::align_down(ident.xlogpos, WAL_SEG_SIZE);
    let mut stream = WalStream::builder(ident.timeline, WAL_SEG_SIZE, Pos::new(aligned)).unwrap();
    stream.set_bytes_sink(Box::new(walshadow::shadow_stream::ShadowStreamSink::new(
        shadow_stream_state,
    )));

    {
        let sql_client = feed.sql_client().await.expect("sidecar sql client");
        stream
            .filter_mut()
            .tracker_mut()
            .seed_from_source(sql_client)
            .await
            .expect("seed_from_source");
        stream
            .filter_mut()
            .seed_observed_from_source(sql_client)
            .await
            .expect("seed observed-from xid");
    }

    let shadow_conninfo = socket_conninfo(
        shadow.config().socket_dir.to_str().unwrap(),
        shadow.config().port,
        "postgres",
        "postgres",
    );
    let bridge_path = shadow.bridge_socket().expect("bridge configured");
    let bridge = Arc::new(
        walshadow::bridge::connect_with_budget(bridge_path, 1, Duration::from_secs(60))
            .await
            .unwrap_or_else(|e| panic!("bridge connect on {}: {e}", bridge_path.display())),
    );
    let catalog = ShadowCatalog::connect(&shadow_conninfo, bridge.clone())
        .await
        .expect("connect shadow catalog");
    let catalog = Arc::new(Mutex::new(catalog));

    feed.start_physical_replication(None, aligned, ident.timeline)
        .await
        .expect("START_REPLICATION");

    let spill_dir = tmp.path().join("spill");
    fs::create_dir_all(&spill_dir).unwrap();
    let mut xact_buf_cfg = XactBufferConfig::new(walshadow::fs::scratch_dir(&spill_dir));
    if let Some(max) = knobs.xact_buffer_max {
        xact_buf_cfg.xact_buffer_max = max;
    }
    let xact_buffer = XactBuffer::new(xact_buf_cfg).expect("xact buffer");
    let xact_buffer = Arc::new(Mutex::new(xact_buffer));

    let mut emitter_cfg = EmitterConfig {
        conn: InstanceConfig {
            host: "127.0.0.1".into(),
            port: ch_tcp_port,
            database: ch_database.into(),
            ..Default::default()
        },
        compression: CompressionChoice::Lz4,
        ..Default::default()
    };
    for spec in mappings {
        emitter_cfg.tables.insert(
            spec.source_table,
            TableMapping {
                target: spec.target_table,
                columns: spec.columns,
                tees: Vec::new(),
            },
        );
    }

    // DDL wiring (mirrors bin/stream/session.rs --ch-config): fold namespace /
    // drop-strategy overrides into the emitter config *before* the
    // applicator reads it. Schema events come solely from descriptor
    // capture at catalog boundaries.
    if let Some(d) = ddl.as_ref() {
        emitter_cfg.namespaces = d.namespaces.clone();
        if let Some(s) = d.drop_table_strategy {
            emitter_cfg.drop_table_strategy = s;
        }
    }

    // Descriptor log + capture (mirrors bin/stream/source_db.rs): seed the baseline
    // snapshot at the boot head, capture at boundaries thereafter.
    let shadow_db_oid = catalog
        .lock()
        .await
        .current_database_oid()
        .await
        .expect("shadow db oid");
    stream.filter_mut().set_target_db(shadow_db_oid);
    let smgr_markers = stream.filter().smgr_markers();
    let desc_log = Arc::new(
        walshadow::desc_log::DescriptorLog::open(
            &spill_dir,
            walshadow::desc_log::DescLogIdentity {
                pg_major: (feed.server_version_num() / 10000) as u32,
                system_id: ident.system_id.to_string(),
                timeline: ident.timeline,
                db_oid: shadow_db_oid,
                wal_seg_size: WAL_SEG_SIZE as u32,
            },
        )
        .await
        .expect("open descriptor log"),
    );
    if desc_log.is_empty() {
        let (replay_lsn, descs) = catalog
            .lock()
            .await
            .fetch_all_descriptors()
            .await
            .expect("descriptor log boot seed");
        let covered_through = ident.xlogpos.max(replay_lsn);
        let entries = descs
            .into_iter()
            .map(|d| {
                Arc::new(walshadow::desc_log::LogEntry {
                    valid_from: aligned,
                    oid: d.oid,
                    rfn: d.rfn,
                    value: walshadow::desc_log::LogValue::Present(Arc::new(d)),
                })
            })
            .collect();
        desc_log
            .seed(
                walshadow::desc_log::BatchRecord {
                    captured_at: covered_through,
                    commit_lsn: 0,
                    observations: Vec::new(),
                    ambiguities: Vec::new(),
                    entries,
                },
                covered_through,
            )
            .await
            .expect("seed descriptor log");
    }

    tune(&mut emitter_cfg);
    // Stand in for bootstrap, which seeds eligibility from the source catalog
    // and persists it for the next boot to load. No harness runs bootstrap, so
    // take what shadow already holds, then persist on the same path
    if emitter_cfg.toast.mode.is_shadow() {
        let rels = walshadow::backfill::pg_path::user_relation_filenodes(
            &shadow.config().data_dir,
            shadow_db_oid,
        )
        .await
        .expect("list shadow relations");
        stream.filter_mut().keep_user_rels(rels, 0);
        stream
            .filter_mut()
            .persist_shadow_rels(&shadow.config().data_dir)
            .await
            .expect("persist shadow replay eligibility");
    }
    let pending_catalog = Arc::new(walshadow::pending::PendingCatalog::default());

    // SIGHUP-reloadable mapping shared by the DDL applicator + decode pool.
    let mapping = walshadow::mapping::mapping_handle(emitter_cfg.tables.clone());
    // Resolver seeds the DDL applicator's live config layers and takes the
    // runtime-config WAL apply (harness injects no config writes, so it stays
    // at the boot snapshot). No SIGHUP task here.
    let (config_resolver, config_rx) = walshadow::config::ConfigResolver::new(
        &emitter_cfg,
        walshadow::config::CliOverrides::default(),
        None,
        toml::Table::new(),
        mapping.clone(),
        walshadow::config::ResolverBoot {
            shadow_toast: stream.filter().shadow_rels().map(|rels| rels.held()),
            ..Default::default()
        },
    );
    let stream = stream.start();
    let ddl_cfg = DdlConfig::from_resolved(
        &config_rx.borrow(),
        walshadow::ch_ddl::DdlBoot::from_emitter(&emitter_cfg),
    );
    let dest =
        walshadow::config::DestEmitter::new(Arc::new(emitter_cfg.clone()), Some(config_rx.clone()));
    let applicator = DdlApplicator::new(dest.clone(), ddl_cfg, mapping.clone(), config_rx.clone())
        .await
        .expect("ddl applicator init")
        .with_resolver(config_resolver.clone())
        .with_oracle(oracle.clone());
    let stats = Arc::new(EmitterStats::default());
    let emitter_ack = Arc::new(Monotone::<EmitterAck>::default());
    // Aligned boot head stands in for the daemon's resolved floor (a
    // rebuilt harness re-reads from the segment start, like a daemon
    // restart): retires queued by this run defer until a test advances
    // the floor; ledger entries below a prior run's segment are due and
    // retire in the boot flush below.
    let resume_floor = Arc::new(Monotone::<Floor>::new(Pos::new(WalStream::align_down(
        ident.xlogpos,
        WAL_SEG_SIZE,
    ))));
    let system_id = ident.system_id;
    let retires = walshadow::toast_retire::RetireLedger::load(&spill_dir, system_id)
        .await
        .expect("load toast retire ledger");
    let pending_rows = walshadow::visibility_pending::PendingLedger::load(&spill_dir, system_id)
        .await
        .expect("load pending visibility ledger")
        .shared();
    // COPY backfiller (`initial_load='copy'` opt-ins): own source SQL session +
    // CH tail per backfill, resume ledger beside the spill dir (mirrors
    // bin/stream/runtime_cfg.rs when `[runtime_config] schema` is set).
    let insert_gate = Arc::new(walshadow::ch::InsertGate::default());
    let backfiller: Option<Arc<dyn walshadow::opt_in::Backfiller>> =
        if ddl.as_ref().is_some_and(|d| d.config_schema.is_some()) {
            Some(Arc::new(
                walshadow::copy_backfill::CopyBackfiller::new(
                    pgcfg.clone(),
                    dest.clone(),
                    insert_gate.clone(),
                    None,
                    mapping.clone(),
                    stats.clone(),
                    Arc::default(),
                    catalog.clone(),
                    desc_log.clone(),
                    &spill_dir,
                    Some(config_rx.clone()),
                    tokio::sync::watch::channel(Arc::new(
                        walshadow::timeline::TimelineHistory::root(1),
                    ))
                    .1,
                    None,
                    oracle.clone(),
                    (feed.server_version_num() / 10000) as u32,
                    system_id,
                    pending_rows.clone(),
                    walshadow::task_scope::TaskScope::default(),
                )
                .await
                .expect("load backfill ledger")
                .with_backup_loads(!ddl.as_ref().is_some_and(|d| d.non_primary)),
            ))
        } else {
            None
        };
    let source_db = Arc::new(walshadow::source_db::SourceDb {
        name: pgcfg.database.clone(),
        oid: shadow_db_oid,
        bridge: bridge.clone(),
        catalog: catalog.clone(),
        desc_log: desc_log.clone(),
        emitter: Arc::new(emitter_cfg.clone()),
        dest: dest.clone(),
        mapping,
        resolver: Some(config_resolver.clone()),
        config_rx: Some(config_rx.clone()),
    });
    let pcfg = PipelineConfig {
        emitter: emitter_cfg,
        decoder_pool_size: 2,
        inserter_pool_size: 2,
        dbs: Arc::new(walshadow::source_db::SourceDbs::single(source_db)),
        oracle,
        ddl: [(
            shadow_db_oid,
            walshadow::pipeline::reorder::DbDdl {
                applicator,
                backfiller: backfiller.unwrap_or_else(|| Arc::new(NoBackfill)),
                resolver: config_resolver.clone(),
            },
        )]
        .into_iter()
        .collect(),
        tail: TailKind::ClickHouse,
        buffer: xact_buffer.clone(),
        subxact_tracker: Arc::new(Mutex::new(SubxactTracker::new())),
        pending: pending_catalog.clone(),
        stats: stats.clone(),
        span_registry: None,
        retires,
        pending_rows,
        resume_floor: resume_floor.clone(),
        budget: knobs.budget,
        toastdb: None,
        insert_gate,
    };
    let (booting, handle) = pcfg
        .spawn(emitter_ack.clone())
        .await
        .expect("spawn decode+insert pipeline");
    let reorder = booting
        .boot(
            &shadow.config().data_dir,
            desc_log.active_present_at(ident.xlogpos),
            ident.xlogpos,
        )
        .await
        .expect("boot reorder sink");

    let mut decoder = BufferingDecoderSink::new(
        walshadow::desc_log::DescriptorLogs::single(desc_log.clone()),
        xact_buffer.clone(),
    );
    if let Some(schema) = ddl.as_ref().and_then(|d| d.config_schema.as_deref()) {
        decoder = decoder.with_config_schema(Arc::from(schema));
    }
    let mut capture = walshadow::catalog_capture::CaptureSet::default();
    capture.insert(
        shadow_db_oid,
        walshadow::catalog_capture::CatalogCapture::new(
            desc_log.clone(),
            catalog.clone(),
            xact_buffer.clone(),
            smgr_markers,
            pending_catalog.clone(),
        ),
    );
    let sinks = PipelineSinks {
        metrics: MetricsRecordSink::default(),
        decoder,
        reorder,
        capture,
        bridge,
    };
    let segment_sink =
        DirSegmentSink::new(shadow_filter_dir.to_path_buf()).expect("open shadow filter dir");
    let chunk_buf = Vec::with_capacity(64 * 1024);

    Pipeline {
        feed,
        stream,
        sinks,
        segment_sink,
        xact_buffer,
        chunk_buf,
        handle,
        ack: emitter_ack,
        resume_floor,
        stats,
        desc_log,
    }
}

/// Drive the WAL pump against the raw feed/stream/sink trio until
/// `segments_needed` segments have shipped or `deadline` elapses.
/// Returns the count shipped. Generic over the record sink so the
/// [`Pipeline`] drive and the bootstrap drills reuse one loop.
pub async fn pump_until<S: RecordSink + Send>(
    feed: &mut SourceFeed,
    stream: &mut WalStream,
    record_sink: &mut S,
    segment_sink: &mut DirSegmentSink,
    chunk_buf: &mut Vec<u8>,
    segments_needed: u64,
    deadline: Duration,
) -> u64 {
    pump_until_res(
        feed,
        stream,
        record_sink,
        segment_sink,
        chunk_buf,
        segments_needed,
        deadline,
    )
    .await
    .expect("push")
}

/// `pump_until` surfacing a sink error instead of panicking, for drills
/// asserting a fail-closed path (fence, unmodelled op)
pub async fn pump_until_res<S: RecordSink + Send>(
    feed: &mut SourceFeed,
    stream: &mut WalStream,
    record_sink: &mut S,
    segment_sink: &mut DirSegmentSink,
    chunk_buf: &mut Vec<u8>,
    segments_needed: u64,
    deadline: Duration,
) -> std::result::Result<u64, String> {
    let end = Instant::now() + deadline;
    let mut segments_shipped = 0u64;
    let mut prev = stream.dispatched_lsn();
    while segments_shipped < segments_needed && Instant::now() < end {
        let apply_lsn = stream.dispatched_lsn();
        let next = tokio::time::timeout(
            Duration::from_secs(2),
            feed.next_event(StandbyStatus::collapsed(apply_lsn), chunk_buf),
        )
        .await;
        let chunk = match next {
            Ok(Ok(SourceEvent::Wal(c))) => c,
            Ok(Ok(_)) => break, // timeline end or source shutdown
            Ok(Err(e)) => panic!("source feed: {e:#}"),
            Err(_) => continue,
        };
        stream
            .push(chunk.start_lsn, chunk.data, record_sink, segment_sink)
            .await
            .map_err(|e| format!("{e:#}"))?;
        let now = stream.dispatched_lsn();
        if now != prev {
            segments_shipped += (now - prev) / WAL_SEG_SIZE;
            prev = now;
        }
    }
    Ok(segments_shipped)
}

/// Drive the WAL pump until `segments_needed` segments have shipped or
/// `deadline` elapses. Returns the count shipped.
pub async fn pump_segments(
    pipeline: &mut Pipeline,
    segments_needed: u64,
    deadline: Duration,
) -> u64 {
    pump_until(
        &mut pipeline.feed,
        &mut pipeline.stream,
        &mut pipeline.sinks,
        &mut pipeline.segment_sink,
        &mut pipeline.chunk_buf,
        segments_needed,
        deadline,
    )
    .await
}

/// `pump_segments` surfacing the sink error a fail-closed path raises
pub async fn pump_segments_res(
    pipeline: &mut Pipeline,
    segments_needed: u64,
    deadline: Duration,
) -> std::result::Result<u64, String> {
    pump_until_res(
        &mut pipeline.feed,
        &mut pipeline.stream,
        &mut pipeline.sinks,
        &mut pipeline.segment_sink,
        &mut pipeline.chunk_buf,
        segments_needed,
        deadline,
    )
    .await
}

/// [`pump_segments`] that joins chunks arriving back to back into one push,
/// so lookahead sees a finished workload's WAL at once
pub async fn pump_coalesced(
    pipeline: &mut Pipeline,
    segments_needed: u64,
    deadline: Duration,
) -> u64 {
    let end = Instant::now() + deadline;
    let mut shipped = 0u64;
    let mut prev = pipeline.stream.dispatched_lsn();
    let mut held: Option<(u64, Vec<u8>)> = None;
    while shipped < segments_needed && Instant::now() < end {
        let apply_lsn = pipeline.stream.dispatched_lsn();
        let quiet = if held.is_some() {
            Duration::from_millis(300)
        } else {
            Duration::from_secs(2)
        };
        let next = tokio::time::timeout(
            quiet,
            pipeline
                .feed
                .next_event(StandbyStatus::collapsed(apply_lsn), &mut pipeline.chunk_buf),
        )
        .await;
        match next {
            Ok(Ok(SourceEvent::Wal(c))) => match &mut held {
                Some((start, buf)) if *start + buf.len() as u64 == c.start_lsn => {
                    buf.extend_from_slice(c.data);
                    continue;
                }
                Some(_) => panic!("source feed skipped bytes at {:#X}", c.start_lsn),
                None => {
                    held = Some((c.start_lsn, c.data.to_vec()));
                    continue;
                }
            },
            Ok(Ok(_)) => break,
            Ok(Err(e)) => panic!("source feed: {e:#}"),
            Err(_) => {}
        }
        if let Some((start, buf)) = held.take() {
            pipeline
                .stream
                .push(start, &buf, &mut pipeline.sinks, &mut pipeline.segment_sink)
                .await
                .expect("push coalesced WAL");
        }
        let now = pipeline.stream.dispatched_lsn();
        shipped += (now - prev) / WAL_SEG_SIZE;
        prev = now;
    }
    shipped
}

/// psql session holding a transaction open across a pipeline restart;
/// statements execute as lines arrive on stdin
pub struct TxnSession {
    child: std::process::Child,
}

impl TxnSession {
    pub fn open(source: &Shadow) -> Self {
        let child = Command::new("psql")
            .args([
                "-h",
                source.config().socket_dir.to_str().unwrap(),
                "-p",
                &source.config().port.to_string(),
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                "-",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn psql");
        Self { child }
    }

    pub fn send(&mut self, sql: &str) {
        self.child
            .stdin
            .as_mut()
            .expect("stdin piped")
            .write_all(sql.as_bytes())
            .expect("write to held psql");
    }

    pub fn finish(mut self) {
        drop(self.child.stdin.take());
        let status = self.child.wait().expect("wait psql");
        assert!(status.success(), "held psql session failed: {status}");
    }
}

/// Poll until the held session ran its statement ending in `last` (session
/// parked idle in transaction) so its WAL precedes the upcoming segment switch
pub fn wait_idle_in_txn(source: &Shadow, last: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let probe = format!(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE state = 'idle in transaction' AND query LIKE '%{last}'"
    );
    loop {
        let n = source.psql_one(&probe).expect("poll pg_stat_activity");
        if n.trim() == "1" {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "open txn never appeared"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Poll `sql` until it returns `want` or the deadline passes (commit drains
/// land asynchronously after a segment ships).
pub async fn wait_query(ch: &ChServer, sql: &str, want: &str, what: &str) {
    poll_query(ch, sql, want, what, None).await
}

/// [`wait_query`] over TOAST mirror tables, flushing pending mirror rows each
/// poll as daemon does before publishing a checkpoint
pub async fn wait_mirror(pipeline: &Pipeline, ch: &ChServer, sql: &str, want: &str, what: &str) {
    let toast = pipeline.sinks.reorder.planning_resolver();
    poll_query(ch, sql, want, what, Some(&toast)).await
}

async fn poll_query(
    ch: &ChServer,
    sql: &str,
    want: &str,
    what: &str,
    toast: Option<&walshadow::toast::ToastResolver>,
) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(toast) = toast {
            toast.flush_mirror().await.expect("flush TOAST mirror");
        }
        let got = ch.query(sql).unwrap_or_else(|_| "<query failed>".into());
        if got == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what}: want {want:?}, last {got:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Pipe multi-line SQL through one delayed psql session, preserving explicit transactions
pub fn spawn_txn(source: &Shadow, body: &str) -> std::thread::JoinHandle<()> {
    let sock = source.config().socket_dir.clone();
    let port = source.config().port;
    let sql = body.to_owned();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        let mut child = Command::new("psql")
            .args([
                "-h",
                sock.to_str().unwrap(),
                "-p",
                &port.to_string(),
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                "-",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn psql");
        child
            .stdin
            .as_mut()
            .expect("stdin piped")
            .write_all(sql.as_bytes())
            .unwrap();
        let _ = child.wait();
    })
}

/// Driver thread that fires a sequence of `-c` statements at the source
/// after a brief delay, so the test's `pump_segments` is already
/// listening when commits land.
///
/// Each `&str` becomes its own `-c` argument; psql treats each as an
/// autocommit xact, ensuring the COMMIT record lands in the same
/// segment as its heap records.
pub fn spawn_workload(source: &Shadow, statements: Vec<String>) -> std::thread::JoinHandle<()> {
    spawn_workload_in_db(source, "postgres", statements)
}

/// [`spawn_workload`] against another database on the same cluster: WAL is
/// cluster-wide, so these records ride the followed database's stream
pub fn spawn_workload_in_db(
    source: &Shadow,
    dbname: &str,
    statements: Vec<String>,
) -> std::thread::JoinHandle<()> {
    let sock = source.config().socket_dir.clone();
    let port = source.config().port;
    let dbname = dbname.to_owned();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(200));
        let mut args: Vec<String> = vec![
            "-h".into(),
            sock.to_str().unwrap().to_string(),
            "-p".into(),
            port.to_string(),
            "-U".into(),
            "postgres".into(),
            "-d".into(),
            dbname,
            "-v".into(),
            "ON_ERROR_STOP=1".into(),
        ];
        for stmt in statements {
            args.push("-c".into());
            args.push(stmt);
        }
        let _ = Command::new("psql").args(&args).output();
    })
}

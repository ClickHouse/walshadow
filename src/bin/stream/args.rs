//! Daemon CLI surface and the CLI-over-TOML merge that feeds config
//! resolution.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use anyhow::Result;
use clap::Parser;
use walshadow::config::cli_over_toml;
use walshadow::emitter_config::{BootstrapMode, EmitterConfig};
use walshadow::mapping::DropTableStrategy;
use walshadow::retention::DEFAULT_RETENTION_BYTES;
use walshadow::schema::RelName;

use crate::bootstrap::paths_overlap;

/// `cli_over_toml` plus a ≥1 clamp for pool/batch sizes.
pub(crate) fn positive_usize(name: &str, cli: Option<usize>, toml: usize) -> usize {
    match cli_over_toml(cli, Some(toml)).unwrap_or(toml) {
        0 => {
            tracing::warn!(target: "walshadow::config", setting = name, "value below 1, using 1");
            1
        }
        n => n,
    }
}

/// `walshadow-stream init`: write a config from two connection URLs, so a
/// first run needs no TOML. Detected before daemon-arg parsing, same as `ctl`.
#[derive(Debug, Parser)]
#[command(
    name = "walshadow-stream init",
    version = walshadow::VERSION,
    about = "Probe source + destination, pick tables, write the config."
)]
pub(crate) struct InitArgs {
    /// Config to write; the daemon then runs with `--ch-config <path>`
    #[arg(
        long,
        env = "WALSHADOW_CH_CONFIG",
        default_value = "/etc/walshadow/ch-config.toml"
    )]
    pub(crate) config: PathBuf,
    #[arg(long, env = walshadow::init::PG_URL_ENV)]
    pub(crate) source_url: Option<String>,
    #[arg(long, env = walshadow::init::CH_URL_ENV)]
    pub(crate) ch_url: Option<String>,
    /// Replicate this table. Two words, schema then table; repeat per table
    #[arg(long, num_args = 2, value_names = ["SCHEMA", "TABLE"])]
    pub(crate) table: Vec<String>,
    /// Replicate every table that has a row key
    #[arg(long)]
    pub(crate) all_tables: bool,
    /// Restrict listing (and `--all-tables`) to one schema
    #[arg(long)]
    pub(crate) schema: Option<String>,
    /// Backfill of rows that pre-date the opt-in
    #[arg(long, default_value = "copy")]
    pub(crate) initial_load: String,
    /// Overwrite an existing config
    #[arg(long)]
    pub(crate) force: bool,
}

/// `walshadow-stream fail-closed`: inspect or clear the marker a
/// deterministic fail-closed stop leaves in the spill directory. Works on
/// the directory alone, with the daemon stopped
#[derive(Debug, Parser)]
#[command(
    name = "walshadow-stream fail-closed",
    version = walshadow::VERSION,
    about = "Show or clear the fail-closed marker that blocks daemon startup."
)]
pub(crate) struct FailClosedArgs {
    /// Spill directory the daemon runs with
    #[arg(long, global = true)]
    pub(crate) spill_dir: Option<PathBuf>,
    #[command(subcommand)]
    pub(crate) action: FailClosedAction,
}

#[derive(Debug, Clone, Copy, clap::Subcommand)]
pub(crate) enum FailClosedAction {
    /// Print the recorded verdict; exits 65 when one is present, 0 otherwise
    Show,
    /// Remove the marker so the next start resumes from the durable floor
    Clear,
}

impl InitArgs {
    pub(crate) fn into_opts(self) -> walshadow::init::InitOpts {
        walshadow::init::InitOpts {
            config: self.config,
            source_url: self.source_url,
            ch_url: self.ch_url,
            tables: self
                .table
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| RelName::new(&pair[0], &pair[1]))
                .collect(),
            all_tables: self.all_tables,
            namespace: self.schema,
            initial_load: self.initial_load,
            force: self.force,
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "walshadow-stream",
    version = walshadow::VERSION,
    about = "Stream + filter physical WAL from source PG."
)]
pub(crate) struct Args {
    /// Source connection as one URL, eg
    /// `postgres://user:password@host:5432/dbname?sslmode=require`. Wins
    /// over the discrete `--host` / `--port` / … flags, loses to
    /// `[source]` in `--ch-config`, same as they do
    #[arg(long, env = walshadow::init::PG_URL_ENV)]
    pub(crate) source_url: Option<String>,
    /// Destination as one URL, eg
    /// `clickhouse://user:password@host:9000/database`. Supplies `[ch]`
    /// when no config file does, which is what turns the emitter on
    #[arg(long, env = walshadow::init::CH_URL_ENV)]
    pub(crate) ch_url: Option<String>,
    /// `[source]` / `[ch]` decoded from the two URL flags once at startup,
    /// then merged over the discrete flags by [`cli_base`]
    #[arg(skip)]
    pub(crate) url_base: toml::Table,
    /// Source PG host (TCP) or unix socket directory (leading `/`)
    #[arg(long, default_value = "localhost")]
    pub(crate) host: String,
    #[arg(long, default_value_t = 5432)]
    pub(crate) port: u16,
    #[arg(long, default_value = "postgres")]
    pub(crate) user: String,
    #[arg(long, default_value = "postgres")]
    pub(crate) dbname: String,
    /// Optional cleartext password. Replication-mode auth supports
    /// trust / cleartext / SCRAM-SHA-256.
    #[arg(long)]
    pub(crate) password: Option<String>,
    /// SSL mode: `disable`, `allow`, `prefer`, `require`, `verify-ca`,
    /// `verify-full`. Skipped on unix sockets regardless. verify-ca /
    /// verify-full consult `PGSSLROOTCERT` (else webpki bundle) for the
    /// trust anchor, same contract as libpq.
    #[arg(long, default_value = "prefer")]
    pub(crate) sslmode: String,
    /// Where filtered segments + manifests land; shadow PG's
    /// `restore_command` reads from here
    #[arg(long)]
    pub(crate) out_dir: PathBuf,
    /// CLI override for the TOML's `[source] slot` (physical replication
    /// slot). Unset defers to config, which reloads live; set pins the name
    /// for this process. Unset in both = slotless.
    #[arg(long)]
    pub(crate) slot: Option<String>,
    /// Start LSN in `X/Y` hex form. Defaults to source's current
    /// `pg_current_wal_lsn` (per `IDENTIFY_SYSTEM`), aligned down to a
    /// segment boundary.
    #[arg(long, value_parser = walshadow::pg::parse_pg_lsn)]
    pub(crate) start_lsn: Option<u64>,
    #[arg(long, default_value_t = 10)]
    pub(crate) status_interval: u64,

    /// Concurrent archive fetches, each holding at most one WAL segment.
    /// Held bytes are not charged to `[memory] resident_payload_max`, which
    /// leaves only half the host for shadow and every unmetered allocation
    #[arg(long, default_value = "4", value_parser = clap::value_parser!(u16).range(1..=64))]
    pub(crate) archive_prefetch: u16,

    /// Reconnect to compatible shadow PostgreSQL and leave it running on exit
    #[arg(long, env = "WALSHADOW_KEEP_SHADOW_RUNNING")]
    pub(crate) keep_shadow_running: bool,

    /// On a deterministic fail-closed stop, or a start refused by the
    /// spill-dir marker, keep the metrics endpoint and control socket
    /// serving the verdict until SIGTERM instead of exiting at once. The
    /// exit status is the fail-closed one either way
    #[arg(long, env = "WALSHADOW_FAIL_CLOSED_HOLD")]
    pub(crate) fail_closed_hold: bool,

    /// Stop after this many segments shipped (smoke tests). Zero = forever.
    #[arg(long, default_value_t = 0)]
    pub(crate) max_segments: u64,
    /// Shadow PG unix socket directory. Reused as libpq `host=` since
    /// libpq treats a leading `/` as a socket dir.
    #[arg(long)]
    pub(crate) shadow_socket_dir: PathBuf,
    #[arg(long, default_value_t = 5432)]
    pub(crate) shadow_port: u16,
    #[arg(long, default_value = "postgres")]
    pub(crate) shadow_user: String,
    /// Deprecated and ignored: the shadow is a physical clone of the source
    /// cluster, so its catalog is resolved from the applied `[source] dbname`
    /// (which is `--dbname` when no config overrides it). Setting it warns.
    #[arg(long, hide = true)]
    pub(crate) shadow_dbname: Option<String>,
    /// Wall-clock budget for the initial connect against shadow PG.
    /// Reused by [`walshadow::shadow_catalog::with_transient_retry`] so a still-warming shadow
    /// doesn't fail the daemon on first boot.
    #[arg(long, default_value_t = 30)]
    pub(crate) shadow_connect_timeout: u64,
    /// Unix socket of the pgext bridge worker. On a daemon-owned shadow
    /// this also writes `shared_preload_libraries` and the
    /// `walshadow.*` GUCs into shadow's conf, so the worker starts.
    /// Defaults to `<shadow-socket-dir>/walshadow-bridge.sock`.
    #[arg(long)]
    pub(crate) bridge_socket: Option<PathBuf>,
    /// Directory holding `walshadow.so` when it isn't in PG's `$libdir`,
    /// ie a build tree instead of `make install`. Written as
    /// `dynamic_library_path`.
    #[arg(long)]
    pub(crate) bridge_lib_dir: Option<PathBuf>,
    /// Walsender bind address. Shadow's generated `primary_conninfo` names
    /// it before shadow starts, so port 0 is rejected
    #[arg(long)]
    pub(crate) walsender_bind: SocketAddr,
    /// Slow-client backpressure: bytes queued onto a shadow connection
    /// before the pump waits for it to drain. One still full after
    /// `SLOW_CLIENT_STALL` is dropped and falls back to `restore_command`.
    #[arg(long, default_value_t = 64 * 1024 * 1024)]
    pub(crate) walsender_slow_threshold: usize,
    /// Seconds the pump waits for shadow's walreceiver to attach before
    /// processing records. Must be positive; no attachment within it fails
    /// startup. Catalog-boundary holds require a live wire: whole archive
    /// segments can't stop publication at a mid-segment commit, so
    /// archive-only operation (the old `0` escape hatch) is rejected.
    /// `ShadowStreamSink` also drops bytes pushed before a connection
    /// registers; a pump racing past shadow's `START_REPLICATION` LSN
    /// leaves an apply LSN that never advances.
    #[arg(long, default_value_t = 60)]
    pub(crate) walsender_connect_timeout: u64,
    /// Seconds without shadow replay progress before reporting a stalled
    /// catalog boundary. Replay continues waiting for the boundary.
    #[arg(long, default_value_t = 30)]
    pub(crate) catalog_hold_timeout: u64,
    /// Soft cap on in-flight records for the `QueueingRecordSink` feeding
    /// the decoder / xact-drain worker. Past this watermark the pump
    /// yields to let the worker drain.
    /// Overrides `[ch] decoder_queue_capacity`.
    #[arg(long)]
    pub(crate) decoder_queue_capacity: Option<usize>,
    /// Pump-side batch size for the `QueueingRecordSink`. Bigger
    /// amortises per-send overhead but adds pump→worker latency.
    /// Overrides `[ch] decoder_batch_size`.
    #[arg(long)]
    pub(crate) decoder_batch_size: Option<usize>,
    /// Decode-pool size (M): parallel decode workers (detoast, type
    /// coercion, oracle resolution). Only with `--ch-config`. `1` keeps
    /// decode serial so per-table WAL order is preserved; M>1 relaxes
    /// per-table order, relying on `_lsn` ReplacingMergeTree dedup.
    #[arg(long)]
    pub(crate) decoder_pool_size: Option<usize>,
    /// Insert-pool size (N): concurrent ClickHouse INSERT connections.
    /// Cloud throughput is RTT/part-commit bound, so N>1 is the main
    /// throughput lever. Only with `--ch-config`.
    #[arg(long)]
    pub(crate) inserter_pool_size: Option<usize>,
    /// Durable recovery state directory
    #[arg(long)]
    pub(crate) spill_dir: PathBuf,
    /// Temporary transaction spill, body spool and plan directory, cleared at startup.
    /// Defaults to `<spill-dir>/scratch`; may be a mount point
    #[arg(long)]
    pub(crate) scratch_dir: Option<PathBuf>,
    /// In-memory xact buffer budget in bytes, shared across open transactions
    #[arg(long, default_value_t = walshadow::xact_buffer::DEFAULT_XACT_BUFFER_MAX)]
    pub(crate) xact_buffer_max: usize,
    /// CH-Native emitter config (TOML). Set → drained tuples ship to
    /// ClickHouse via `clickhouse-c-rs`; unset → metrics-only. Shape: see
    /// [`walshadow::emitter_config::EmitterConfig::from_toml_str`]. Reloaded on
    /// SIGHUP (atomic mapping swap; connection params stay boot-only).
    #[arg(long)]
    pub(crate) ch_config: Option<PathBuf>,
    /// CLI override for the TOML's `[ch] flush_timeout_ms`. On the live
    /// pipeline `0` (default) selects a 100ms partial-batch deadline so
    /// cold tables can't pin the watermark; positive sets it explicitly.
    /// No per-xact-close path runs on the live drain (survives only in
    /// bootstrap backfill, forced internally). SIGHUP reads `--ch-config`
    /// only, so use this flag for the boot value when not maintaining the
    /// knob in TOML.
    #[arg(long)]
    pub(crate) ch_flush_timeout_ms: Option<u64>,
    /// CLI override for the TOML's `[ch] drop_table_strategy` (`retain` /
    /// `drop` / `warn`). Highest-precedence layer: wins over TOML and
    /// survives SIGHUP reload, so an operator can pin the drop policy from
    /// the command line without editing TOML. Absent defers to TOML.
    #[arg(long)]
    pub(crate) drop_table_strategy: Option<DropTableStrategy>,
    /// HTTP/Prometheus metrics bind address. Disabled when absent.
    #[arg(long)]
    pub(crate) metrics_bind: Option<SocketAddr>,
    /// Control socket path, omit to disable control API
    #[arg(long)]
    pub(crate) control_socket: Option<PathBuf>,
    /// File name inside `--ch-config`'s `.d` directory that control mutations
    /// write. Rename it when a supervisor rewrites `50-api.toml` itself, so
    /// neither clobbers the other; lexical order decides which wins
    #[arg(long, default_value = walshadow::control::DEFAULT_FRAGMENT)]
    pub(crate) control_fragment: String,
    /// OTLP/gRPC endpoint for traces, e.g. `http://localhost:4317`. Absent
    /// disables tracing (zero overhead); falls back to
    /// `OTEL_EXPORTER_OTLP_ENDPOINT`. Spans emit at the `walshadow::trace`
    /// target.
    #[arg(long)]
    pub(crate) otlp_endpoint: Option<String>,
    /// Fraction of transactions to trace, `[0.0, 1.0]`. Head-sampled per txn
    /// (see `TxnSpanRegistry::should_sample`), so per-record span cost scales with it.
    #[arg(long, default_value_t = 0.01)]
    pub(crate) trace_sample_ratio: f64,
    /// Tokio runtime worker threads. Absent defers to tokio:
    /// `TOKIO_WORKER_THREADS`, else one per CPU
    #[arg(long)]
    pub(crate) worker_threads: Option<NonZeroUsize>,
    /// WAL retention horizon in bytes. Segments older than
    /// `shadow_replay_lsn - retention_bytes` deleted every trim cycle.
    /// `0` disables trim.
    #[arg(long, default_value_t = DEFAULT_RETENTION_BYTES)]
    pub(crate) retention_bytes: u64,
    /// Skip pre-flight validators (server_version_num, wal_level, replica
    /// identity / row key, slot existence). For recovery drills.
    #[arg(long, default_value_t = false)]
    pub(crate) skip_preflight: bool,
    /// Ignore `manifest.toml` resume LSNs under `--spill-dir` at boot
    /// (greenfield resume even when a prior daemon left one), adopt a
    /// changed source timeline, and authorize boot past an unreadable or
    /// corrupt manifest (otherwise fatal). Source identity gate still
    /// applies; the manifest rewrites as the new daemon progresses. For
    /// "wipe + restart from a known LSN" drills.
    #[arg(long, default_value_t = false)]
    pub(crate) ignore_cursor: bool,
    /// Bootstrap source for empty shadow data dir. `off` never bootstraps;
    /// `direct` runs BASE_BACKUP over current replication connection;
    /// `object_store` reads wal-g-format backup from `[backup]` in
    /// `--ch-config`. Initialized data dir resumes without bootstrap
    /// regardless of mode. Unset falls through to `[bootstrap] mode` in
    /// `--ch-config`, then to `direct`
    #[arg(long)]
    pub(crate) bootstrap_mode: Option<BootstrapMode>,
    /// Shadow PG data dir. Daemon bootstraps or resumes shadow, writes
    /// config, starts and supervises postmaster, then stops it on exit
    #[arg(long)]
    pub(crate) bootstrap_shadow_data_dir: PathBuf,
    /// Load shadow PostgreSQL settings from `*.conf` files.
    /// Required walshadow settings take precedence.
    /// Use a separate directory from `--bootstrap-shadow-data-dir`
    #[arg(long, value_parser = absolute_path)]
    pub(crate) shadow_conf_dir: Option<PathBuf>,
    /// Object-store backup name. `LATEST` resolves to newest sentinel;
    /// otherwise the literal `base_TTTTTTTTLLLLLLLLSSSSSSSS` form. Unset
    /// falls through to `[bootstrap] backup_name`, then to `LATEST`.
    #[arg(long)]
    pub(crate) bootstrap_backup_name: Option<String>,
    /// Object-store fan-out parallelism. Raise for high-bandwidth buckets.
    /// Unset falls through to `[bootstrap] object_store_parallelism`, then
    /// to `ObjectStoreSource`'s own `min(4, num_cpus)` default.
    #[arg(long)]
    pub(crate) bootstrap_object_store_parallelism: Option<NonZeroUsize>,
    /// Parallel drain/batcher lanes for greenfield load. Each gets
    /// its own batcher and `inserter_pool_size / lanes` inserters. Unset falls
    /// through to `[bootstrap] lanes`, then `min(inserter_pool_size, num_cpus)`
    #[arg(long)]
    pub(crate) bootstrap_lanes: Option<NonZeroUsize>,
    /// BASE_BACKUP fast-checkpoint flag for `direct` mode. `true` avoids
    /// waiting for source's checkpoint_timeout; flip off if checkpoint
    /// cost matters more than bootstrap latency.
    #[arg(long, default_value_t = true)]
    pub(crate) bootstrap_fast_checkpoint: bool,
    /// Cap direct BASE_BACKUP transfer in KiB/s
    /// PostgreSQL accepts 32..1048576; window WAL remains unthrottled
    #[arg(long, value_parser = clap::value_parser!(i32).range(32..=1_048_576))]
    pub(crate) bootstrap_max_rate_kib: Option<i32>,
    /// Wait this many seconds for transactions crossing live bootstrap handoff
    /// Zero resumes immediately from oldest buffered record
    #[arg(long, default_value_t = 5)]
    pub(crate) bootstrap_wind_down_secs: u64,
    /// Fetch the bootstrap WAL window from the `[backup]` bucket instead of
    /// inside `base.tar` (`direct` mode only). Source then needn't retain or
    /// re-ship `[start_lsn, end_lsn]`, which is what fills its disk at high
    /// write rates. Requires `[backup]` in `--ch-config` and source
    /// archiving to that same bucket.
    #[arg(long, default_value_t = false)]
    pub(crate) bootstrap_wal_from_archive: bool,
}

/// PostgreSQL resolves relative `include_dir` paths from the including file's directory
fn absolute_path(s: &str) -> std::io::Result<PathBuf> {
    std::path::absolute(s)
}

impl Args {
    pub(crate) fn bridge_socket_path(&self) -> PathBuf {
        self.bridge_socket
            .clone()
            .unwrap_or_else(|| self.shadow_socket_dir.join("walshadow-bridge.sock"))
    }

    pub(crate) fn scratch_dir(&self) -> PathBuf {
        self.scratch_dir
            .clone()
            .unwrap_or_else(|| walshadow::fs::scratch_dir(&self.spill_dir))
    }
}

/// `[source]` + `[ch]` defaults from the CLI args — the base layer under the
/// config file for connection resolution, shared by the session and the
/// control surface. A `--source-url` / `--ch-url` merges over the discrete
/// flags, so the URL wins wherever both name a field.
pub(crate) fn cli_base(args: &Args) -> toml::Table {
    let mut s = toml::Table::new();
    s.insert("host".into(), args.host.clone().into());
    s.insert("port".into(), (args.port as i64).into());
    s.insert("user".into(), args.user.clone().into());
    s.insert("dbname".into(), args.dbname.clone().into());
    if let Some(p) = &args.password {
        s.insert("password".into(), p.clone().into());
    }
    s.insert("sslmode".into(), args.sslmode.clone().into());
    let mut root = toml::Table::new();
    root.insert("source".into(), toml::Value::Table(s));
    walshadow::emitter_config::merge_tables(&mut root, args.url_base.clone());
    root
}

/// Decode `--source-url` / `--ch-url` once, so every later `cli_base` is a
/// pure merge and a malformed URL fails at startup rather than mid-reload
pub(crate) fn url_base(args: &Args) -> Result<toml::Table> {
    let mut root = toml::Table::new();
    // An env var exported empty reads as unset, so a compose file may pass
    // the name through unconditionally
    let nonempty = |u: &&String| !u.trim().is_empty();
    if let Some(url) = args.source_url.as_ref().filter(nonempty) {
        root.insert(
            "source".into(),
            toml::Value::Table(walshadow::dsn::source_table(url)?),
        );
    }
    if let Some(url) = args.ch_url.as_ref().filter(nonempty) {
        root.insert(
            "ch".into(),
            toml::Value::Table(walshadow::dsn::ch_table(url)?),
        );
    }
    Ok(root)
}

/// Enforce capability, not flag value: catalog-boundary holds need an
/// active walreceiver, so archive-only operation is not startable.
pub(crate) fn validate_transport_args(args: &Args) -> Result<()> {
    anyhow::ensure!(
        args.walsender_connect_timeout > 0,
        "--walsender-connect-timeout 0 (archive-only shadow) is unsupported: \
         catalog-boundary publication holds require an attached walreceiver",
    );
    anyhow::ensure!(
        args.catalog_hold_timeout > 0,
        "--catalog-hold-timeout must be positive",
    );
    anyhow::ensure!(
        args.walsender_bind.port() != 0,
        "--walsender-bind {} has port 0; shadow's primary_conninfo names this \
         address before shadow starts, so pass an explicit port",
        args.walsender_bind,
    );
    if let Some(db) = &args.shadow_dbname {
        tracing::warn!(
            target: "walshadow",
            shadow_dbname = %db,
            "--shadow-dbname is deprecated and ignored; the shadow catalog follows the applied [source] dbname",
        );
    }
    Ok(())
}

/// Reject scratch paths that could erase recovery state at startup
pub(crate) fn validate_scratch_dir(args: &Args) -> Result<()> {
    let scratch = std::path::absolute(args.scratch_dir())?;
    anyhow::ensure!(
        !std::path::absolute(&args.spill_dir)?.starts_with(&scratch),
        "--scratch-dir {} contains --spill-dir {}",
        scratch.display(),
        args.spill_dir.display(),
    );
    for (flag, other) in [
        ("--out-dir", &args.out_dir),
        ("--shadow-socket-dir", &args.shadow_socket_dir),
        (
            "--bootstrap-shadow-data-dir",
            &args.bootstrap_shadow_data_dir,
        ),
    ] {
        anyhow::ensure!(
            !paths_overlap(&scratch, other),
            "--scratch-dir {} overlaps {flag} {}",
            scratch.display(),
            other.display(),
        );
    }
    Ok(())
}

/// Startup clears scratch, which would erase a local TOAST store inside it
fn validate_toast_dir(local_dir: &Path, args: &Args) -> Result<()> {
    let scratch = std::path::absolute(args.scratch_dir())?;
    anyhow::ensure!(
        !std::path::absolute(local_dir)?.starts_with(&scratch),
        "[toast] local_dir {} is inside --scratch-dir {}",
        local_dir.display(),
        scratch.display(),
    );
    Ok(())
}

/// CLI layer over a parsed `[ch]` config, applied to every database's copy
pub(crate) fn finish_ch_config(mut cfg: EmitterConfig, args: &Args) -> Result<EmitterConfig> {
    if let Some(ms) = args.ch_flush_timeout_ms {
        cfg.flush_timeout = std::time::Duration::from_millis(ms);
    }
    // CLI override wins over TOML `[source] slot` (CLI > config).
    if args.slot.is_some() {
        cfg.source.slot = args.slot.clone();
    }
    cfg.decoder_pool_size = positive_usize(
        "decoder_pool_size",
        args.decoder_pool_size,
        cfg.decoder_pool_size,
    );
    cfg.inserter_pool_size = positive_usize(
        "inserter_pool_size",
        args.inserter_pool_size,
        cfg.inserter_pool_size,
    );
    let toast_dir = cfg
        .toast
        .local_dir
        .get_or_insert_with(|| args.spill_dir.join("toast"));
    validate_toast_dir(toast_dir, args)?;
    Ok(cfg)
}

#[cfg(test)]
pub(crate) fn args_from(argv: &[&str]) -> Args {
    let mut all = vec![
        "walshadow-stream",
        "--out-dir",
        "/tmp/out",
        "--spill-dir",
        "/tmp/spill",
        "--shadow-socket-dir",
        "/tmp/sock",
    ];
    for (flag, default) in [
        ("--bootstrap-shadow-data-dir", "/tmp/shadow-data"),
        ("--walsender-bind", "127.0.0.1:5555"),
    ] {
        if !argv.contains(&flag) {
            all.extend([flag, default]);
        }
    }
    all.extend(argv);
    Args::parse_from(all)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::args_from;

    #[test]
    fn bootstrap_wind_down_accepts_override_and_zero() {
        assert_eq!(args_from(&[]).bootstrap_wind_down_secs, 5);
        assert_eq!(
            args_from(&["--bootstrap-wind-down-secs", "60"]).bootstrap_wind_down_secs,
            60
        );
        assert_eq!(
            args_from(&["--bootstrap-wind-down-secs", "0"]).bootstrap_wind_down_secs,
            0
        );
    }

    #[test]
    fn bridge_socket_defaults_beside_shadow_socket() {
        assert_eq!(
            args_from(&[]).bridge_socket_path(),
            PathBuf::from("/tmp/sock/walshadow-bridge.sock")
        );
        assert_eq!(
            args_from(&["--bridge-socket", "/tmp/custom.sock"]).bridge_socket_path(),
            PathBuf::from("/tmp/custom.sock")
        );
    }

    #[test]
    fn transport_args_reject_archive_only_and_zero_hold_timeout() {
        assert!(validate_transport_args(&args_from(&[])).is_ok());
        assert!(
            validate_transport_args(&args_from(&["--walsender-bind", "127.0.0.1:0"])).is_err(),
            "shadow's primary_conninfo cannot name a kernel-picked port",
        );
        assert!(
            validate_transport_args(&args_from(&["--walsender-connect-timeout", "0"])).is_err(),
            "archive-only escape hatch must fail startup",
        );
        assert!(validate_transport_args(&args_from(&["--catalog-hold-timeout", "0"])).is_err());
    }

    #[test]
    fn scratch_dir_defaults_under_spill_and_rejects_durable_overlap() {
        let args = args_from(&[]);
        assert_eq!(args.scratch_dir(), PathBuf::from("/tmp/spill/scratch"));
        assert!(validate_scratch_dir(&args).is_ok());
        assert!(validate_scratch_dir(&args_from(&["--scratch-dir", "/mnt/nvme"])).is_ok());
        for dir in [
            "/tmp/spill",
            "/tmp",
            "/tmp/out/x",
            "/tmp/shadow-data",
            "/tmp/sock",
        ] {
            assert!(
                validate_scratch_dir(&args_from(&["--scratch-dir", dir])).is_err(),
                "{dir} must be rejected",
            );
        }
    }

    #[test]
    fn toast_dir_rejects_scratch() {
        let args = args_from(&[]);
        assert!(validate_toast_dir(Path::new("/tmp/spill/toast"), &args).is_ok());
        for dir in ["/tmp/spill/scratch", "/tmp/spill/scratch/toast"] {
            assert!(
                validate_toast_dir(Path::new(dir), &args).is_err(),
                "{dir} must be rejected",
            );
        }
    }

    #[test]
    fn start_lsn_parses_at_argv() {
        assert_eq!(
            args_from(&["--start-lsn", "1/A0"]).start_lsn,
            Some(0x1_0000_00A0)
        );
        let argv = ["walshadow-stream", "--out-dir", "o", "--spill-dir", "s"];
        let err = Args::try_parse_from(argv.iter().chain(&["--start-lsn", "nope"])).unwrap_err();
        assert!(err.to_string().contains("--start-lsn"), "{err}");
    }

    #[test]
    fn positive_usize_clamps_zero_to_one() {
        assert_eq!(positive_usize("pool", Some(0), 4), 1);
        assert_eq!(positive_usize("pool", None, 4), 4);
    }

    #[test]
    fn source_url_wins_over_flags_and_blank_ch_url_reads_unset() {
        let mut args = args_from(&[
            "--password",
            "flag-pw",
            "--source-url",
            "postgres://alice@db.example:6543/app",
            "--ch-url",
            " ",
        ]);
        args.url_base = url_base(&args).unwrap();
        assert!(!args.url_base.contains_key("ch"));
        let base = cli_base(&args);
        let source = base["source"].as_table().unwrap();
        assert_eq!(source["host"].as_str(), Some("db.example"));
        assert_eq!(source["port"].as_integer(), Some(6543));
        assert_eq!(source["password"].as_str(), Some("flag-pw"));
        let args = args_from(&["--ch-url", "clickhouse://ch.example:9440/dest"]);
        let ch = url_base(&args).unwrap();
        assert_eq!(ch["ch"]["database"].as_str(), Some("dest"));
        assert!(url_base(&args_from(&["--source-url", "mysql://x"])).is_err());
        assert!(url_base(&args_from(&["--ch-url", "http://x"])).is_err());
    }
}

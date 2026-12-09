//! Manage co-located Postgres used as catalog mirror and decode oracle
//! Run PG binaries (`initdb`, `pg_ctl`, `psql`) and write config files
//! (`postgresql.conf`, `standby.signal`, `restore_command`)
//!
//! Daemon path: [`control_guc_floor`](Shadow::control_guc_floor),
//! [`materialize_conf`](Shadow::materialize_conf),
//! [`write_standby_signal`](Shadow::write_standby_signal),
//! [`point_at_walsender`](Shadow::point_at_walsender),
//! [`clear_stale_pid`](Shadow::clear_stale_pid),
//! [`start_with_floor_retry`](Shadow::start_with_floor_retry),
//! [`wait_for_replay_reporting`](Shadow::wait_for_replay_reporting),
//! [`is_running`](Shadow::is_running),
//! [`try_pg_wal_replay_resume`](Shadow::try_pg_wal_replay_resume),
//! [`health`](Shadow::health),
//! [`stop`](Shadow::stop). Test harness: [`initdb`](Shadow::initdb),
//! [`write_base_conf`](Shadow::write_base_conf),
//! [`apply_schema_dump`](Shadow::apply_schema_dump).
//!
//! Use `standby.signal`, not `recovery.signal`. Recovery signal ends
//! recovery when archive runs out. Standby signal keeps recovery active
//! and retries `primary_conninfo`, then `restore_command`

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use thiserror::Error;
use tokio_util::sync::CancellationToken;
use walrus::pg::backup::format_pg_lsn;

use crate::source::shadow_stream::WALRECEIVER_PROTOCOL_PIN;

#[derive(Debug, Error)]
pub enum ShadowError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("{cmd} failed (exit {status}): {stderr}")]
    Process {
        cmd: String,
        status: i32,
        stderr: String,
    },
    #[error("psql parse: {0}")]
    PsqlParse(String),
    #[error("running shadow incompatible with requested configuration: {0}")]
    Incompatible(String),
    #[error("pg_controldata parse: {0}")]
    ControlDataParse(String),
    #[error("timeout waiting for {what} after {elapsed:?}")]
    Timeout { what: String, elapsed: Duration },
    #[error("shadow not in recovery (probe returned f)")]
    NotInRecovery,
    #[error("missing required PG binary: {0}")]
    MissingBinary(String),
    #[error("cancelled")]
    Cancelled,
}

pub type Result<T> = std::result::Result<T, ShadowError>;

/// One postmaster run. A restart replays from its last restartpoint, so
/// progress compares only within one instance
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PostmasterInstance {
    pub pid: u32,
    /// Unix seconds
    pub started: i64,
}

/// Replay worker socket named after bridge socket, so clusters sharing a
/// socket dir under distinct bridge sockets keep distinct replay sockets
pub fn replay_beside(bridge_socket: &Path) -> PathBuf {
    PathBuf::from(format!("{}.replay", bridge_socket.display()))
}

/// pgext bridge worker settings, written into shadow's `postgresql.conf`.
///
/// Shadow's catalog is a read-only physical copy of source's, so
/// `CREATE EXTENSION` cannot run there. `shared_preload_libraries` is the one
/// hook walshadow owns on a shadow it started, which is what makes the worker
/// deliverable where the SQL function is not
#[derive(Debug, Clone)]
pub struct BridgeConf {
    /// `walshadow.socket_path`. Also what the daemon dials
    pub socket_path: PathBuf,
    /// `walshadow.replay_socket_path`, served from postmaster start rather
    /// than consistency, so replay progress shows through archive recovery
    pub replay_socket: Option<PathBuf>,
    /// Prepended to `dynamic_library_path` when `walshadow.so` lives outside
    /// `$libdir`, ie a build tree rather than `make install`
    pub library_dir: Option<PathBuf>,
    pub io_timeout: Duration,
    /// Bounds a catalog lock the worker cannot get, which would otherwise hang
    /// against recovery
    pub lock_timeout: Duration,
    /// Workers per database, each handles one request at a time
    pub workers: usize,
    /// Databases in socket order, empty uses shadow's `dbname`
    pub databases: Vec<String>,
}

impl BridgeConf {
    /// Socket beside shadow's own, so one directory covers both
    pub fn in_dir(socket_dir: &Path) -> Self {
        let socket_path = socket_dir.join("walshadow-bridge.sock");
        Self {
            replay_socket: Some(replay_beside(&socket_path)),
            socket_path,
            library_dir: None,
            io_timeout: Duration::from_secs(30),
            lock_timeout: Duration::from_secs(1),
            workers: 1,
            databases: Vec::new(),
        }
    }

    /// Databases in socket order, `fallback` when none were configured
    fn database_list<'a>(&'a self, fallback: &'a str) -> Vec<&'a str> {
        if self.databases.is_empty() {
            return vec![fallback];
        }
        self.databases.iter().map(String::as_str).collect()
    }

    /// Bridge sockets the shadow will listen on
    pub fn sockets(&self) -> usize {
        self.databases.len().max(1) * self.worker_count()
    }

    fn worker_count(&self) -> usize {
        self.workers
            .clamp(1, crate::ops::bridge::MAX_BRIDGE_WORKERS)
    }

    /// `postgresql.conf` lines that start the workers. `dbname` is the
    /// database they connect to for catalog reads when `databases` is empty
    pub fn conf_text(&self, dbname: &str) -> String {
        let quote = |s: &str| s.replace('\'', "''");
        let quote_path = |p: &Path| quote(&p.to_string_lossy());
        let mut out = String::from("\n# walshadow bridge worker\n");
        if let Some(dir) = &self.library_dir {
            out.push_str(&format!(
                "dynamic_library_path = '{}:$libdir'\n",
                quote_path(dir)
            ));
        }
        out.push_str("shared_preload_libraries = 'walshadow'\n");
        // PostgreSQL requires double quotes to preserve case and embedded commas
        let databases = self
            .database_list(dbname)
            .iter()
            .map(|db| format!("\"{}\"", quote(&db.replace('"', "\"\""))))
            .collect::<Vec<_>>()
            .join(",");
        out.push_str(&format!(
            "walshadow.socket_path = '{}'\n\
             walshadow.databases = '{}'\n\
             walshadow.io_timeout_ms = {}\n\
             walshadow.lock_timeout_ms = {}\n\
             walshadow.bridge_workers = {}\n",
            quote_path(&self.socket_path),
            databases,
            self.io_timeout.as_millis(),
            self.lock_timeout.as_millis(),
            self.worker_count(),
        ));
        if let Some(path) = &self.replay_socket {
            out.push_str(&format!(
                "walshadow.replay_socket_path = '{}'\n",
                quote_path(path)
            ));
        }
        out
    }
}

#[derive(Debug, Clone)]
pub struct ShadowConfig {
    /// `-D` to all binaries.
    pub data_dir: PathBuf,
    /// `port`. Connections still go over the unix socket;
    /// `listen_addresses` stays empty.
    pub port: u16,
    pub socket_dir: PathBuf,
    /// Source path for shadow's `restore_command`.
    pub filter_out_dir: PathBuf,
    /// `None` resolves binaries via `$PATH`.
    pub pg_bin_dir: Option<PathBuf>,
    /// `pg_ctl -t`, both start and stop.
    pub ctl_timeout: Duration,
    pub wait_poll: Duration,
    /// `-U` for `initdb` and all probe connections. Must match a role
    /// that exists post-seed, ie source's superuser role name on
    /// managed Postgres where it isn't literally `postgres`.
    pub user: String,
    /// `-d` for all probe connections. Also the primary source database,
    /// which owns bridge socket 0
    pub dbname: String,
    /// `None` leaves `shared_preload_libraries` unset, so a postmaster whose
    /// `walshadow.so` is missing still starts. Preloading a library PG cannot
    /// resolve is a startup failure, not a warning
    pub bridge: Option<BridgeConf>,
    /// Load custom settings after defaults, before settings required by walshadow
    pub conf_dir: Option<PathBuf>,
}

impl ShadowConfig {
    pub fn new(data_dir: PathBuf, filter_out_dir: PathBuf) -> Self {
        let socket_dir = data_dir
            .parent()
            .unwrap_or_else(|| Path::new("/tmp"))
            .join("shadow_sock");
        Self {
            data_dir,
            port: 55434,
            socket_dir,
            filter_out_dir,
            pg_bin_dir: None,
            ctl_timeout: Duration::from_secs(60),
            wait_poll: Duration::from_millis(200),
            user: "postgres".to_string(),
            dbname: "postgres".to_string(),
            bridge: None,
            conf_dir: None,
        }
    }

    fn bin(&self, name: &str) -> PathBuf {
        match &self.pg_bin_dir {
            Some(d) => d.join(name),
            None => PathBuf::from(name),
        }
    }

    fn data_str(&self) -> &str {
        self.data_dir.to_str().expect("non-utf8 data_dir")
    }

    fn socket_str(&self) -> &str {
        self.socket_dir.to_str().expect("non-utf8 socket_dir")
    }

    /// `postgresql.conf` lines that start the bridge worker, empty when no
    /// bridge is configured
    fn bridge_conf(&self) -> String {
        self.bridge
            .as_ref()
            .map(|b| b.conf_text(&self.dbname))
            .unwrap_or_default()
    }
}

/// Minimum standby GUC values
/// PG `CheckRequiredParameterValues` refuses hot standby startup when
/// any value is below primary value stored in `pg_control`
/// Read values from shadow using [`control_guc_floor`](Shadow::control_guc_floor)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceGucFloor {
    pub max_connections: u32,
    pub max_worker_processes: u32,
    pub max_wal_senders: u32,
    pub max_prepared_transactions: u32,
    pub max_locks_per_transaction: u32,
}

impl Default for SourceGucFloor {
    /// PG defaults for initdb cluster without source requirements
    fn default() -> Self {
        Self {
            max_connections: 100,
            max_worker_processes: 8,
            max_wal_senders: 10,
            max_prepared_transactions: 0,
            max_locks_per_transaction: 64,
        }
    }
}

impl SourceGucFloor {
    /// True when any field requires more than `running` provides, ie the
    /// state that pauses hot standby after `XLOG_PARAMETER_CHANGE`
    fn exceeds(&self, running: &SourceGucFloor) -> bool {
        self.max_connections > running.max_connections
            || self.max_worker_processes > running.max_worker_processes
            || self.max_wal_senders > running.max_wal_senders
            || self.max_prepared_transactions > running.max_prepared_transactions
            || self.max_locks_per_transaction > running.max_locks_per_transaction
    }
}

fn killed_by_shutdown(err: &ShadowError) -> bool {
    matches!(
        err,
        ShadowError::Process { stderr, .. } if stderr.contains("crash of another server process")
    )
}

/// Outcome of [`try_pg_wal_replay_resume`](Shadow::try_pg_wal_replay_resume)
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResumeOutcome {
    /// Replay running normally
    NotPaused,
    /// Paused by raised GUC floor; resumed to force shutdown then restart
    ResumedForFloor,
    /// Paused for another reason (operator `pg_wal_replay_pause`, recovery
    /// target); left untouched so the pause holds
    PausedForeign,
}

/// One-shot recovery & catalog state snapshot.
#[derive(Debug, Clone)]
pub struct HealthReport {
    pub in_recovery: bool,
    /// `pg_last_wal_replay_lsn()`; `None` before any WAL replayed
    /// (normal-mode startup or just-promoted standby).
    pub replay_lsn: Option<u64>,
    pub pg_class_count: u64,
    /// `relname` of the `pg_proc`-oid `pg_class` row. Always
    /// `"pg_proc"` healthy; surfaces catalog corruption or replay
    /// pinned far behind in one probe.
    pub pg_proc_relname: String,
}

pub struct Shadow {
    config: ShadowConfig,
    /// Database the cluster-level probes connect to, resolved once. See
    /// [`Shadow::probe_one`]
    probe_db: std::sync::OnceLock<String>,
}

impl Shadow {
    pub fn new(config: ShadowConfig) -> Self {
        Self {
            config,
            probe_db: std::sync::OnceLock::new(),
        }
    }

    pub fn config(&self) -> &ShadowConfig {
        &self.config
    }

    /// Reject adoption of another cluster or restart-only configuration change
    pub fn validate_running(&self) -> Result<()> {
        if !self.is_in_recovery()? {
            return Err(ShadowError::NotInRecovery);
        }
        let actual = self.probe_one("SHOW data_directory")?;
        if fs::canonicalize(actual)? != fs::canonicalize(&self.config.data_dir)? {
            return Err(ShadowError::Incompatible("data_directory differs".into()));
        }
        let restore = format!("cp {}/%f %p", self.config.filter_out_dir.display());
        if self.probe_one("SHOW restore_command")? != restore {
            return Err(ShadowError::Incompatible("restore_command differs".into()));
        }
        if let Some(bridge) = &self.config.bridge {
            if self.probe_one("SHOW walshadow.socket_path")? != bridge.socket_path.to_string_lossy()
            {
                return Err(ShadowError::Incompatible("bridge socket differs".into()));
            }
            let workers = self.probe_one("SHOW walshadow.bridge_workers")?;
            if workers
                .parse::<usize>()
                .ok()
                .is_none_or(|n| n < bridge.workers)
            {
                return Err(ShadowError::Incompatible(
                    "bridge worker increase requires shadow restart".into(),
                ));
            }
        }
        Ok(())
    }

    /// Socket the preloaded bridge worker listens on, `None` when unconfigured
    pub fn bridge_socket(&self) -> Option<&Path> {
        self.config.bridge.as_ref().map(|b| b.socket_path.as_path())
    }

    /// Socket the replay worker listens on, `None` when unconfigured
    pub fn replay_socket(&self) -> Option<&Path> {
        self.config.bridge.as_ref()?.replay_socket.as_deref()
    }

    /// Running postmaster's pid and start time from lines 1 and 3 of
    /// `postmaster.pid`, see PG `src/include/utils/pidfile.h`. `None` when
    /// absent or still being written
    pub fn postmaster_instance(&self) -> Result<Option<PostmasterInstance>> {
        let body = match fs::read_to_string(self.config.data_dir.join("postmaster.pid")) {
            Ok(body) => body,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut lines = body.lines();
        let pid = lines.next().and_then(|l| l.trim().parse().ok());
        let started = lines.nth(1).and_then(|l| l.trim().parse().ok());
        Ok(pid
            .zip(started)
            .map(|(pid, started)| PostmasterInstance { pid, started }))
    }

    // ----- lifecycle steps -------------------------------------------

    pub fn initdb(&self) -> Result<()> {
        self.config
            .data_dir
            .parent()
            .map(fs::create_dir_all)
            .transpose()?;
        fs::create_dir_all(&self.config.socket_dir)?;
        self.run(
            "initdb",
            [
                "-D",
                self.config.data_str(),
                "-U",
                self.config.user.as_str(),
                "--auth=trust",
                "--encoding=UTF8",
                "--locale=C",
                "--no-instructions",
                "--no-sync",
            ],
        )?;
        Ok(())
    }

    /// Worker slots the bridge needs, one per database per worker plus the
    /// replay worker
    fn bridge_worker_headroom(&self) -> u32 {
        self.config.bridge.as_ref().map_or(0, |b| {
            b.sockets() as u32 + u32::from(b.replay_socket.is_some())
        })
    }

    /// Append walshadow base settings to `postgresql.conf`. Each call
    /// appends a fresh block.
    pub fn write_base_conf(&self) -> Result<()> {
        let conf_path = self.config.data_dir.join("postgresql.conf");
        let body = format!(
            "\n# walshadow base config\n\
             hot_standby = on\n\
             wal_level = replica\n\
             max_wal_senders = 0\n\
             autovacuum = off\n\
             fsync = on\n\
             full_page_writes = on\n\
             listen_addresses = ''\n\
             unix_socket_directories = '{sock}'\n\
             port = {port}\n\
             shared_buffers = 32MB\n\
             allow_in_place_tablespaces = on\n\
             max_worker_processes = {max_worker_processes}\n",
            sock = self.config.socket_str(),
            port = self.config.port,
            // PG only logs excess workers and drops them, so a bridge pool over
            // the default leaves sockets the daemon never finds
            max_worker_processes =
                SourceGucFloor::default().max_worker_processes + self.bridge_worker_headroom(),
        );
        let mut f = fs::OpenOptions::new().append(true).open(&conf_path)?;
        f.write_all(body.as_bytes())?;
        f.write_all(self.config.bridge_conf().as_bytes())?;
        Ok(())
    }

    /// Replace data dir config with walshadow settings
    /// Write defaults, `include_dir`, then required settings to `postgresql.conf`
    /// Empty `postgresql.auto.conf` so source `ALTER SYSTEM` settings from
    /// BASE_BACKUP cannot override them. Allow trusted socket connections
    /// in `pg_hba.conf` and empty `pg_ident.conf`
    /// Do not depend on backup config because Debian stores it outside data
    /// dir under `/etc/postgresql/<v>/<cluster>`
    pub fn materialize_conf(
        &self,
        floor: &SourceGucFloor,
        primary_conninfo: Option<&str>,
    ) -> Result<()> {
        let filter_dir = self
            .config
            .filter_out_dir
            .to_str()
            .expect("non-utf8 filter_out_dir");
        let include = self.config.conf_dir.as_deref().map_or(String::new(), |d| {
            let d = d.to_str().expect("non-utf8 conf_dir");
            format!("include_dir = '{}'\n", d.replace('\'', "''"))
        });
        let mut conf = format!(
            "# walshadow-owned conf, regenerated each boot\n\
             shared_buffers = 256MB\n\
             max_wal_size = 512MB\n\
             min_wal_size = 128MB\n\
             {include}\
             hot_standby = on\n\
             wal_level = replica\n\
             autovacuum = off\n\
             fsync = on\n\
             full_page_writes = on\n\
             listen_addresses = ''\n\
             unix_socket_directories = '{sock}'\n\
             port = {port}\n\
             max_connections = {max_connections}\n\
             max_worker_processes = {max_worker_processes}\n\
             max_wal_senders = {max_wal_senders}\n\
             max_prepared_transactions = {max_prepared_transactions}\n\
             max_locks_per_transaction = {max_locks_per_transaction}\n\
             restore_command = 'cp {filter_dir}/%f %p'\n\
             recovery_target_timeline = 'latest'\n\
             allow_in_place_tablespaces = on\n\
             wal_retrieve_retry_interval = '100ms'\n",
            sock = self.config.socket_str(),
            port = self.config.port,
            max_connections = floor.max_connections,
            // PG only logs excess workers and drops their registration
            max_worker_processes = floor.max_worker_processes + self.bridge_worker_headroom(),
            max_wal_senders = floor.max_wal_senders,
            max_prepared_transactions = floor.max_prepared_transactions,
            max_locks_per_transaction = floor.max_locks_per_transaction,
        );
        if let Some(conninfo) = primary_conninfo {
            conf.push_str(&primary_conninfo_line(conninfo));
        }
        conf.push_str(&self.config.bridge_conf());
        let d = &self.config.data_dir;
        fs::write(d.join("postgresql.conf"), conf)?;
        fs::write(
            d.join("postgresql.auto.conf"),
            "# walshadow: emptied, all config lives in postgresql.conf\n",
        )?;
        fs::write(
            d.join("pg_hba.conf"),
            "# walshadow-owned hba: socket-only, no TCP (listen_addresses = '')\n\
             local all all trust\n\
             local replication all trust\n",
        )?;
        fs::write(d.join("pg_ident.conf"), "# walshadow: unused\n")?;
        Ok(())
    }

    /// Set `primary_conninfo` and reload running shadow. Appends, so an
    /// adopted shadow — whose conf this daemon never regenerated — must not
    /// gain a line per boot
    pub fn point_at_walsender(&self, conninfo: &str) -> Result<()> {
        if self
            .probe_one("SHOW primary_conninfo")
            .is_ok_and(|cur| cur == conninfo)
        {
            return Ok(());
        }
        let conf_path = self.config.data_dir.join("postgresql.conf");
        let mut f = fs::OpenOptions::new().append(true).open(&conf_path)?;
        f.write_all(primary_conninfo_line(conninfo).as_bytes())?;
        self.run("pg_ctl", ["-D", self.config.data_str(), "reload"])?;
        Ok(())
    }

    /// Create empty `standby.signal`
    pub fn write_standby_signal(&self) -> Result<()> {
        fs::write(self.config.data_dir.join("standby.signal"), b"")?;
        Ok(())
    }

    /// Return whether data dir contains initialized cluster
    pub fn data_dir_initialized(&self) -> bool {
        self.config.data_dir.join("PG_VERSION").exists()
    }

    /// Remove `postmaster.pid` left by stopped postmaster
    /// Call only after [`is_running`](Self::is_running) returns false
    /// Return whether file was removed
    pub fn clear_stale_pid(&self) -> Result<bool> {
        let pid = self.config.data_dir.join("postmaster.pid");
        match fs::remove_file(&pid) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    pub fn start(&self) -> Result<()> {
        self.start_cancellable(&CancellationToken::new())
    }

    /// `pg_ctl start -w`, which waits for recovery to reach consistency.
    /// Once `cancel` fires and postmaster is up, end wait and fail with
    /// [`ShadowError::Cancelled`], so teardown never waits out recovery.
    /// Owner decides whether to stop postmaster
    pub fn start_cancellable(&self, cancel: &CancellationToken) -> Result<()> {
        let log = self.config.data_dir.join("startup.log");
        let log_str = log.to_str().expect("non-utf8 log path");
        let (pin_key, pin_val) = WALRECEIVER_PROTOCOL_PIN;
        let mut waiter = Command::new(self.config.bin("pg_ctl"))
            .args(["-D", self.config.data_str(), "-l", log_str])
            .args(["-w", "-t", "86400", "start"])
            .env(pin_key, pin_val)
            // Progress dots would fill an undrained pipe
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| spawn_failed("pg_ctl", e))?;
        match self.await_start(&mut waiter, cancel) {
            Ok(false) => {}
            // pg_ctl does not trap SIGKILL, and postmaster runs in its own
            // session, so it stays for owner
            Ok(true) => {
                waiter.kill()?;
                waiter.wait()?;
                return Err(ShadowError::Cancelled);
            }
            // pg_ctl then stops postmaster it launched, see PG
            // `src/bin/pg_ctl/pg_ctl.c` `trap_sigint_during_startup`
            Err(e) => {
                let pid = libc::pid_t::try_from(waiter.id()).expect("pid fits pid_t");
                // SAFETY: unreaped child keeps its pid
                unsafe { libc::kill(pid, libc::SIGINT) };
                let _ = waiter.wait();
                return Err(e);
            }
        }
        let out = waiter.wait_with_output()?;
        let res = self.check("pg_ctl", out);
        if let Err(ShadowError::Process {
            cmd,
            status,
            stderr,
        }) = res
        {
            Err(ShadowError::Process {
                cmd,
                status,
                stderr: format!("{stderr}\nstartup.log tail:\n{}", log_tail(&log)),
            })
        } else {
            res.map(|_| ())
        }
    }

    /// Wait for `pg_ctl start -w` to exit, `true` once `cancel` fired and
    /// postmaster is up. Waiting for postmaster.pid lets owner's stop find it
    fn await_start(&self, waiter: &mut Child, cancel: &CancellationToken) -> Result<bool> {
        while waiter.try_wait()?.is_none() {
            if cancel.is_cancelled() && self.is_running()? {
                return Ok(true);
            }
            thread::sleep(self.config.wait_poll);
        }
        Ok(false)
    }

    /// Read minimum standby GUC values from local `pg_control`
    /// Seed copies source file. Replayed `XLOG_PARAMETER_CHANGE` updates it
    /// before startup stops, so next attempt reads new values
    pub fn control_guc_floor(&self) -> Result<SourceGucFloor> {
        let out = Command::new(self.config.bin("pg_controldata"))
            .args(["-D", self.config.data_str()])
            // Keep labels stable for parser
            .env("LC_ALL", "C")
            .output()
            .map_err(|e| spawn_failed("pg_controldata", e))?;
        let out = self.check("pg_controldata", out)?;
        parse_controldata_floor(&String::from_utf8_lossy(&out.stdout))
    }

    /// Write config with values from `pg_control` and start shadow
    /// If failed start updates required values, rewrite config and retry
    /// Return original error when values did not change
    pub fn start_with_floor_retry(
        &self,
        primary_conninfo: Option<&str>,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let mut floor = self.control_guc_floor()?;
        loop {
            if cancel.is_cancelled() {
                return Err(ShadowError::Cancelled);
            }
            self.materialize_conf(&floor, primary_conninfo)?;
            let err = match self.start_cancellable(cancel) {
                Ok(()) => return Ok(()),
                Err(_) if cancel.is_cancelled() => return Err(ShadowError::Cancelled),
                Err(e) => e,
            };
            let raised = self.control_guc_floor()?;
            if raised == floor {
                return Err(err);
            }
            self.clear_stale_pid()?;
            floor = raised;
        }
    }

    pub fn stop(&self) -> Result<()> {
        self.run(
            "pg_ctl",
            [
                "-D",
                self.config.data_str(),
                "-m",
                "fast",
                "-w",
                "-t",
                &self.config.ctl_timeout.as_secs().to_string(),
                "stop",
            ],
        )?;
        Ok(())
    }

    pub fn is_running(&self) -> Result<bool> {
        let out = Command::new(self.config.bin("pg_ctl"))
            .args(["-D", self.config.data_str(), "status"])
            .output()?;
        // pg_ctl status: 0 running, 3 stopped, 4 no data dir
        Ok(out.status.code() == Some(0))
    }

    /// Block until postmaster finishes startup like `pg_ctl start -w`,
    /// `false` once it exits. Status is line 8 of `postmaster.pid`, see PG
    /// `src/include/utils/pidfile.h`
    pub fn wait_started(&self, cancel: &CancellationToken) -> Result<bool> {
        let pid = self.config.data_dir.join("postmaster.pid");
        while self.is_running()? {
            let status = match fs::read_to_string(&pid) {
                Ok(body) => body.lines().nth(7).map(|l| l.trim().to_owned()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
                Err(e) => return Err(e.into()),
            };
            if matches!(status.as_deref(), Some("ready" | "standby")) {
                return Ok(true);
            }
            if cancel.is_cancelled() {
                return Err(ShadowError::Cancelled);
            }
            thread::sleep(self.config.wait_poll);
        }
        Ok(false)
    }

    /// Feed a SQL payload to `psql -f -` (eg `pg_dump --schema-only`).
    pub fn apply_schema_dump(&self, sql: &str) -> Result<()> {
        let mut child = Command::new(self.config.bin("psql"))
            .args([
                "-h",
                self.config.socket_str(),
                "-p",
                &self.config.port.to_string(),
                "-U",
                self.config.user.as_str(),
                "-d",
                self.config.dbname.as_str(),
                "-v",
                "ON_ERROR_STOP=1",
                "-f",
                "-",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        // Feed stdin from a thread while the parent drains stdout/stderr, or a
        // dump large/noisy enough to fill psql's output pipe deadlocks the write.
        let mut stdin = child.stdin.take().expect("piped");
        let payload = sql.as_bytes().to_vec();
        let writer = std::thread::spawn(move || {
            let _ = stdin.write_all(&payload);
        });
        let out = child.wait_with_output()?;
        let _ = writer.join();
        self.check("psql -f -", out).map(|_| ())
    }

    // ----- probes ----------------------------------------------------

    /// Trimmed stdout of one statement. `-tAXq` keeps each row
    /// unadorned.
    pub fn psql_one(&self, sql: &str) -> Result<String> {
        self.psql_in(self.config.dbname.as_str(), sql)
    }

    /// `SHOW`, recovery state, and shared-catalog reads are cluster-wide, so
    /// they must not need the source's database to be present: a shadow
    /// provisioned for another `dbname` would otherwise fail every probe with
    /// `database "..." does not exist` rather than the mismatch itself.
    /// Prefers `postgres`, falling back to the configured database
    pub fn probe_one(&self, sql: &str) -> Result<String> {
        if let Some(db) = self.probe_db.get() {
            return self.psql_in(db, sql);
        }
        // `template1` is deliberately not a candidate: a session on it blocks
        // `CREATE DATABASE` replay, and on a standby that stalls recovery
        let db = match self.psql_in("postgres", "SELECT 1") {
            Ok(_) => "postgres".to_owned(),
            Err(_) => self.config.dbname.clone(),
        };
        let db = self.probe_db.get_or_init(|| db);
        self.psql_in(db, sql)
    }

    /// Every cluster-level probe reads the shadow through here
    fn psql_in(&self, dbname: &str, sql: &str) -> Result<String> {
        let out = Command::new(self.config.bin("psql"))
            .args([
                "-h",
                self.config.socket_str(),
                "-p",
                &self.config.port.to_string(),
                "-U",
                self.config.user.as_str(),
                "-d",
                dbname,
                "-tAXq",
                "-c",
                sql,
            ])
            .output()?;
        let out = self.check("psql -c", out)?;
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    pub fn is_in_recovery(&self) -> Result<bool> {
        match self.probe_one("SELECT pg_is_in_recovery()")?.as_str() {
            "t" => Ok(true),
            "f" => Ok(false),
            other => Err(ShadowError::PsqlParse(format!(
                "pg_is_in_recovery: got {other:?}, want t/f"
            ))),
        }
    }

    /// `pg_last_wal_replay_lsn()`; `None` on `NULL` (normal-mode
    /// cluster, or standby that has not replayed anything).
    pub fn last_replay_lsn(&self) -> Result<Option<u64>> {
        let s = self.probe_one("SELECT pg_last_wal_replay_lsn()")?;
        if s.is_empty() {
            return Ok(None);
        }
        crate::pg::parse_pg_lsn(&s)
            .map(Some)
            .map_err(|e| ShadowError::PsqlParse(e.to_string()))
    }

    pub fn has_database(&self) -> Result<bool> {
        // `standard_conforming_strings` is on by default, so doubling the
        // quote is the whole escape
        let literal = self.config.dbname.replace('\'', "''");
        let present = self.probe_one(&format!(
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = '{literal}')"
        ))?;
        Ok(present == "t")
    }

    /// Block until in recovery and replay LSN ≥ `target`, or `timeout`.
    pub fn wait_for_replay(&self, target: u64, timeout: Duration) -> Result<u64> {
        self.wait_for_replay_until(target, timeout, &CancellationToken::new())
    }

    fn wait_for_replay_until(
        &self,
        target: u64,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<u64> {
        let start = Instant::now();
        loop {
            if !self.is_in_recovery()? {
                return Err(ShadowError::NotInRecovery);
            }
            if let Some(lsn) = self.last_replay_lsn()?
                && lsn >= target
            {
                return Ok(lsn);
            }
            let elapsed = start.elapsed();
            if elapsed >= timeout {
                return Err(ShadowError::Timeout {
                    what: format!("pg_last_wal_replay_lsn >= {:#X}", target),
                    elapsed,
                });
            }
            if cancel.is_cancelled() {
                return Err(ShadowError::Cancelled);
            }
            thread::sleep(self.config.wait_poll);
        }
    }

    /// [`wait_for_replay`](Self::wait_for_replay) without deadline, since
    /// a large backup WAL window replays for as long as it needs. Log
    /// progress each `report`, restart after a GUC floor pause. Postmaster
    /// exit or recovery end fails through probe errors, `cancel` through
    /// [`ShadowError::Cancelled`]
    pub fn wait_for_replay_reporting(
        &self,
        target: u64,
        report: Duration,
        cancel: &CancellationToken,
    ) -> Result<u64> {
        let target_lsn = format_pg_lsn(target).to_string();
        let mut prior = None;
        loop {
            match self.wait_for_replay_until(target, report, cancel) {
                Err(ShadowError::Timeout { .. }) => {}
                reached => return reached,
            }
            match self.try_pg_wal_replay_resume()? {
                ResumeOutcome::ResumedForFloor => {
                    tracing::warn!(
                        target: "walshadow::shadow",
                        target_lsn,
                        "shadow replay paused because GUC value is below primary; \
                         restarting with required value",
                    );
                    while self.is_running()? {
                        if cancel.is_cancelled() {
                            return Err(ShadowError::Cancelled);
                        }
                        thread::sleep(self.config.wait_poll);
                    }
                    if cancel.is_cancelled() {
                        return Err(ShadowError::Cancelled);
                    }
                    self.clear_stale_pid()?;
                    self.start_with_floor_retry(None, cancel)?;
                    continue;
                }
                ResumeOutcome::PausedForeign => tracing::warn!(
                    target: "walshadow::shadow",
                    target_lsn,
                    "shadow replay paused for a reason other than GUC floor \
                     (eg operator pg_wal_replay_pause); waiting for resume",
                ),
                ResumeOutcome::NotPaused => {}
            }
            let lsn = self.last_replay_lsn()?;
            tracing::info!(
                target: "walshadow::shadow",
                replay_lsn = lsn.map(|l| format_pg_lsn(l).to_string()),
                target_lsn,
                remaining_bytes = target.saturating_sub(lsn.unwrap_or(0)),
                advanced = lsn > prior,
                "shadow replaying toward bootstrap end_lsn",
            );
            prior = lsn;
        }
    }

    /// Resume only a GUC-floor pause; leave other pauses intact
    /// Low hot standby GUC pauses replay after `XLOG_PARAMETER_CHANGE`,
    /// which writes the raised values to `pg_control` before pausing, so
    /// `control_guc_floor` exceeding the running settings identifies that
    /// cause. Resume shuts server down, then next
    /// [`start_with_floor_retry`](Self::start_with_floor_retry) reads new
    /// value from `pg_control`. An operator `pg_wal_replay_pause` (or a
    /// recovery-target pause) leaves floor equal to running, so it holds
    pub fn try_pg_wal_replay_resume(&self) -> Result<ResumeOutcome> {
        if self.probe_one("SELECT pg_get_wal_replay_pause_state()")? == "not paused" {
            return Ok(ResumeOutcome::NotPaused);
        }
        if !self
            .control_guc_floor()?
            .exceeds(&self.running_guc_floor()?)
        {
            return Ok(ResumeOutcome::PausedForeign);
        }
        if let Err(e) = self.probe_one("SELECT pg_wal_replay_resume()")
            && !killed_by_shutdown(&e)
        {
            return Err(e);
        }
        Ok(ResumeOutcome::ResumedForFloor)
    }

    /// Read running GUC values with `current_setting`. Compare to
    /// [`control_guc_floor`](Self::control_guc_floor) to tell a floor-raise
    /// pause apart from other replay pauses
    fn running_guc_floor(&self) -> Result<SourceGucFloor> {
        let row = self.probe_one(
            "SELECT current_setting('max_connections'), \
             current_setting('max_worker_processes'), \
             current_setting('max_wal_senders'), \
             current_setting('max_prepared_transactions'), \
             current_setting('max_locks_per_transaction')",
        )?;
        let mut cols = row.split('|');
        let mut next = |name: &str| -> Result<u32> {
            cols.next()
                .ok_or_else(|| ShadowError::PsqlParse(format!("missing {name}")))
                .and_then(|v| {
                    v.parse()
                        .map_err(|_| ShadowError::PsqlParse(format!("{name} {v:?}")))
                })
        };
        Ok(SourceGucFloor {
            max_connections: next("max_connections")?,
            max_worker_processes: next("max_worker_processes")?,
            max_wal_senders: next("max_wal_senders")?,
            max_prepared_transactions: next("max_prepared_transactions")?,
            max_locks_per_transaction: next("max_locks_per_transaction")?,
        })
    }

    pub fn health(&self) -> Result<HealthReport> {
        let in_recovery = self.is_in_recovery()?;
        let replay_lsn = self.last_replay_lsn()?;
        let count_s = self.probe_one("SELECT count(*) FROM pg_class")?;
        let pg_class_count = count_s
            .parse::<u64>()
            .map_err(|e| ShadowError::PsqlParse(format!("count(*) FROM pg_class: {e}")))?;
        let pg_proc_relname =
            self.probe_one("SELECT relname FROM pg_class WHERE oid = 'pg_proc'::regclass")?;
        Ok(HealthReport {
            in_recovery,
            replay_lsn,
            pg_class_count,
            pg_proc_relname,
        })
    }

    // ----- internal --------------------------------------------------

    fn run<I, S>(&self, cmd: &str, args: I) -> Result<Output>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        let out = Command::new(self.config.bin(cmd))
            .args(args)
            .output()
            .map_err(|e| spawn_failed(cmd, e))?;
        self.check(cmd, out)
    }

    fn check(&self, cmd: &str, out: Output) -> Result<Output> {
        if out.status.success() {
            return Ok(out);
        }
        Err(ShadowError::Process {
            cmd: cmd.into(),
            status: out.status.code().unwrap_or(-1),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        })
    }
}

/// Missing binary names the command, any other spawn failure stays io
fn spawn_failed(cmd: &str, e: std::io::Error) -> ShadowError {
    if e.kind() == std::io::ErrorKind::NotFound {
        ShadowError::MissingBinary(cmd.into())
    } else {
        ShadowError::Io(e)
    }
}

fn primary_conninfo_line(conninfo: &str) -> String {
    format!("primary_conninfo = '{}'\n", conninfo.replace('\'', "''"))
}

/// Parse required GUC values from `pg_controldata`
/// `LC_ALL=C` keeps labels stable; two labels use abbreviated `xact`
fn parse_controldata_floor(text: &str) -> Result<SourceGucFloor> {
    let find = |key: &str| -> Result<u32> {
        text.lines()
            .find_map(|line| line.strip_prefix(key))
            .ok_or_else(|| ShadowError::ControlDataParse(format!("missing {key:?}")))
            .and_then(|rest| {
                let v = rest.trim();
                v.parse()
                    .map_err(|_| ShadowError::ControlDataParse(format!("{key} {v:?}")))
            })
    };
    Ok(SourceGucFloor {
        max_connections: find("max_connections setting:")?,
        max_worker_processes: find("max_worker_processes setting:")?,
        max_wal_senders: find("max_wal_senders setting:")?,
        max_prepared_transactions: find("max_prepared_xacts setting:")?,
        max_locks_per_transaction: find("max_locks_per_xact setting:")?,
    })
}

/// Read end of log, where appended `pg_ctl -l` writes latest attempt
fn log_tail(path: &Path) -> String {
    use std::io::{Read, Seek, SeekFrom};
    const TAIL: u64 = 4096;
    let Ok(mut f) = fs::File::open(path) else {
        return "<unreadable>".into();
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    let _ = f.seek(SeekFrom::Start(len.saturating_sub(TAIL)));
    let mut buf = Vec::with_capacity(len.min(TAIL) as usize);
    let _ = f.read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_pg_lsn_basic() {
        assert_eq!(crate::pg::parse_pg_lsn("0/0").unwrap(), 0);
        assert_eq!(crate::pg::parse_pg_lsn("0/1").unwrap(), 1);
        assert_eq!(crate::pg::parse_pg_lsn("0/16B3750").unwrap(), 0x016B3750);
        assert_eq!(crate::pg::parse_pg_lsn("1/0").unwrap(), 1u64 << 32);
        assert_eq!(
            crate::pg::parse_pg_lsn("FFFFFFFF/FFFFFFFF").unwrap(),
            u64::MAX
        );
    }

    #[test]
    fn parse_pg_lsn_rejects() {
        assert!(crate::pg::parse_pg_lsn("").is_err());
        assert!(crate::pg::parse_pg_lsn("nope").is_err());
        assert!(crate::pg::parse_pg_lsn("0").is_err());
        assert!(crate::pg::parse_pg_lsn("0/Z").is_err());
    }

    #[test]
    fn parse_controldata_floor_reads_all_five() {
        let text = "pg_control version number:            1300\n\
                    max_connections setting:              500\n\
                    max_worker_processes setting:         16\n\
                    max_wal_senders setting:              12\n\
                    max_prepared_xacts setting:           2\n\
                    max_locks_per_xact setting:           128\n\
                    WAL block size:                       8192\n";
        let floor = parse_controldata_floor(text).unwrap();
        assert_eq!(
            floor,
            SourceGucFloor {
                max_connections: 500,
                max_worker_processes: 16,
                max_wal_senders: 12,
                max_prepared_transactions: 2,
                max_locks_per_transaction: 128,
            }
        );
    }

    #[test]
    fn parse_controldata_floor_rejects_missing_key() {
        let err = parse_controldata_floor("max_connections setting: 100\n").unwrap_err();
        assert!(matches!(err, ShadowError::ControlDataParse(_)), "{err}");
        let err = parse_controldata_floor("max_connections setting: many\n").unwrap_err();
        assert!(
            err.to_string()
                .ends_with("max_connections setting: \"many\""),
            "{err}"
        );
    }

    #[test]
    fn root_data_dir_puts_socket_under_tmp() {
        let cfg = ShadowConfig::new("/".into(), "/filtered".into());
        assert_eq!(cfg.socket_dir, Path::new("/tmp/shadow_sock"));
    }

    #[test]
    fn floor_exceeds_running_only_when_some_field_higher() {
        let running = SourceGucFloor::default();
        // Equal floor is an operator/other pause, not a raised requirement
        assert!(!running.exceeds(&running));
        // Any single raised field flags the parameter-change pause
        for raised in [
            SourceGucFloor {
                max_connections: running.max_connections + 1,
                ..running
            },
            SourceGucFloor {
                max_worker_processes: running.max_worker_processes + 1,
                ..running
            },
            SourceGucFloor {
                max_wal_senders: running.max_wal_senders + 1,
                ..running
            },
            SourceGucFloor {
                max_prepared_transactions: running.max_prepared_transactions + 1,
                ..running
            },
            SourceGucFloor {
                max_locks_per_transaction: running.max_locks_per_transaction + 1,
                ..running
            },
        ] {
            assert!(raised.exceeds(&running), "{raised:?}");
        }
        // Lower control floor than running never counts as exceeding
        let lower = SourceGucFloor {
            max_connections: running.max_connections - 1,
            ..running
        };
        assert!(!lower.exceeds(&running));
    }

    #[test]
    fn config_socket_dir_default_sits_next_to_data_dir() {
        let cfg = ShadowConfig::new(
            PathBuf::from("/tmp/walshadow-test/data"),
            PathBuf::from("/tmp/walshadow-test/filtered"),
        );
        assert_eq!(
            cfg.socket_dir,
            PathBuf::from("/tmp/walshadow-test/shadow_sock")
        );
    }

    /// The oracle configures itself here, not through `materialize_conf`
    #[test]
    fn base_conf_raises_worker_slots_for_the_bridge_pool() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        fs::write(data_dir.join("postgresql.conf"), b"").unwrap();

        let mut cfg = ShadowConfig::new(data_dir.clone(), tmp.path().join("filtered"));
        cfg.socket_dir = tmp.path().join("sock");
        let mut bridge = BridgeConf::in_dir(&cfg.socket_dir);
        bridge.workers = 8;
        cfg.bridge = Some(bridge);
        Shadow::new(cfg).write_base_conf().unwrap();

        let conf = fs::read_to_string(data_dir.join("postgresql.conf")).unwrap();
        // Eight bridge workers and the replay worker
        let want = SourceGucFloor::default().max_worker_processes + 9;
        assert!(
            conf.contains(&format!("max_worker_processes = {want}\n")),
            "{conf}"
        );
        assert!(conf.contains("walshadow.bridge_workers = 8\n"), "{conf}");
        let replay = tmp.path().join("sock/walshadow-bridge.sock.replay");
        assert!(
            conf.contains(&format!(
                "walshadow.replay_socket_path = '{}'\n",
                replay.display()
            )),
            "{conf}"
        );
        assert!(
            conf.contains("walshadow.databases = '\"postgres\"'\n"),
            "{conf}"
        );
    }

    /// Workers multiply by database, and each name stays quoted so the
    /// worker's `SplitIdentifierString` keeps its case
    #[test]
    fn base_conf_seats_every_database() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        fs::write(data_dir.join("postgresql.conf"), b"").unwrap();

        let mut cfg = ShadowConfig::new(data_dir.clone(), tmp.path().join("filtered"));
        cfg.socket_dir = tmp.path().join("sock");
        let mut bridge = BridgeConf::in_dir(&cfg.socket_dir);
        bridge.workers = 3;
        bridge.databases = vec!["app".into(), "Billing".into()];
        bridge.replay_socket = None;
        cfg.bridge = Some(bridge.clone());
        Shadow::new(cfg).write_base_conf().unwrap();

        let conf = fs::read_to_string(data_dir.join("postgresql.conf")).unwrap();
        let want = SourceGucFloor::default().max_worker_processes + 6;
        assert!(
            conf.contains(&format!("max_worker_processes = {want}\n")),
            "{conf}"
        );
        assert!(
            conf.contains("walshadow.databases = '\"app\",\"Billing\"'\n"),
            "{conf}"
        );
        assert_eq!(bridge.sockets(), 6);
    }

    #[test]
    fn base_conf_without_a_bridge_keeps_the_plain_floor() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        fs::write(data_dir.join("postgresql.conf"), b"").unwrap();
        let cfg = ShadowConfig::new(data_dir.clone(), tmp.path().join("filtered"));
        Shadow::new(cfg).write_base_conf().unwrap();

        let conf = fs::read_to_string(data_dir.join("postgresql.conf")).unwrap();
        let want = SourceGucFloor::default().max_worker_processes;
        assert!(
            conf.contains(&format!("max_worker_processes = {want}\n")),
            "{conf}"
        );
    }

    #[test]
    fn materialize_conf_owns_every_conf_file() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        // Replace source config copied by BASE_BACKUP
        fs::write(data_dir.join("postgresql.conf"), b"port = 5432\n").unwrap();
        fs::write(
            data_dir.join("postgresql.auto.conf"),
            b"listen_addresses = '*'\n",
        )
        .unwrap();
        let mut cfg = ShadowConfig::new(data_dir.clone(), tmp.path().join("filtered"));
        cfg.port = 5440;
        let shadow = Shadow::new(cfg);
        let floor = SourceGucFloor {
            max_connections: 500,
            ..SourceGucFloor::default()
        };
        shadow
            .materialize_conf(&floor, Some("host=127.0.0.1 port=5441 user=walshadow"))
            .unwrap();

        let conf = fs::read_to_string(data_dir.join("postgresql.conf")).unwrap();
        assert!(conf.contains("port = 5440"), "{conf}");
        assert!(
            !conf.contains("port = 5432"),
            "source config must be replaced: {conf}"
        );
        assert!(conf.contains("fsync = on"), "{conf}");
        assert!(conf.contains("max_connections = 500"), "{conf}");
        assert!(conf.contains("max_locks_per_transaction = 64"), "{conf}");
        assert!(conf.contains("restore_command"), "{conf}");
        assert!(conf.contains("recovery_target_timeline"), "{conf}");
        assert!(
            conf.contains("primary_conninfo = 'host=127.0.0.1"),
            "{conf}"
        );

        let auto = fs::read_to_string(data_dir.join("postgresql.auto.conf")).unwrap();
        assert!(
            !auto.contains("listen_addresses"),
            "auto.conf must be empty: {auto}"
        );
        let hba = fs::read_to_string(data_dir.join("pg_hba.conf")).unwrap();
        assert!(hba.contains("local replication all trust"), "{hba}");
        assert!(!hba.contains("host "), "socket-only: {hba}");
        assert!(data_dir.join("pg_ident.conf").exists());
    }

    #[test]
    fn materialize_conf_skips_conninfo_when_absent() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let cfg = ShadowConfig::new(data_dir.clone(), tmp.path().join("filtered"));
        let shadow = Shadow::new(cfg);
        shadow
            .materialize_conf(&SourceGucFloor::default(), None)
            .unwrap();
        let conf = fs::read_to_string(data_dir.join("postgresql.conf")).unwrap();
        assert!(!conf.contains("primary_conninfo"), "{conf}");
        assert!(conf.contains("restore_command"), "{conf}");
    }

    /// PostgreSQL uses last value when a setting appears more than once
    #[test]
    fn materialize_conf_includes_conf_dir_between_defaults_and_owned() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let mut cfg = ShadowConfig::new(data_dir.clone(), tmp.path().join("filtered"));
        cfg.conf_dir = Some(PathBuf::from("/etc/it's"));
        Shadow::new(cfg)
            .materialize_conf(&SourceGucFloor::default(), None)
            .unwrap();
        let conf = fs::read_to_string(data_dir.join("postgresql.conf")).unwrap();
        let at = |s: &str| conf.find(s).unwrap_or_else(|| panic!("no {s} in {conf}"));
        let include = at("include_dir = '/etc/it''s'\n");
        assert!(at("shared_buffers") < include && include < at("hot_standby"));
    }

    #[test]
    fn clear_stale_pid_reports_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        fs::create_dir_all(&data_dir).unwrap();
        let shadow = Shadow::new(ShadowConfig::new(
            data_dir.clone(),
            tmp.path().join("filtered"),
        ));
        assert!(!shadow.data_dir_initialized());
        assert!(!shadow.clear_stale_pid().unwrap());
        fs::write(data_dir.join("postmaster.pid"), b"1234\n").unwrap();
        assert!(shadow.clear_stale_pid().unwrap());
        assert!(!data_dir.join("postmaster.pid").exists());
        fs::write(data_dir.join("PG_VERSION"), b"17\n").unwrap();
        assert!(shadow.data_dir_initialized());
        fs::create_dir(data_dir.join("postmaster.pid")).unwrap();
        assert!(matches!(shadow.clear_stale_pid(), Err(ShadowError::Io(_))));
    }

    fn stub_bin(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        fs::write(path, format!("#!/bin/sh\n{body}\n")).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    /// Poll a starting postmaster until `postmaster.pid` reports ready
    #[test]
    fn wait_started_polls_until_ready() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let data = tmp.path().join("data");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&data).unwrap();
        // Count status probes so the test knows a poll sleep happened
        stub_bin(&bin.join("pg_ctl"), "echo >> \"$2/probes\"");
        let pid = data.join("postmaster.pid");
        let pidfile =
            |status: &str| format!("1\n{}\n0\n5432\n/tmp\n\n0 0\n{status}\n", data.display());
        fs::write(&pid, pidfile("starting")).unwrap();
        let mut cfg = ShadowConfig::new(data.clone(), tmp.path().join("filtered"));
        cfg.pg_bin_dir = Some(bin);
        cfg.wait_poll = Duration::from_millis(5);
        let waiter = thread::spawn(move || {
            Shadow::new(cfg)
                .wait_started(&CancellationToken::new())
                .unwrap()
        });
        let probes = || fs::read_to_string(data.join("probes")).map_or(0, |s| s.lines().count());
        while probes() < 2 && !waiter.is_finished() {
            thread::sleep(Duration::from_millis(1));
        }
        fs::write(&pid, pidfile("ready")).unwrap();
        assert!(waiter.join().unwrap());
        assert!(probes() >= 2);
    }

    /// Unreadable running settings must not read as an unraised floor: a
    /// resume there would shut a shadow down for an operator's pause
    #[test]
    fn resume_propagates_failed_settings_probe() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        stub_bin(
            &bin.join("psql"),
            "case \"$*\" in *current_setting*) exit 1;; esac\necho paused",
        );
        stub_bin(
            &bin.join("pg_controldata"),
            "echo 'max_connections setting: 500'\n\
             echo 'max_worker_processes setting: 16'\n\
             echo 'max_wal_senders setting: 12'\n\
             echo 'max_prepared_xacts setting: 2'\n\
             echo 'max_locks_per_xact setting: 128'",
        );
        let mut cfg = ShadowConfig::new(tmp.path().join("data"), tmp.path().join("filtered"));
        cfg.pg_bin_dir = Some(bin);
        let err = Shadow::new(cfg).try_pg_wal_replay_resume().unwrap_err();
        assert!(matches!(err, ShadowError::Process { .. }), "{err}");
    }

    /// Read probe responses from `answers/<key>`; reject databases with `no_db_<name>`
    fn psql_stub(tmp: &Path) -> (ShadowConfig, PathBuf) {
        let bin = tmp.join("bin");
        let answers = bin.join("answers");
        fs::create_dir_all(&answers).unwrap();
        fs::create_dir_all(tmp.join("data")).unwrap();
        stub_bin(
            &bin.join("psql"),
            r#"dir=$(dirname "$0")
while [ $# -gt 0 ]; do
  case "$1" in -d) db=$2; shift;; -c) sql=$2; shift;; esac
  shift
done
[ -e "$dir/no_db_$db" ] && { echo "database \"$db\" does not exist" >&2; exit 2; }
case "$sql" in
  *pg_is_in_recovery*) key=recovery;;
  *pg_last_wal_replay_lsn*) key=replay;;
  *data_directory*) key=data_directory;;
  *restore_command*) key=restore_command;;
  *socket_path*) key=socket_path;;
  *bridge_workers*) key=bridge_workers;;
  *"count(*)"*) key=count;;
  *current_setting*) key=settings;;
  *pause_state*) key=pause;;
  *) key=other;;
esac
printf '%s\n' "$db" >> "$dir/dbs"
printf '%s\n' "$key" >> "$dir/keys"
[ -e "$dir/fail_$key" ] && { cat "$dir/fail_$key" >&2; exit 2; }
cat "$dir/answers/$key""#,
        );
        let mut cfg = ShadowConfig::new(tmp.join("data"), tmp.join("filtered"));
        cfg.pg_bin_dir = Some(bin);
        cfg.dbname = "app".into();
        cfg.wait_poll = Duration::from_millis(1);
        (cfg, answers)
    }

    fn answer(answers: &Path, key: &str, value: &str) {
        fs::write(answers.join(key), format!("{value}\n")).unwrap();
    }

    #[test]
    fn validate_running_names_each_mismatch() {
        let tmp = tempfile::tempdir().unwrap();
        let (mut cfg, answers) = psql_stub(tmp.path());
        let mut bridge = BridgeConf::in_dir(&cfg.socket_dir);
        bridge.workers = 2;
        cfg.bridge = Some(bridge.clone());
        let shadow = Shadow::new(cfg.clone());
        let incompatible = |want: &str| {
            assert_eq!(
                shadow.validate_running().unwrap_err().to_string(),
                ShadowError::Incompatible(want.into()).to_string()
            );
        };

        answer(&answers, "recovery", "f");
        assert!(matches!(
            shadow.validate_running(),
            Err(ShadowError::NotInRecovery)
        ));
        answer(&answers, "recovery", "t");
        answer(&answers, "data_directory", tmp.path().to_str().unwrap());
        incompatible("data_directory differs");
        answer(&answers, "data_directory", cfg.data_str());
        answer(&answers, "restore_command", "cp /elsewhere/%f %p");
        incompatible("restore_command differs");
        let restore = format!("cp {}/%f %p", cfg.filter_out_dir.display());
        answer(&answers, "restore_command", &restore);
        answer(&answers, "socket_path", "/elsewhere.sock");
        incompatible("bridge socket differs");
        answer(
            &answers,
            "socket_path",
            bridge.socket_path.to_str().unwrap(),
        );
        answer(&answers, "bridge_workers", "1");
        incompatible("bridge worker increase requires shadow restart");
        answer(&answers, "bridge_workers", "2");
        shadow.validate_running().unwrap();
        // No bridge configured, so worker count goes unchecked
        answer(&answers, "bridge_workers", "1");
        cfg.bridge = None;
        Shadow::new(cfg).validate_running().unwrap();
    }

    #[test]
    fn probes_parse_and_fall_back_to_configured_database() {
        let tmp = tempfile::tempdir().unwrap();
        let (cfg, answers) = psql_stub(tmp.path());
        fs::write(answers.parent().unwrap().join("no_db_postgres"), b"").unwrap();
        let shadow = Shadow::new(cfg);

        answer(&answers, "recovery", "maybe");
        let err = shadow.is_in_recovery().unwrap_err();
        assert!(err.to_string().contains("got \"maybe\""), "{err}");
        let dbs = fs::read_to_string(answers.parent().unwrap().join("dbs")).unwrap();
        assert_eq!(dbs, "app\n", "probe must use configured database");

        answer(&answers, "replay", "not-an-lsn");
        assert!(matches!(
            shadow.last_replay_lsn(),
            Err(ShadowError::PsqlParse(_))
        ));

        answer(&answers, "recovery", "t");
        answer(&answers, "replay", "0/10");
        answer(&answers, "count", "many");
        let err = shadow.health().unwrap_err();
        assert!(err.to_string().contains("count(*) FROM pg_class"), "{err}");

        answer(&answers, "pause", "paused");
        let controldata = answers.parent().unwrap().join("pg_controldata");
        stub_bin(
            &controldata,
            "echo 'max_connections setting: 500'\n\
             echo 'max_worker_processes setting: 16'\n\
             echo 'max_wal_senders setting: 12'\n\
             echo 'max_prepared_xacts setting: 2'\n\
             echo 'max_locks_per_xact setting: 128'",
        );
        for (row, want) in [
            ("100|8", "missing max_wal_senders"),
            ("100|8|x|0|64", "max_wal_senders \"x\""),
        ] {
            answer(&answers, "settings", row);
            let err = shadow.try_pg_wal_replay_resume().unwrap_err();
            assert!(err.to_string().contains(want), "{want}: {err}");
        }

        answer(&answers, "settings", "100|8|10|0|64");
        let refused = answers.parent().unwrap().join("fail_other");
        fs::write(
            &refused,
            "permission denied for function pg_wal_replay_resume",
        )
        .unwrap();
        let err = shadow.try_pg_wal_replay_resume().unwrap_err();
        assert!(err.to_string().contains("permission denied"), "{err}");
        fs::write(
            &refused,
            "WARNING:  terminating connection because of crash of another server process",
        )
        .unwrap();
        assert_eq!(
            shadow.try_pg_wal_replay_resume().unwrap(),
            ResumeOutcome::ResumedForFloor
        );
    }

    /// Stalled replay keeps waiting past each report, ends once it reaches target
    #[test]
    fn wait_for_replay_reporting_outlasts_stall() {
        let tmp = tempfile::tempdir().unwrap();
        let (cfg, answers) = psql_stub(tmp.path());
        let shadow = Shadow::new(cfg);
        answer(&answers, "recovery", "t");
        answer(&answers, "replay", "0/10");
        answer(&answers, "pause", "not paused");
        let keys = answers.with_file_name("keys");
        let reports = move || {
            fs::read_to_string(&keys).map_or(0, |s| s.lines().filter(|k| *k == "pause").count())
        };
        let catch_up = std::thread::spawn(move || {
            while reports() < 2 {
                std::thread::sleep(Duration::from_millis(1));
            }
            answer(&answers, "replay", "0/11");
        });
        let reached = shadow.wait_for_replay_reporting(
            0x11,
            Duration::from_millis(5),
            &CancellationToken::new(),
        );
        catch_up.join().unwrap();
        assert_eq!(reached.unwrap(), 0x11);
        // Cancel lands between polls, not at next report
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(matches!(
            shadow.wait_for_replay_reporting(0x12, Duration::from_secs(60), &cancel),
            Err(ShadowError::Cancelled)
        ));
    }

    /// Foreign pause holds, floor pause restarts shadow and replay resumes
    #[test]
    fn wait_for_replay_reporting_restarts_on_floor_pause() {
        let tmp = tempfile::tempdir().unwrap();
        let (cfg, answers) = psql_stub(tmp.path());
        let bin = answers.parent().unwrap().to_path_buf();
        // Floor matches running settings once, then replay raises it
        stub_bin(
            &bin.join("pg_controldata"),
            "dir=$(dirname \"$0\")\n\
             echo >> \"$dir/controldata_calls\"\n\
             n=100; [ \"$(wc -l < \"$dir/controldata_calls\")\" -gt 1 ] && n=200\n\
             echo \"max_connections setting: $n\"\n\
             echo 'max_worker_processes setting: 8'\n\
             echo 'max_wal_senders setting: 10'\n\
             echo 'max_prepared_xacts setting: 0'\n\
             echo 'max_locks_per_xact setting: 64'",
        );
        // Report running once per `running` marker, start lets replay reach 0/11
        stub_bin(
            &bin.join("pg_ctl"),
            "dir=$(dirname \"$0\")\n\
             case \"$*\" in\n\
               *status) rm \"$dir/running\" 2>/dev/null || exit 3;;\n\
               *start) echo 0/11 > \"$dir/answers/replay\";;\n\
             esac",
        );
        fs::write(bin.join("running"), b"").unwrap();
        let shadow = Shadow::new(cfg);
        answer(&answers, "recovery", "t");
        answer(&answers, "replay", "0/10");
        answer(&answers, "pause", "paused");
        answer(&answers, "settings", "100|8|10|0|64");
        answer(&answers, "other", "");
        let reached =
            shadow.wait_for_replay_reporting(0x11, Duration::ZERO, &CancellationToken::new());
        assert_eq!(reached.unwrap(), 0x11);
        let keys = fs::read_to_string(bin.join("keys")).unwrap();
        assert_eq!(keys.matches("pause").count(), 2, "{keys}");
        assert!(!bin.join("running").exists());
        // Cancel ends wait for floor-paused postmaster to exit, and skips
        // restart once it has
        let cancel = CancellationToken::new();
        cancel.cancel();
        answer(&answers, "replay", "0/10");
        for running in [true, false] {
            if running {
                fs::write(bin.join("running"), b"").unwrap();
            }
            assert!(matches!(
                shadow.wait_for_replay_reporting(0x12, Duration::ZERO, &cancel),
                Err(ShadowError::Cancelled)
            ));
        }
        assert_eq!(
            fs::read_to_string(answers.join("replay")).unwrap().trim(),
            "0/10"
        );
    }

    #[test]
    fn wait_for_replay_stops_on_promotion_or_timeout() {
        let tmp = tempfile::tempdir().unwrap();
        let (cfg, answers) = psql_stub(tmp.path());
        let shadow = Shadow::new(cfg);
        answer(&answers, "recovery", "t");
        answer(&answers, "replay", "0/10");
        assert_eq!(shadow.wait_for_replay(0x10, Duration::ZERO).unwrap(), 0x10);
        let err = shadow
            .wait_for_replay(0x11, Duration::from_millis(5))
            .unwrap_err()
            .to_string();
        let want = "timeout waiting for pg_last_wal_replay_lsn >= 0x11 after";
        assert!(err.starts_with(want), "{err}");
        // Replay reaches target only once a poll has slept
        let dbs = answers.with_file_name("dbs");
        let probes = move || fs::read_to_string(&dbs).unwrap().lines().count();
        let polled = probes() + 3;
        let catch_up = std::thread::spawn(move || {
            while probes() < polled {
                std::thread::sleep(Duration::from_millis(1));
            }
            answer(&answers, "replay", "0/11");
            answers
        });
        let reached = shadow.wait_for_replay(0x11, Duration::from_secs(10));
        let answers = catch_up.join().unwrap();
        assert_eq!(reached.unwrap(), 0x11);
        answer(&answers, "recovery", "f");
        assert!(matches!(
            shadow.wait_for_replay(0x11, Duration::ZERO),
            Err(ShadowError::NotInRecovery)
        ));
    }

    /// WAL replay can raise recovery GUC minimums in `pg_control`
    #[test]
    fn floor_retry_restarts_until_floor_settles() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let data = tmp.path().join("data");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&data).unwrap();
        fs::write(bin.join("max_connections"), "100\n").unwrap();
        stub_bin(
            &bin.join("pg_controldata"),
            "dir=$(dirname \"$0\")\n\
             echo \"max_connections setting: $(cat \"$dir/max_connections\")\"\n\
             echo 'max_worker_processes setting: 8'\n\
             echo 'max_wal_senders setting: 10'\n\
             echo 'max_prepared_xacts setting: 0'\n\
             echo 'max_locks_per_xact setting: 64'",
        );
        stub_bin(
            &bin.join("pg_ctl"),
            "[ \"$8\" = start ] || exit 1\n\
             dir=$(dirname \"$0\")\n\
             echo >> \"$dir/starts\"\n\
             while [ -e \"$dir/hold\" ]; do sleep 0.01; done\n\
             n=$(wc -l < \"$dir/starts\")\n\
             echo \"attempt $n\" >> \"$4\"\n\
             echo 200 > \"$dir/max_connections\"\n\
             echo 'pg_ctl: could not start server' >&2\n\
             exit 1",
        );
        // Exclude old output from startup log tail
        fs::write(data.join("startup.log"), format!("{}\n", "x".repeat(5000))).unwrap();
        fs::write(data.join("postmaster.pid"), b"1\n").unwrap();
        let mut cfg = ShadowConfig::new(data.clone(), tmp.path().join("filtered"));
        cfg.pg_bin_dir = Some(bin.clone());
        let shadow = Shadow::new(cfg);

        let err = shadow
            .start_with_floor_retry(None, &CancellationToken::new())
            .unwrap_err()
            .to_string();
        let stderr = err.strip_prefix("pg_ctl failed (exit 1): ").unwrap();
        let (head, tail) = stderr.split_once("\nstartup.log tail:\n").unwrap();
        assert_eq!(head, "pg_ctl: could not start server\n");
        assert!(tail.ends_with("attempt 1\nattempt 2\n"), "{tail}");
        assert_eq!(tail.len(), 4096);
        assert_eq!(fs::read_to_string(bin.join("starts")).unwrap(), "\n\n");
        assert!(!data.join("postmaster.pid").exists());
        let conf = fs::read_to_string(data.join("postgresql.conf")).unwrap();
        assert!(conf.contains("max_connections = 200"), "{conf}");

        // Teardown skips start, and restart for raised floor
        fs::write(bin.join("max_connections"), "100\n").unwrap();
        let cancel = CancellationToken::new();
        cancel.cancel();
        assert!(matches!(
            shadow.start_with_floor_retry(None, &cancel),
            Err(ShadowError::Cancelled)
        ));
        assert_eq!(fs::read_to_string(bin.join("starts")).unwrap(), "\n\n");
        fs::write(bin.join("hold"), b"").unwrap();
        let cancel = CancellationToken::new();
        let res = thread::scope(|scope| {
            let start = scope.spawn(|| shadow.start_with_floor_retry(None, &cancel));
            while fs::read_to_string(bin.join("starts")).unwrap() != "\n\n\n" {
                thread::sleep(Duration::from_millis(1));
            }
            cancel.cancel();
            fs::remove_file(bin.join("hold")).unwrap();
            start.join().unwrap()
        });
        assert!(matches!(res, Err(ShadowError::Cancelled)), "{res:?}");
        assert_eq!(fs::read_to_string(bin.join("starts")).unwrap(), "\n\n\n");
    }

    /// `pg_ctl start` stub that records its pid and waits, ending with 130
    /// on SIGINT. `status` reports running once `postmaster.pid` exists
    fn start_waiter_stub() -> (tempfile::TempDir, PathBuf, Shadow) {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let data = tmp.path().join("data");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&data).unwrap();
        stub_bin(
            &bin.join("pg_ctl"),
            "dir=$(dirname \"$0\")\n\
             if [ \"$3\" = status ]; then echo >> \"$dir/probes\"; [ -e \"$2/postmaster.pid\" ] || exit 3; exit 0; fi\n\
             trap 'echo int > \"$dir/signal\"; exit 130' INT\n\
             echo $$ > \"$dir/waiter.tmp\"; mv \"$dir/waiter.tmp\" \"$dir/waiter\"\n\
             while :; do sleep 0.01; done",
        );
        let mut cfg = ShadowConfig::new(data, tmp.path().join("filtered"));
        cfg.pg_bin_dir = Some(bin.clone());
        cfg.wait_poll = Duration::from_millis(5);
        (tmp, bin, Shadow::new(cfg))
    }

    fn waiter_pid(bin: &Path) -> libc::pid_t {
        loop {
            if let Ok(pid) = fs::read_to_string(bin.join("waiter")) {
                return pid.trim().parse().unwrap();
            }
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Zombie still answers signal 0, so ESRCH means reaped
    fn reaped(pid: libc::pid_t) -> bool {
        // SAFETY: signal 0 only checks existence
        let gone = unsafe { libc::kill(pid, 0) } == -1;
        gone && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
    }

    /// Cancel before postmaster.pid keeps waiting, since killing pg_ctl then
    /// would leave owner unable to find postmaster
    #[test]
    fn cancelled_start_detaches_once_pidfile_appears() {
        let (tmp, bin, shadow) = start_waiter_stub();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let res = thread::scope(|scope| {
            let start = scope.spawn(|| shadow.start_cancellable(&cancel));
            let pid = waiter_pid(&bin);
            let probes = || fs::read_to_string(bin.join("probes")).map_or(0, |s| s.len());
            while probes() < 2 {
                thread::sleep(Duration::from_millis(1));
            }
            let early = start.is_finished();
            fs::write(tmp.path().join("data/postmaster.pid"), b"1\n").unwrap();
            (start.join().unwrap(), pid, early)
        });
        assert!(!res.2, "start ended before postmaster.pid");
        assert!(matches!(res.0, Err(ShadowError::Cancelled)), "{:?}", res.0);
        assert!(reaped(res.1));
        assert!(!bin.join("signal").exists());
    }

    /// Failed probe interrupts waiter, which makes real pg_ctl stop postmaster
    #[test]
    fn failed_probe_interrupts_and_reaps_waiter() {
        let (_tmp, bin, shadow) = start_waiter_stub();
        let cancel = CancellationToken::new();
        let res = thread::scope(|scope| {
            let start = scope.spawn(|| shadow.start_cancellable(&cancel));
            let pid = waiter_pid(&bin);
            // Running script keeps its fd, later `status` cannot spawn
            fs::remove_file(bin.join("pg_ctl")).unwrap();
            cancel.cancel();
            (start.join().unwrap(), pid)
        });
        assert!(
            matches!(&res.0, Err(ShadowError::Io(e)) if e.kind() == std::io::ErrorKind::NotFound),
            "{:?}",
            res.0
        );
        assert!(reaped(res.1));
        assert_eq!(fs::read_to_string(bin.join("signal")).unwrap(), "int\n");
    }

    /// Running postmaster without a pidfile has exited, unreadable one fails
    #[test]
    fn postmaster_instance_reads_pid_and_start_time() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        fs::create_dir_all(&data).unwrap();
        let shadow = Shadow::new(ShadowConfig::new(data.clone(), tmp.path().join("f")));
        assert_eq!(shadow.postmaster_instance().unwrap(), None);
        let pid = data.join("postmaster.pid");
        // Postmaster writes the file in steps
        fs::write(&pid, "4242\n").unwrap();
        assert_eq!(shadow.postmaster_instance().unwrap(), None);
        fs::write(&pid, "4242\n/data\n1765000000\n5432\n").unwrap();
        assert_eq!(
            shadow.postmaster_instance().unwrap(),
            Some(PostmasterInstance {
                pid: 4242,
                started: 1765000000
            })
        );
        fs::remove_file(&pid).unwrap();
        fs::create_dir(&pid).unwrap();
        assert!(matches!(
            shadow.postmaster_instance(),
            Err(ShadowError::Io(e)) if e.kind() == std::io::ErrorKind::IsADirectory
        ));
    }

    #[test]
    fn wait_started_reads_pidfile_absence_and_faults() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        let data = tmp.path().join("data");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&data).unwrap();
        stub_bin(&bin.join("pg_ctl"), "exit 0");
        let mut cfg = ShadowConfig::new(data.clone(), tmp.path().join("filtered"));
        cfg.pg_bin_dir = Some(bin);
        let shadow = Shadow::new(cfg);
        let cancel = CancellationToken::new();
        assert!(!shadow.wait_started(&cancel).unwrap());
        fs::create_dir(data.join("postmaster.pid")).unwrap();
        let err = shadow.wait_started(&cancel).unwrap_err();
        assert!(
            matches!(&err, ShadowError::Io(e) if e.kind() == std::io::ErrorKind::IsADirectory),
            "{err}"
        );
    }

    /// Binary present but not executable is an io fault, not a missing one
    #[test]
    fn unexecutable_binaries_surface_io() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        for name in ["pg_controldata", "pg_ctl"] {
            fs::write(bin.join(name), "").unwrap();
        }
        let mut cfg = ShadowConfig::new(tmp.path().join("data"), tmp.path().join("filtered"));
        cfg.pg_bin_dir = Some(bin);
        let shadow = Shadow::new(cfg);
        let denied = |r: Result<()>| {
            let err = r.unwrap_err();
            assert!(
                matches!(&err, ShadowError::Io(e) if e.kind() == std::io::ErrorKind::PermissionDenied),
                "{err}"
            );
        };
        denied(shadow.control_guc_floor().map(drop));
        denied(shadow.stop());
    }

    #[test]
    fn missing_binaries_name_the_binary() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        fs::create_dir_all(&bin).unwrap();
        let mut cfg = ShadowConfig::new(tmp.path().join("data"), tmp.path().join("filtered"));
        cfg.pg_bin_dir = Some(bin);
        let shadow = Shadow::new(cfg);
        let missing = |r: Result<()>, want: &str| {
            assert_eq!(
                r.unwrap_err().to_string(),
                ShadowError::MissingBinary(want.into()).to_string()
            );
        };
        missing(shadow.control_guc_floor().map(drop), "pg_controldata");
        missing(shadow.stop(), "pg_ctl");
        missing(shadow.start(), "pg_ctl");
        assert_eq!(log_tail(&tmp.path().join("absent.log")), "<unreadable>");
    }
}

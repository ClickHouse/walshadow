//! Owned shadow PG: conf materialization, start, and supervised restart.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use walrus::pg::backup::format_pg_lsn;
use walshadow::emitter_config::EmitterConfig;
use walshadow::pg::socket_conninfo;
use walshadow::shadow::{ResumeOutcome, Shadow, ShadowConfig, ShadowError};
use walshadow::task_scope;

use crate::args::Args;

/// tokio_postgres client against shadow over its unix socket, for
/// [`walshadow::preflight::run`] which needs SQL access independent of
/// [`ShadowCatalog`](walshadow::shadow_catalog::ShadowCatalog)'s replay-LSN-gated path.
pub(crate) async fn open_shadow_sql_client(
    socket_dir: &std::path::Path,
    port: u16,
    user: &str,
    dbname: &str,
) -> Result<tokio_postgres::Client> {
    let socket = socket_dir.to_str().context("shadow-socket-dir not UTF-8")?;
    let conninfo = socket_conninfo(socket, port, user, dbname);
    let (client, conn) = tokio_postgres::connect(&conninfo, tokio_postgres::NoTls)
        .await
        .context(format!("preflight: open shadow sql client ({conninfo})"))?;
    task_scope::detach(conn);
    Ok(client)
}

pub(crate) fn bridge_pool_size(ch_config: Option<&EmitterConfig>) -> usize {
    ch_config
        .map_or(1, |cfg| cfg.inserter_pool_size)
        .clamp(1, walshadow::bridge::MAX_BRIDGE_WORKERS)
}

pub(crate) fn build_owned_shadow(
    args: &Args,
    dbname: &str,
    databases: &[String],
    data_dir: PathBuf,
    workers: usize,
) -> Shadow {
    let mut cfg = ShadowConfig::new(data_dir, args.out_dir.clone());
    cfg.port = args.shadow_port;
    cfg.socket_dir = args.shadow_socket_dir.clone();
    cfg.ctl_timeout = Duration::from_secs(args.shadow_connect_timeout);
    cfg.user = args.shadow_user.clone();
    cfg.dbname = dbname.to_string();
    cfg.conf_dir = args.shadow_conf_dir.clone();
    let mut bridge = walshadow::shadow::BridgeConf::in_dir(&cfg.socket_dir);
    bridge.socket_path = args.bridge_socket_path();
    bridge.library_dir = args.bridge_lib_dir.clone();
    bridge.workers = workers;
    bridge.databases = databases.to_vec();
    cfg.bridge = Some(bridge);
    Shadow::new(cfg)
}

pub(crate) fn walsender_primary_conninfo(bind: SocketAddr) -> String {
    format!(
        "host={} port={} user=walshadow application_name=shadow sslmode=disable",
        bind.ip(),
        bind.port(),
    )
}

const REPLAY_REPORT: Duration = Duration::from_secs(10);

/// Supervisor pacing: liveness probe period, and restart backoff doubling
/// from `restart` up to `restart_max`
#[derive(Clone, Copy)]
pub(crate) struct SupervisePace {
    pub(crate) probe: Duration,
    pub(crate) restart: Duration,
    pub(crate) restart_max: Duration,
}

pub(crate) const SUPERVISE_PACE: SupervisePace = SupervisePace {
    probe: Duration::from_secs(2),
    restart: Duration::from_secs(1),
    restart_max: Duration::from_secs(60),
};

enum Cmd {
    Start {
        replay_target: Option<u64>,
        adopt: bool,
        cancel: CancellationToken,
        done: oneshot::Sender<Result<()>>,
    },
    Supervise {
        conninfo: String,
        pace: SupervisePace,
        done: oneshot::Sender<()>,
    },
}

/// Sole driver of daemon-owned postmaster. One thread runs start, replay
/// wait, supervised restart, reconfiguration and stop in turn, so none
/// races another. Closing interrupts the op in flight and drops queued
/// ones, then stops postmaster unless `keep_running`. Spawn before start,
/// so every exit path after it settles what started
pub(crate) struct ShadowOwner {
    shadow: Arc<Shadow>,
    keep_running: bool,
    closing: CancellationToken,
    worker: Option<Worker>,
    restart_failures: Arc<AtomicU64>,
}

struct Worker {
    cmds: mpsc::Sender<Cmd>,
    thread: std::thread::JoinHandle<()>,
}

impl ShadowOwner {
    pub(crate) fn spawn(shadow: Shadow, keep_running: bool) -> Self {
        let shadow = Arc::new(shadow);
        let closing = CancellationToken::new();
        let (cmds, rx) = mpsc::channel();
        let restart_failures = Arc::new(AtomicU64::new(0));
        let mut run = Run {
            shadow: shadow.clone(),
            closing: closing.clone(),
            supervision: None,
            restart_failures: restart_failures.clone(),
        };
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let thread = std::thread::Builder::new()
            .name("shadow-owner".into())
            .spawn(move || tracing::dispatcher::with_default(&dispatch, || run.serve(&rx)))
            .expect("spawn shadow owner thread");
        Self {
            shadow,
            keep_running,
            closing,
            worker: Some(Worker { cmds, thread }),
            restart_failures,
        }
    }

    /// For read-only probes. Lifecycle changes go through owner
    pub(crate) fn shadow(&self) -> &Arc<Shadow> {
        &self.shadow
    }

    /// Failed attempts to restart shadow PostgreSQL
    pub(crate) fn restart_failures(&self) -> &Arc<AtomicU64> {
        &self.restart_failures
    }

    /// Start shadow using archived WAL, writing `standby.signal` first
    /// After fresh bootstrap, wait for backup `end_lsn` in `replay_target`;
    /// direct mode includes required WAL in `base.tar`
    /// `adopt` reuses a postmaster left running by a prior daemon. Without
    /// it, restart one left alive by an unclean exit so it binds this
    /// daemon's port and socket
    /// Dropping returned future ends start, leaving postmaster to owner
    pub(crate) async fn start(&self, replay_target: Option<u64>, adopt: bool) -> Result<()> {
        let cancel = self.closing.child_token();
        let _cancel_on_drop = cancel.clone().drop_guard();
        let (done, rx) = oneshot::channel();
        self.send(Cmd::Start {
            replay_target,
            adopt,
            cancel,
            done,
        });
        rx.await.context("shadow owner closed during start")?
    }

    /// Point running shadow at walsender, then restart it there with backoff
    /// once stopped, resuming GUC floor pauses. Pointing first keeps reply
    /// from queueing behind a restart that waits on archive recovery
    pub(crate) async fn supervise(&self, conninfo: String, pace: SupervisePace) {
        let (done, rx) = oneshot::channel();
        self.send(Cmd::Supervise {
            conninfo,
            pace,
            done,
        });
        let _ = rx.await;
    }

    /// Send fails only after owner thread exits, dropping command and its reply
    fn send(&self, cmd: Cmd) {
        let worker = self.worker.as_ref().expect("shadow owner open");
        let _ = worker.cmds.send(cmd);
    }

    /// Settle op in flight, then stop postmaster unless `keep_running`
    pub(crate) async fn shutdown(mut self) {
        if let Err(e) = self.close(self.keep_running).await {
            tracing::warn!(target: "walshadow::shadow", error = %e, "shadow stop on shutdown failed");
        }
    }

    /// Settle op in flight and stop postmaster, as before restarting it
    /// under another config
    pub(crate) async fn stop(mut self) -> Result<()> {
        self.close(false).await
    }

    async fn close(&mut self, keep: bool) -> Result<()> {
        let settle = self.begin_close(keep);
        tokio::task::spawn_blocking(settle)
            .await
            .context("shadow owner close")?
    }

    /// Interrupt op in flight and drop queued ones. Returned closure joins
    /// owner thread, then stops postmaster unless `keep`
    fn begin_close(&mut self, keep: bool) -> impl FnOnce() -> Result<()> + Send + 'static {
        self.closing.cancel();
        let Worker { cmds, thread } = self.worker.take().expect("shadow owner open");
        drop(cmds);
        let shadow = self.shadow.clone();
        move || {
            anyhow::ensure!(thread.join().is_ok(), "shadow owner panicked");
            if !keep && shadow.is_running().context("shadow status probe")? {
                shadow.stop().context("stop shadow")?;
            }
            Ok(())
        }
    }
}

/// Fallback for exits that skip [`ShadowOwner::shutdown`]. Daemon is
/// exiting, so blocking on stop cannot delay other work
impl Drop for ShadowOwner {
    fn drop(&mut self) {
        if self.worker.is_none() {
            return;
        }
        if let Err(e) = self.begin_close(self.keep_running)() {
            tracing::warn!(target: "walshadow::shadow", error = %e, "shadow stop on daemon exit failed");
        }
    }
}

/// Owner thread state
struct Run {
    shadow: Arc<Shadow>,
    closing: CancellationToken,
    supervision: Option<Supervision>,
    restart_failures: Arc<AtomicU64>,
}

impl Run {
    /// Close wins over queued commands
    fn serve(&mut self, cmds: &mpsc::Receiver<Cmd>) {
        loop {
            let next = match &self.supervision {
                Some(sup) => cmds.recv_timeout(sup.pace.probe),
                None => cmds.recv().map_err(|_| RecvTimeoutError::Disconnected),
            };
            // Owner cancels `closing` before dropping its sender
            if self.closing.is_cancelled() {
                return;
            }
            match next {
                Ok(Cmd::Start {
                    replay_target,
                    adopt,
                    cancel,
                    done,
                }) => {
                    let _ = done.send(self.start(replay_target, adopt, &cancel));
                }
                Ok(Cmd::Supervise {
                    conninfo,
                    pace,
                    done,
                }) => {
                    if let Err(e) = self.shadow.point_at_walsender(&conninfo) {
                        tracing::warn!(target: "walshadow::shadow", error = %e, "point shadow at walsender");
                    }
                    self.supervision = Some(Supervision::new(
                        conninfo,
                        pace,
                        self.restart_failures.clone(),
                    ));
                    let _ = done.send(());
                }
                // Only supervision times out, and close precedes disconnect
                Err(_) => self
                    .supervision
                    .as_mut()
                    .expect("timeout implies supervision")
                    .tick(&self.shadow, &self.closing),
            }
        }
    }

    fn start(
        &self,
        replay_target: Option<u64>,
        adopt: bool,
        cancel: &CancellationToken,
    ) -> Result<()> {
        let s = &self.shadow;
        s.write_standby_signal().context("write standby.signal")?;
        // Prior daemon may have died mid `pg_ctl start -w`
        if adopt
            && s.wait_started(cancel)
                .context("wait for running shadow startup")?
        {
            s.validate_running().context("validate running shadow")?;
            warn_database_absent(s);
            tracing::info!(target: "walshadow::shadow", "reusing running shadow");
            return Ok(());
        }
        if s.is_running().context("shadow status probe")? {
            // Adopt only fires after unclean prior exit left the postmaster
            // alive holding stale port/socket/primary_conninfo. Stop so the
            // restart below binds params this daemon connects and streams with;
            // start_with_floor_retry regenerates conf.
            tracing::warn!(
                target: "walshadow::shadow",
                "shadow alive from unclean exit; restarting under fresh config",
            );
            s.stop().context("stop stale shadow before restart")?;
        }
        s.clear_stale_pid().context("clear stale postmaster.pid")?;
        s.start_with_floor_retry(None, cancel)
            .context("shadow start")?;
        if let Some(target) = replay_target {
            let lsn = s
                .wait_for_replay_reporting(target, REPLAY_REPORT, cancel)
                .context("wait for shadow replay of bootstrap end_lsn")?;
            tracing::info!(
                target: "walshadow::shadow",
                replay_lsn = format_pg_lsn(lsn).to_string(),
                "shadow caught up to bootstrap end_lsn",
            );
        }
        warn_database_absent(s);
        Ok(())
    }
}

/// Restart stopped postmaster with backoff. `ShadowCatalog` reconnects
/// after restart. Restart reads minimum GUC values from `pg_control`
/// because replayed `XLOG_PARAMETER_CHANGE` may raise them
struct Supervision {
    conninfo: String,
    pace: SupervisePace,
    backoff: Duration,
    restart_at: Instant,
    /// Edge-trigger foreign-pause log so a held operator pause does not
    /// spam once per tick
    foreign_logged: bool,
    failures: Arc<AtomicU64>,
}

impl Supervision {
    fn new(conninfo: String, pace: SupervisePace, failures: Arc<AtomicU64>) -> Self {
        Self {
            conninfo,
            pace,
            backoff: pace.restart,
            restart_at: Instant::now(),
            foreign_logged: false,
            failures,
        }
    }

    fn tick(&mut self, shadow: &Shadow, closing: &CancellationToken) {
        match shadow.is_running() {
            Ok(true) => {
                self.backoff = self.pace.restart;
                self.resume_floor_pause(shadow);
            }
            Ok(false) => {
                if Instant::now() >= self.restart_at {
                    self.restart(shadow, closing);
                }
            }
            Err(e) => {
                tracing::warn!(target: "walshadow::shadow", error = %e, "shadow status probe failed");
            }
        }
    }

    /// Higher GUC requirement pauses active hot standby. Resume forces
    /// shutdown, then restart uses new values. Ignore probe errors while
    /// psql waits for consistency
    fn resume_floor_pause(&mut self, shadow: &Shadow) {
        match shadow.try_pg_wal_replay_resume() {
            Ok(ResumeOutcome::ResumedForFloor) => {
                self.foreign_logged = false;
                tracing::warn!(
                    target: "walshadow::shadow",
                    "shadow replay paused because GUC value is below primary; \
                     resumed replay to restart with required value",
                );
            }
            Ok(ResumeOutcome::PausedForeign) => {
                if !self.foreign_logged {
                    self.foreign_logged = true;
                    tracing::info!(
                        target: "walshadow::shadow",
                        "shadow replay paused for a reason other than GUC floor \
                         (eg operator pg_wal_replay_pause); leaving paused",
                    );
                }
            }
            Ok(ResumeOutcome::NotPaused) => self.foreign_logged = false,
            Err(_) => {}
        }
    }

    fn restart(&mut self, shadow: &Shadow, closing: &CancellationToken) {
        tracing::warn!(target: "walshadow::shadow", "shadow postmaster stopped, restarting");
        let started = shadow
            .clear_stale_pid()
            .and_then(|_| shadow.start_with_floor_retry(Some(&self.conninfo), closing));
        match started {
            Ok(()) => {
                tracing::info!(target: "walshadow::shadow", "shadow restarted");
                self.backoff = self.pace.restart;
            }
            Err(ShadowError::Cancelled) => {}
            Err(e) => {
                tracing::warn!(target: "walshadow::shadow", error = %e, "shadow restart failed");
                self.failures.fetch_add(1, Ordering::Relaxed);
                self.restart_at = Instant::now() + self.backoff;
                self.backoff = (self.backoff * 2).min(self.pace.restart_max);
            }
        }
    }
}

/// Run blocking `pg_ctl` operation outside async runtime
/// Return `None` after logging failure
pub(crate) async fn probe_blocking<T: Send + 'static>(
    shadow: &Arc<Shadow>,
    op: impl FnOnce(&Shadow) -> walshadow::shadow::Result<T> + Send + 'static,
) -> Option<T> {
    let s = shadow.clone();
    match tokio::task::spawn_blocking(move || op(&s)).await {
        Ok(Ok(v)) => Some(v),
        Ok(Err(e)) => {
            tracing::warn!(target: "walshadow::shadow", error = %e, "shadow op failed");
            None
        }
        Err(e) => {
            tracing::warn!(target: "walshadow::shadow", error = %e, "shadow op join failed");
            None
        }
    }
}

/// A shadow missing the applied `[source] dbname` cannot serve its bridge, but
/// a database the source created after the base backup arrives with replay —
/// so this is a warning at startup, and the bridge connect is what refuses
fn warn_database_absent(shadow: &walshadow::shadow::Shadow) {
    if let Ok(false) = shadow.has_database() {
        tracing::warn!(
            target: "walshadow::shadow",
            dbname = shadow.config().dbname.as_str(),
            "shadow holds no such database yet; replay has to create it before the \
             bridge can attach. A data dir provisioned for another source never will",
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::args_from;

    #[test]
    fn owned_shadow_sizes_bridge_from_inserter_config() {
        let tmp = tempfile::tempdir().unwrap();
        let args = args_from(&[]);
        for (toml, expect) in [
            (None, Some(1)),
            (Some("[ch]"), None),
            (Some("[ch]\ninserter_pool_size = 5"), Some(5)),
            (Some("[ch]\ninserter_pool_size = 16"), Some(8)),
        ] {
            let config = toml.map(|t| EmitterConfig::from_toml_str(t).unwrap());
            let workers = bridge_pool_size(config.as_ref());
            if let Some(want) = expect {
                assert_eq!(workers, want, "{toml:?}");
            }
            let slots = workers + 1;
            let shadow = build_owned_shadow(
                &args,
                "postgres",
                &["postgres".to_string()],
                tmp.path().to_path_buf(),
                workers,
            );
            let floor = walshadow::shadow::SourceGucFloor {
                max_worker_processes: 1,
                ..Default::default()
            };
            shadow.materialize_conf(&floor, None).unwrap();
            let conf = std::fs::read_to_string(tmp.path().join("postgresql.conf")).unwrap();
            assert!(conf.contains(&format!("walshadow.bridge_workers = {workers}\n")));
            assert!(conf.contains(&format!("max_worker_processes = {slots}\n")));
        }
    }

    #[test]
    fn walsender_conninfo_names_bind_address() {
        let ci = walsender_primary_conninfo("127.0.0.1:5441".parse().unwrap());
        assert!(ci.contains("host=127.0.0.1"), "{ci}");
        assert!(ci.contains("port=5441"), "{ci}");
    }

    /// Shadow whose `pg_ctl` / `pg_controldata` / `psql` are scripts answering
    /// from files under `state`, each call appended to `state/calls`
    struct FakePg {
        _tmp: tempfile::TempDir,
        state: PathBuf,
        bin: PathBuf,
        shadow: Arc<Shadow>,
    }

    impl FakePg {
        fn new() -> Self {
            use std::os::unix::fs::PermissionsExt;
            let tmp = tempfile::tempdir().unwrap();
            let (state, bin) = (tmp.path().join("state"), tmp.path().join("bin"));
            for dir in [&state, &bin, &tmp.path().join("data")] {
                std::fs::create_dir(dir).unwrap();
            }
            let st = state.display();
            let scripts = [
                (
                    "pg_ctl",
                    // `hold` keeps postmaster up and start waiting, as
                    // recovery does, until stop
                    format!(
                        "echo \"pg_ctl $*\" >> {st}/calls\nfor a; do last=$a; done\n\
                         case $last in\n\
                         start) [ -e {st}/hold ] && echo 0 > {st}/status\n\
                         while [ -e {st}/hold ]; do sleep 0.01; done ;;\n\
                         stop) rm -f {st}/hold ;;\n\
                         esac\nexit $(cat {st}/$last)\n"
                    ),
                ),
                (
                    "pg_controldata",
                    "for k in max_connections max_worker_processes max_wal_senders max_prepared_xacts max_locks_per_xact; do echo \"$k setting: 20\"; done\n".to_owned(),
                ),
                (
                    "psql",
                    format!(
                        "echo \"psql $*\" >> {st}/calls\ncase \"$*\" in\n*pause_state*) cat {st}/pause ;;\n*current_setting*) cat {st}/running ;;\nesac\nexit $(cat {st}/psql)\n"
                    ),
                ),
            ];
            for (name, body) in scripts {
                let path = bin.join(name);
                std::fs::write(&path, format!("#!/bin/sh\n{body}")).unwrap();
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            }
            let mut cfg = ShadowConfig::new(tmp.path().join("data"), tmp.path().join("out"));
            cfg.pg_bin_dir = Some(bin.clone());
            cfg.socket_dir = tmp.path().to_path_buf();
            let fake = Self {
                state,
                bin,
                shadow: Arc::new(Shadow::new(cfg)),
                _tmp: tmp,
            };
            for (file, value) in [
                ("status", "0"),
                ("stop", "0"),
                ("start", "0"),
                ("psql", "0"),
                ("pause", "not paused"),
                ("running", "20|20|20|20|20"),
            ] {
                fake.set(file, value);
            }
            fake
        }

        fn set(&self, file: &str, value: &str) {
            std::fs::write(self.state.join(file), value).unwrap();
        }

        fn calls(&self, needle: &str) -> usize {
            let calls = std::fs::read_to_string(self.state.join("calls")).unwrap_or_default();
            calls.lines().filter(|l| l.contains(needle)).count()
        }

        /// Block until `needle` has been called `n` times
        async fn called(&self, needle: &str, n: usize) {
            let poll = async {
                while self.calls(needle) < n {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(10), poll)
                .await
                .expect(needle);
        }
    }

    /// Backoff spans several probes, so some find restart not yet due
    const FAST: SupervisePace = SupervisePace {
        probe: Duration::from_millis(1),
        restart: Duration::from_millis(50),
        restart_max: Duration::from_millis(100),
    };

    /// Supervision that never probes within a test
    const IDLE: SupervisePace = SupervisePace {
        probe: Duration::from_secs(3600),
        ..FAST
    };

    impl FakePg {
        fn owner(&self, keep_running: bool) -> ShadowOwner {
            ShadowOwner::spawn(Shadow::new(self.shadow.config().clone()), keep_running)
        }
    }

    #[tokio::test]
    async fn owner_drop_survives_failed_stop_and_probe() {
        let fake = FakePg::new();
        fake.set("stop", "1");
        drop(fake.owner(false));
        assert_eq!(fake.calls(" stop"), 1);
        std::fs::remove_file(fake.bin.join("pg_ctl")).unwrap();
        assert!(fake.shadow.is_running().is_err());
        drop(fake.owner(false));
    }

    #[tokio::test]
    async fn probe_blocking_reports_failed_or_panicked_op_as_none() {
        let fake = FakePg::new();
        let failed: Option<()> =
            probe_blocking(&fake.shadow, |_| Err(ShadowError::Cancelled)).await;
        assert!(failed.is_none());
        let panicked: Option<()> = probe_blocking(&fake.shadow, |_| panic!("op")).await;
        assert!(panicked.is_none());
    }

    #[tokio::test]
    async fn supervisor_resumes_floor_pause_and_restarts_stopped_shadow() {
        use tracing_subscriber::layer::SubscriberExt;
        let fake = FakePg::new();
        let messages = crate::housekeeping::tests::Messages::default();
        let _log =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(messages.clone()));
        let owner = fake.owner(false);
        owner.supervise("host=x".into(), FAST).await;
        // Floor above running settings is a GUC-floor pause, resumed
        fake.set("pause", "paused");
        fake.set("running", "10|10|10|10|10");
        fake.called("pg_wal_replay_resume", 1).await;
        // Floor equal to running is someone else's pause, left alone
        fake.set("running", "20|20|20|20|20");
        fake.called("pause_state", fake.calls("pause_state") + 1)
            .await;
        let resumed = fake.calls("pg_wal_replay_resume");
        fake.called("pause_state", fake.calls("pause_state") + 2)
            .await;
        assert_eq!(fake.calls("pg_wal_replay_resume"), resumed);
        assert_eq!(messages.count("shadow replay paused for a reason other than GUC floor (eg operator pg_wal_replay_pause); leaving paused"), 1);
        // Failed probe ignored
        fake.set("psql", "1");
        fake.called("pause_state", fake.calls("pause_state") + 1)
            .await;
        // Stopped postmaster restarts, a failed start backs off and retries
        fake.set("start", "1");
        fake.set("status", "3");
        fake.called(" start", 2).await;
        messages.wait("shadow restart failed", 2).await;
        assert_eq!(owner.restart_failures().load(Ordering::Relaxed), 2);
        fake.set("start", "0");
        messages.wait("shadow restarted", 1).await;
        // Status probe that cannot run is skipped
        fake.set("status", "0");
        fake.called("pause_state", fake.calls("pause_state") + 1)
            .await;
        std::fs::rename(fake.bin.join("pg_ctl"), fake.bin.join("pg_ctl.off")).unwrap();
        messages.wait("shadow status probe failed", 1).await;
        std::fs::rename(fake.bin.join("pg_ctl.off"), fake.bin.join("pg_ctl")).unwrap();
        owner.shutdown().await;
        let conf = std::fs::read_to_string(fake.shadow.config().data_dir.join("postgresql.conf"));
        assert!(conf.unwrap().contains("max_connections = 20\n"));
    }

    /// Adopted postmaster stuck short of ready lets shutdown through
    #[tokio::test]
    async fn dropped_start_leaves_adopted_wait() {
        let fake = FakePg::new();
        let pid = fake.state.with_file_name("data").join("postmaster.pid");
        std::fs::write(pid, "1\n\n\n\n\n\n\nstarting\n").unwrap();
        let owner = fake.owner(true);
        tokio::select! {
            _ = owner.start(None, true) => panic!("starting shadow adopted"),
            () = fake.called("status", 2) => {}
        }
        owner.shutdown().await;
        assert_eq!(fake.calls(" start") + fake.calls(" stop"), 0);
    }

    /// Shutdown during recovery ends start's wait for consistency, then
    /// stops postmaster unless `keep_running`
    #[tokio::test]
    async fn dropped_start_leaves_recovering_postmaster_to_owner() {
        for keep_running in [false, true] {
            let fake = FakePg::new();
            fake.set("status", "3");
            fake.set("hold", "");
            let owner = fake.owner(keep_running);
            tokio::select! {
                _ = owner.start(None, false) => panic!("start passed recovery"),
                () = fake.called(" start", 1) => {}
            }
            owner.shutdown().await;
            assert_eq!(fake.calls(" stop"), usize::from(!keep_running));
            assert!(
                fake.shadow
                    .config()
                    .data_dir
                    .join("standby.signal")
                    .exists()
            );
        }
    }

    #[tokio::test]
    async fn teardown_ends_restart_in_recovery() {
        for keep_running in [false, true] {
            let fake = FakePg::new();
            fake.set("status", "3");
            fake.set("hold", "");
            let owner = fake.owner(keep_running);
            owner.supervise("host=x".into(), FAST).await;
            fake.called(" start", 1).await;
            owner.shutdown().await;
            assert_eq!(fake.calls(" stop") == 0, keep_running);
        }
    }

    /// Commands queue behind op in flight, and close drops them unrun
    #[tokio::test]
    async fn owner_serializes_and_fences_commands() {
        let fake = FakePg::new();
        fake.set("status", "3");
        fake.set("hold", "");
        let owner = Arc::new(fake.owner(true));
        let first = task_scope::spawn({
            let owner = owner.clone();
            async move { owner.start(None, false).await }
        });
        fake.called(" start", 1).await;
        let point = task_scope::spawn({
            let owner = owner.clone();
            async move { owner.supervise("host=y".into(), IDLE).await }
        });
        let queued = task_scope::spawn({
            let owner = owner.clone();
            async move { owner.start(None, false).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!point.is_finished());
        assert_eq!(fake.calls(" reload"), 0, "reload ran during start");
        // Recovery reaches consistency
        std::fs::remove_file(fake.state.join("hold")).unwrap();
        first.await.unwrap().unwrap();
        point.await.unwrap();
        assert_eq!(fake.calls(" reload"), 1);
        queued.await.unwrap().unwrap();
        assert_eq!(fake.calls(" start"), 2);

        fake.set("hold", "");
        fake.set("status", "3");
        let held = task_scope::spawn({
            let owner = owner.clone();
            async move { owner.start(None, false).await }
        });
        fake.called(" start", 3).await;
        let fenced = task_scope::spawn({
            let owner = owner.clone();
            async move { owner.start(None, false).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        // Close as shutdown does, while callers still hold owner
        owner.closing.cancel();
        let err = fenced.await.unwrap().unwrap_err();
        assert!(
            format!("{err:#}").contains("shadow owner closed"),
            "{err:#}"
        );
        assert!(held.await.unwrap().is_err());
        Arc::into_inner(owner).unwrap().shutdown().await;
        assert_eq!(fake.calls(" start"), 3);
    }

    #[tokio::test]
    async fn owner_stop_reports_failure_and_overrides_keep_running() {
        let fake = FakePg::new();
        let owner = fake.owner(true);
        // No conf before first start, so pointing fails and is logged
        owner.supervise("host=y".into(), IDLE).await;
        assert_eq!(fake.calls(" reload"), 0);
        owner.shutdown().await;
        assert_eq!(fake.calls(" stop"), 0, "keep_running leaves shadow up");
        fake.owner(true).stop().await.unwrap();
        assert_eq!(fake.calls(" stop"), 1);
        fake.set("stop", "1");
        let err = fake.owner(false).stop().await.unwrap_err();
        assert!(format!("{err:#}").contains("stop shadow"), "{err:#}");
        fake.owner(false).shutdown().await;
        assert_eq!(fake.calls(" stop"), 3);
    }
}

//! Shadow replay progress, per postmaster run.
//!
//! A restarted postmaster replays again from its last restartpoint, so a high
//! water mark carried across runs would hide movement below it. Progress keys
//! on [`PostmasterInstance`] and starts over when it changes. Crash restart
//! keeps the pidfile but reinitializes shared memory, so replay worker reading
//! below the high water mark also starts over.
//!
//! Replay that stops advancing gets reported, not restarted. Restart cannot
//! supply missing WAL and rewinds replay, so the supervisor restarts only a
//! stopped postmaster

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::catalog::shadow::{PostmasterInstance, Shadow};
use crate::ops::bridge::{Bridge, ReplayState};
use crate::ops::metrics::MetricsRegistry;
use crate::source::shadow_stream::ShadowStreamState;
use walrus::pg::backup::format_pg_lsn;

/// `XLOG_BLCKSZ`. Replay this close to the head is caught up: the gap is
/// alignment and page header after the last record
const CAUGHT_UP_BYTES: u64 = 8192;
// Dropping a probe mid round trip closes its socket
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy)]
pub struct WatchPace {
    pub poll: Duration,
    /// Time without replay advancing, while behind, before reporting a stall
    pub stall_after: Duration,
}

pub const WATCH_PACE: WatchPace = WatchPace {
    poll: Duration::from_secs(6),
    stall_after: Duration::from_secs(30),
};

/// One reading. Replay 0 means startup has replayed nothing yet
#[derive(Debug, Clone, Copy)]
pub struct Sample {
    pub instance: Option<PostmasterInstance>,
    /// Replay worker's shared memory read
    pub replay: Option<u64>,
    /// Walreceiver apply feedback, lagging replay, used when worker is unreachable
    pub feedback: Option<u64>,
    /// Newest byte the walsender holds for shadow
    pub head: u64,
    /// Replay worker saw replay paused
    pub paused: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Stalled {
        replay: u64,
        head: u64,
        idle: Duration,
    },
    Resumed {
        replay: u64,
        stalled: Duration,
    },
}

#[derive(Debug)]
pub struct RecoveryProgress {
    stall_after: Duration,
    instance: Option<PostmasterInstance>,
    replay: u64,
    advanced_at: Instant,
    stalled: bool,
}

impl RecoveryProgress {
    pub fn new(stall_after: Duration, now: Instant) -> Self {
        Self {
            stall_after,
            instance: None,
            replay: 0,
            advanced_at: now,
            stalled: false,
        }
    }

    pub fn observe(&mut self, now: Instant, sample: Sample) -> Option<Change> {
        let rewound = sample
            .replay
            .is_some_and(|lsn| lsn != 0 && lsn < self.replay);
        if sample.instance != self.instance || rewound || sample.paused {
            *self = Self {
                instance: sample.instance,
                ..Self::new(self.stall_after, now)
            };
        }
        self.instance?;
        let replay = sample.replay.or(sample.feedback).filter(|&lsn| lsn != 0)?;
        let idle = now.duration_since(self.advanced_at);
        let caught_up = sample.head <= replay.max(self.replay) + CAUGHT_UP_BYTES;
        if replay > self.replay || caught_up {
            self.replay = self.replay.max(replay);
            self.advanced_at = now;
            return std::mem::take(&mut self.stalled).then_some(Change::Resumed {
                replay: self.replay,
                stalled: idle,
            });
        }
        if self.stalled || idle < self.stall_after {
            return None;
        }
        self.stalled = true;
        Some(Change::Stalled {
            replay: self.replay,
            head: sample.head,
            idle,
        })
    }

    pub fn stalled_for(&self, now: Instant) -> Duration {
        if self.stalled {
            now.duration_since(self.advanced_at)
        } else {
            Duration::ZERO
        }
    }
}

/// Replay worker connection, redialed after any failure since a postmaster
/// restart replaces the worker
pub struct ReplayProbe {
    path: Option<PathBuf>,
    bridge: Option<Bridge>,
}

impl ReplayProbe {
    pub fn new(path: Option<PathBuf>) -> Self {
        Self { path, bridge: None }
    }

    pub async fn replay_state(&mut self) -> Option<ReplayState> {
        let path = self.path.as_ref()?;
        if self.bridge.is_none() {
            let dialed = tokio::time::timeout(PROBE_TIMEOUT, Bridge::connect(path)).await;
            self.bridge = Some(dialed.ok()?.ok()?.with_restart_wait(Duration::ZERO));
        }
        let read = tokio::time::timeout(PROBE_TIMEOUT, self.bridge.as_ref()?.replay_state()).await;
        let state = read.ok().and_then(Result::ok);
        if state.is_none() {
            self.bridge = None;
        }
        state
    }
}

/// Poll shadow replay and log stalls and recoveries. `stalled_secs` holds
/// [`RecoveryProgress::stalled_for`] as `f64` bits for the status tick, and
/// each poll also publishes it, since a boundary hold parks that tick.
/// Walreceiver feedback stands in while the replay worker is unreachable
pub async fn watch(
    shadow: Arc<Shadow>,
    state: Arc<Mutex<ShadowStreamState>>,
    stalled_secs: Arc<AtomicU64>,
    metrics: MetricsRegistry,
    pace: WatchPace,
) {
    let mut probe = ReplayProbe::new(shadow.replay_socket().map(Into::into));
    let mut progress = RecoveryProgress::new(pace.stall_after, Instant::now());
    loop {
        tokio::time::sleep(pace.poll).await;
        let instance = shadow.postmaster_instance().unwrap_or_else(|e| {
            tracing::warn!(target: "walshadow::shadow", error = %e, "read postmaster.pid");
            None
        });
        let (agg, head) = {
            let s = state.lock().await;
            (s.aggregate(), s.server_wal_end.get())
        };
        let read = probe.replay_state().await;
        let now = Instant::now();
        let sample = Sample {
            instance,
            replay: read.map(|r| r.lsn),
            feedback: agg.min_apply_lsn.map(|p| p.get()),
            head,
            paused: read.is_some_and(|r| r.paused),
        };
        match progress.observe(now, sample) {
            Some(Change::Stalled { replay, head, idle }) => tracing::warn!(
                target: "walshadow::shadow",
                pid = instance.map(|i| i.pid),
                replay_lsn = %format_pg_lsn(replay),
                head_lsn = %format_pg_lsn(head),
                behind_bytes = head - replay,
                idle = ?idle,
                walreceivers = agg.active_connections,
                "shadow replay stalled; restart cannot supply missing WAL, \
                 check startup.log for the position it waits on",
            ),
            Some(Change::Resumed { replay, stalled }) => tracing::info!(
                target: "walshadow::shadow",
                pid = instance.map(|i| i.pid),
                replay_lsn = %format_pg_lsn(replay),
                stalled = ?stalled,
                "shadow replay resumed",
            ),
            None => {}
        }
        let stalled = progress.stalled_for(now).as_secs_f64();
        stalled_secs.store(stalled.to_bits(), Ordering::Relaxed);
        metrics
            .update(|snap| snap.shadow_replay_stalled_seconds = stalled)
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::shadow::{BridgeConf, ShadowConfig};
    use crate::ops::bridge::PROTO_VERSION;
    use crate::ops::bridge::tests::{hello_body, lsn_body, remote_body, spawn_worker};

    const STALL: Duration = Duration::from_secs(30);
    const RUN: PostmasterInstance = PostmasterInstance {
        pid: 10,
        started: 100,
    };

    fn at(replay: u64, head: u64) -> Sample {
        Sample {
            instance: Some(RUN),
            replay: Some(replay),
            feedback: None,
            head,
            paused: false,
        }
    }

    #[test]
    fn reports_stall_once_and_resume() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(STALL, t0);
        assert_eq!(p.observe(t0, at(0x1000, 0x100000)), None);
        assert_eq!(p.observe(t0 + STALL / 2, at(0x1000, 0x100000)), None);
        let stalled = p.observe(t0 + STALL, at(0x1000, 0x100000));
        assert_eq!(
            stalled,
            Some(Change::Stalled {
                replay: 0x1000,
                head: 0x100000,
                idle: STALL
            })
        );
        assert_eq!(p.stalled_for(t0 + STALL * 2), STALL * 2);
        assert_eq!(p.observe(t0 + STALL * 2, at(0x1000, 0x100000)), None);
        let resumed = p.observe(t0 + STALL * 3, at(0x2000, 0x100000));
        assert_eq!(
            resumed,
            Some(Change::Resumed {
                replay: 0x2000,
                stalled: STALL * 3
            })
        );
        assert_eq!(p.stalled_for(t0 + STALL * 3), Duration::ZERO);
        assert_eq!(p.observe(t0 + STALL * 4, at(0x3000, 0x100000)), None);
    }

    #[test]
    fn caught_up_or_unknown_replay_is_not_stalled() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(STALL, t0);
        assert_eq!(p.observe(t0, at(0x1000, 0x1000 + CAUGHT_UP_BYTES)), None);
        let later = t0 + STALL * 2;
        assert_eq!(p.observe(later, at(0x1000, 0x1000 + CAUGHT_UP_BYTES)), None);
        // Stall clock starts when WAL arrives, not at last advance
        let behind = later + STALL / 2;
        assert_eq!(p.observe(behind, at(0x1000, 0x100000)), None);
        assert_eq!(p.stalled_for(behind), Duration::ZERO);
        let unknown = Sample {
            replay: None,
            ..at(0, 0x100000)
        };
        assert_eq!(p.observe(later, unknown), None);
        assert_eq!(p.observe(later, at(0, 0x100000)), None);
        assert_eq!(p.stalled_for(later), Duration::ZERO);
    }

    /// Restarted postmaster replays again below the previous run's position
    #[test]
    fn new_instance_restarts_tracking() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(STALL, t0);
        p.observe(t0, at(0x9000, 0x100000));
        assert!(p.observe(t0 + STALL, at(0x9000, 0x100000)).is_some());
        let down = Sample {
            instance: None,
            ..at(0x9000, 0x100000)
        };
        assert_eq!(p.observe(t0 + STALL, down), None);
        assert_eq!(p.stalled_for(t0 + STALL * 2), Duration::ZERO);
        let rerun = Sample {
            instance: Some(PostmasterInstance { pid: 11, ..RUN }),
            ..at(0x4000, 0x100000)
        };
        let t1 = t0 + STALL * 2;
        assert_eq!(p.observe(t1, rerun), None);
        let moved = Sample {
            replay: Some(0x5000),
            ..rerun
        };
        assert_eq!(p.observe(t1 + STALL, moved), None);
        assert!(p.observe(t1 + STALL * 2, moved).is_some());
    }

    /// Crash restart keeps the pidfile, worker reads replay from restartpoint
    #[test]
    fn worker_reading_below_high_water_restarts_tracking() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(STALL, t0);
        p.observe(t0, at(0x9000, 0x100000));
        let lagging = Sample {
            replay: None,
            feedback: Some(0x8000),
            ..at(0, 0x100000)
        };
        assert!(p.observe(t0 + STALL, lagging).is_some());
        assert_eq!(p.observe(t0 + STALL * 2, at(0x4000, 0x100000)), None);
        assert_eq!(p.stalled_for(t0 + STALL * 2), Duration::ZERO);
        assert_eq!(p.observe(t0 + STALL * 3, at(0x5000, 0x100000)), None);
        assert!(p.observe(t0 + STALL * 4, at(0x5000, 0x100000)).is_some());
    }

    #[test]
    fn operator_pause_is_not_stalled() {
        let t0 = Instant::now();
        let mut p = RecoveryProgress::new(STALL, t0);
        p.observe(t0, at(0x1000, 0x100000));
        assert!(p.observe(t0 + STALL, at(0x1000, 0x100000)).is_some());
        let paused = Sample {
            paused: true,
            ..at(0x1000, 0x100000)
        };
        assert_eq!(p.observe(t0 + STALL * 2, paused), None);
        assert_eq!(p.observe(t0 + STALL * 4, paused), None);
        assert_eq!(p.stalled_for(t0 + STALL * 4), Duration::ZERO);
        let resumed = t0 + STALL * 4 + STALL / 2;
        assert_eq!(p.observe(resumed, at(0x1000, 0x100000)), None);
        assert!(p.observe(t0 + STALL * 5, at(0x1000, 0x100000)).is_some());
    }

    const FAST: WatchPace = WatchPace {
        poll: Duration::from_millis(5),
        stall_after: Duration::from_millis(20),
    };

    fn shadow_in(tmp: &std::path::Path, replay_socket: Option<PathBuf>) -> Arc<Shadow> {
        let data = tmp.join("data");
        std::fs::create_dir_all(&data).unwrap();
        let mut cfg = ShadowConfig::new(data, tmp.join("filtered"));
        cfg.bridge = Some(BridgeConf {
            replay_socket,
            ..BridgeConf::in_dir(tmp)
        });
        Arc::new(Shadow::new(cfg))
    }

    fn stream_at(head: u64) -> Arc<Mutex<ShadowStreamState>> {
        Arc::new(Mutex::new(ShadowStreamState::new(
            1,
            "1".into(),
            head,
            1 << 20,
        )))
    }

    async fn wait_stalled(gauge: &AtomicU64, stalled: bool) {
        let read = || f64::from_bits(gauge.load(Ordering::Relaxed));
        tokio::time::timeout(Duration::from_secs(10), async {
            while (read() > 0.0) != stalled {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("stall gauge never changed");
    }

    /// Worker refuses once, holds replay long enough to stall, advances, then
    /// goes away for good
    #[tokio::test]
    async fn watch_reports_replay_worker_stall_and_resume() {
        let mut script = vec![
            Some(hello_body(
                PROTO_VERSION,
                crate::ops::bridge::PROJECTION_VERSION,
            )),
            Some(remote_body("not yet")),
            Some(hello_body(
                PROTO_VERSION,
                crate::ops::bridge::PROJECTION_VERSION,
            )),
        ];
        script.extend((0..40).map(|_| Some(lsn_body(0x1000))));
        script.extend((0..5).map(|_| Some(lsn_body(0x2000))));
        let (sock_dir, path) = spawn_worker(script);
        let shadow = shadow_in(sock_dir.path(), Some(path));
        let pid = shadow.config().data_dir.join("postmaster.pid");
        std::fs::write(pid, "10\n/data\n100\n").unwrap();
        let gauge = Arc::new(AtomicU64::new(0));
        let metrics = MetricsRegistry::new();
        let _task = crate::task_scope::spawn(watch(
            shadow,
            stream_at(0x100000),
            gauge.clone(),
            metrics.clone(),
            FAST,
        ));
        wait_stalled(&gauge, true).await;
        // Poll publishes past a parked status tick
        tokio::time::sleep(FAST.poll * 2).await;
        assert!(metrics.snapshot().await.shadow_replay_stalled_seconds > 0.0);
        wait_stalled(&gauge, false).await;
        // Let probes outlast the script, so redials fail
        tokio::time::sleep(FAST.poll * 20).await;
    }

    /// Pause comes from the same read as replay, so it ends with the run
    #[tokio::test]
    async fn watch_holds_stall_while_worker_reports_pause() {
        let mut paused = lsn_body(0x1000);
        *paused.last_mut().unwrap() = 1;
        let mut script = vec![Some(hello_body(
            PROTO_VERSION,
            crate::ops::bridge::PROJECTION_VERSION,
        ))];
        script.extend((0..20).map(|_| Some(paused.clone())));
        script.extend((0..40).map(|_| Some(lsn_body(0x1000))));
        let (sock_dir, path) = spawn_worker(script);
        let shadow = shadow_in(sock_dir.path(), Some(path));
        let pid = shadow.config().data_dir.join("postmaster.pid");
        std::fs::write(pid, "10\n/data\n100\n").unwrap();
        let gauge = Arc::new(AtomicU64::new(0));
        let _task = crate::task_scope::spawn(watch(
            shadow,
            stream_at(0x100000),
            gauge.clone(),
            MetricsRegistry::new(),
            FAST,
        ));
        tokio::time::sleep(FAST.poll * 10).await;
        assert_eq!(gauge.load(Ordering::Relaxed), 0);
        wait_stalled(&gauge, true).await;
    }

    #[tokio::test]
    async fn watch_survives_unreadable_pidfile_without_replay_worker() {
        let tmp = tempfile::tempdir().unwrap();
        let shadow = shadow_in(tmp.path(), None);
        std::fs::create_dir(shadow.config().data_dir.join("postmaster.pid")).unwrap();
        let gauge = Arc::new(AtomicU64::new(1));
        let _task = crate::task_scope::spawn(watch(
            shadow,
            stream_at(0x100000),
            gauge.clone(),
            MetricsRegistry::new(),
            FAST,
        ));
        wait_stalled(&gauge, false).await;
    }
}

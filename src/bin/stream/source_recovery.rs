//! Source reconnect, endpoint swap, and timeline crossing — everything the
//! pump does when the source it was reading stops answering or forks.

use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio_postgres::types::PgLsn;
use walrus::pg::replication::conn::PgConfig;
use walshadow::archive::{Archive, ArchiveFeed};
use walshadow::emitter_config::SourceConn;
use walshadow::manifest;
use walshadow::metrics::{ErrorKind, SourceMode};
use walshadow::pos::{Durable, Floor, Monotone, Pos};
use walshadow::record::WAL_SEG_SIZE;
use walshadow::source_feed::SourceFeed;
use walshadow::timeline::TimelineHistory;
use walshadow::toastdb::ToastDb;
use walshadow::transition::{TimelineStats, TransitionError, source_history};
use walshadow::wal_stream::WalStream;

use crate::args::{Args, cli_base};

/// Branch the stream is reading, as a reconnect has to name it: number plus the
/// switchpoint the proved chain places it at.
pub(crate) fn stream_branch(
    history: &TimelineHistory,
    system_id: u64,
    stream: &WalStream,
) -> SourceBranch {
    SourceBranch {
        system_id,
        timeline: stream.timeline(),
        begin: history.begin_of(stream.timeline()).unwrap_or(0),
    }
}

/// Step 5's gate: what the promotion target owes before it may be promoted,
/// answered off the source connection walshadow already holds rather than a
/// second `psql` (architecture/recovery.md).
#[derive(Debug, Clone, Copy)]
pub(crate) struct PromotionGate {
    /// Term that fails, empty once ready
    pub(crate) blocked_on: &'static str,
    pub(crate) in_recovery: bool,
    pub(crate) replay_lsn: u64,
    pub(crate) receive_lsn: u64,
}

impl PromotionGate {
    pub(crate) fn blocked(blocked_on: &'static str) -> Self {
        Self {
            blocked_on,
            in_recovery: false,
            replay_lsn: 0,
            receive_lsn: 0,
        }
    }

    pub(crate) fn ready(&self) -> bool {
        self.blocked_on.is_empty()
    }

    pub(crate) fn unreachable() -> Self {
        Self::blocked("source_unreachable")
    }
}

/// Pause as the pump last observed it
pub(crate) enum PauseState {
    Running,
    Paused {
        /// Consumed then received, frozen when the pause was observed
        frontier: (u64, u64),
        /// Pause predates this process, so an operator may hold an older pair
        refrozen: bool,
        /// Last promotion gate read
        polled_at: Option<Instant>,
    },
}

impl PauseState {
    pub(crate) fn frontier(&self) -> Option<(u64, u64)> {
        let Self::Paused { frontier, .. } = self else {
            return None;
        };
        Some(*frontier)
    }

    pub(crate) fn refrozen(&self) -> bool {
        matches!(self, Self::Paused { refrozen: true, .. })
    }
}

/// How often the gate is re-read while paused, and how long one read may take
/// before the endpoint counts as unreachable. The pump publishes every tick, so
/// a target that stops answering must not stall the loop with it.
pub(crate) const PROMOTION_POLL: Duration = Duration::from_secs(1);

/// Read the gate off `feed`'s sidecar SQL connection. Only meaningful while
/// paused: `pause_received` is the frozen head the target has to reach, and an
/// unfrozen one moves under the decision.
pub(crate) async fn promotion_gate(feed: &mut SourceFeed, pause_received: u64) -> PromotionGate {
    let row = tokio::time::timeout(PROMOTION_POLL, async {
        let client = feed.sql_client().await?;
        let sql = "SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn(), pg_last_wal_receive_lsn()";
        anyhow::Ok(client.query_one(sql, &[]).await?)
    })
    .await
    .map_err(anyhow::Error::from)
    .flatten()
    .inspect_err(
        |e| tracing::debug!(target: "walshadow", error = %format!("{e:#}"), "promotion gate"),
    );
    let Ok(row) = row else {
        feed.drop_sql_client();
        return PromotionGate::unreachable();
    };
    let in_recovery: bool = row.get(0);
    let replay_lsn = row.get::<_, Option<PgLsn>>(1).map(u64::from).unwrap_or(0);
    let receive_lsn = row.get::<_, Option<PgLsn>>(2).map(u64::from).unwrap_or(0);
    let blocked_on = promotion_blocked_on(in_recovery, replay_lsn, receive_lsn, pause_received);
    PromotionGate {
        blocked_on,
        in_recovery,
        replay_lsn,
        receive_lsn,
    }
}

/// Cadence of the fork barrier's progress line. The barrier is unbounded by
/// design — the source has stopped, so waiting costs nothing that is moving —
/// which makes the log the only place the wait is legible.
pub(crate) const BARRIER_LOG_INTERVAL: Duration = Duration::from_secs(2);

/// Manifest for one resume point, floor included. The pump loop's cadence
/// write and the shutdown write have to land the same floor, so both derive it
/// here rather than each from the terms it happens to hold
pub(crate) fn resume_manifest(
    history: &TimelineHistory,
    identity: &manifest::SourceIdentity,
    published_floor: Pos<Floor>,
    shadow_floor: manifest::ShadowFloor,
    stream_timeline: u32,
    lsn: manifest::LsnSet,
    horizon_xmin: Option<u64>,
) -> manifest::Manifest {
    // A rewind (`--start-lsn`, `--ignore-cursor`) lowers the floor by seeding
    // `resume_floor` at the rewind point, never through these terms
    let floor = manifest::FloorInputs {
        resume_safe: lsn.emitter_ack,
        filter_durable: lsn.filter_durable,
        shadow: shadow_floor,
        published: published_floor,
        fork: None,
    }
    .floor();
    let floor_timeline = history.floor_branch(
        floor.get(),
        identity.timeline,
        stream_timeline,
        WAL_SEG_SIZE,
    );
    manifest::Manifest {
        version: manifest::MANIFEST_VERSION,
        floor,
        horizon_xmin,
        source: manifest::SourceIdentity {
            system_id: identity.system_id,
            timeline: floor_timeline,
            timeline_begin: Pos::new(history.begin_of(floor_timeline).unwrap_or(0)),
        },
        wal: manifest::WalBranch { stream_timeline },
        lsn,
    }
}

pub(crate) async fn persist_resume(
    spill_dir: &Path,
    state: &manifest::Manifest,
    toastdb: Option<&ToastDb>,
) -> Result<Durable<Floor>> {
    if let Some(db) = toastdb {
        db.cover(&state.source, state.floor)
            .await
            .context("cover toastdb before publishing the floor")?;
    }
    Ok(manifest::write(spill_dir, state).await?)
}

/// Publish the fork segment on the descendant after the fork barrier clears
pub(crate) async fn commit_fork_resume(
    spill_dir: &Path,
    identity: &manifest::SourceIdentity,
    resume: walshadow::transition::ForkResume,
    lsn: manifest::LsnSet,
    horizon_xmin: Option<u64>,
    published_floor: Pos<Floor>,
    toastdb: Option<&ToastDb>,
) -> Result<Durable<Floor>> {
    let floor = manifest::FloorInputs {
        resume_safe: lsn.emitter_ack,
        filter_durable: lsn.filter_durable,
        published: published_floor,
        fork: Some(resume.floor()),
        ..manifest::FloorInputs::default()
    }
    .floor();
    let committed = manifest::Manifest {
        version: manifest::MANIFEST_VERSION,
        floor,
        horizon_xmin,
        source: manifest::SourceIdentity {
            system_id: identity.system_id,
            timeline: resume.timeline(),
            // The fork is where the descendant begins, so the next boot can
            // refuse a sibling that shares its number
            timeline_begin: resume.switch_lsn(),
        },
        wal: manifest::WalBranch {
            stream_timeline: resume.timeline(),
        },
        lsn,
    };
    let persisted = persist_resume(spill_dir, &committed, toastdb)
        .await
        .context("write resume manifest at the fork")?;
    tracing::info!(
        target: "walshadow",
        timeline = resume.timeline(),
        floor = %floor,
        switch_lsn = %resume.switch_lsn(),
        "committed the fork resume position",
    );
    Ok(persisted)
}

/// Dial `[source]` until it answers, re-resolving the endpoint between
/// attempts.
///
/// Exiting instead would crash-loop the window a switchover opens between
/// stopping writes on the old primary and repointing at the target
/// (architecture/recovery.md): every restart there dials a server
/// that is down. `ctl` and `/metrics` are bound before this, so the repoint
/// that ends the wait can be applied to the daemon doing the waiting.
/// Order names the first term to fix, not every one that fails
fn promotion_blocked_on(
    in_recovery: bool,
    replay_lsn: u64,
    receive_lsn: u64,
    pause_received: u64,
) -> &'static str {
    if !in_recovery {
        "not_a_standby"
    } else if replay_lsn < pause_received {
        "replay_below_pause_received"
    } else if receive_lsn > replay_lsn {
        "received_not_replayed"
    } else {
        ""
    }
}

pub(crate) async fn connect_source_waiting(
    args: &Args,
    source_conn: &mut SourceConn,
    cfg: &mut PgConfig,
    retry: Duration,
) -> Result<SourceFeed> {
    loop {
        match SourceFeed::connect(cfg).await {
            Ok(feed) => {
                return Ok(feed.with_status_interval(Duration::from_secs(args.status_interval)));
            }
            Err(e) => tracing::warn!(
                target: "walshadow",
                error = %format!("{e:#}"),
                endpoint = source_conn.endpoint(),
                "source unreachable — waiting for it, or for a repoint",
            ),
        }
        tokio::time::sleep(retry).await;
        let Some(path) = args.ch_config.as_deref() else {
            continue;
        };
        match walshadow::emitter_config::load_effective(path, cli_base(args)).await {
            Ok(table) => match SourceConn::from_table(&table).map(|mut next| {
                // Preserve CLI slot override across reloads
                if args.slot.is_some() {
                    next.slot = args.slot.clone();
                }
                next
            }) {
                Ok(next) if next != *source_conn => {
                    tracing::info!(
                        target: "walshadow",
                        from = source_conn.endpoint(),
                        to = next.endpoint(),
                        slot = next.slot.as_deref(),
                        "source moved while waiting",
                    );
                    *source_conn = next;
                    *cfg = source_conn.to_pg_config();
                }
                Ok(_) => {}
                Err(e) => tracing::warn!(target: "walshadow", error = %e, "[source] reload"),
            },
            Err(e) => {
                tracing::warn!(target: "walshadow", error = %format!("{e:#}"), "config reload")
            }
        }
    }
}

/// Backoff between attempts at a moved `[source]` endpoint. The old feed keeps
/// streaming meanwhile, so this only paces retries against an endpoint that is
/// not up yet (repointed before the target accepts connections).
pub(crate) const SOURCE_SWAP_RETRY: Duration = Duration::from_secs(2);

/// Cluster plus the branch the stream is reading, what a resumed connection has
/// to match.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SourceBranch {
    pub(crate) system_id: u64,
    pub(crate) timeline: u32,
    /// Where that branch begins per the chain walshadow proved. A timeline
    /// number is not unique across branches — two standbys of one primary,
    /// promoted independently, are both timeline 2 under one system identifier
    /// — so number equality alone accepts a sibling
    /// (architecture/recovery.md). `0` above timeline 1 means unrecorded.
    pub(crate) begin: u64,
}

/// Reconnect and resume at `resume_lsn`. Check cluster identity, branch start,
/// and resume position before accepting a source, since `[source]` can change
/// at runtime. Matching timeline numbers alone cannot rule out sibling branches.
/// Before starting replication, check that configured slot retains WAL at `floor`.
///
/// If source was promoted at an unchanged address, keep reading requested branch
/// until its switchpoint, then switch timelines without restarting walshadow.
/// Resume at exact LSN to preserve stream, filter, and catalog state.
///
/// At a switchpoint, return without START_REPLICATION. Leave connection in
/// simple-query mode so timeline switching can fetch history and check slot
/// on descendant timeline.
pub(crate) async fn resume_source_feed(
    cfg: &PgConfig,
    slot: Option<&str>,
    resume_lsn: Pos<Floor>,
    branch: SourceBranch,
    floor: Pos<Floor>,
    status_interval: Duration,
) -> Result<(SourceFeed, ResumePoint)> {
    let mut feed = SourceFeed::connect(cfg)
        .await
        .with_context(|| format!("connect source {}:{}", cfg.host, cfg.port))?
        .with_status_interval(status_interval);
    let ident = feed.identify_system().await.context("IDENTIFY_SYSTEM")?;
    let system_id = ident.system_id;
    anyhow::ensure!(
        system_id == branch.system_id,
        "source is system {system_id}, artifacts belong to {}",
        branch.system_id,
    );
    anyhow::ensure!(
        ident.timeline >= branch.timeline,
        "source is on timeline {}, below the stream's {}; an older branch cannot \
         serve what has already been read",
        ident.timeline,
        branch.timeline,
    );
    let point = match source_history(&mut feed, ident.timeline).await? {
        Some(history) => prove_branch(&history, branch, resume_lsn.get())?,
        // Timeline 1 has no history file, and a source serving none for a newer
        // branch can place nothing; only a run that never left the branch it is
        // asking for is provable without one
        None if ident.timeline == branch.timeline && branch.begin == 0 => ResumePoint::OnBranch,
        None => Err(TransitionError::HistoryMissing {
            tli: ident.timeline,
        })?,
    };
    if point == ResumePoint::AtSwitchpoint {
        return Ok((feed, point));
    }
    if let Some(name) = slot {
        feed.prove_physical_slot(name, resume_lsn, floor)
            .await
            .map_err(TransitionError::from)?;
    }
    feed.start_physical_replication(slot, resume_lsn.get(), branch.timeline)
        .await
        .context(format!("START_REPLICATION at {resume_lsn}"))?;
    Ok((feed, point))
}

/// Check that source history matches branch start and includes `resume_lsn`.
/// Accept branch end: WAL read up to that point also belongs to descendant.
/// Use same errors as timeline switching to report failed checks consistently.
pub(crate) fn prove_branch(
    history: &TimelineHistory,
    branch: SourceBranch,
    resume_lsn: u64,
) -> Result<ResumePoint, TransitionError> {
    let live_begin =
        history
            .begin_of(branch.timeline)
            .ok_or_else(|| TransitionError::NotDescendant {
                finished: branch.timeline,
                live: history.target(),
            })?;
    // `0` above timeline 1 is unrecorded, not "begins at 0/0": `--ignore-cursor`
    // adopts a live branch without a chain to read a switchpoint from
    if branch.begin != 0 && live_begin != branch.begin {
        return Err(TransitionError::SiblingBranch {
            tli: branch.timeline,
            stored_begin: branch.begin,
            live_begin,
        });
    }
    if history.branch_exhausted(branch.timeline, resume_lsn) {
        return Ok(ResumePoint::AtSwitchpoint);
    }
    if !history.proves_ancestor(branch.timeline, resume_lsn) {
        return Err(TransitionError::ResumePastFork {
            next_lsn: Pos::new(resume_lsn),
            switch_lsn: history.switchpoint_of(branch.timeline).unwrap_or(0),
        });
    }
    Ok(ResumePoint::OnBranch)
}

/// Resume position relative to requested branch
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ResumePoint {
    /// Requested branch contains WAL at `resume_lsn`
    OnBranch,
    /// All WAL on requested branch has been read. At this position, PostgreSQL
    /// returns next timeline without starting COPY. Switch timelines to continue.
    AtSwitchpoint,
}

/// `reason=` label for a refused reconnect. Same vocabulary as a refused
/// crossing: an endpoint move that cannot proceed is a switchover proof
/// failing, and "the swap failed" alone does not say which.
pub(crate) fn swap_reason(err: &anyhow::Error) -> &'static str {
    err.downcast_ref::<TransitionError>()
        .map(TransitionError::reason)
        .unwrap_or("source")
}

/// Where the pump reads WAL from; `feed` serves only [`Live`](Self::Live)
pub(crate) enum SourcePath {
    Live,
    Archive(ArchiveFeed),
    /// Source lost with no archive to read, redialed each due pump iteration so
    /// the loop keeps publishing, pausing and applying `[source]` repoints
    Redial,
    /// Source history places branch end at resume position; local history is
    /// outdated. Keep `feed` in simple-query mode until timeline switching starts.
    AtSwitchpoint,
}

impl SourcePath {
    pub(crate) fn mode(&self, paused: bool, crossing_pending: bool) -> SourceMode {
        match self {
            Self::Redial => SourceMode::Reconnecting,
            _ if paused => SourceMode::Paused,
            Self::Archive(_) => SourceMode::Archive,
            Self::AtSwitchpoint => SourceMode::Crossing,
            Self::Live if crossing_pending => SourceMode::Crossing,
            Self::Live => SourceMode::Streaming,
        }
    }

    pub(crate) fn archive(&mut self) -> Option<&mut ArchiveFeed> {
        let Self::Archive(a) = self else { return None };
        Some(a)
    }
}

pub(crate) fn stream_error_kind(err: Option<&anyhow::Error>) -> ErrorKind {
    match err {
        Some(e) if walshadow::source_feed::is_wal_segment_removed(e) => ErrorKind::SourceWalRemoved,
        Some(e) if is_disconnect(e) => ErrorKind::SourceDisconnect,
        Some(_) => ErrorKind::SourceOther,
        None => ErrorKind::SourceWalsenderExit,
    }
}

fn is_disconnect(err: &anyhow::Error) -> bool {
    err.chain().any(|c| {
        c.is::<std::io::Error>() || {
            let text = c.to_string();
            text.contains("connection closed unexpectedly") || text.contains("receive timeout")
        }
    })
}

#[derive(Default)]
pub(crate) struct SourceModeStats {
    mode: SourceMode,
    pub(crate) errors: [u64; ErrorKind::COUNT],
    removal_noted: bool,
}

impl SourceModeStats {
    pub(crate) fn observe(&mut self, mode: SourceMode) {
        self.mode = mode;
    }

    pub(crate) fn note_stream_error(&mut self, kind: ErrorKind) {
        self.removal_noted |= kind == ErrorKind::SourceWalRemoved;
        self.errors[kind.index()] += 1;
    }

    pub(crate) fn note_redial(&mut self, wal_removed: bool) {
        if wal_removed && !self.removal_noted {
            self.note_stream_error(ErrorKind::SourceWalRemoved);
        }
    }

    pub(crate) fn reconnected(&mut self) {
        self.removal_noted = false;
    }

    pub(crate) fn gauge(&self) -> [u64; SourceMode::COUNT] {
        self.mode.one_hot()
    }
}

/// Redial pacing, held across archive legs so an archive gap waits out the
/// delay its failed dial set instead of redialing hot
pub(crate) struct ReconnectBackoff {
    retry_at: Instant,
    delay: Duration,
}

impl Default for ReconnectBackoff {
    fn default() -> Self {
        Self {
            retry_at: Instant::now(),
            delay: Self::MIN,
        }
    }
}

impl ReconnectBackoff {
    const MIN: Duration = Duration::from_millis(200);
    const MAX: Duration = Duration::from_secs(10);

    pub(crate) fn due(&self) -> bool {
        Instant::now() >= self.retry_at
    }

    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }

    fn failed(&mut self) {
        self.retry_at = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(Self::MAX);
    }
}

pub(crate) struct SourceRecovery<'a> {
    pub(crate) system_id: u64,
    pub(crate) status_interval: Duration,
    pub(crate) backup: Option<&'a Archive>,
    /// Published resume floor, which is what a slot on the far end has to still
    /// reach — the reconnect's own `resume_lsn` sits above it
    pub(crate) floor: &'a Monotone<Floor>,
    pub(crate) prefetch: usize,
    pub(crate) backoff: ReconnectBackoff,
    pub(crate) mode_stats: SourceModeStats,
}

impl SourceRecovery<'_> {
    /// Dial source, otherwise start bounded archive fetches for normal pump,
    /// otherwise redial. `source` and `history` are the live endpoint and
    /// proved chain, passed per call rather than held, so a recovery that
    /// starts after a `[source]` reload or a crossing dials the new address
    /// under the new slot and asks for the descendant, with the archive read
    /// under its segment names.
    ///
    /// `lost` records why streaming stopped. If source removed required WAL
    /// (58P01), try archive immediately. Count failed checks in `stats` so repeated
    /// reconnect failures appear in switchover metrics as well as logs.
    pub(crate) async fn attempt(
        &mut self,
        lost: Option<anyhow::Error>,
        source: &SourceConn,
        history: &TimelineHistory,
        stream: &WalStream,
        feed: &mut SourceFeed,
        stats: &mut TimelineStats,
    ) -> Result<SourcePath> {
        if lost.is_some() {
            self.backoff.reset();
        }
        let resume_lsn = stream.next_lsn();
        // Source first (primary_conninfo analog), plain drop is usually transient
        let error = match lost {
            Some(e) if walshadow::source_feed::is_wal_segment_removed(&e) => e,
            _ => match resume_source_feed(
                &source.to_pg_config(),
                source.slot.as_deref(),
                resume_lsn,
                stream_branch(history, self.system_id, stream),
                self.floor.get(),
                self.status_interval,
            )
            .await
            {
                Ok((fresh, point)) => {
                    *feed = fresh;
                    self.backoff.reset();
                    self.mode_stats.reconnected();
                    tracing::info!(
                        target: "walshadow",
                        endpoint = source.endpoint(),
                        resume_lsn = %resume_lsn,
                        resume_point = ?point,
                        "source reconnected",
                    );
                    return Ok(match point {
                        ResumePoint::OnBranch => SourcePath::Live,
                        ResumePoint::AtSwitchpoint => SourcePath::AtSwitchpoint,
                    });
                }
                Err(e) => {
                    let removed = walshadow::source_feed::is_wal_segment_removed(&e);
                    self.mode_stats.note_redial(removed);
                    e
                }
            },
        };
        if let Some(refused) = error.downcast_ref::<TransitionError>() {
            stats.record_reason(refused.reason());
        }
        tracing::warn!(
            target: "walshadow",
            error = %format!("{error:#}"),
            endpoint = source.endpoint(),
            resume_lsn = %resume_lsn,
            retry_in_ms = self.backoff.delay.as_millis() as u64,
            "source cannot serve the resume point — trying archive",
        );
        self.fall_back(error, history, stream.timeline(), resume_lsn)
            .await
    }

    /// Archive fallback (restore_command analog). Without an archive, removed
    /// WAL needs an operator, any other failure redials after backoff
    async fn fall_back(
        &mut self,
        error: anyhow::Error,
        history: &TimelineHistory,
        timeline: u32,
        resume_lsn: Pos<Floor>,
    ) -> Result<SourcePath> {
        self.backoff.failed();
        match self.backup {
            Some(archive) => {
                let history = match archive.discover_history(history, resume_lsn.get()).await {
                    Ok(Some(extended)) => {
                        tracing::info!(
                            target: "walshadow",
                            known_timeline = history.target(),
                            archive_timeline = extended.target(),
                            "archive history names branches past the proved chain",
                        );
                        extended
                    }
                    Ok(None) => history.clone(),
                    Err(e) => {
                        tracing::warn!(
                            target: "walshadow",
                            error = %format!("{e:#}"),
                            "archive history unreadable; resolving segments on the proved chain",
                        );
                        history.clone()
                    }
                };
                tracing::info!(target: "walshadow", resume_lsn = %resume_lsn,
                    prefetch = self.prefetch, "starting archive recovery");
                Ok(SourcePath::Archive(archive.feed(
                    history,
                    timeline,
                    resume_lsn.get(),
                    self.prefetch,
                )))
            }
            None if walshadow::source_feed::is_wal_segment_removed(&error) => {
                Err(error.context(format!(
                    "source cannot serve WAL at {resume_lsn}; no [backup] archive configured; \
                     base-backup refresh requires operator action",
                )))
            }
            None => Ok(SourcePath::Redial),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use walshadow::task_scope;

    fn removed_wal() -> anyhow::Error {
        walshadow::source_feed::WalSegmentRemoved {
            error_code: walshadow::source_feed::SQLSTATE_UNDEFINED_FILE.to_string(),
            message: "requested WAL segment has already been removed".to_string(),
        }
        .into()
    }

    fn slot_too_new() -> anyhow::Error {
        TransitionError::Slot(walshadow::source_feed::SlotError::TooNew {
            slot: "walshadow".to_string(),
            restart_lsn: 0x1_0E00_0490,
            resume_lsn: 0x6200_0000,
        })
        .into()
    }

    fn recovery<'a>(backup: Option<&'a Archive>, floor: &'a Monotone<Floor>) -> SourceRecovery<'a> {
        SourceRecovery {
            system_id: 1,
            status_interval: Duration::from_secs(10),
            backup,
            floor,
            prefetch: 1,
            backoff: ReconnectBackoff::default(),
            mode_stats: SourceModeStats::default(),
        }
    }

    #[tokio::test]
    async fn archive_retries_after_slot_refusal_and_delayed_upload() {
        let tmp = tempfile::tempdir().unwrap();
        let settings = walrus::config::Settings {
            storage: walrus::config::StorageSettings::Fs {
                path: tmp.path().join("archive").display().to_string(),
            },
            ..Default::default()
        };
        let floor = Monotone::new(Pos::new(0x6200_0000));
        let archive = Archive::open(settings.clone()).unwrap();
        let mut recovery = recovery(Some(&archive), &floor);
        let history = TimelineHistory::root(1);
        let resume = Pos::new(0x6200_002A);
        for attempt in 0..8 {
            let delay = recovery.backoff.delay;
            let before = Instant::now();
            let error = if attempt % 2 == 0 {
                slot_too_new()
            } else {
                removed_wal()
            };
            let mut path = recovery
                .fall_back(error, &history, 1, resume)
                .await
                .unwrap();
            let error = path.archive().unwrap().next().await.unwrap().unwrap_err();
            assert!(format!("{error:#}").contains("000000010000000000000062"));
            assert!(recovery.backoff.retry_at >= before + delay);
            assert_eq!(
                recovery.backoff.delay,
                (delay * 2).min(ReconnectBackoff::MAX)
            );
        }
        assert_eq!(recovery.backoff.delay, ReconnectBackoff::MAX);

        let segment = tmp.path().join("000000010000000000000062");
        std::fs::write(&segment, vec![0x5a; WAL_SEG_SIZE as usize]).unwrap();
        walrus::pg::wal::push::handle(&settings, settings.build_storage().unwrap(), &segment)
            .await
            .unwrap();
        let mut path = recovery
            .fall_back(slot_too_new(), &history, 1, resume)
            .await
            .unwrap();
        let (lsn, bytes) = path.archive().unwrap().next().await.unwrap().unwrap();
        assert_eq!(lsn, resume.get());
        assert_eq!(bytes.len(), WAL_SEG_SIZE as usize - 42);
        assert!(bytes.iter().all(|b| *b == 0x5a));
        let error = path.archive().unwrap().next().await.unwrap().unwrap_err();
        assert!(format!("{error:#}").contains("000000010000000000000063"));
    }

    #[tokio::test]
    async fn unparsable_archive_history_falls_back_to_the_proved_chain() {
        let tmp = tempfile::tempdir().unwrap();
        let settings = walrus::config::Settings {
            storage: walrus::config::StorageSettings::Fs {
                path: tmp.path().join("archive").display().to_string(),
            },
            ..Default::default()
        };
        let history_file = tmp.path().join("00000002.history");
        std::fs::write(&history_file, "not a history\n").unwrap();
        walrus::pg::wal::push::handle(&settings, settings.build_storage().unwrap(), &history_file)
            .await
            .unwrap();
        let floor = Monotone::new(Pos::new(0x6200_0000));
        let archive = Archive::open(settings).unwrap();
        let mut recovery = recovery(Some(&archive), &floor);
        let mut path = recovery
            .fall_back(slot_too_new(), &TimelineHistory::root(1), 1, floor.get())
            .await
            .unwrap();
        let error = path.archive().unwrap().next().await.unwrap().unwrap_err();
        assert!(format!("{error:#}").contains("000000010000000000000062"));
    }

    /// Identity, timeline and history gates refuse a source before streaming
    #[tokio::test]
    async fn resume_refuses_a_source_that_cannot_serve_the_branch() {
        use walshadow::shadow_stream::{ShadowStreamState, fake_source};
        let tmp = tempfile::tempdir().unwrap();
        let state = ShadowStreamState::new(2, "7".into(), 0, 1 << 20);
        let state = std::sync::Arc::new(tokio::sync::Mutex::new(state));
        let cfg = fake_source::listen_in(tmp.path(), state).await;
        let resume = async |system_id, timeline| {
            let branch = SourceBranch {
                system_id,
                timeline,
                begin: 0,
            };
            let res = resume_source_feed(
                &cfg,
                None,
                Pos::new(0x100),
                branch,
                Pos::ZERO,
                Duration::from_secs(10),
            )
            .await;
            res.err().unwrap().to_string()
        };
        assert_eq!(
            resume(8, 2).await,
            "source is system 7, artifacts belong to 8"
        );
        assert_eq!(
            resume(7, 3).await,
            "source is on timeline 2, below the stream's 3; an older branch cannot \
             serve what has already been read",
        );
        let missing = resume(7, 1).await;
        let want = TransitionError::HistoryMissing { tli: 2 }.to_string();
        assert_eq!(missing, want);
    }

    #[tokio::test]
    async fn removed_wal_without_archive_requires_operator() {
        let floor = Monotone::new(Pos::new(0x6200_0000));
        let mut recovery = recovery(None, &floor);
        let history = TimelineHistory::root(1);
        let error = recovery
            .fall_back(removed_wal(), &history, 1, floor.get())
            .await
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("base-backup refresh requires operator action")
        );
        assert!(error.to_string().contains("no [backup] archive configured"));
        assert!(walshadow::source_feed::is_wal_segment_removed(&error));
        let path = recovery
            .fall_back(slot_too_new(), &history, 1, floor.get())
            .await
            .unwrap();
        assert!(matches!(path, SourcePath::Redial));
        assert!(!recovery.backoff.due());
    }

    #[test]
    fn mode_precedence_and_error_classes() {
        let mut stats = SourceModeStats::default();
        assert_eq!(stats.gauge(), SourceMode::Streaming.one_hot());
        stats.observe(SourceMode::Streaming);
        stats.observe(SourceMode::Archive);
        stats.observe(SourceMode::Archive);
        stats.observe(SourceMode::Reconnecting);
        stats.observe(SourceMode::Streaming);
        assert_eq!(stats.gauge(), SourceMode::Streaming.one_hot());
        assert_eq!(
            SourceMode::Archive.one_hot()[SourceMode::Archive.index()],
            1
        );
        assert_eq!(SourceMode::Archive.label(), "archive");
        stats.observe(SourceMode::Paused);
        assert_eq!(stats.gauge(), SourceMode::Paused.one_hot());
        assert_eq!(
            stream_error_kind(Some(&removed_wal())),
            ErrorKind::SourceWalRemoved
        );
        let io: anyhow::Error = std::io::Error::from(std::io::ErrorKind::ConnectionReset).into();
        assert_eq!(stream_error_kind(Some(&io)), ErrorKind::SourceDisconnect);
        assert_eq!(stream_error_kind(None), ErrorKind::SourceWalsenderExit);
        assert_eq!(
            stream_error_kind(Some(&anyhow::anyhow!("boom"))),
            ErrorKind::SourceOther
        );
        assert_eq!(ErrorKind::SourceOther.pair(), ["source", "other"]);
        let removed = ErrorKind::SourceWalRemoved.index();
        let mut outage = SourceModeStats::default();
        outage.note_redial(false);
        assert_eq!(outage.errors[removed], 0);
        outage.note_redial(true);
        outage.note_redial(true);
        assert_eq!(outage.errors[removed], 1);
        outage.reconnected();
        outage.note_stream_error(ErrorKind::SourceWalRemoved);
        outage.note_redial(true);
        assert_eq!(outage.errors[removed], 2);
        assert_eq!(
            SourcePath::Redial.mode(true, true),
            SourceMode::Reconnecting
        );
        assert_eq!(SourcePath::Live.mode(true, true), SourceMode::Paused);
        assert_eq!(SourcePath::Live.mode(false, true), SourceMode::Crossing);
        assert_eq!(
            SourcePath::AtSwitchpoint.mode(false, false),
            SourceMode::Crossing
        );
        assert_eq!(
            SourcePath::AtSwitchpoint.mode(true, false),
            SourceMode::Paused
        );
        for text in [
            "postgres connection closed unexpectedly",
            "source replication receive timeout",
        ] {
            let err = anyhow::anyhow!(text).context("next event");
            assert_eq!(stream_error_kind(Some(&err)), ErrorKind::SourceDisconnect);
        }
    }

    /// Two standbys of one primary, promoted independently, are both timeline 2
    /// under one system identifier. The chain places either one, so only where
    /// the branch begins refuses the wrong one
    #[test]
    fn prove_branch_refuses_a_sibling_sharing_the_branch_number() {
        let ours = TimelineHistory::parse(2, b"1\t0/3000000\tno recovery target\n").unwrap();
        let sibling = TimelineHistory::parse(2, b"1\t0/5000000\tno recovery target\n").unwrap();
        let branch = SourceBranch {
            system_id: 7,
            timeline: 2,
            begin: ours.begin_of(2).unwrap(),
        };
        prove_branch(&ours, branch, 0x400_0000).expect("our own branch");
        let err = prove_branch(&sibling, branch, 0x600_0000).unwrap_err();
        assert_eq!(err.reason(), "sibling_branch", "{err}");
    }

    #[test]
    fn prove_branch_refuses_a_position_past_the_branchs_own_fork() {
        let history = TimelineHistory::parse(3, b"1\t0/3000000\n2\t0/5000000\n").unwrap();
        let branch = SourceBranch {
            system_id: 7,
            timeline: 2,
            begin: 0x300_0000,
        };
        prove_branch(&history, branch, 0x400_0000).expect("still inside timeline 2");
        let err = prove_branch(&history, branch, 0x500_0001).unwrap_err();
        assert_eq!(err.reason(), "resume_past_fork", "{err}");
        let absent = SourceBranch {
            timeline: 9,
            ..branch
        };
        assert_eq!(
            prove_branch(&history, absent, 0x100).unwrap_err().reason(),
            "timeline_not_descendant",
        );
    }

    /// After a clean switchover, reconnect at branch end must trigger timeline
    /// switching. Reject sibling branches even when timeline numbers match.
    #[test]
    fn prove_branch_hands_the_switchpoint_to_the_crossing() {
        let history = TimelineHistory::parse(3, b"1\t0/3000000\n2\t0/5000000\n").unwrap();
        let branch = SourceBranch {
            system_id: 7,
            timeline: 2,
            begin: 0x300_0000,
        };
        assert_eq!(
            prove_branch(&history, branch, 0x400_0000).unwrap(),
            ResumePoint::OnBranch
        );
        assert_eq!(
            prove_branch(&history, branch, 0x500_0000).unwrap(),
            ResumePoint::AtSwitchpoint
        );
        let sibling = SourceBranch {
            begin: 0x200_0000,
            ..branch
        };
        assert_eq!(
            prove_branch(&history, sibling, 0x500_0000)
                .unwrap_err()
                .reason(),
            "sibling_branch",
        );
    }

    #[test]
    fn stream_branch_names_the_branch_by_its_switchpoint() {
        let history = TimelineHistory::parse(2, b"1\t0/3000000\tno recovery target\n").unwrap();
        let stream = WalStream::new(2, WAL_SEG_SIZE, Pos::new(0x300_0000)).unwrap();
        assert_eq!(stream_branch(&history, 7, &stream).begin, 0x300_0000);
    }

    #[test]
    fn promotion_gate_defaults_are_not_ready() {
        assert!(!PromotionGate::blocked("not_paused").ready());
        assert_eq!(
            PromotionGate::blocked("not_paused").blocked_on,
            "not_paused"
        );
        assert_eq!(
            PromotionGate::unreachable().blocked_on,
            "source_unreachable",
        );
    }

    #[test]
    fn swap_reason_reads_the_refusal_out_of_the_error() {
        let sibling = anyhow::Error::from(TransitionError::SiblingBranch {
            tli: 2,
            stored_begin: 1,
            live_begin: 2,
        });
        assert_eq!(swap_reason(&sibling), "sibling_branch");
        assert_eq!(
            swap_reason(&anyhow::anyhow!("connection refused")),
            "source"
        );
    }

    #[test]
    fn promotion_names_first_blocker() {
        assert_eq!(promotion_blocked_on(false, 0, 0, 0), "not_a_standby");
        assert_eq!(
            promotion_blocked_on(true, 5, 5, 9),
            "replay_below_pause_received"
        );
        assert_eq!(
            promotion_blocked_on(true, 9, 12, 9),
            "received_not_replayed"
        );
        assert_eq!(promotion_blocked_on(true, 9, 9, 9), "");
    }

    /// `connect_source_waiting` logging into `messages` until `stop` fires
    fn spawn_wait(
        args: Args,
        messages: &crate::housekeeping::tests::Messages,
        stop: &tokio_util::sync::CancellationToken,
    ) -> tokio_util::task::AbortOnDropHandle<()> {
        use tracing::instrument::WithSubscriber;
        use tracing_subscriber::layer::SubscriberExt;
        let stop = stop.clone();
        let wait = async move {
            let mut conn = SourceConn::from_table(&cli_base(&args)).unwrap();
            let mut cfg = conn.to_pg_config();
            let retry = Duration::from_millis(1);
            let connect = connect_source_waiting(&args, &mut conn, &mut cfg, retry);
            let _ = futures::future::select(Box::pin(connect), Box::pin(stop.cancelled())).await;
        };
        task_scope::spawn(
            wait.with_subscriber(tracing_subscriber::registry().with(messages.clone())),
        )
    }

    #[tokio::test]
    async fn unreachable_source_waits_and_follows_config_repoints() {
        let tmp = tempfile::tempdir().unwrap();
        let config = tmp.path().join("config.toml");
        let source = |host: &str| {
            format!(
                "[source]\nhost = \"{}/{host}\"\nport = 1\n",
                tmp.path().display()
            )
        };
        std::fs::write(&config, source("a")).unwrap();
        let unreachable = ["--host", "/nonexistent", "--port", "1"];
        let stop = tokio_util::sync::CancellationToken::new();
        let messages = crate::housekeeping::tests::Messages::default();
        let task = spawn_wait(crate::args::args_from(&unreachable), &messages, &stop);
        messages
            .wait("source unreachable — waiting for it, or for a repoint", 2)
            .await;
        stop.cancel();
        task.await.unwrap();

        let reloads = [
            &unreachable[..],
            &["--ch-config", config.to_str().unwrap(), "--slot", "s"],
        ]
        .concat();
        let stop = tokio_util::sync::CancellationToken::new();
        let messages = crate::housekeeping::tests::Messages::default();
        let task = spawn_wait(crate::args::args_from(&reloads), &messages, &stop);
        messages.wait("source moved while waiting", 1).await;
        std::fs::write(&config, source("b")).unwrap();
        messages.wait("source moved while waiting", 2).await;
        std::fs::write(&config, "[source]\nport = \"one\"\n").unwrap();
        messages.wait("[source] reload", 1).await;
        std::fs::write(&config, "[[[").unwrap();
        messages.wait("config reload", 1).await;
        stop.cancel();
        task.await.unwrap();
    }
}

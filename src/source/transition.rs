//! Source timeline crossing.
//!
//! A promoted source ends the branch walshadow reads at a fork point `F` and
//! continues on a descendant. The walsender says so by closing COPY on a
//! historic timeline; from there one owner walks the stream across, in an order
//! chosen so a restart at any point sees one branch rather than two:
//!
//! ```text
//! ancestor ends at F ─► prove lineage ─► [barrier: pipeline drains to F] ─►
//!   publish history ─► request descendant at fork segment start ─►
//!   verify repeated prefix ─► commit the resume position ─►
//!   transition WalStream ─► advertise to shadow ─► resume
//! ```
//!
//! The commit is the hinge. Everything before it is reversible: the stream is
//! still the ancestor's at `F`, so a failure or a kill re-crosses from where the
//! branch ended. Everything after it is the descendant's, and the barrier is
//! what earns that — with nothing in flight below `F`, the resume floor moves to
//! the fork segment's start on the descendant, which PostgreSQL serves out of
//! its own verbatim copy of the ancestor prefix
//! (architecture/recovery.md).
//!
//! Advertising after the commit is load-bearing in both directions. Earlier and
//! the shadow is told about a fork whose floor still names the ancestor; later
//! and a client still reading the ancestor is handed a descendant record.
//!
//! Scope is operator-driven switchover: writes stop, every transaction
//! resolves, and no torn record survives, so the fence and the
//! overwrite-contrecord path are typed refusals rather than working paths
//! (plans/failover.md).

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Context, Result};
use thiserror::Error;
use tokio::sync::Mutex;
use walrus::pg::backup::format_pg_lsn;

use crate::pos::{Drain, FilterDurable, Floor, Pos, ResumeSafe, ShadowReplay, Switchpoint};
use crate::record::{RecordSink, SegmentSink};
use crate::source::archive::Archive;
use crate::source::shadow_stream::ShadowStreamState;
use crate::source::source_feed::{SlotError, SourceEvent, SourceFeed, StandbyStatus};
use crate::source::timeline::{HistoryEntry, HistoryError, TimelineHistory, history_filename};
use crate::source::wal_stream::{ForkPrefix, WalStream, WalStreamError};

/// `reason=` label order of [`TimelineStats::failures_by_reason`].
pub const SWITCH_FAILURE_REASONS: [&str; 12] = [
    "timeline_not_descendant",
    "foreign_system_id",
    "sibling_branch",
    "history_missing",
    "history_malformed",
    "resume_past_fork",
    "published_past_fork",
    "open_xact_at_fork",
    "fork_prefix_mismatch",
    "slot_missing",
    "slot_too_new",
    "source",
];

#[derive(Debug, Error)]
pub enum TransitionError {
    #[error("live timeline {live} does not descend from {finished}")]
    NotDescendant { finished: u32, live: u32 },
    #[error("source is system {live}, artifacts belong to {stored}")]
    ForeignSystem { stored: u64, live: u64 },
    #[error(
        "source places timeline {tli} at {live_begin:#X}, walshadow crossed onto it at \
         {stored_begin:#X}: same number, different branch"
    )]
    SiblingBranch {
        tli: u32,
        stored_begin: u64,
        live_begin: u64,
    },
    #[error("source has no history file for timeline {tli}")]
    HistoryMissing { tli: u32 },
    #[error("history for timeline {tli}: {source}")]
    HistoryMalformed {
        tli: u32,
        #[source]
        source: HistoryError,
    },
    #[error("consumed frontier {next_lsn} sits past the fork {switch_lsn:#X}")]
    ResumePastFork {
        next_lsn: Pos<Floor>,
        switch_lsn: u64,
    },
    #[error("drained through {drain_lsn:#X}, past the fork {switch_lsn:#X}")]
    PublishedPastFork { drain_lsn: u64, switch_lsn: u64 },
    #[error(
        "{open_xacts} transaction(s) still open where timeline {finished} ends, \
         so the source did not shut down cleanly"
    )]
    OpenXactAtFork { finished: u32, open_xacts: usize },
    #[error("descendant's copy of [{from:#X}, {to:#X}) is not the WAL the ancestor served")]
    ForkPrefixMismatch { from: u64, to: u64 },
    #[error("descendant stream ended inside the repeated prefix at {lsn:#X}")]
    PrefixTruncated { lsn: u64 },
    #[error("fork prefix [{from:#X}, {to:#X}) is no longer retained")]
    PrefixNotRetained { from: u64, to: u64 },
    #[error(transparent)]
    Slot(#[from] SlotError),
    #[error("persist timeline history: {0}")]
    PersistHistory(#[source] io::Error),
    #[error("commit the fork resume position: {0:#}")]
    Commit(#[source] anyhow::Error),
    #[error(transparent)]
    Stream(#[from] WalStreamError),
    #[error("source: {0:#}")]
    Source(#[source] anyhow::Error),
}

impl TransitionError {
    /// Metric label; every variant maps into [`SWITCH_FAILURE_REASONS`].
    pub fn reason(&self) -> &'static str {
        match self {
            Self::NotDescendant { .. } => "timeline_not_descendant",
            Self::ForeignSystem { .. } => "foreign_system_id",
            Self::SiblingBranch { .. } => "sibling_branch",
            Self::HistoryMissing { .. } => "history_missing",
            Self::HistoryMalformed { .. } => "history_malformed",
            Self::ResumePastFork { .. } | Self::Stream(_) => "resume_past_fork",
            Self::PublishedPastFork { .. } => "published_past_fork",
            Self::OpenXactAtFork { .. } => "open_xact_at_fork",
            Self::ForkPrefixMismatch { .. }
            | Self::PrefixTruncated { .. }
            | Self::PrefixNotRetained { .. } => "fork_prefix_mismatch",
            Self::Slot(e) => e.reason(),
            Self::PersistHistory(_) | Self::Commit(_) | Self::Source(_) => "source",
        }
    }

    /// Lineage, prefix, and publication proofs need an operator; only source
    /// and storage trouble is worth another attempt. Every retryable failure
    /// lands before the commit, so a retry starts from the ancestor at `F`
    /// again rather than from a half-crossed stream.
    pub fn retryable(&self) -> bool {
        matches!(
            self,
            Self::Source(_)
                | Self::PersistHistory(_)
                | Self::Commit(_)
                | Self::Slot(SlotError::Query(_))
        )
    }

    /// Source no longer holds fork segment or slot sits past it, both of which
    /// archive can stand in for
    fn archive_can_serve(&self) -> bool {
        match self {
            Self::Slot(SlotError::TooNew { .. }) => true,
            Self::Source(e) => crate::source_feed::is_wal_segment_removed(e),
            _ => false,
        }
    }
}

/// Cumulative crossing counters, read by the metrics snapshot.
#[derive(Debug, Default, Clone, Copy)]
pub struct TimelineStats {
    pub switches: u64,
    pub failures_by_reason: [u64; SWITCH_FAILURE_REASONS.len()],
    /// Most recent fork point, diagnostic
    pub switch_lsn: u64,
    pub prefix_bytes_verified: u64,
    pub seconds_total: f64,
}

impl TimelineStats {
    fn record_failure(&mut self, err: &TransitionError) {
        self.record_reason(err.reason());
    }

    /// Count a refusal raised outside the crossing itself — a repoint proving
    /// the target before the fork exists reads the same failures.
    pub fn record_reason(&mut self, reason: &str) {
        if let Some(at) = SWITCH_FAILURE_REASONS.iter().position(|r| *r == reason) {
            self.failures_by_reason[at] += 1;
        }
    }
}

/// Proof obligations the pump holds and the crossing must check before
/// adopting anything from the descendant.
#[derive(Debug, Clone, Copy)]
pub struct ForkGuards {
    /// Highest commit LSN out of the xact buffer — above every commit whose
    /// rows could have reached ClickHouse. `emitter_ack` cannot carry this
    /// proof: the pipeline completes out of order, so a stalled early sequence
    /// pins it below rows already inserted from a later one.
    pub drain_lsn: Pos<Drain>,
    /// Ordinary transactions still unresolved once the ancestor ends. A clean
    /// switchover leaves none: fast shutdown rolls live sessions back and each
    /// xid-assigned transaction writes its abort before the shutdown
    /// checkpoint.
    pub open_xacts: usize,
}

/// Pipeline frontiers the barrier reads. Every consumer has to be past the fork
/// segment's start before the descendant is requested — that boundary is what
/// the crossing commits, and a restart from it must lose nothing.
///
/// The window `[fork segment start, F)` is deliberately not included: a restart
/// re-reads it from the descendant's own copy of the ancestor prefix, so a
/// transaction in flight there is re-read rather than lost.
#[derive(Debug, Clone, Copy)]
pub struct ForkBarrier {
    /// Records queued ahead of the decoder. Fork guards read the decoder's
    /// view, where a queued record would read as a transaction open at the fork
    pub pump_in_flight: u64,
    /// Highest commit acknowledged by the pipeline, floored at the oldest
    /// unresolved transaction ([`XactBuffer::resume_safe_lsn`]).
    ///
    /// [`XactBuffer::resume_safe_lsn`]:
    ///     crate::xact::xact_buffer::XactBuffer::resume_safe_lsn
    pub resume_safe_lsn: Pos<ResumeSafe>,
    /// Shadow's replay LSN from standby status or a direct poll; `None` when
    /// no position is known, which holds the barrier.
    pub shadow_apply_lsn: Option<Pos<ShadowReplay>>,
    /// Highest fsynced sealed-segment boundary.
    pub filter_durable: Pos<FilterDurable>,
    /// Floor already persisted, which may already cover the fork segment.
    pub floor: Pos<Floor>,
}

/// What the barrier is still waiting on. Reported rather than bounded: the
/// source has stopped producing, so waiting costs nothing that is moving, and
/// crossing anyway would resurrect the mixed state the barrier exists to delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkWait {
    /// Pump-side queue still holds records the decoder has not seen
    PumpQueue { in_flight: u64 },
    /// A transaction below the fork segment's start is not durable in
    /// ClickHouse, so resuming from that boundary would skip it.
    EmitterAck {
        acked: Pos<ResumeSafe>,
        fork_segment: Pos<Floor>,
    },
    /// Shadow has not replayed the ancestor's last record. It gets there
    /// without being told about the fork — replay only needs bytes it has.
    ShadowApply {
        applied: Option<Pos<ShadowReplay>>,
        fork: Pos<Switchpoint>,
    },
    /// Segments below the fork are not fsynced, so the fork segment's start is
    /// not yet a durable position. A clean end seals them on its own; an
    /// unclean one needs the truncation from
    /// plans/failover.md first.
    ArchiveSeal {
        durable: Pos<FilterDurable>,
        fork_segment: Pos<Floor>,
    },
}

impl std::fmt::Display for ForkWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PumpQueue { in_flight } => write!(f, "pump queue holds {in_flight} records"),
            Self::EmitterAck {
                acked,
                fork_segment,
            } => write!(
                f,
                "emitter acked {:#X}, need {:#X}",
                acked.get(),
                fork_segment.get()
            ),
            Self::ShadowApply { applied, fork } => match applied {
                Some(a) => write!(f, "shadow applied {a}, fork at {:#X}", fork.get()),
                None => write!(f, "shadow replay unknown, fork at {:#X}", fork.get()),
            },
            Self::ArchiveSeal {
                durable,
                fork_segment,
            } => write!(
                f,
                "archive fsynced {:#X}, need {:#X}",
                durable.get(),
                fork_segment.get()
            ),
        }
    }
}

impl ForkWait {
    /// `waiting_on=` label, stable across reasons
    pub fn label(&self) -> &'static str {
        match self {
            Self::PumpQueue { .. } => "pump_queue",
            Self::EmitterAck { .. } => "emitter_ack",
            Self::ShadowApply { .. } => "shadow_apply",
            Self::ArchiveSeal { .. } => "archive_seal",
        }
    }
}

/// Every consumer has reached the fork at `switch_lsn`, the license
/// [`Switchover::cross`] takes
#[derive(Debug)]
pub struct BarrierOpen {
    switch_lsn: Pos<Switchpoint>,
}

impl ForkBarrier {
    /// Open once every consumer has reached the fork; otherwise what is still
    /// behind.
    pub fn open(
        &self,
        switch_lsn: Pos<Switchpoint>,
        seg_size: u64,
    ) -> Result<BarrierOpen, ForkWait> {
        // One barrier, three roles: retag each term onto barrier's role
        let fork_segment: Pos<Floor> = Pos::new(WalStream::align_down(switch_lsn.get(), seg_size));
        if self.pump_in_flight != 0 {
            return Err(ForkWait::PumpQueue {
                in_flight: self.pump_in_flight,
            });
        }
        if self.resume_safe_lsn.retag() < fork_segment {
            return Err(ForkWait::EmitterAck {
                acked: self.resume_safe_lsn,
                fork_segment,
            });
        }
        if self.shadow_apply_lsn.is_none_or(|a| a.retag() < switch_lsn) {
            return Err(ForkWait::ShadowApply {
                applied: self.shadow_apply_lsn,
                fork: switch_lsn,
            });
        }
        if fork_segment > self.filter_durable.retag().max(self.floor) {
            return Err(ForkWait::ArchiveSeal {
                durable: self.filter_durable,
                fork_segment,
            });
        }
        Ok(BarrierOpen { switch_lsn })
    }
}

/// Fork the ancestor's walsender reported, proved against the source's history
/// before anything moves. Held across the barrier, so the crossing acts on a
/// proof taken where the branch ended rather than re-deriving one from a source
/// that may have forked again meanwhile.
#[derive(Debug, Clone)]
pub struct ForkPoint {
    pub finished_tli: u32,
    pub next_tli: u32,
    pub live_tli: u32,
    pub switch_lsn: u64,
    /// Every timeline the source forked through, oldest first.
    histories: Vec<TimelineHistory>,
}

impl ForkPoint {
    fn live_history(&self) -> &TimelineHistory {
        self.histories.last().expect("probe pushes at least one")
    }
}

/// Resume position a crossing commits: the fork segment's start, on the
/// descendant. Nothing published afterwards may leave the floor on the ancestor.
#[derive(Debug, Clone, Copy)]
pub struct ForkResume {
    timeline: u32,
    floor: Pos<Floor>,
    switch_lsn: Pos<Switchpoint>,
}

impl ForkResume {
    pub fn timeline(&self) -> u32 {
        self.timeline
    }

    pub fn floor(&self) -> Pos<Floor> {
        self.floor
    }

    pub fn switch_lsn(&self) -> Pos<Switchpoint> {
        self.switch_lsn
    }
}

/// Where a crossing read descendant's copy of fork prefix
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefixOrigin {
    /// Feed is left streaming descendant
    Live,
    /// Feed never reached descendant, so source must be redialed
    Archive,
}

/// One crossing's outcome. The history comes back with it: the floor timeline
/// is resolved against this chain, and a caller still holding the pre-fork
/// history would pin the floor on the ancestor forever.
#[derive(Debug, Clone)]
pub struct Crossing {
    pub finished_tli: u32,
    pub next_tli: u32,
    pub live_tli: u32,
    pub switch_lsn: u64,
    pub prefix_bytes: u64,
    pub history: TimelineHistory,
    pub prefix_origin: PrefixOrigin,
}

pub struct Switchover<'a> {
    /// Cluster that owns every artifact. Re-proved on each attempt, not only on
    /// the operator's repoint: a crossing retry dials the endpoint again, and a
    /// fork at a segment boundary repeats no bytes for the prefix digest to
    /// catch a foreign cluster with.
    pub system_id: u64,
    /// Filtered archive the shadow's `restore_command` reads; history files
    /// land beside the segments so timeline discovery and every later restart
    /// probe can find them.
    pub out_dir: &'a Path,
    pub shadow_state: &'a Arc<Mutex<ShadowStreamState>>,
    pub backup: Option<&'a Archive>,
}

impl Switchover<'_> {
    /// Prove the reported transition against the source's own history, without
    /// touching anything. The caller holds the result while the pipeline drains
    /// to `switch_lsn`, so this must stay side-effect free.
    ///
    /// `feed` must be in simple-query mode — the caller answers the backend's
    /// `CopyDone` — so a failed attempt can be retried on a fresh connection.
    pub async fn probe(
        &self,
        feed: &mut SourceFeed,
        stream: &WalStream,
        branch_begin: u64,
        stats: &mut TimelineStats,
    ) -> Result<ForkPoint, TransitionError> {
        let started = std::time::Instant::now();
        let out = self.probe_inner(feed, stream, branch_begin).await;
        stats.seconds_total += started.elapsed().as_secs_f64();
        if let Err(e) = &out {
            stats.record_failure(e);
        }
        out
    }

    async fn probe_inner(
        &self,
        feed: &mut SourceFeed,
        stream: &WalStream,
        branch_begin: u64,
    ) -> Result<ForkPoint, TransitionError> {
        let finished_tli = stream.timeline();
        let ident = feed.identify_system().await.map_err(source)?;
        let live = ident.system_id;
        if live != self.system_id {
            return Err(TransitionError::ForeignSystem {
                stored: self.system_id,
                live,
            });
        }
        let live_tli = ident.timeline;
        if live_tli <= finished_tli {
            return Err(TransitionError::NotDescendant {
                finished: finished_tli,
                live: live_tli,
            });
        }
        // Every timeline the source forked through, oldest first: the shadow
        // probes `<tli>.history` one ID at a time to find the newest branch, so
        // a gap in the chain stops discovery short
        // (`src/backend/access/transam/timeline.c`, `findNewestTimeLine`).
        let mut histories: Vec<TimelineHistory> = Vec::new();
        for tli in (finished_tli + 1)..=live_tli {
            let history = source_history(feed, tli)
                .await?
                .ok_or(TransitionError::HistoryMissing { tli })?;
            histories.push(history);
        }
        let live_history = histories.last().expect("live_tli > finished_tli");
        let not_descendant = || TransitionError::NotDescendant {
            finished: finished_tli,
            live: live_tli,
        };
        // Same number, different branch: two standbys of one primary, promoted
        // independently, are both timeline 2 under one system identifier. Only
        // where the branch begins separates them, and walshadow already proved
        // that against the chain it came in on
        // (architecture/recovery.md)
        let live_begin = live_history
            .begin_of(finished_tli)
            .ok_or_else(not_descendant)?;
        // `0` above timeline 1 is unrecorded, not "begins at 0/0"
        if branch_begin != 0 && live_begin != branch_begin {
            return Err(TransitionError::SiblingBranch {
                tli: finished_tli,
                stored_begin: branch_begin,
                live_begin,
            });
        }
        let switch_lsn = live_history
            .switchpoint_of(finished_tli)
            .ok_or_else(not_descendant)?;
        let next_tli = live_history
            .successor_of(finished_tli)
            .ok_or_else(not_descendant)?
            .tli;
        // The walsender stops exactly at the switchpoint, so a frontier above
        // it means bytes were read that the descendant branch never had
        if stream.next_lsn().get() > switch_lsn {
            return Err(TransitionError::ResumePastFork {
                next_lsn: stream.next_lsn(),
                switch_lsn,
            });
        }
        Ok(ForkPoint {
            finished_tli,
            next_tli,
            live_tli,
            switch_lsn,
            histories,
        })
    }

    /// Walk one probed transition. Repeat while the stream is still behind the
    /// live timeline; each call crosses exactly one fork.
    ///
    /// `commit` persists [`ForkResume`] and must not return until it is durable:
    /// it is the point the stream stops being the ancestor's. `open` proves
    /// nothing below the fork is in flight anywhere.
    ///
    /// `slot` comes per call, not off the struct: it reloads with `[source]`,
    /// so a crossing after a repoint asks the descendant for the slot the
    /// promotion target owns.
    #[allow(clippy::too_many_arguments)]
    pub async fn cross<C>(
        &self,
        feed: &mut SourceFeed,
        slot: Option<&str>,
        stream: &mut WalStream,
        record_sink: &mut (dyn RecordSink + Send),
        segment_sink: &mut (dyn SegmentSink + Send),
        status: StandbyStatus,
        guards: ForkGuards,
        fork: &ForkPoint,
        open: BarrierOpen,
        commit: C,
        stats: &mut TimelineStats,
    ) -> Result<Crossing, TransitionError>
    where
        C: AsyncFnOnce(ForkResume) -> anyhow::Result<()>,
    {
        debug_assert_eq!(
            open.switch_lsn.get(),
            fork.switch_lsn,
            "barrier for another fork"
        );
        let started = std::time::Instant::now();
        let out = self
            .cross_inner(
                feed,
                slot,
                stream,
                record_sink,
                segment_sink,
                status,
                guards,
                fork,
                commit,
            )
            .await;
        stats.seconds_total += started.elapsed().as_secs_f64();
        match &out {
            Ok(c) => {
                stats.switches += 1;
                stats.switch_lsn = c.switch_lsn;
                stats.prefix_bytes_verified += c.prefix_bytes;
            }
            Err(e) => stats.record_failure(e),
        }
        out
    }

    #[allow(clippy::too_many_arguments)]
    async fn cross_inner<C>(
        &self,
        feed: &mut SourceFeed,
        slot: Option<&str>,
        stream: &mut WalStream,
        record_sink: &mut (dyn RecordSink + Send),
        segment_sink: &mut (dyn SegmentSink + Send),
        status: StandbyStatus,
        guards: ForkGuards,
        fork: &ForkPoint,
        commit: C,
    ) -> Result<Crossing, TransitionError>
    where
        C: AsyncFnOnce(ForkResume) -> anyhow::Result<()>,
    {
        let &ForkPoint {
            finished_tli,
            next_tli,
            switch_lsn,
            ..
        } = fork;
        if guards.drain_lsn.get() > switch_lsn {
            return Err(TransitionError::PublishedPastFork {
                drain_lsn: guards.drain_lsn.get(),
                switch_lsn,
            });
        }
        if guards.open_xacts > 0 {
            return Err(TransitionError::OpenXactAtFork {
                finished: finished_tli,
                open_xacts: guards.open_xacts,
            });
        }
        // History before the crossing: a shadow that reads its history file
        // too early assumes a parentless timeline and then cannot find any
        // ancestor-named segment
        for history in &fork.histories {
            crate::fs::write_atomic(
                self.out_dir,
                &history_filename(history.target()),
                history.raw(),
            )
            .await
            .map_err(TransitionError::PersistHistory)?;
        }
        let ancestor = stream.fork_prefix();
        let seg_start = WalStream::align_down(switch_lsn, stream.seg_size());
        if (ancestor.from, ancestor.through) != (seg_start, switch_lsn) {
            return Err(TransitionError::PrefixNotRetained {
                from: seg_start,
                to: switch_lsn,
            });
        }
        let (prefix_bytes, past_fork, prefix_origin) = match self
            .verify_prefix_live(feed, slot, seg_start, fork, status, ancestor)
            .await
        {
            Ok((prefix_bytes, past_fork)) => (prefix_bytes, past_fork, PrefixOrigin::Live),
            Err(e)
                if e.archive_can_serve()
                    && let Some(archive) = self.backup =>
            {
                let (prefix_bytes, past_fork) =
                    archived_fork_prefix(archive, fork, ancestor).await?;
                tracing::info!(target: "walshadow", error = %e,
                    next_timeline = next_tli, "crossing source timeline through archive");
                (prefix_bytes, past_fork, PrefixOrigin::Archive)
            }
            Err(e) => return Err(e),
        };
        // The hinge. Above this line the stream is still the ancestor's at `F`
        // and every failure re-crosses from there; below it the resume position
        // is the fork segment's start on the descendant
        commit(ForkResume {
            timeline: next_tli,
            floor: Pos::new(seg_start),
            switch_lsn: Pos::new(switch_lsn),
        })
        .await
        .map_err(TransitionError::Commit)?;
        stream
            .transition_timeline(next_tli, switch_lsn, segment_sink)
            .await?;
        // Advertise between the commit and the first descendant byte. Later and
        // a client still reading the ancestor is handed a descendant record,
        // which it PANICs on (`src/backend/access/transam/xlog.c`: a checkpoint
        // or end-of-recovery record whose timeline is not the one being
        // replayed). The descendant's own history goes with it, since that is
        // what its walreceiver fetches once `IDENTIFY_SYSTEM` reports the new
        // branch
        let next_history = fork
            .histories
            .iter()
            .find(|h| h.target() == next_tli)
            .map(|h| h.raw().to_vec())
            .unwrap_or_default();
        self.shadow_state
            .lock()
            .await
            .advertise_timeline(next_tli, switch_lsn, next_history);
        if !past_fork.is_empty() {
            stream
                .push(switch_lsn, &past_fork, record_sink, segment_sink)
                .await?;
        }
        Ok(Crossing {
            finished_tli,
            next_tli,
            live_tli: fork.live_tli,
            switch_lsn,
            prefix_bytes,
            history: fork.live_history().clone(),
            prefix_origin,
        })
    }

    /// Stream descendant from fork segment's start and verify its prefix copy.
    /// Promotion target's slot has to already reach the position about to be
    /// committed. `START_REPLICATION` would answer for the request alone,
    /// leaving a slot that pins nothing below it to be found at the next
    /// restart (architecture/recovery.md)
    async fn verify_prefix_live(
        &self,
        feed: &mut SourceFeed,
        slot: Option<&str>,
        seg_start: u64,
        fork: &ForkPoint,
        status: StandbyStatus,
        ancestor: ForkPrefix,
    ) -> Result<(u64, Vec<u8>), TransitionError> {
        if let Some(name) = slot {
            let restart_lsn = feed
                .prove_physical_slot(name, Pos::new(seg_start), Pos::new(seg_start))
                .await?;
            tracing::info!(
                target: "walshadow",
                slot = name,
                restart_lsn = restart_lsn.map(|l| format_pg_lsn(l).to_string()),
                resume_lsn = %format_pg_lsn(seg_start),
                "target slot reaches the fork resume position",
            );
        }
        feed.start_physical_replication(slot, seg_start, fork.next_tli)
            .await
            .map_err(source)?;
        self.verify_prefix(feed, fork.switch_lsn, status, ancestor)
            .await
    }

    /// Always restart the descendant at the fork segment's start, matching
    /// `pg_receivewal`: the repeated `[from, switch_lsn)` bytes are the verbatim
    /// copy PostgreSQL made of the ancestor prefix (`XLogInitNewTimeline`), so
    /// digesting them and comparing against what the ancestor fed catches a
    /// branch that shares the system identifier but not the WAL. Matching bytes
    /// are suppressed rather than re-fed, so no record is classified or
    /// buffered twice.
    ///
    /// Returns the prefix length verified plus whatever the last chunk carried
    /// past the fork, held for the caller to push once the crossing has been
    /// advertised. Nothing here touches the stream: a mismatch has to leave the
    /// ancestor exactly as it was.
    async fn verify_prefix(
        &self,
        feed: &mut SourceFeed,
        switch_lsn: u64,
        status: StandbyStatus,
        ancestor: ForkPrefix,
    ) -> Result<(u64, Vec<u8>), TransitionError> {
        let mut pos = ancestor.from;
        let mut crc = 0u32;
        let mut buf = Vec::new();
        let mut past_fork = Vec::new();
        while pos < switch_lsn {
            let chunk = match feed.next_event(status, &mut buf).await.map_err(source)? {
                SourceEvent::Wal(c) => c,
                SourceEvent::TimelineEnd | SourceEvent::Shutdown => {
                    return Err(TransitionError::PrefixTruncated { lsn: pos });
                }
            };
            if chunk.start_lsn != pos {
                return Err(TransitionError::PrefixNotRetained {
                    from: pos,
                    to: chunk.start_lsn,
                });
            }
            let overlap = ((switch_lsn - pos) as usize).min(chunk.data.len());
            crc = crc32c::crc32c_append(crc, &chunk.data[..overlap]);
            pos += chunk.data.len() as u64;
            // Held back, not pushed: nothing from the descendant is adopted
            // until its copy of the prefix has answered for itself
            past_fork.extend_from_slice(&chunk.data[overlap..]);
        }
        check_prefix(ancestor, crc, switch_lsn)?;
        Ok((switch_lsn - ancestor.from, past_fork))
    }
}

/// Archive's copy of fork segment, verified against ancestor prefix like
/// [`Switchover::verify_prefix`], cut at descendant's own switchpoint when both
/// forks share the segment
async fn archived_fork_prefix(
    archive: &Archive,
    fork: &ForkPoint,
    ancestor: ForkPrefix,
) -> Result<(u64, Vec<u8>), TransitionError> {
    let history = fork.live_history();
    let (_, mut bytes) = archive
        .read_segment(history, ancestor.from)
        .await
        .map_err(source)?;
    let prefix = fork.switch_lsn - ancestor.from;
    check_prefix(
        ancestor,
        crc32c::crc32c(&bytes[..prefix as usize]),
        fork.switch_lsn,
    )?;
    if let Some(next_fork) = history.switchpoint_of(fork.next_tli) {
        bytes.truncate(bytes.len().min((next_fork - ancestor.from) as usize));
    }
    bytes.drain(..prefix as usize);
    Ok((prefix, bytes))
}

/// Descendant's copy of `[ancestor.from, switch_lsn)` digests to what ancestor fed
fn check_prefix(ancestor: ForkPrefix, crc: u32, switch_lsn: u64) -> Result<(), TransitionError> {
    if crc != ancestor.crc {
        return Err(TransitionError::ForkPrefixMismatch {
            from: ancestor.from,
            to: switch_lsn,
        });
    }
    Ok(())
}

fn source(e: anyhow::Error) -> TransitionError {
    TransitionError::Source(e)
}

/// Non-retryable crossing failure parked for operator intervention
#[derive(Debug, Clone)]
pub struct CrossingWedge {
    pub reason: &'static str,
    pub detail: String,
}

/// Pacing of the next crossing attempt
#[derive(Debug, Clone, Copy, Default)]
pub struct Attempt {
    /// Held connection cannot read history, dial a fresh one first
    pub reconnect: bool,
    pub retry_at: Option<Instant>,
}

/// Timeline crossing progress retained across pump iterations. Only
/// [`Proving`](Self::Proving) holds a fork, so a commit cannot run on an
/// unproved one
#[derive(Debug, Default)]
pub enum CrossingState {
    #[default]
    Idle,
    /// Ancestor ended, fork not proved yet
    Pending(Attempt),
    /// Fork proved, pipeline draining to it before the commit
    Proving { fork: ForkPoint, attempt: Attempt },
    /// Refused crossing, waits for a pause to re-prove the fork
    Wedged(CrossingWedge),
}

impl CrossingState {
    pub fn ancestor_ended(&mut self, reconnect: bool) {
        match self {
            Self::Idle => {
                *self = Self::Pending(Attempt {
                    reconnect,
                    retry_at: None,
                })
            }
            Self::Pending(a) | Self::Proving { attempt: a, .. } => a.reconnect |= reconnect,
            Self::Wedged(_) => {}
        }
    }

    pub fn pending(&self) -> bool {
        !matches!(self, Self::Idle)
    }

    pub fn wedge(&self) -> Option<&CrossingWedge> {
        match self {
            Self::Wedged(w) => Some(w),
            _ => None,
        }
    }

    pub fn fork(&self) -> Option<&ForkPoint> {
        match self {
            Self::Proving { fork, .. } => Some(fork),
            _ => None,
        }
    }

    fn attempt(&self) -> Option<Attempt> {
        match self {
            Self::Pending(a) | Self::Proving { attempt: a, .. } => Some(*a),
            Self::Idle | Self::Wedged(_) => None,
        }
    }

    fn attempt_mut(&mut self) -> Option<&mut Attempt> {
        match self {
            Self::Pending(a) | Self::Proving { attempt: a, .. } => Some(a),
            Self::Idle | Self::Wedged(_) => None,
        }
    }

    pub fn awaiting_connection(&self) -> bool {
        self.attempt().is_some_and(|a| a.reconnect)
    }

    pub fn connected(&mut self) {
        if let Some(a) = self.attempt_mut() {
            a.reconnect = false;
        }
    }

    pub fn due(&self, now: Instant) -> bool {
        self.attempt()
            .is_some_and(|a| a.retry_at.is_none_or(|at| now >= at))
    }

    pub fn retry_at(&mut self, at: Instant) {
        if let Some(a) = self.attempt_mut() {
            a.retry_at = Some(at);
        }
    }

    /// Keeps a proved fork: a retry re-dials, the proof still stands
    pub fn retry_from_source(&mut self, at: Instant) {
        if let Some(a) = self.attempt_mut() {
            a.reconnect = true;
            a.retry_at = Some(at);
        }
    }

    pub fn proved(&mut self, fork: ForkPoint) {
        if let Self::Pending(attempt) = *self {
            *self = Self::Proving { fork, attempt };
        }
    }

    pub fn park(&mut self, err: TransitionError, consumed: u64, switch_lsn: Option<u64>) {
        let wedge = CrossingWedge {
            reason: err.reason(),
            detail: format!("{err:#}"),
        };
        tracing::error!(
            target: "walshadow",
            reason = wedge.reason,
            error = %wedge.detail,
            consumed_lsn = %format_pg_lsn(consumed),
            switch_lsn = switch_lsn.map(|l| format_pg_lsn(l).to_string()),
            "crossing refused — pump parked; fix what the reason names, then \
             pause and resume to prove the fork again",
        );
        *self = Self::Wedged(wedge);
    }

    /// Re-prove from a fresh connection, the ancestor still ended
    pub fn unpark(&mut self) -> Option<CrossingWedge> {
        let Self::Wedged(wedge) = self else {
            return None;
        };
        let wedge = wedge.clone();
        *self = Self::Pending(Attempt {
            reconnect: true,
            retry_at: None,
        });
        Some(wedge)
    }

    pub fn committed(&mut self) {
        *self = Self::Idle;
    }
}

/// Chain `tli` names, off the source. `None` where the source serves no
/// history file: timeline 1 never has one, and PG answers `58P01` for a file
/// it has not written
pub async fn source_history(
    feed: &mut SourceFeed,
    tli: u32,
) -> Result<Option<TimelineHistory>, TransitionError> {
    if tli <= 1 {
        return Ok(None);
    }
    let Some(raw) = feed.timeline_history(tli).await.map_err(source)? else {
        return Ok(None);
    };
    TimelineHistory::parse(tli, &raw)
        .map(Some)
        .map_err(|source| TransitionError::HistoryMalformed { tli, source })
}

/// Load live timeline history, requiring ancestry proof when branch changed
pub async fn load_boot_history(
    feed: &mut SourceFeed,
    live_timeline: u32,
    stored_timeline: u32,
) -> Result<TimelineHistory> {
    if let Some(history) = source_history(feed, live_timeline).await? {
        return Ok(history);
    }
    // Timeline 1's absent file is the shape of the chain, not a missing proof
    if live_timeline > 1 {
        let missing = format!(
            "source reports timeline {live_timeline} but serves no history file for it, \
             so nothing can be placed against its ancestry",
        );
        anyhow::ensure!(
            live_timeline == stored_timeline,
            "history_missing: {missing}, and stored timeline {stored_timeline} needs that proof",
        );
        tracing::warn!(target: "walshadow", live_timeline, "history_missing: {missing}");
    }
    Ok(TimelineHistory::root(live_timeline))
}

/// History bytes for `tli`: each ancestor's file is a prefix of the target's
fn branch_history(history: &TimelineHistory, tli: u32) -> Result<Vec<u8>> {
    history
        .raw_for(tli)
        .map(<[u8]>::to_vec)
        .with_context(|| format!("history_missing: timeline {tli}"))
}

/// `<tli>.history` beside the filtered archive, where the shadow's
/// `restore_command` looks for it
async fn persist_history(out_dir: &Path, tli: u32, raw: &[u8]) -> Result<()> {
    tokio::fs::create_dir_all(out_dir)
        .await
        .with_context(|| format!("create filtered dir {}", out_dir.display()))?;
    crate::fs::write_atomic(out_dir, &history_filename(tli), raw)
        .await
        .with_context(|| format!("persist history for timeline {tli}"))
}

/// Re-advertise crossings floor passed before shadow
pub async fn seed_shadow_branches(
    state: &mut ShadowStreamState,
    history: &TimelineHistory,
    out_dir: &Path,
    through: u32,
) -> Result<()> {
    // The branch the walsender opens on is advertised by `IDENTIFY_SYSTEM` but
    // crossed onto by nothing, so it needs its history seeded outright. Timeline
    // 1 has no history file to serve, and a chain with no raw bytes (an
    // unprovable branch the boot path already warned about) has none to offer.
    let boot = state.timeline;
    if boot > 1 {
        let raw = branch_history(history, boot)?;
        if raw.is_empty() {
            tracing::warn!(
                target: "walshadow",
                timeline = boot,
                "no history bytes for the boot branch; a walreceiver that lacks \
                 its own copy cannot be answered",
            );
        } else {
            persist_history(out_dir, boot, &raw).await?;
            state.seed_history(boot, raw);
        }
    }
    while state.timeline < through {
        let finished = state.timeline;
        let &HistoryEntry {
            tli: next,
            begin: switch_lsn,
            ..
        } = history
            .successor_of(finished)
            .with_context(|| format!("timeline {finished} has no successor in the chain"))?;
        let raw = branch_history(history, next)?;
        persist_history(out_dir, next, &raw).await?;
        state.advertise_timeline(next, switch_lsn, raw);
        tracing::info!(
            target: "walshadow",
            finished_timeline = finished,
            next_timeline = next,
            switch_lsn = %format_pg_lsn(switch_lsn),
            "re-advertising a crossing the floor already made",
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{CollectingRecordSink, CollectingSegmentSink, RecordBytesSink};
    use crate::source::shadow_stream::ShadowStreamSink;
    use crate::source::shadow_stream::fake_source::{self, FakeSource};
    use crate::source::source_feed::is_wal_segment_removed;
    use crate::task_scope;

    #[tokio::test]
    async fn seed_ancestor_histories_without_source_files() {
        let tmp = tempfile::tempdir().unwrap();
        let history = TimelineHistory::parse(
            4,
            b"1\t0/1000000\tfirst\n2\t0/2000000\tsecond\n3\t0/3000000\tthird\n",
        )
        .unwrap();
        let mut state = ShadowStreamState::new(2, "123".into(), 0x1000000, 1024);
        seed_shadow_branches(&mut state, &history, tmp.path(), 4)
            .await
            .unwrap();
        assert_eq!(state.timeline, 4);
        for tli in [2, 3, 4] {
            let bytes = tokio::fs::read(tmp.path().join(history_filename(tli)))
                .await
                .unwrap();
            assert_eq!(bytes, history.raw_for(tli).unwrap());
        }
    }

    #[tokio::test]
    async fn archived_prefix_checks_identity_and_stops_at_next_fork() {
        let tmp = tempfile::tempdir().unwrap();
        let settings = walrus::config::Settings {
            storage: walrus::config::StorageSettings::Fs {
                path: tmp.path().display().to_string(),
            },
            ..Default::default()
        };
        let archive = Archive::open(settings).unwrap();
        let seg_size = crate::record::WAL_SEG_SIZE;
        let history = TimelineHistory::parse(3, b"1\t0/10000A0\n2\t0/1000140\n").unwrap();
        let fork = ForkPoint {
            finished_tli: 1,
            next_tli: 2,
            live_tli: 3,
            switch_lsn: seg_size + 160,
            histories: vec![history],
        };
        let bytes = vec![0x5a; seg_size as usize];
        let ancestor = ForkPrefix {
            from: seg_size,
            through: fork.switch_lsn,
            crc: crc32c::crc32c(&bytes[..160]),
        };
        let wal = tmp.path().join("wal_005");
        std::fs::create_dir(&wal).unwrap();
        let segment = wal.join("000000030000000000000001");
        let error = archived_fork_prefix(&archive, &fork, ancestor)
            .await
            .unwrap_err();
        assert!(error.retryable());
        std::fs::write(&segment, &bytes).unwrap();
        let (prefix, tail) = archived_fork_prefix(&archive, &fork, ancestor)
            .await
            .unwrap();
        assert_eq!(prefix, 160);
        assert_eq!(tail, vec![0x5a; 160]);
        let wrong = ForkPrefix {
            crc: ancestor.crc ^ 1,
            ..ancestor
        };
        let error = archived_fork_prefix(&archive, &fork, wrong)
            .await
            .unwrap_err();
        assert!(matches!(error, TransitionError::ForkPrefixMismatch { .. }));
        assert!(!error.retryable());
        std::fs::write(&segment, &bytes[..320]).unwrap();
        let error = archived_fork_prefix(&archive, &fork, ancestor)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("320 bytes"));
    }

    #[test]
    fn every_reason_has_a_label() {
        let errs = [
            TransitionError::NotDescendant {
                finished: 4,
                live: 3,
            },
            TransitionError::ForeignSystem { stored: 1, live: 2 },
            TransitionError::SiblingBranch {
                tli: 2,
                stored_begin: 0x300_0000,
                live_begin: 0x500_0000,
            },
            TransitionError::Slot(SlotError::Missing {
                slot: "s".into(),
                kind: None,
            }),
            TransitionError::Slot(SlotError::TooNew {
                slot: "s".into(),
                restart_lsn: 9,
                resume_lsn: 8,
            }),
            TransitionError::Slot(SlotError::Query(anyhow::anyhow!("x"))),
            TransitionError::HistoryMissing { tli: 5 },
            TransitionError::HistoryMalformed {
                tli: 5,
                source: HistoryError::TargetNotAbove {
                    target: 5,
                    highest: 5,
                },
            },
            TransitionError::ResumePastFork {
                next_lsn: 2.into(),
                switch_lsn: 1,
            },
            TransitionError::PublishedPastFork {
                drain_lsn: 2,
                switch_lsn: 1,
            },
            TransitionError::OpenXactAtFork {
                finished: 4,
                open_xacts: 2,
            },
            TransitionError::ForkPrefixMismatch { from: 8, to: 9 },
            TransitionError::PrefixTruncated { lsn: 9 },
            TransitionError::PrefixNotRetained { from: 1, to: 2 },
            TransitionError::PersistHistory(io::Error::other("x")),
            TransitionError::Commit(anyhow::anyhow!("x")),
            TransitionError::Source(anyhow::anyhow!("x")),
        ];
        for e in &errs {
            let reason = e.reason();
            assert!(
                SWITCH_FAILURE_REASONS.contains(&reason),
                "{e} → unlabelled reason {reason}"
            );
        }
    }

    #[test]
    fn failures_count_under_their_own_reason() {
        let mut stats = TimelineStats::default();
        stats.record_failure(&TransitionError::PublishedPastFork {
            drain_lsn: 2,
            switch_lsn: 1,
        });
        stats.record_failure(&TransitionError::PrefixTruncated { lsn: 4 });
        stats.record_failure(&TransitionError::ForkPrefixMismatch { from: 8, to: 9 });
        let at = |reason: &str| {
            SWITCH_FAILURE_REASONS
                .iter()
                .position(|r| *r == reason)
                .unwrap()
        };
        assert_eq!(stats.failures_by_reason[at("published_past_fork")], 1);
        assert_eq!(
            stats.failures_by_reason[at("fork_prefix_mismatch")],
            2,
            "a truncated prefix is a prefix failure",
        );
        assert_eq!(stats.switches, 0);
    }

    const SEG: u64 = 16 * 1024 * 1024;

    /// Everything caught up to a fork one segment in, at offset 0x1000
    fn caught_up() -> ForkBarrier {
        ForkBarrier {
            pump_in_flight: 0,
            resume_safe_lsn: (SEG + 0x800).into(),
            shadow_apply_lsn: Some((SEG + 0x1000).into()),
            filter_durable: SEG.into(),
            floor: Pos::ZERO,
        }
    }

    #[test]
    fn barrier_opens_once_every_frontier_reaches_the_fork() {
        assert_eq!(caught_up().open(Pos::new(SEG + 0x1000), SEG).err(), None);
    }

    /// An unacked commit *inside* the fork segment does not hold the barrier: a
    /// restart from the segment's start re-reads it. One below that boundary
    /// would be skipped, so it does
    #[test]
    fn barrier_holds_only_for_an_ack_below_the_fork_segment() {
        assert_eq!(
            ForkBarrier {
                resume_safe_lsn: SEG.into(),
                ..caught_up()
            }
            .open(Pos::new(SEG + 0x1000), SEG)
            .err(),
            None,
            "acked exactly at the fork segment's start is enough",
        );
        assert_eq!(
            ForkBarrier {
                resume_safe_lsn: (SEG - 1).into(),
                ..caught_up()
            }
            .open(Pos::new(SEG + 0x1000), SEG)
            .err(),
            Some(ForkWait::EmitterAck {
                acked: (SEG - 1).into(),
                fork_segment: SEG.into(),
            }),
        );
    }

    #[test]
    fn barrier_holds_while_the_pump_queue_drains() {
        let b = ForkBarrier {
            pump_in_flight: 3,
            ..caught_up()
        };
        assert_eq!(
            b.open(Pos::new(SEG + 0x1000), SEG).err(),
            Some(ForkWait::PumpQueue { in_flight: 3 }),
        );
    }

    #[test]
    fn barrier_holds_until_shadow_replays_the_ancestors_last_record() {
        let fork: Pos<Switchpoint> = (SEG + 0x1000).into();
        for applied in [None, Some((fork.get() - 1).into())] {
            let b = ForkBarrier {
                shadow_apply_lsn: applied,
                ..caught_up()
            };
            assert_eq!(
                b.open(fork, SEG).err(),
                Some(ForkWait::ShadowApply { applied, fork }),
                "applied {applied:?} must not open the barrier",
            );
        }
    }

    /// The fork segment's start only becomes a resume position once what
    /// precedes it is fsynced — or is already covered by the floor, which is
    /// where a run that started at that boundary sits
    #[test]
    fn barrier_holds_for_an_unsealed_archive_unless_the_floor_covers_it() {
        let b = ForkBarrier {
            filter_durable: Pos::ZERO,
            ..caught_up()
        };
        assert_eq!(
            b.open(Pos::new(SEG + 0x1000), SEG).err(),
            Some(ForkWait::ArchiveSeal {
                durable: Pos::ZERO,
                fork_segment: SEG.into(),
            }),
        );
        assert_eq!(
            ForkBarrier {
                floor: SEG.into(),
                ..b
            }
            .open(Pos::new(SEG + 0x1000), SEG)
            .err(),
            None,
            "a floor already at the fork segment needs no seal",
        );
    }

    #[test]
    fn only_source_and_storage_failures_retry() {
        assert!(TransitionError::Source(anyhow::anyhow!("drop")).retryable());
        assert!(TransitionError::PersistHistory(io::Error::other("x")).retryable());
        assert!(
            !TransitionError::PublishedPastFork {
                drain_lsn: 2,
                switch_lsn: 1
            }
            .retryable(),
        );
        assert!(!TransitionError::ForkPrefixMismatch { from: 8, to: 9 }.retryable(),);
        assert!(
            TransitionError::Slot(SlotError::Query(anyhow::anyhow!("x"))).retryable(),
            "reading pg_replication_slots is source trouble",
        );
        assert!(
            !TransitionError::Slot(SlotError::Missing {
                slot: "s".into(),
                kind: Some("logical".into()),
            })
            .retryable(),
            "the target's slot is the operator's to create",
        );
    }

    #[test]
    fn a_parked_crossing_is_not_due_until_a_pause_clears_it() {
        let now = Instant::now();
        let mut c = CrossingState::default();
        assert!(!c.due(now), "no crossing without an ended ancestor");
        c.ancestor_ended(false);
        assert!(c.due(now));
        c.proved(ForkPoint {
            finished_tli: 1,
            next_tli: 2,
            live_tli: 2,
            switch_lsn: 0x300_0000,
            histories: Vec::new(),
        });
        c.park(
            TransitionError::ForkPrefixMismatch { from: 8, to: 9 },
            0x300_0000,
            None,
        );
        assert!(!c.due(now));
        assert_eq!(c.wedge().map(|w| w.reason), Some("fork_prefix_mismatch"));
        assert_eq!(c.unpark().map(|w| w.reason), Some("fork_prefix_mismatch"));
        assert!(
            c.fork().is_none() && c.awaiting_connection(),
            "clearing a park re-proves from a fresh connection",
        );
        assert!(c.due(now), "the ancestor still ended");
        assert!(c.unpark().is_none());
        c.committed();
        assert!(!c.pending() && !c.due(now));
    }

    #[test]
    fn a_retried_crossing_keeps_its_proved_fork() {
        let now = Instant::now();
        let mut c = CrossingState::default();
        c.proved(ForkPoint {
            finished_tli: 1,
            next_tli: 2,
            live_tli: 2,
            switch_lsn: 0x300_0000,
            histories: Vec::new(),
        });
        assert!(c.fork().is_none(), "no fork without an ended ancestor");
        c.ancestor_ended(false);
        c.proved(ForkPoint {
            finished_tli: 1,
            next_tli: 2,
            live_tli: 2,
            switch_lsn: 0x300_0000,
            histories: Vec::new(),
        });
        c.retry_from_source(now + std::time::Duration::from_secs(2));
        assert_eq!(c.fork().map(|f| f.switch_lsn), Some(0x300_0000));
        assert!(c.awaiting_connection() && !c.due(now));
        c.ancestor_ended(false);
        assert!(c.awaiting_connection(), "a repeated end keeps the redial");
        c.committed();
        assert!(c.fork().is_none() && !c.pending());
    }

    #[test]
    fn a_retry_is_due_only_once_its_backoff_elapses() {
        let now = Instant::now();
        let mut c = CrossingState::default();
        c.ancestor_ended(false);
        c.retry_from_source(now + std::time::Duration::from_secs(2));
        assert!(c.awaiting_connection());
        assert!(!c.due(now));
        assert!(c.due(now + std::time::Duration::from_secs(3)));
        c.connected();
        assert!(!c.awaiting_connection());
    }

    const SID: u64 = 7;
    const H2: &[u8] = b"1\t0/100\tpromoted\n";
    const H3: &[u8] = b"1\t0/1000000\tfirst\n2\t0/3000000\tsecond\n";

    /// Source on `tli`, with `chunk` at 0 and then a fork to `fork` if given
    async fn source(tli: u32, chunk: &[u8], fork: Option<(u32, u64, &[u8])>) -> FakeSource {
        let source =
            fake_source::serve(ShadowStreamState::new(tli, SID.to_string(), 0, 1 << 20)).await;
        let mut sink = ShadowStreamSink::new(source.state.clone());
        sink.on_wire_chunk(0, chunk).await.unwrap();
        if let Some((next, at, raw)) = fork {
            source
                .state
                .lock()
                .await
                .advertise_timeline(next, at, raw.to_vec());
        }
        source
    }

    struct Rig {
        out: tempfile::TempDir,
        shadow: Arc<Mutex<ShadowStreamState>>,
        stats: TimelineStats,
    }

    impl Rig {
        fn new() -> Self {
            Self {
                out: tempfile::tempdir().unwrap(),
                shadow: Arc::new(Mutex::new(ShadowStreamState::new(
                    1,
                    SID.to_string(),
                    0,
                    1 << 20,
                ))),
                stats: TimelineStats::default(),
            }
        }

        async fn probe(
            &mut self,
            source: &FakeSource,
            system_id: u64,
            stream: &WalStream,
            branch_begin: u64,
        ) -> Result<ForkPoint, TransitionError> {
            let mut feed = SourceFeed::connect(&source.cfg).await.unwrap();
            let sw = Switchover {
                system_id,
                out_dir: self.out.path(),
                shadow_state: &self.shadow,
                backup: None,
            };
            sw.probe(&mut feed, stream, branch_begin, &mut self.stats)
                .await
        }

        fn failures(&self, reason: &str) -> u64 {
            let at = SWITCH_FAILURE_REASONS.iter().position(|r| *r == reason);
            self.stats.failures_by_reason[at.unwrap()]
        }
    }

    fn stream_at(tli: u32, lsn: u64) -> WalStream {
        WalStream::new(tli, SEG, Pos::new(lsn)).unwrap()
    }

    #[tokio::test]
    async fn probe_proves_lineage_against_the_source() {
        let mut rig = Rig::new();
        let flat = source(1, b"", None).await;
        let e = rig.probe(&flat, SID + 1, &stream_at(1, 0), 0).await;
        assert!(matches!(
            e,
            Err(TransitionError::ForeignSystem { stored: 8, live: 7 })
        ));
        let e = rig.probe(&flat, SID, &stream_at(1, 0), 0).await;
        assert!(matches!(
            e,
            Err(TransitionError::NotDescendant {
                finished: 1,
                live: 1
            })
        ));

        let forked = source(2, b"", Some((3, 0x300_0000, H3))).await;
        let e = rig.probe(&forked, SID, &stream_at(1, 0), 0).await;
        assert!(matches!(e, Err(TransitionError::HistoryMissing { tli: 2 })));
        let e = rig.probe(&forked, SID, &stream_at(2, 0), 0x500_0000).await;
        assert!(matches!(
            e,
            Err(TransitionError::SiblingBranch { tli: 2, .. })
        ));
        let e = rig.probe(&forked, SID, &stream_at(2, 0x400_0000), 0).await;
        assert!(matches!(
            e,
            Err(TransitionError::ResumePastFork {
                switch_lsn: 0x300_0000,
                ..
            })
        ));
        let fork = rig
            .probe(&forked, SID, &stream_at(2, 0x300_0000), 0x100_0000)
            .await
            .unwrap();
        assert_eq!(
            (fork.next_tli, fork.live_tli, fork.switch_lsn),
            (3, 3, 0x300_0000)
        );

        let skipped = source(2, b"", Some((3, 0x300_0000, b"1\t0/1000000\tfirst\n"))).await;
        let e = rig.probe(&skipped, SID, &stream_at(2, 0), 0).await;
        assert!(
            matches!(
                e,
                Err(TransitionError::NotDescendant {
                    finished: 2,
                    live: 3
                })
            ),
            "timeline 3 forked off 1, not off 2",
        );
        let garbled = source(2, b"", Some((3, 0x300_0000, b"two\t0/1\n"))).await;
        let e = rig.probe(&garbled, SID, &stream_at(2, 0), 0).await;
        assert!(matches!(
            e,
            Err(TransitionError::HistoryMalformed { tli: 3, .. })
        ));

        assert_eq!(rig.failures("timeline_not_descendant"), 2);
        assert_eq!(rig.failures("foreign_system_id"), 1);
        assert_eq!(rig.failures("history_missing"), 1);
        assert_eq!(rig.failures("history_malformed"), 1);
    }

    fn fork_to_2(switch_lsn: u64) -> ForkPoint {
        ForkPoint {
            finished_tli: 1,
            next_tli: 2,
            live_tli: 2,
            switch_lsn,
            histories: vec![TimelineHistory::parse(2, H2).unwrap()],
        }
    }

    const CLEAN: ForkGuards = ForkGuards {
        drain_lsn: Pos::ZERO,
        open_xacts: 0,
    };

    /// Ancestor read through `through` zero bytes, ending where `fork` does
    async fn ancestor(through: usize) -> WalStream {
        let mut stream = stream_at(1, 0);
        let (mut rec, mut seg) = (
            CollectingRecordSink::default(),
            CollectingSegmentSink::default(),
        );
        stream
            .push(0, &vec![0; through], &mut rec, &mut seg)
            .await
            .unwrap();
        stream
    }

    impl Rig {
        async fn cross(
            &mut self,
            source: &FakeSource,
            slot: Option<&str>,
            stream: &mut WalStream,
            guards: ForkGuards,
            fork: &ForkPoint,
        ) -> (Result<Crossing, TransitionError>, Option<ForkResume>) {
            let mut feed = SourceFeed::connect(&source.cfg).await.unwrap();
            let (mut rec, mut seg) = (
                CollectingRecordSink::default(),
                CollectingSegmentSink::default(),
            );
            let mut committed = None;
            let open = BarrierOpen {
                switch_lsn: Pos::new(fork.switch_lsn),
            };
            let sw = Switchover {
                system_id: SID,
                out_dir: self.out.path(),
                shadow_state: &self.shadow,
                backup: None,
            };
            let out = sw
                .cross(
                    &mut feed,
                    slot,
                    stream,
                    &mut rec,
                    &mut seg,
                    StandbyStatus::default(),
                    guards,
                    fork,
                    open,
                    async |resume| {
                        committed = Some(resume);
                        Ok(())
                    },
                    &mut self.stats,
                )
                .await;
            (out, committed)
        }
    }

    #[tokio::test]
    async fn cross_verifies_the_repeated_prefix_before_committing() {
        let mut rig = Rig::new();
        let live = source(1, &[0; 0x180], Some((2, 0x100, H2))).await;
        let mut stream = ancestor(0x100).await;
        let fork = fork_to_2(0x100);

        let guards = ForkGuards {
            drain_lsn: Pos::new(0x101),
            ..CLEAN
        };
        let (e, _) = rig.cross(&live, None, &mut stream, guards, &fork).await;
        assert!(matches!(
            e,
            Err(TransitionError::PublishedPastFork {
                drain_lsn: 0x101,
                ..
            })
        ));
        let guards = ForkGuards {
            open_xacts: 1,
            ..CLEAN
        };
        let (e, _) = rig.cross(&live, None, &mut stream, guards, &fork).await;
        assert!(matches!(
            e,
            Err(TransitionError::OpenXactAtFork { open_xacts: 1, .. })
        ));
        let (e, _) = rig
            .cross(&live, None, &mut ancestor(0x80).await, CLEAN, &fork)
            .await;
        assert!(matches!(
            e,
            Err(TransitionError::PrefixNotRetained { from: 0, to: 0x100 })
        ));
        let (e, committed) = rig.cross(&live, Some("s"), &mut stream, CLEAN, &fork).await;
        assert!(matches!(&e, Err(e @ TransitionError::Slot(SlotError::Query(_))) if e.retryable()));
        assert!(committed.is_none());

        let (crossing, committed) = rig.cross(&live, None, &mut stream, CLEAN, &fork).await;
        let crossing = crossing.unwrap();
        assert_eq!(
            (crossing.prefix_bytes, crossing.prefix_origin),
            (0x100, PrefixOrigin::Live)
        );
        let resume = committed.unwrap();
        assert_eq!(
            (resume.timeline(), resume.floor(), resume.switch_lsn().get()),
            (2, Pos::ZERO, 0x100)
        );
        assert_eq!((stream.timeline(), stream.next_lsn().get()), (2, 0x180));
        assert_eq!(rig.shadow.lock().await.timeline, 2);
        let written = tokio::fs::read(rig.out.path().join(history_filename(2))).await;
        assert_eq!(written.unwrap(), H2);
        assert_eq!(rig.stats.switches, 1);

        let exact = source(1, &[0; 0x100], Some((2, 0x100, H2))).await;
        let mut stream = ancestor(0x100).await;
        let (crossing, _) = rig.cross(&exact, None, &mut stream, CLEAN, &fork).await;
        assert_eq!(crossing.map(|c| c.prefix_bytes).ok(), Some(0x100));
        assert_eq!(
            stream.next_lsn().get(),
            0x100,
            "nothing past the fork to adopt"
        );
    }

    /// Walsender answering `START_REPLICATION` with one WAL frame at `lsn`
    fn misplaced_source(lsn: u64) -> (tempfile::TempDir, walrus::pg::replication::conn::PgConfig) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::UnixListener::bind(dir.path().join(".s.PGSQL.5432")).unwrap();
        task_scope::detach(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let len = sock.read_u32().await.unwrap() as usize;
            sock.read_exact(&mut vec![0; len - 4]).await.unwrap();
            let startup = b"R\0\0\0\x08\0\0\0\0S\0\0\0\x18server_version\x0016.3\0Z\0\0\0\x05I";
            sock.write_all(startup).await.unwrap();
            assert_eq!(sock.read_u8().await.unwrap(), b'Q');
            let len = sock.read_u32().await.unwrap() as usize;
            sock.read_exact(&mut vec![0; len - 4]).await.unwrap();
            let mut frame = b"W\0\0\0\x07\0\0\0d\0\0\0\x2dw".to_vec();
            frame.extend_from_slice(&lsn.to_be_bytes());
            frame.extend_from_slice(&[0; 16]);
            frame.extend_from_slice(&[0; 0x10]);
            sock.write_all(&frame).await.unwrap();
        });
        let cfg = walrus::pg::replication::conn::PgConfig {
            host: dir.path().display().to_string(),
            port: 5432,
            user: "test".into(),
            password: None,
            database: "test".into(),
            application_name: "misplaced".into(),
            sslmode: walrus::pg::replication::tls::SslMode::Disable,
            tls: Default::default(),
        };
        (dir, cfg)
    }

    #[tokio::test]
    async fn cross_refuses_a_descendant_that_cannot_repeat_the_prefix() {
        let mut rig = Rig::new();
        let fork = fork_to_2(0x100);
        let short = source(2, &[0; 0x80], Some((3, 0x80, H3))).await;
        let (e, committed) = rig
            .cross(&short, None, &mut ancestor(0x100).await, CLEAN, &fork)
            .await;
        assert!(matches!(
            e,
            Err(TransitionError::PrefixTruncated { lsn: 0x80 })
        ));
        assert!(committed.is_none());

        let recycled =
            fake_source::serve(ShadowStreamState::new(2, SID.to_string(), SEG, 1 << 20)).await;
        let (e, _) = rig
            .cross(&recycled, None, &mut ancestor(0x100).await, CLEAN, &fork)
            .await;
        assert!(
            matches!(&e, Err(TransitionError::Source(inner)) if is_wal_segment_removed(inner)),
            "{e:?}",
        );
        assert_eq!(rig.failures("fork_prefix_mismatch"), 1);

        let (_dir, cfg) = misplaced_source(0x40);
        let mut feed = SourceFeed::connect(&cfg).await.unwrap();
        let sw = Switchover {
            system_id: SID,
            out_dir: rig.out.path(),
            shadow_state: &rig.shadow,
            backup: None,
        };
        let ancestor = ancestor(0x100).await.fork_prefix();
        feed.start_physical_replication(None, 0, 2).await.unwrap();
        let e = sw.verify_prefix(&mut feed, 0x100, StandbyStatus::default(), ancestor);
        assert!(matches!(
            e.await,
            Err(TransitionError::PrefixNotRetained { from: 0, to: 0x40 })
        ));
    }

    #[tokio::test]
    async fn boot_history_needs_proof_only_for_a_changed_branch() {
        let unproved = source(2, b"", None).await;
        let mut feed = SourceFeed::connect(&unproved.cfg).await.unwrap();
        assert!(source_history(&mut feed, 1).await.unwrap().is_none());
        let root = load_boot_history(&mut feed, 2, 2).await.unwrap();
        assert_eq!(root, TimelineHistory::root(2));
        let e = load_boot_history(&mut feed, 2, 1).await.unwrap_err();
        assert!(e.to_string().starts_with("history_missing"), "{e:#}");
    }

    #[tokio::test]
    async fn seeding_refuses_a_chain_short_of_the_floor() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = ShadowStreamState::new(2, "123".into(), 0, 1024);
        let unproved = TimelineHistory::root(2);
        seed_shadow_branches(&mut state, &unproved, tmp.path(), 2)
            .await
            .unwrap();
        assert!(state.identity().histories.is_empty(), "nothing to serve");
        let e = seed_shadow_branches(&mut state, &unproved, tmp.path(), 3)
            .await
            .unwrap_err();
        assert_eq!(e.to_string(), "timeline 2 has no successor in the chain");

        let history = TimelineHistory::parse(4, b"2\t0/1000000\tx\n3\t0/2000000\tx\n").unwrap();
        let mut boot = ShadowStreamState::new(2, "123".into(), 0, 1024);
        let e = seed_shadow_branches(&mut boot, &history, tmp.path(), 2)
            .await
            .unwrap_err();
        assert_eq!(e.to_string(), "history_missing: timeline 2");
    }

    #[tokio::test]
    async fn seeding_surfaces_where_history_could_not_land() {
        let tmp = tempfile::tempdir().unwrap();
        let history = TimelineHistory::parse(3, H3).unwrap();
        let file = tmp.path().join("file");
        std::fs::write(&file, b"").unwrap();
        let mut state = ShadowStreamState::new(2, "123".into(), 0, 1024);
        let e = seed_shadow_branches(&mut state, &history, &file, 3)
            .await
            .unwrap_err();
        assert!(e.to_string().starts_with("create filtered dir"), "{e:#}");
        std::fs::create_dir_all(tmp.path().join(history_filename(2)).join("taken")).unwrap();
        let e = seed_shadow_branches(&mut state, &history, tmp.path(), 3)
            .await
            .unwrap_err();
        assert_eq!(e.to_string(), "persist history for timeline 2");
    }

    #[test]
    fn waits_render_what_they_wait_on() {
        let fork_segment: Pos<Floor> = SEG.into();
        let rendered = [
            ForkWait::PumpQueue { in_flight: 2 },
            ForkWait::EmitterAck {
                acked: 1.into(),
                fork_segment,
            },
            ForkWait::ShadowApply {
                applied: None,
                fork: SEG.into(),
            },
            ForkWait::ArchiveSeal {
                durable: Pos::ZERO,
                fork_segment,
            },
        ]
        .map(|w| format!("{}: {w}", w.label()));
        assert_eq!(
            rendered,
            [
                "pump_queue: pump queue holds 2 records",
                "emitter_ack: emitter acked 0x1, need 0x1000000",
                "shadow_apply: shadow replay unknown, fork at 0x1000000",
                "archive_seal: archive fsynced 0x0, need 0x1000000",
            ],
        );
    }

    #[test]
    fn an_unknown_reason_counts_nowhere() {
        let mut stats = TimelineStats::default();
        stats.record_reason("not_a_reason");
        assert_eq!(stats.failures_by_reason, [0; SWITCH_FAILURE_REASONS.len()]);
    }

    #[test]
    fn pacing_touches_only_a_live_attempt() {
        let now = Instant::now();
        let later = now + std::time::Duration::from_secs(2);
        let mut c = CrossingState::default();
        c.connected();
        c.retry_at(later);
        c.retry_from_source(later);
        assert!(!c.pending() && !c.awaiting_connection());
        c.ancestor_ended(false);
        c.retry_at(later);
        assert!(!c.due(now) && c.due(later));
        c.park(TransitionError::HistoryMissing { tli: 2 }, 0, Some(0x100));
        c.ancestor_ended(true);
        assert_eq!(c.wedge().map(|w| w.reason), Some("history_missing"));
        assert!(!c.due(later), "a repeated end leaves the park in place");
    }
}

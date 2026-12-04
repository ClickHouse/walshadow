//! Publish step for the metrics endpoint: gathers pump, emitter, shadow, and
//! bootstrap readings into one snapshot per status tick.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use walshadow::atomic_stats::HistogramSnapshot;
use walshadow::backfill_bootstrap::BootstrapProgress;
use walshadow::boundary_hold::BoundaryHoldStats;
use walshadow::config::ConfigResolver;
use walshadow::emit::stats::EmitterStats;
use walshadow::metrics::{
    Buffer, DbSeries, MetricsRegistry, MetricsSnapshot, RateEstimator, WorkerState,
    source_server_wal_end,
};
use walshadow::pipeline::row_ledger::TableRowCounts;
use walshadow::pos::{
    Drain, EmitterAck, FilterDispatched, Floor, Pos, ShadowReplay, SourceReceived,
};
use walshadow::record::MetricsRecordSink;
use walshadow::transition::{CrossingWedge, TimelineStats};

use crate::source_recovery::{PromotionGate, SOURCE_SWAP_RETRY};

/// Shadow-side numbers for the metrics publish step, from
/// [`ShadowStreamState::aggregate`](walshadow::shadow_stream::ShadowStreamState::aggregate)
/// + the daemon's [`RateEstimator`].
pub(crate) struct ShadowMetricsView {
    /// `(bytes, seconds)`, `None` while the shadow has reported no apply LSN
    /// yet, so the gauges keep their last value
    pub(crate) apply_lag: Option<(u64, f64)>,
    pub(crate) active_connections: u64,
    pub(crate) socket_events: [u64; walshadow::shadow_stream::SocketEvent::COUNT],
    pub(crate) backfill_bytes_total: u64,
    pub(crate) send_queue_bytes: u64,
}

/// Apply lag against the source head. A zero `shadow_replay` means no walreceiver
/// status has landed since the daemon started, not that the shadow is at LSN 0:
/// subtracting it would publish the whole WAL position (tens of TB) as lag.
pub(crate) fn shadow_apply_lag(
    received: u64,
    shadow_replay: u64,
    rate: &RateEstimator,
) -> Option<(u64, f64)> {
    if shadow_replay == 0 {
        return None;
    }
    let bytes = received.saturating_sub(shadow_replay);
    Some((bytes, rate.seconds_for(bytes)))
}

/// Live `[source]` endpoint moves the pump has yet to reach
#[derive(Default)]
pub(crate) struct SourceSwap {
    /// Config names an endpoint the pump has not reached yet
    pub(crate) pending: bool,
    pub(crate) retry_at: Option<Instant>,
    pub(crate) swaps: u64,
    pub(crate) failures: u64,
    /// Proof the last attempt failed on, empty once one lands
    pub(crate) blocked_on: &'static str,
}

impl SourceSwap {
    pub(crate) fn requested(&mut self) {
        self.pending = true;
        self.retry_at = None;
    }

    pub(crate) fn due(&self, now: Instant) -> bool {
        self.pending && self.retry_at.is_none_or(|at| now >= at)
    }

    pub(crate) fn failed(&mut self, reason: &'static str) {
        self.failures += 1;
        self.retry_at = Some(Instant::now() + SOURCE_SWAP_RETRY);
        self.blocked_on = reason;
    }

    /// A fresh feed dialed the live endpoint, nothing left to swap
    pub(crate) fn settled(&mut self) {
        self.pending = false;
        self.retry_at = None;
        self.blocked_on = "";
    }
}

/// Branch selection plus the frozen pause frontier — everything a switchover
/// decision reads (architecture/recovery.md).
pub(crate) struct TimelineView {
    pub(crate) source_system_id: u64,
    /// Branch the pump is reading
    pub(crate) source_timeline: u32,
    /// Branch owning the durable floor, which restart resumes on
    pub(crate) floor_timeline: u32,
    /// Branch the shadow-facing walsender advertises
    pub(crate) shadow_served_timeline: u32,
    /// Branch the shadow is replaying
    pub(crate) shadow_replay_timeline: u32,
    pub(crate) floor_lsn: Pos<Floor>,
    pub(crate) stats: TimelineStats,
    /// `(consumed, received)` frozen when the pump observed a pause
    pub(crate) pause_frontier: Option<(u64, u64)>,
    /// That freeze re-derived a pause this process found already in effect
    pub(crate) pause_refrozen: bool,
    /// Crossing the pump parked on, waiting for an operator
    pub(crate) wedge: Option<CrossingWedge>,
    pub(crate) promotion: PromotionGate,
}

#[allow(clippy::too_many_arguments)]
/// CPU seconds, RSS bytes and threads from `/proc/self`. Zero if
/// unreadable. Assumes `CLK_TCK` 100 (USER_HZ) and `VmRSS` in kB.
pub(crate) fn read_process_stats() -> (f64, u64, u64) {
    const CLK_TCK: f64 = 100.0;
    let cpu = std::fs::read_to_string("/proc/self/stat")
        .ok()
        .and_then(|s| {
            // Split after the last ')' (comm may hold spaces/parens): utime
            // (field 14) and stime (15) are then indices 11 and 12.
            let rest = s.rsplit_once(')')?.1;
            let f: Vec<&str> = rest.split_whitespace().collect();
            let utime: u64 = f.get(11)?.parse().ok()?;
            let stime: u64 = f.get(12)?.parse().ok()?;
            Some((utime + stime) as f64 / CLK_TCK)
        })
        .unwrap_or(0.0);
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| walshadow::budget::proc_field(&status, name).unwrap_or(0);
    (cpu, field("VmRSS:") * 1024, field("Threads:"))
}

/// Stats handles one source database owns. A scrape renders each as its own
/// `database=` labelled series, so a quiet database reads as quiet rather
/// than hiding inside a cluster total
pub(crate) struct DbMetricSources {
    pub(crate) database: String,
    /// Live bridge first, bootstrap's throwaway oracle second. Both count
    /// into the database bootstrap restored, so a handoff is not a reset
    pub(crate) bridge: [Option<Arc<walshadow::bridge::BridgeStats>>; 2],
    pub(crate) desc_log: Option<Arc<walshadow::desc_log::DescriptorLog>>,
    pub(crate) capture: Option<Arc<walshadow::catalog_capture::CaptureStats>>,
    pub(crate) resolver: Option<Arc<ConfigResolver>>,
    pub(crate) backfiller: Option<Arc<walshadow::copy_backfill::CopyBackfiller>>,
}

impl DbMetricSources {
    /// Zero rather than absent for a handle this phase has not built yet,
    /// which reads the same as not yet counted
    pub(crate) fn series(&self) -> DbSeries {
        use walshadow::bridge::{BridgeStats, OP_COUNT};
        use walshadow::catalog_capture::CaptureStats;
        use walshadow::desc_log::DescLogStats;
        let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let bridge = |pick: fn(&BridgeStats) -> &AtomicU64| -> u64 {
            self.bridge.iter().flatten().map(|s| ld(pick(s))).sum()
        };
        let bridge_ops = |pick: fn(&BridgeStats) -> &[AtomicU64; OP_COUNT]| -> [u64; OP_COUNT] {
            std::array::from_fn(|i| self.bridge.iter().flatten().map(|s| ld(&pick(s)[i])).sum())
        };
        let bridge_op_seconds = |pick: fn(&BridgeStats) -> &[AtomicU64; OP_COUNT]| {
            bridge_ops(pick).map(|nanos| nanos as f64 / 1e9)
        };
        let bridge_latency = || -> [HistogramSnapshot; OP_COUNT] {
            std::array::from_fn(|i| {
                let mut folded = HistogramSnapshot::default();
                for s in self.bridge.iter().flatten() {
                    folded.merge(s.request_latency[i].snapshot(1e9));
                }
                folded
            })
        };
        let log_stats = self.desc_log.as_ref().map(|log| log.stats_handle());
        let log = |pick: fn(&DescLogStats) -> &AtomicU64| -> u64 {
            log_stats.as_ref().map_or(0, |s| ld(pick(s)))
        };
        let (log_entries, log_tail_bytes, log_batches) =
            self.desc_log.as_ref().map_or((0, 0, 0), |log| log.gauges());
        let cap = |pick: fn(&CaptureStats) -> &AtomicU64| -> u64 {
            self.capture.as_ref().map_or(0, |s| ld(pick(s)))
        };
        let cap_seconds = |pick: fn(&CaptureStats) -> &AtomicU64| -> f64 { cap(pick) as f64 / 1e9 };
        let resolver = self.resolver.as_ref();
        let backfiller = self.backfiller.as_ref();
        DbSeries {
            database: self.database.clone(),
            // Gauge, so it answers off whichever bridge is serving:
            // bootstrap's oracle socket is gone by the time the live bridge
            // dials
            bridge_up: self.bridge.iter().flatten().next().map_or(0, |s| ld(&s.up)),
            bridge_requests_by_op: bridge_ops(|s| &s.requests),
            bridge_errors_by_op: bridge_ops(|s| &s.errors),
            bridge_request_seconds_by_op: bridge_op_seconds(|s| &s.request_nanos),
            request_duration_seconds: bridge_latency(),
            bridge_lock_wait_seconds_by_op: bridge_op_seconds(|s| &s.lock_wait_nanos),
            bridge_service_seconds_by_op: bridge_op_seconds(|s| &s.service_nanos),
            bridge_request_bytes_by_op: bridge_ops(|s| &s.request_bytes),
            bridge_response_bytes_by_op: bridge_ops(|s| &s.response_bytes),
            bridge_reconnects_total: bridge(|s| &s.reconnects),
            bridge_scan_rows_total: bridge(|s| &s.scan_rows),
            bridge_scan_subtrans_mismatch_total: bridge(|s| &s.scan_subtrans_mismatch),
            bridge_scan_replay_moved_total: bridge(|s| &s.scan_replay_moved),
            bridge_native_bytes_total: bridge(|s| &s.native_bytes),
            desc_capture_sql_total: cap(|s| &s.sql_captures),
            desc_capture_log_replay_total: cap(|s| &s.log_replays),
            desc_capture_skipped_covered_total: cap(|s| &s.skipped_covered),
            desc_capture_all_total: cap(|s| &s.capture_all_runs),
            desc_capture_rels_total: cap(|s| &s.rels_captured),
            desc_capture_seconds_total: cap_seconds(|s| &s.capture_nanos),
            desc_events_added_total: cap(|s| &s.events_added),
            desc_events_changed_total: cap(|s| &s.events_changed),
            desc_events_dropped_total: cap(|s| &s.events_dropped),
            descriptor_ambiguous_total: cap(|s| &s.ambiguities_published),
            pending_captures_total: cap(|s| &s.pending_captures),
            pending_rels_total: cap(|s| &s.pending_rels),
            pending_skipped_total: cap(|s| &s.pending_skipped),
            pending_holds_total: cap(|s| &s.pending_holds),
            pending_hold_seconds_total: cap_seconds(|s| &s.pending_hold_nanos),
            pending_entries_promoted_total: cap(|s| &s.pending_entries_promoted),
            pending_entries_dropped_abort_total: cap(|s| &s.pending_entries_dropped_abort),
            pending_degraded_by_reason: std::array::from_fn(|i| {
                self.capture
                    .as_ref()
                    .map_or(0, |s| ld(&s.pending_degraded[i]))
            }),
            desc_log_entries: log_entries,
            desc_log_tail_bytes: log_tail_bytes,
            desc_log_batches: log_batches,
            desc_log_gc_total: log(|s| &s.gc_runs),
            desc_log_gc_dropped_entries_total: log(|s| &s.gc_dropped_entries),
            desc_lookups_present_total: log(|s| &s.lookups_present),
            desc_lookups_dropped_total: log(|s| &s.lookups_dropped),
            desc_lookups_retired_total: log(|s| &s.lookups_retired),
            desc_lookups_ambiguous_total: log(|s| &s.lookups_ambiguous),
            desc_lookups_not_covered_total: log(|s| &s.lookups_not_covered),
            desc_lookups_foreign_db_total: log(|s| &s.lookups_foreign_db),
            config_pending_decl_rels: resolver.map_or(0, |r| r.pending_decl_count()),
            config_replicate_opt_in_total: resolver.map_or(0, |r| r.opt_in_total()),
            config_replicate_opt_out_total: resolver.map_or(0, |r| r.opt_out_total()),
            config_backfills_pending: backfiller.map_or(0, |b| b.pending_count()),
            config_backfills_pending_by_mode: backfiller.map_or([0; 3], |b| b.pending_by_mode()),
        }
    }
}

/// Drain-resident + spool gauge readings taken under one buffer lock
pub(crate) struct DrainResident {
    pub(crate) total: u64,
    pub(crate) chunks: u64,
    pub(crate) rows: u64,
    pub(crate) spool: u64,
}

impl DrainResident {
    pub(crate) fn from_buffer(b: &walshadow::xact_buffer::XactBuffer) -> Self {
        Self {
            total: b.drain_resident_bytes(),
            chunks: b.drain_chunk_resident_bytes(),
            rows: b.drain_row_resident_bytes(),
            spool: b.toast_spool_bytes(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn populate_metrics(
    registry: &MetricsRegistry,
    source_received_lsn: Pos<SourceReceived>,
    source_wal_end: Option<u64>,
    filter_lsn: Pos<FilterDispatched>,
    shadow_replay_lsn: Pos<ShadowReplay>,
    decoder_commit_lsn: Pos<Drain>,
    emitter_ack_lsn: Pos<EmitterAck>,
    ack_commit_ts: Option<i64>,
    source_commit_ts: Option<i64>,
    rec_metrics: &MetricsRecordSink,
    pump_queue_depth: u64,
    queue_records_out_total: u64,
    xact_stats: &walshadow::xact_buffer::XactBufferStats,
    drain_resident: DrainResident,
    budget: Option<&walshadow::budget::MemoryBudget>,
    decoder_stats: &walshadow::decoder_sink::DecoderStats,
    source_swap: &SourceSwap,
    timeline_view: TimelineView,
    shadow_view: ShadowMetricsView,
    boundary_hold: &BoundaryHoldStats,
    by_database: Vec<DbSeries>,
    counters: StageCounters<'_>,
) {
    let prev = registry.snapshot().await;
    let (apply_lag_bytes, apply_lag_seconds) = shadow_view
        .apply_lag
        .unwrap_or((prev.shadow_apply_lag_bytes, prev.shadow_apply_lag_seconds));
    let base = MetricsSnapshot {
        source_received_lsn,
        source_server_wal_end_lsn: source_server_wal_end(source_wal_end),
        filter_lsn,
        shadow_replay_lsn,
        decoder_commit_lsn,
        emitter_ack_lsn,
        emitter_ack_commit_timestamp_seconds: ack_commit_ts,
        source_last_commit_timestamp_seconds: source_commit_ts,
        source_endpoint_swaps_total: source_swap.swaps,
        source_endpoint_swap_failures_total: source_swap.failures,
        source_endpoint_swap_pending: u64::from(source_swap.pending),
        source_endpoint_swap_blocked_on: source_swap.blocked_on,
        crossing_blocked_on: timeline_view.wedge.as_ref().map_or("", |w| w.reason),
        crossing_detail: timeline_view.wedge.map(|w| w.detail).unwrap_or_default(),
        source_system_id: timeline_view.source_system_id,
        source_timeline: timeline_view.source_timeline,
        floor_timeline: timeline_view.floor_timeline,
        shadow_served_timeline: timeline_view.shadow_served_timeline,
        shadow_replay_timeline: timeline_view.shadow_replay_timeline,
        floor_lsn: timeline_view.floor_lsn,
        timeline_switches_total: timeline_view.stats.switches,
        timeline_switch_failures_by_reason: timeline_view.stats.failures_by_reason,
        timeline_switch_lsn: timeline_view.stats.switch_lsn,
        timeline_prefix_bytes_verified_total: timeline_view.stats.prefix_bytes_verified,
        timeline_transition_seconds_total: timeline_view.stats.seconds_total,
        pause_consumed_lsn: timeline_view.pause_frontier.map_or(0, |(c, _)| c),
        pause_received_lsn: timeline_view.pause_frontier.map_or(0, |(_, r)| r),
        pause_refrozen: timeline_view.pause_refrozen,
        promotion_ready: timeline_view.promotion.ready(),
        promotion_blocked_on: timeline_view.promotion.blocked_on,
        promotion_target_in_recovery: timeline_view.promotion.in_recovery,
        promotion_target_replay_lsn: timeline_view.promotion.replay_lsn,
        promotion_target_receive_lsn: timeline_view.promotion.receive_lsn,
        shadow_apply_lag_bytes: apply_lag_bytes,
        shadow_apply_lag_seconds: apply_lag_seconds,
        shadow_stream_active_connections: shadow_view.active_connections,
        shadow_stream_sockets_by_event: shadow_view.socket_events,
        wal_bytes: [shadow_view.backfill_bytes_total],
        buffer_bytes: [shadow_view.send_queue_bytes, 0, 0],
        ..registry.snapshot().await
    };
    populate_pipeline_metrics(
        registry,
        base,
        PipelineMetrics {
            rec_metrics,
            pump_queue_depth,
            queue_records_out_total,
            xact_stats,
            drain_resident,
            budget,
            decoder_stats,
            boundary_hold,
            by_database,
            counters,
        },
    )
    .await;
}

pub(crate) struct PipelineMetrics<'a> {
    pub(crate) rec_metrics: &'a MetricsRecordSink,
    pub(crate) pump_queue_depth: u64,
    pub(crate) queue_records_out_total: u64,
    pub(crate) xact_stats: &'a walshadow::xact_buffer::XactBufferStats,
    pub(crate) drain_resident: DrainResident,
    pub(crate) budget: Option<&'a walshadow::budget::MemoryBudget>,
    pub(crate) decoder_stats: &'a walshadow::decoder_sink::DecoderStats,
    pub(crate) boundary_hold: &'a BoundaryHoldStats,
    pub(crate) by_database: Vec<DbSeries>,
    pub(crate) counters: StageCounters<'a>,
}

pub(crate) async fn populate_pipeline_metrics(
    registry: &MetricsRegistry,
    base: MetricsSnapshot,
    pipeline: PipelineMetrics<'_>,
) {
    let PipelineMetrics {
        rec_metrics,
        pump_queue_depth,
        queue_records_out_total,
        xact_stats,
        drain_resident,
        budget,
        decoder_stats,
        boundary_hold,
        by_database,
        counters,
    } = pipeline;
    use std::collections::BTreeMap;
    use walshadow::record::rmgr_label;
    let mut by_rm = BTreeMap::new();
    for (rm, route, n) in rec_metrics.by_rm_route() {
        let key = (
            rmgr_label(rm).to_string(),
            match route {
                walshadow::record::Route::ToShadow => "to_shadow",
                walshadow::record::Route::ToDecoder => "to_decoder",
                walshadow::record::Route::ToBoth => "to_both",
            },
        );
        by_rm.insert(key, n);
    }
    let snap = MetricsSnapshot {
        records_by_rm_route: by_rm,
        xact_active: xact_stats.xacts_active,
        xact_bytes_in_memory: xact_stats.bytes_in_memory,
        spill_xacts_active: xact_stats.spill_xacts_active,
        spill_bytes_active: xact_stats.spill_bytes_active,
        drain_resident_bytes: drain_resident.total,
        drain_chunk_resident_bytes: drain_resident.chunks,
        drain_row_resident_bytes: drain_resident.rows,
        toast_xact_spool_bytes: drain_resident.spool,
        resident_payload_bytes: budget.map(|b| b.resident_bytes()).unwrap_or(0),
        resident_payload_peak_bytes: budget.map(|b| b.peak_bytes()).unwrap_or(0),
        memory_budget_waits_total: budget.map(|b| b.waits_total()).unwrap_or(0),
        memory_budget_overshoots_total: budget.map(|b| b.overshoots_total()).unwrap_or(0),
        memory_budget_big_leaf_waits_total: budget.map(|b| b.big_leaf_waits_total()).unwrap_or(0),
        spill_evictions_total: xact_stats.spill_evictions_total,
        xacts_committed_total: xact_stats.committed_xacts_total,
        xacts_aborted_total: xact_stats.aborted_xacts_total,
        decoder_decoded_total: decoder_stats.decoded.load(Ordering::Relaxed),
        decoder_records_by_op: [
            &decoder_stats.inserts,
            &decoder_stats.updates,
            &decoder_stats.hot_updates,
            &decoder_stats.deletes,
            &decoder_stats.truncates,
        ]
        .map(|n| n.load(Ordering::Relaxed)),
        decoder_buffer_lock_acquires_total: decoder_stats
            .buffer_lock_acquires
            .load(Ordering::Relaxed),
        decoder_buffer_lock_waits_total: decoder_stats.buffer_lock_waits.load(Ordering::Relaxed),
        decoder_buffer_lock_wait_seconds_total: decoder_stats
            .buffer_lock_wait_nanos
            .load(Ordering::Relaxed) as f64
            / 1e9,
        decoder_partial_total: decoder_stats.partial.load(Ordering::Relaxed),
        decoder_toast_chunks_total: decoder_stats.toast_chunks_buffered.load(Ordering::Relaxed),
        decoder_toast_malformed_total: decoder_stats.toast_chunks_malformed.load(Ordering::Relaxed),
        decoder_toast_deletes_total: decoder_stats.toast_chunk_deletes.load(Ordering::Relaxed),
        decoder_catalog_not_found_total: decoder_stats.catalog_not_found.load(Ordering::Relaxed),
        decoder_skipped_op_total: decoder_stats.skipped_op.load(Ordering::Relaxed),
        decoder_skipped_no_block_total: decoder_stats.skipped_no_block.load(Ordering::Relaxed),
        skipped_records_by_rel: skipped_by_rel(decoder_stats, counters.db_name),
        toast_stash_buffered_total: decoder_stats.toast_stash_buffered.load(Ordering::Relaxed),
        raw_stash_deferred_total: decoder_stats.raw_stash_deferred.load(Ordering::Relaxed),
        raw_stash_records_by_kind_op: [
            decoder_stats.raw_stash_dirty_ops.load(),
            decoder_stats.raw_stash_marker_ops.load(),
        ],
        raw_stash_bytes_by_storage: [
            xact_stats.raw_stash_bytes_mem,
            xact_stats.raw_stash_bytes_spill,
        ],
        pump_queue_depth,
        queue_records_out_total,
        catalog_boundary_holds_total: boundary_hold.holds.load(Ordering::Relaxed),
        catalog_boundary_hold_failures_total: boundary_hold.failures.load(Ordering::Relaxed),
        catalog_boundary_hold_seconds_total: boundary_hold.hold_seconds_total(),
        catalog_boundary_stalled_lsn: boundary_hold.stalled_lsn.load(Ordering::Relaxed),
        // `ctl status` reports one number for the daemon; the scrape
        // splits it by database
        config_backfills_pending: by_database
            .iter()
            .map(|db| db.config_backfills_pending)
            .sum(),
        by_database,
        ..stage_gauges_on(&counters, base)
    };
    registry.set(snap).await;
}

/// Counters both phases write. Bootstrap runs its own insert tail and oracle
/// PG before a status loop exists, so its ticker publishes this group beside
/// pump progress and the series carry across handoff rather than reading as a
/// reset: the emitter handle is shared, and the two oracle bridges' cumulative
/// counters sum into one series
pub(crate) struct StageCounters<'a> {
    pub(crate) emitter: Option<&'a walshadow::emit::stats::EmitterStats>,
    /// `database=` label for a source database oid
    pub(crate) db_name: &'a (dyn Fn(u32) -> String + Sync),
    /// Live first, bootstrap's second. Only one of the pair is ever serving
    pub(crate) oracle: [Option<&'a walshadow::oracle::OracleStats>; 2],
    pub(crate) bootstrap: Option<&'a BootstrapProgress>,
    pub(crate) bootstrap_attempt: u32,
    pub(crate) uptime_secs: u64,
}

/// Zero rather than absent when no emitter is serving: the phase has not
/// started, which reads the same as not yet counted
pub(crate) fn emitter_counts<const N: usize>(
    stats: Option<&EmitterStats>,
    picks: [fn(&EmitterStats) -> &AtomicU64; N],
) -> [u64; N] {
    picks.map(|pick| stats.map_or(0, |s| pick(s).load(Ordering::Relaxed)))
}

/// Stop conditions beyond the crossing and shadow views
pub(crate) fn stage_gauges(v: &StageCounters<'_>) -> MetricsSnapshot {
    stage_gauges_on(v, MetricsSnapshot::default())
}

const UNMAPPED_STATUS_ROWS: usize = 20;

fn skipped_by_rel(
    stats: &walshadow::decoder_sink::DecoderStats,
    db_name: &(dyn Fn(u32) -> String + Sync),
) -> Vec<walshadow::metrics::SkippedRel> {
    let mut per_reason = foldhash::HashMap::<_, usize>::default();
    stats
        .skipped_by_rel
        .snapshot()
        .into_iter()
        .filter(|(key, _)| {
            let seen = per_reason.entry(key.reason).or_default();
            *seen += 1;
            *seen <= UNMAPPED_STATUS_ROWS
        })
        .map(|(key, records)| walshadow::metrics::SkippedRel {
            database: db_name(key.db_oid),
            rel_node: key.rel_node.to_string(),
            op: key.op,
            reason: key.reason.label(),
            records,
        })
        .collect()
}

fn mirror_stage_work(v: &StageCounters<'_>) {
    use walshadow::ops::stages::{BOOTSTRAP_WALK, BOOTSTRAP_WINDOW};
    let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let Some(p) = v.bootstrap else {
        return;
    };
    BOOTSTRAP_WALK.set_work(ld(&p.pump.parts_done), ld(&p.pump.parts_total));
    BOOTSTRAP_WALK.set_rows(ld(&p.page_walk.tuples_emitted));
    if let Some(s) = v.emitter {
        BOOTSTRAP_WINDOW.set_rows(ld(&s.bootstrap_replay_covered_rows));
        mirror_emitter_work(s);
    }
}

pub(crate) fn mirror_emitter_work(s: &EmitterStats) {
    use walshadow::ops::stages::{BOOTSTRAP_DEFERRED, BOOTSTRAP_GATE};
    let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
    if BOOTSTRAP_DEFERRED.is_active() {
        BOOTSTRAP_DEFERRED.set_work(ld(&s.bootstrap_filled_bytes), ld(&s.bootstrap_fill_bytes));
    }
    if BOOTSTRAP_GATE.is_active() {
        BOOTSTRAP_GATE.set_work(ld(&s.gate_rechecked), ld(&s.gate_recheck_total));
    }
}

pub(crate) fn stage_gauges_on(v: &StageCounters<'_>, base: MetricsSnapshot) -> MetricsSnapshot {
    mirror_stage_work(v);
    let (proc_cpu, proc_rss, proc_threads) = read_process_stats();
    let by_table = |pick: fn(&EmitterStats) -> &TableRowCounts| {
        v.emitter.map_or_else(Vec::new, |s| {
            pick(s)
                .snapshot()
                .into_iter()
                .map(|(key, rows)| ((v.db_name)(key.db_oid), key.rel.to_string(), rows))
                .collect::<Vec<_>>()
        })
    };
    let mut unmapped_rows_by_table = by_table(|s| &s.unmapped_rows_by_table);
    unmapped_rows_by_table.truncate(UNMAPPED_STATUS_ROWS);
    let now = std::time::SystemTime::now();
    let insert_failures = v.emitter.map_or_else(Vec::new, |s| {
        s.insert_failures
            .snapshot()
            .into_iter()
            .map(|f| walshadow::metrics::InsertFailureRow {
                database: (v.db_name)(f.table.db_oid),
                seconds: now.duration_since(f.since).unwrap_or_default().as_secs(),
                since: f
                    .since
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs(),
                table: f.table.rel,
                instance: f.instance,
                code: f.code,
                message: f.message,
            })
            .collect()
    });
    let emitter = |pick: fn(&EmitterStats) -> &AtomicU64| -> u64 {
        v.emitter.map_or(0, |s| pick(s).load(Ordering::Relaxed))
    };
    let emitter_seconds =
        |pick: fn(&EmitterStats) -> &AtomicU64| -> f64 { emitter(pick) as f64 / 1e9 };
    let emitter_ops =
        |pick: fn(&EmitterStats) -> &walshadow::decode::heap_decoder::OpCounters| -> [u64; 7] {
            v.emitter.map_or([0; 7], |s| pick(s).load())
        };
    let oracle = |pick: fn(&walshadow::oracle::OracleStats) -> &AtomicU64| -> u64 {
        v.oracle
            .iter()
            .flatten()
            .map(|s| pick(s).load(Ordering::Relaxed))
            .sum()
    };
    let mut buffer_bytes = base.buffer_bytes;
    buffer_bytes[Buffer::InsertOutput.index()] = emitter(|s| &s.output_resident_bytes);
    buffer_bytes[Buffer::BatcherOpen.index()] = emitter(|s| &s.batcher_open_bytes);
    MetricsSnapshot {
        buffer_bytes,
        bootstrap_deferred_bytes: emitter(|s| &s.bootstrap_deferred_bytes),
        bootstrap_deferred_spool_bytes: emitter(|s| &s.bootstrap_deferred_spool_bytes),
        bootstrap_deferred_replay_bytes: emitter(|s| &s.bootstrap_deferred_replay_bytes),
        bootstrap_deferred_replayed_bytes: emitter(|s| &s.bootstrap_deferred_replayed_bytes),
        pending_rows_total: emitter(|s| &s.pending_rows),
        pending_tables_total: emitter(|s| &s.pending_tables),
        pending_tables_dropped_total: emitter(|s| &s.pending_tables_dropped),
        pending_xacts_settled_total: emitter(|s| &s.pending_xacts_settled),
        pending_outstanding_xids: emitter(|s| &s.pending_outstanding_xids),
        pending_undecidable_xids: emitter(|s| &s.pending_undecidable_xids),
        toast_chunk_puts_total: emitter(|s| &s.toast_chunk_puts),
        toast_chunk_put_seconds: emitter_seconds(|s| &s.toast_chunk_put_nanos),
        toast_chunks_stored_total: emitter(|s| &s.toast_chunks_stored),
        toast_tombstones_stored_total: emitter(|s| &s.toast_tombstones_stored),
        toast_values_fetched_total: emitter(|s| &s.toast_values_fetched),
        toast_value_fetch_batches_total: emitter(|s| &s.toast_value_fetch_batches),
        toast_value_fetch_seconds: emitter_seconds(|s| &s.toast_value_fetch_nanos),
        toast_values_read_ahead_total: emitter(|s| &s.toast_values_read_ahead),
        toast_value_wait_seconds: emitter_seconds(|s| &s.toast_value_wait_nanos),
        toast_values_per_fetch: v.emitter.map_or_else(HistogramSnapshot::default, |s| {
            s.toast_values_per_fetch.snapshot(1.0)
        }),
        replication_latency_seconds: v.emitter.map_or_else(HistogramSnapshot::default, |s| {
            s.replication_latency.snapshot(1e6)
        }),
        toast_image_rows_mirrored_total: emitter(|s| &s.toast_image_rows_mirrored),
        toast_values_filled_superseded_total: emitter(|s| &s.toast_values_filled_superseded),
        toast_values_filled_mismatch_total: emitter(|s| &s.toast_values_filled_mismatch),
        toast_values_filled_generation_total: emitter(|s| &s.toast_values_filled_generation),
        toast_values_filled_oversize_total: emitter(|s| &s.toast_values_filled_oversize),
        toast_fetch_miss_total: emitter(|s| &s.toast_fetch_miss),
        bootstrap_replay_covered_rows_total: emitter(|s| &s.bootstrap_replay_covered_rows),
        bootstrap_gate_tuples_by_verdict: emitter_counts(
            v.emitter,
            [
                |s| &s.gate_emitted,
                |s| &s.gate_gated,
                |s| &s.gate_deferred,
                |s| &s.gate_pending,
            ],
        ),
        bootstrap_gate_chunks_gated_total: emitter(|s| &s.gate_chunks_gated),
        bootstrap_gate_multixact_emitted_total: emitter(|s| &s.gate_multixact_emitted),
        toast_mirror_truncates_total: emitter(|s| &s.toast_mirror_truncates),
        toast_mirror_retires_total: emitter(|s| &s.toast_mirror_retires),
        toast_rewrite_barriers_total: emitter(|s| &s.toast_rewrite_barriers),
        toast_stash_decoded_total: emitter(|s| &s.toast_stash_decoded),
        toast_stash_discarded_total: emitter(|s| &s.toast_stash_discarded),
        toast_stash_in_place_total: emitter(|s| &s.toast_stash_in_place),
        stash_foreign_db_skipped_total: emitter(|s| &s.stash_foreign_db_skipped),
        xact_plan_rows: emitter(|s| &s.plan_rows),
        xact_plan_bytes_by_storage: emitter_counts(
            v.emitter,
            [|s| &s.plan_bytes_mem, |s| &s.plan_bytes_file],
        ),
        xact_plan_failures_by_reason: emitter_counts(
            v.emitter,
            [
                |s| &s.plan_failures_spool,
                |s| &s.plan_failures_fail_closed_image_only,
                |s| &s.plan_failures_fail_closed_malformed,
                |s| &s.plan_failures_fail_closed_unsupported_op,
                |s| &s.plan_failures_stash_ambiguous,
                |s| &s.plan_failures_incomplete_toast,
                |s| &s.plan_failures_missing_stash_resolution,
                |s| &s.plan_failures_detoast,
                |s| &s.plan_failures_partial_update,
                |s| &s.plan_failures_view,
                |s| &s.plan_failures_encode,
                |s| &s.plan_failures_drain,
            ],
        ),
        raw_decode_records_by_kind_op: [
            emitter_ops(|s| &s.raw_decode_toast_ops),
            emitter_ops(|s| &s.raw_decode_ordinary_ops),
        ],
        raw_decode_rows_by_op: emitter_ops(|s| &s.raw_decode_rows_ops),
        emitter_rows_total: emitter(|s| &s.rows_emitted),
        backfill_backup_rows_total: emitter(|s| &s.backfill_backup_walk.tuples_emitted),
        backfill_backup_bytes_total: emitter(|s| &s.backfill_backup_pump.bytes_tapped),
        backfill_copy_rows_total: emitter(|s| &s.backfill_copy_rows),
        backfill_copy_bytes_total: emitter(|s| &s.backfill_copy_bytes),
        emitter_blocks_total: emitter(|s| &s.blocks_sent),
        queue_jobs_out_total: emitter(|s| &s.queue_jobs_out),
        decode_jobs_in_total: emitter(|s| &s.decode_jobs_in),
        decode_rows_out_total: emitter(|s| &s.decode_rows_out),
        insertbatch_rows_in_total: emitter(|s| &s.insertbatch_rows_in),
        insertbatch_batches_out_total: emitter(|s| &s.insertbatch_batches_out),
        inserter_batches_in_total: emitter(|s| &s.inserter_batches_in),
        inserter_ch_seconds_total: emitter_seconds(|s| &s.inserter_ch_nanos),
        resident_seal_seconds_total: emitter_seconds(|s| &s.resident_seal_nanos),
        resident_raw_bytes_total: emitter(|s| &s.resident_raw_bytes),
        resident_stored_bytes_total: emitter(|s| &s.resident_stored_bytes),
        oracle_resolve_seconds_total: emitter_seconds(|s| &s.oracle_resolve_nanos),
        process_cpu_seconds_total: proc_cpu,
        process_resident_memory_bytes: proc_rss,
        process_threads: proc_threads,
        emitter_xacts_total: emitter(|s| &s.xacts_committed),
        emitter_unsupported_relations: emitter(|s| &s.unsupported_relations),
        emitter_deletes_discarded: emitter(|s| &s.deletes_discarded),
        unmapped_rows_by_table,
        insert_failures,
        rows_inserted_by_table: by_table(|s| &s.rows_inserted_by_table),
        cells_inserted_by_type: v.emitter.map_or_else(Vec::new, |s| {
            s.cells_inserted_by_type
                .snapshot()
                .into_iter()
                .map(|((ty, enc), n)| (ty, enc, n))
                .collect()
        }),
        emitter_retries_attempted_total: emitter(|s| &s.retries_attempted),
        emitter_reconnects_total: emitter(|s| &s.reconnects),
        oracle_local_columns_total: emitter(|s| &s.oracle_local_columns),
        oracle_blocks_total: oracle(|s| &s.blocks),
        oracle_rows_total: oracle(|s| &s.rows),
        oracle_cells_total: oracle(|s| &s.cells),
        oracle_conversion_errors_total: oracle(|s| &s.conversion_errors),
        oracle_errors_total: oracle(|s| &s.errors),
        uptime_seconds: v.uptime_secs,
        bootstrap_attempt: v.bootstrap_attempt,
        ..bootstrap_gauges(v.bootstrap, v.emitter, base)
    }
}

/// Bootstrap stage attribution, frozen at its final values once the pump
/// returns. Rendered for the whole session so a slow initial load stays
/// attributable after the fact
pub(crate) fn bootstrap_gauges(
    progress: Option<&BootstrapProgress>,
    emitter: Option<&EmitterStats>,
    base: MetricsSnapshot,
) -> MetricsSnapshot {
    let Some(p) = progress else {
        return base;
    };
    let ld = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let mut base = base;
    let mut worker_seconds = std::mem::take(&mut base.worker_seconds);
    if let Some(s) = emitter {
        merge_worker_seconds(&mut worker_seconds, emitter_worker_seconds(s).to_vec());
    }
    merge_worker_seconds(
        &mut worker_seconds,
        vec![
            (
                "backup_tap",
                WorkerState::Busy,
                secs(&p.pump.sink_chunk_nanos),
            ),
            (
                "backup_walk",
                WorkerState::Busy,
                secs(&p.page_walk.decode_nanos),
            ),
            (
                "backup_walk",
                WorkerState::BlockedOut,
                secs(&p.page_walk.channel_block_nanos),
            ),
        ],
    );
    MetricsSnapshot {
        bootstrap_parts_total: ld(&p.pump.parts_total),
        bootstrap_parts_done: ld(&p.pump.parts_done),
        bootstrap_bytes_tapped: ld(&p.pump.bytes_tapped),
        bootstrap_pages_walked: ld(&p.page_walk.pages_walked),
        bootstrap_tuples_emitted: ld(&p.page_walk.tuples_emitted),
        bootstrap_files_walked: ld(&p.page_walk.files_walked),
        bootstrap_files_skipped_unmapped: ld(&p.page_walk.files_skipped_unmapped),
        worker_seconds,
        ..base
    }
}

pub(crate) fn merge_worker_seconds(
    into: &mut Vec<(&'static str, WorkerState, f64)>,
    fresh: Vec<(&'static str, WorkerState, f64)>,
) {
    for row in fresh {
        if let Some(slot) = into.iter_mut().find(|(w, s, _)| *w == row.0 && *s == row.1) {
            slot.2 = row.2;
        } else {
            into.push(row);
        }
    }
}

fn secs(nanos: &AtomicU64) -> f64 {
    nanos.load(Ordering::Relaxed) as f64 / 1e9
}

pub(crate) struct PumpClock {
    pub(crate) busy_secs: f64,
    pub(crate) idle_secs: f64,
    pub(crate) hold_secs: f64,
    pub(crate) lap: Instant,
    pub(crate) waited_secs: f64,
}

impl PumpClock {
    pub(crate) fn lap(&mut self, send_wait_secs: f64) {
        let now = Instant::now();
        let spent = now.duration_since(self.lap).as_secs_f64();
        self.lap = now;
        let waited = self.idle_secs + self.hold_secs + send_wait_secs;
        self.busy_secs += (spent - (waited - self.waited_secs)).max(0.0);
        self.waited_secs = waited;
    }
}

pub(crate) fn pipeline_worker_seconds(
    pump: &PumpClock,
    pump_send_wait_secs: f64,
    queue: [f64; 4],
    emitter: Option<&EmitterStats>,
) -> Vec<(&'static str, WorkerState, f64)> {
    use WorkerState::{BlockedIn, BlockedOut, Busy, Idle};
    let [queue_busy, queue_idle, queue_predecode, queue_blocked_out] = queue;
    let mut out = vec![
        ("pump", Busy, pump.busy_secs),
        ("pump", Idle, pump.idle_secs),
        ("pump", BlockedIn, pump.hold_secs),
        ("pump", BlockedOut, pump_send_wait_secs),
        ("queue", Busy, queue_busy),
        ("queue", Idle, queue_idle),
        ("queue", BlockedIn, queue_predecode),
        ("queue", BlockedOut, queue_blocked_out),
    ];
    if let Some(s) = emitter {
        out.extend(emitter_worker_seconds(s));
    }
    out
}

fn emitter_worker_seconds(s: &EmitterStats) -> [(&'static str, WorkerState, f64); 5] {
    use WorkerState::{BlockedOut, Busy, Idle};
    [
        ("batcher", Busy, secs(&s.batcher_busy_nanos)),
        ("batcher", Idle, secs(&s.batcher_idle_nanos)),
        ("batcher", BlockedOut, secs(&s.batcher_send_nanos)),
        ("inserter", Busy, secs(&s.inserter_ch_nanos)),
        ("inserter", Idle, secs(&s.inserter_idle_nanos)),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A reconnecting shadow reports no apply LSN (0) until its first status;
    /// that must not read as "lag = whole WAL position"
    #[test]
    fn apply_lag_is_unknown_until_shadow_reports_replay() {
        let base = 70_000_000_000_000u64;
        let mut rate = RateEstimator::default();
        let t0 = Instant::now();
        rate.observe(t0, base);
        rate.observe(t0 + Duration::from_secs(1), base + 200_000_000);
        let head = base + 200_000_000;
        assert_eq!(shadow_apply_lag(head, 0, &rate), None);
        let (bytes, secs) = shadow_apply_lag(head, head - 400_000_000, &rate).unwrap();
        assert_eq!(bytes, 400_000_000);
        assert!((secs - 2.0).abs() < 1e-6);
        // Shadow ahead of the head saturates rather than wrapping
        assert_eq!(shadow_apply_lag(head, head + 5, &rate), Some((0, 0.0)));
    }

    fn db_label(oid: u32) -> String {
        format!("db{oid}")
    }

    /// A partial publish from inside the leg must not blank the fields the
    /// status loop owns, or the leg would look like a dead pipeline
    #[tokio::test]
    async fn metrics_update_keeps_fields_it_does_not_touch() {
        let registry = MetricsRegistry::new();
        registry
            .set(MetricsSnapshot {
                emitter_rows_total: 17,
                ..MetricsSnapshot::default()
            })
            .await;
        registry
            .update(|snap| snap.archive_restore_active = 1)
            .await;
        let snap = registry.snapshot().await;
        assert_eq!(snap.emitter_rows_total, 17);
        assert_eq!(snap.archive_restore_active, 1);
    }

    #[test]
    fn bootstrap_gauges_keep_pipeline_worker_rows() {
        let progress = BootstrapProgress::default();
        progress
            .pump
            .sink_chunk_nanos
            .store(2_000_000_000, Ordering::Relaxed);
        let base = MetricsSnapshot {
            worker_seconds: vec![
                ("queue", WorkerState::Busy, 1.5),
                ("backup_tap", WorkerState::Busy, 1.0),
            ],
            ..MetricsSnapshot::default()
        };
        let emitter = EmitterStats::default();
        let mut pump = PumpClock {
            busy_secs: 1.0,
            idle_secs: 0.0,
            hold_secs: 0.25,
            lap: Instant::now() - Duration::from_secs(2),
            waited_secs: 0.0,
        };
        pump.lap(0.0);
        assert!(pump.busy_secs >= 2.75, "{}", pump.busy_secs);
        pump.busy_secs = 1.0;
        let rows = pipeline_worker_seconds(&pump, 0.0, [1.5, 0.0, 0.0, 0.5], Some(&emitter));
        assert!(rows.contains(&("queue", WorkerState::Busy, 1.5)));
        assert!(rows.contains(&("queue", WorkerState::BlockedOut, 0.5)));
        assert!(rows.contains(&("pump", WorkerState::BlockedIn, 0.25)));
        let during_bootstrap =
            bootstrap_gauges(Some(&progress), Some(&emitter), MetricsSnapshot::default());
        assert!(
            during_bootstrap
                .worker_seconds
                .iter()
                .any(|(worker, ..)| *worker == "inserter")
        );
        let snap = bootstrap_gauges(Some(&progress), None, base);
        assert_eq!(snap.worker_seconds[0], ("queue", WorkerState::Busy, 1.5));
        assert_eq!(
            snap.worker_seconds[1],
            ("backup_tap", WorkerState::Busy, 2.0)
        );
        assert_eq!(snap.worker_seconds.len(), 4);
        let mut rows = snap.worker_seconds;
        merge_worker_seconds(&mut rows, vec![("queue", WorkerState::Busy, 3.0)]);
        assert_eq!(rows[0], ("queue", WorkerState::Busy, 3.0));
        assert_eq!(rows.len(), 4);
    }

    #[tokio::test]
    async fn pipeline_metrics_refresh_during_archive_recovery() {
        use walshadow::record::WAL_SEG_SIZE;
        let registry = MetricsRegistry::new();
        registry
            .set(MetricsSnapshot {
                archive_restore_active: 1,
                archive_wal_segments_total: 42,
                filter_lsn: Pos::new(2 * WAL_SEG_SIZE),
                ..MetricsSnapshot::default()
            })
            .await;
        let records = MetricsRecordSink::default();
        let decoder = walshadow::decoder_sink::DecoderStats::default();
        let emitter = EmitterStats::default();
        let boundary = BoundaryHoldStats::default();
        for n in [7, 13] {
            decoder.decoded.store(n, Ordering::Relaxed);
            emitter.rows_emitted.store(n * 2, Ordering::Relaxed);
            let xacts = walshadow::xact_buffer::XactBufferStats {
                xacts_active: n,
                ..Default::default()
            };
            populate_pipeline_metrics(
                &registry,
                registry.snapshot().await,
                PipelineMetrics {
                    rec_metrics: &records,
                    pump_queue_depth: n,
                    queue_records_out_total: n * 3,
                    xact_stats: &xacts,
                    drain_resident: DrainResident {
                        total: n * 10,
                        chunks: 0,
                        rows: n * 10,
                        spool: 0,
                    },
                    budget: None,
                    decoder_stats: &decoder,
                    boundary_hold: &boundary,
                    by_database: Vec::new(),
                    counters: StageCounters {
                        db_name: &db_label,
                        emitter: Some(&emitter),
                        oracle: [None, None],
                        bootstrap: None,
                        bootstrap_attempt: 0,
                        uptime_secs: n,
                    },
                },
            )
            .await;
            let snap = registry.snapshot().await;
            assert_eq!(snap.decoder_decoded_total, n);
            assert_eq!(snap.emitter_rows_total, n * 2);
            assert_eq!(snap.xact_active, n);
            assert_eq!(snap.pump_queue_depth, n);
            assert_eq!(snap.queue_records_out_total, n * 3);
            assert_eq!(snap.drain_resident_bytes, n * 10);
            assert_eq!(snap.uptime_seconds, n);
            assert_eq!(snap.archive_restore_active, 1);
            assert_eq!(snap.archive_wal_segments_total, 42);
            assert_eq!(snap.filter_lsn.get(), 2 * WAL_SEG_SIZE);
        }
    }

    /// The publisher names each counted table by resolving its `db_oid`, so a
    /// ledger with rows has to reach the snapshot under the database's name
    #[test]
    fn per_table_counters_resolve_their_database_name() {
        use walshadow::schema::{RelName, TableKey};
        let emitter = EmitterStats::default();
        let orders = TableKey::new(5, RelName::new("public", "orders"));
        let noise = TableKey::new(9, RelName::new("public", "noise"));
        emitter
            .rows_inserted_by_table
            .counter(&orders)
            .fetch_add(7, Ordering::Relaxed);
        emitter
            .unmapped_rows_by_table
            .counter(&noise)
            .fetch_add(3, Ordering::Relaxed);
        emitter.insert_failures.fail(
            0,
            &orders,
            Some("east"),
            &walshadow::ch::EmitterError::ServerException {
                code: 72,
                message: "while pushing to view".into(),
            },
        );
        let snap = stage_gauges(&StageCounters {
            db_name: &|oid| match oid {
                5 => "app".to_owned(),
                _ => db_label(oid),
            },
            emitter: Some(&emitter),
            oracle: [None, None],
            bootstrap: None,
            bootstrap_attempt: 0,
            uptime_secs: 0,
        });
        assert_eq!(
            snap.rows_inserted_by_table,
            vec![("app".to_owned(), "public.orders".to_owned(), 7)],
        );
        assert_eq!(
            snap.unmapped_rows_by_table,
            vec![("db9".to_owned(), "public.noise".to_owned(), 3)],
            "an oid the config does not name still has to be reportable",
        );
        let [failure] = &snap.insert_failures[..] else {
            panic!("{:?}", snap.insert_failures)
        };
        assert_eq!(failure.database, "app");
        assert_eq!(failure.table, RelName::new("public", "orders"));
        assert_eq!(
            (failure.instance.as_deref(), failure.code),
            (Some("east"), 72)
        );
        assert!(failure.since > 0 && failure.seconds < 60, "{failure:?}");
    }

    #[test]
    fn skipped_rows_cap_per_reason() {
        use walrus::pg::walparser::{RmId, XLogRecordHeader};
        use walshadow::decoder_sink::{DecoderStats, SkipReason};
        let stats = DecoderStats::default();
        let header = XLogRecordHeader {
            resource_manager_id: RmId::Heap as u8,
            info: walshadow::heap_decoder::XLOG_HEAP_INSERT,
            ..Default::default()
        };
        let skip = |reason, rel_node| stats.skip(reason, &header, 0x1000, 5, rel_node);
        for rel_node in 1..=25 {
            skip(SkipReason::NotCovered, rel_node);
        }
        skip(SkipReason::NotCovered, 25);
        skip(SkipReason::Unresolvable, 30);
        let rows = skipped_by_rel(&stats, &db_label);
        let not_covered: Vec<_> = rows.iter().filter(|r| r.reason == "not_covered").collect();
        assert_eq!(not_covered.len(), UNMAPPED_STATUS_ROWS);
        let top = not_covered[0];
        assert_eq!((top.rel_node.as_str(), top.records), ("25", 2));
        assert!(rows.iter().all(|r| r.database == "db5" && r.op == "insert"));
        assert!(
            rows.iter()
                .any(|r| r.reason == "unresolvable" && r.rel_node == "30")
        );
    }

    #[test]
    fn archive_stage_metrics_refresh_without_resetting_recovery_state() {
        use walshadow::record::WAL_SEG_SIZE;
        let emitter = EmitterStats::default();
        let counters = StageCounters {
            db_name: &db_label,
            emitter: Some(&emitter),
            oracle: [None, None],
            bootstrap: None,
            bootstrap_attempt: 0,
            uptime_secs: 10,
        };
        let base = MetricsSnapshot {
            archive_restore_active: 1,
            archive_wal_segments_total: 42,
            source_received_lsn: Pos::new(3 * WAL_SEG_SIZE),
            filter_lsn: Pos::new(2 * WAL_SEG_SIZE),
            config_backfills_pending: 21,
            ..MetricsSnapshot::default()
        };
        emitter
            .backfill_backup_walk
            .tuples_emitted
            .store(3, Ordering::Relaxed);
        emitter
            .backfill_backup_pump
            .bytes_tapped
            .store(8192, Ordering::Relaxed);
        emitter.rows_emitted.store(17, Ordering::Relaxed);
        let first = stage_gauges_on(&counters, base);
        assert_eq!(first.emitter_rows_total, 17);
        assert_eq!(first.backfill_backup_rows_total, 3);
        assert_eq!(first.backfill_backup_bytes_total, 8192);
        emitter.rows_emitted.store(29, Ordering::Relaxed);
        emitter.decode_rows_out.store(31, Ordering::Relaxed);
        let next = stage_gauges_on(
            &StageCounters {
                uptime_secs: 20,
                ..counters
            },
            first,
        );
        assert_eq!(next.emitter_rows_total, 29);
        assert_eq!(next.decode_rows_out_total, 31);
        assert_eq!(next.uptime_seconds, 20);
        assert_eq!(next.archive_restore_active, 1);
        assert_eq!(next.archive_wal_segments_total, 42);
        assert_eq!(next.source_received_lsn.get(), 3 * WAL_SEG_SIZE);
        assert_eq!(next.filter_lsn.get(), 2 * WAL_SEG_SIZE);
        assert_eq!(next.config_backfills_pending, 21);
    }

    #[test]
    fn stage_gauges_folds_bootstrap_oracle_into_the_live_series() {
        use walshadow::oracle::OracleStats;
        let (live_oracle, boot_oracle) = (OracleStats::default(), OracleStats::default());
        live_oracle.rows.fetch_add(3, Ordering::Relaxed);
        boot_oracle.rows.fetch_add(7, Ordering::Relaxed);

        let snap = stage_gauges(&StageCounters {
            db_name: &db_label,
            emitter: None,
            oracle: [Some(&live_oracle), Some(&boot_oracle)],
            bootstrap: None,
            bootstrap_attempt: 2,
            uptime_secs: 11,
        });
        assert_eq!(snap.oracle_rows_total, 10);
        assert_eq!(snap.uptime_seconds, 11);
        assert_eq!(snap.bootstrap_attempt, 2);

        let boot_only = stage_gauges(&StageCounters {
            db_name: &db_label,
            emitter: None,
            oracle: [None, Some(&boot_oracle)],
            bootstrap: None,
            bootstrap_attempt: 2,
            uptime_secs: 11,
        });
        assert_eq!(boot_only.oracle_rows_total, 7);
    }

    /// Bootstrap's bridge and the live one that replaces it are the same
    /// database's work, so they share its series rather than resetting it
    #[test]
    fn db_series_folds_bootstrap_bridge_into_the_database_it_restored() {
        use walshadow::bridge::{BridgeStats, OP_LABELS};
        let encode = OP_LABELS
            .iter()
            .position(|l| *l == "encode_native")
            .expect("op label");
        let bump = |s: &BridgeStats, n: u64| {
            s.up.store(1, Ordering::Relaxed);
            s.requests[encode].fetch_add(n, Ordering::Relaxed);
            s.request_latency[encode].observe(30_000);
            s.native_bytes.fetch_add(n, Ordering::Relaxed);
        };
        let (live, boot) = (
            Arc::new(BridgeStats::default()),
            Arc::new(BridgeStats::default()),
        );
        bump(&live, 2);
        bump(&boot, 5);
        live.up.store(0, Ordering::Relaxed);
        let sources = |bridge| DbMetricSources {
            database: "app".into(),
            bridge,
            desc_log: None,
            capture: None,
            resolver: None,
            backfiller: None,
        };

        let handed_over = sources([Some(live.clone()), Some(boot.clone())]).series();
        assert_eq!(handed_over.database, "app");
        assert_eq!(handed_over.bridge_native_bytes_total, 7);
        assert_eq!(
            handed_over.request_duration_seconds[encode].count, 2,
            "both bridges' latency samples fold into one histogram"
        );
        assert_eq!(
            handed_over.bridge_requests_by_op[encode], 7,
            "both bridges' requests land on the database's series"
        );
        // Live bridge owns the gauge once it exists, whatever bootstrap left
        assert_eq!(handed_over.bridge_up, 0);

        let boot_only = sources([None, Some(boot)]).series();
        assert_eq!(boot_only.bridge_up, 1, "bootstrap's bridge answers alone");
        assert_eq!(boot_only.bridge_native_bytes_total, 5);
    }
}

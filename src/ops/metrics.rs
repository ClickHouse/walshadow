//! HTTP/OpenMetrics metrics surface.
//!
//! `/metrics` over plain TCP, encoded by `prometheus-client` as
//! [OpenMetrics text](https://github.com/prometheus/OpenMetrics/blob/v1.0.0/specification/OpenMetrics.md#text-format):
//! counter samples carry `_total`, the body closes with `# EOF`.
//!
//! Declarations live here rather than in a mutable metric registry: values are
//! already atomics elsewhere in the pipeline, so a scrape encodes one owned
//! [`MetricsSnapshot`] through a [`Collector`].
//!
//! Registry is `Arc`-cloneable: daemon's main loop writes at status-tick
//! cadence, HTTP server reads a snapshot per request. Endpoint is read-only by
//! design (no `/quit`, no admin verbs); operator actions stay on the CLI.

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::{fmt, io};

use prometheus_client::collector::Collector;
use prometheus_client::encoding::{
    DescriptorEncoder, EncodeCounterValue, EncodeGaugeValue, NoLabelSet, text,
};
use prometheus_client::metrics::MetricType;
use prometheus_client::registry::Registry;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::RwLock;
use tokio::task::JoinSet;
use tokio_util::task::AbortOnDropHandle;

use crate::atomic_stats::HistogramSnapshot;
use crate::catalog::pending::DegradeReason;
use crate::decode::heap_decoder::HEAP_OP_LABELS;
use crate::ops::bridge::{OP_COUNT, OP_LABELS};
use crate::ops::log_events::LogEvents;
use crate::ops::metrics::encode::{
    counter, counter_pairs, counter_series, declare, gauge, gauge_series, histogram,
};
use crate::ops::stages::{StageCollector, Stages};
use crate::pos::{Drain, EmitterAck, FilterDispatched, Floor, Pos, ShadowReplay, SourceReceived};
use crate::source::shadow_stream::SocketEvent;
use crate::source::transition::SWITCH_FAILURE_REASONS;
use crate::task_scope;

pub mod encode;

crate::label_class! {
    pub enum WalFlow {
        WalsenderBackfill => "walsender_backfill",
    }
}

crate::label_class! {
    pub enum Buffer {
        WalsenderSendQueue => "walsender_send_queue",
        InsertOutput => "insert_output",
        BatcherOpen => "batcher_open",
    }
}

crate::label_class! {
    pub enum Position {
        SourceHead => "source_head",
        Received => "received",
        Filter => "filter",
        DecoderCommit => "decoder_commit",
        Ack => "ack",
        ShadowReplay => "shadow_replay",
        Floor => "floor",
        PauseConsumed => "pause_consumed",
        PauseReceived => "pause_received",
        PromotionTargetReplay => "promotion_target_replay",
        PromotionTargetReceive => "promotion_target_receive",
        TimelineSwitch => "timeline_switch",
        CatalogBoundaryStalled => "catalog_boundary_stalled",
    }
}

crate::label_class! {
    pub enum CommitPoint {
        Source => "source",
        Ack => "ack",
    }
}

crate::label_class! {
    pub enum GateVerdict {
        Emitted => "emitted",
        Gated => "gated",
        Deferred => "deferred",
        Pending => "pending",
    }
}

crate::label_class! {
    pub enum WorkerState {
        Busy => "busy",
        Idle => "idle",
        BlockedIn => "blocked_in",
        BlockedOut => "blocked_out",
    }
}

crate::label_class! {
    #[derive(Default)]
    pub enum SourceMode {
        #[default]
        Streaming => "streaming",
        Archive => "archive",
        Reconnecting => "reconnecting",
        Crossing => "crossing",
        Paused => "paused",
        InitialLoad => "initial_load",
        Starting => "starting",
        WaitingDestination => "waiting_destination",
    }
}

impl SourceMode {
    pub fn label_of(one_hot: &[u64; Self::COUNT]) -> &'static str {
        let hot = one_hot.iter().position(|v| *v != 0);
        hot.map_or(Self::Starting.label(), |i| Self::LABELS[i])
    }
}

crate::label_class! {
    pub enum ErrorKind {
        SourceWalRemoved => ("source", "wal_removed"),
        SourceDisconnect => ("source", "disconnect"),
        SourceWalsenderExit => ("source", "walsender_exit"),
        SourceOther => ("source", "other"),
    }
}

#[derive(Debug, Error)]
pub enum MetricsError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("bind {addr}: {source}")]
    Bind { addr: String, source: io::Error },
}

macro_rules! encode_metric {
    ($enc:expr, counter, $name:expr, $help:expr, $value:expr) => {
        counter($enc, $name, $help, $value)?
    };
    ($enc:expr, gauge, $name:expr, $help:expr, $value:expr) => {
        gauge($enc, $name, $help, $value)?
    };
    ($enc:expr, histogram, $name:expr, $help:expr, $value:expr) => {
        histogram($enc, $name, $help, &$value)?
    };
    ($enc:expr, counter, $name:expr, $help:expr, $value:expr, $key:literal, $labels:expr) => {
        counter_series($enc, $name, $help, $key, $labels.into_iter().zip($value))?
    };
    ($enc:expr, gauge, $name:expr, $help:expr, $value:expr, $key:literal, $labels:expr) => {
        gauge_series($enc, $name, $help, $key, $labels.into_iter().zip($value))?
    };
}

/// [`encode_metric`] for a family every database carries: the `database=`
/// label comes first, a declared label array second
macro_rules! encode_db_metric {
    ($enc:expr, $dbs:expr, counter, $name:expr, $help:expr, $field:ident) => {
        counter_series(
            $enc,
            $name,
            $help,
            "database",
            $dbs.iter().map(|db| (db.database.as_str(), db.$field)),
        )?
    };
    ($enc:expr, $dbs:expr, gauge, $name:expr, $help:expr, $field:ident) => {
        gauge_series(
            $enc,
            $name,
            $help,
            "database",
            $dbs.iter().map(|db| (db.database.as_str(), db.$field)),
        )?
    };
    (
        $enc:expr, $dbs:expr, counter, $name:expr, $help:expr, $field:ident,
        $key:literal, $labels:expr
    ) => {
        counter_grid(
            $enc,
            $name,
            $help,
            $key,
            $dbs.iter()
                .map(|db| (db.database.as_str(), $labels.into_iter().zip(db.$field))),
        )?
    };
    (
        $enc:expr, $dbs:expr, gauge, $name:expr, $help:expr, $field:ident,
        $key:literal, $labels:expr
    ) => {
        gauge_grid(
            $enc,
            $name,
            $help,
            $key,
            $dbs.iter()
                .map(|db| (db.database.as_str(), $labels.into_iter().zip(db.$field))),
        )?
    };
}

/// Declares [`MetricsSnapshot`] and the families a scrape renders off it, so a
/// metric is one entry rather than a field, a doc comment and an encode call.
/// Help text doubles as the field's documentation; `walshadow_` plus the field
/// name is the family name, which [`declare`] trims of the `_by_<label>` tail a
/// `["label" = LABELS]` array carries, and of the `_total` OpenMetrics re-adds
/// to counter samples.
///
/// A `custom` field the table declares but does not encode: either its family
/// carries several labels, a bare sample beside a labelled one, or a value no
/// field holds, so [`encode_snapshot`] writes it by hand, or `ctl status` is
/// its only reader.
macro_rules! snapshot {
    (
        custom { $($(#[doc = $custom_doc:literal])* $custom:ident: $custom_ty:ty,)* }
        $(
            $(#[doc = $doc:literal])*
            $kind:ident $field:ident: $ty:ty $([$key:literal = $labels:expr])? = $help:literal,
        )*
    ) => {
        /// Snapshot of every value `/metrics` renders. Daemon writes per
        /// status-line iteration; HTTP readers take a read lock and serialise.
        #[derive(Debug, Default, Clone)]
        pub struct MetricsSnapshot {
            $($(#[doc = $custom_doc])* pub $custom: $custom_ty,)*
            $(
                #[doc = $help]
                $(#[doc = $doc])*
                pub $field: $ty,
            )*
        }

        fn encode_fields(snap: &MetricsSnapshot, enc: &mut DescriptorEncoder<'_>) -> fmt::Result {
            $(encode_metric!(
                enc,
                $kind,
                concat!("walshadow_", stringify!($field)),
                $help,
                snap.$field
                $(, $key, $labels)?
            );)*
            Ok(())
        }
    };
}

snapshot! {
    custom {
        /// `route` is `"to_shadow"` / `"to_decoder"`
        records_by_rm_route: BTreeMap<(String, &'static str), u64>,
        /// Raw-stash records `[dirty, marker]` x op, rendered `kind=`/`op=`
        /// labelled
        raw_stash_records_by_kind_op: [[u64; 7]; 2],
        /// Commit-resolve raw decode records `[toast, ordinary]` x op
        raw_decode_records_by_kind_op: [[u64; 7]; 2],
        /// Per-database series, config order. Every family [`DbSeries`]
        /// declares renders one `database=` labelled sample from each entry
        by_database: Vec<DbSeries>,
        /// `initial_load` backfills recorded in the ledger but not yet
        /// complete (in flight, or awaiting re-run on next boot), summed
        /// across databases. `ctl status` reads it; the scrape renders the
        /// per-database split instead
        config_backfills_pending: u64,
        state_secs: u64,
        state_reason: &'static str,
        state_detail: String,
        process_uptime_seconds: u64,
        unmapped_rows_by_table: Vec<(String, String, u64)>,
        rows_inserted_by_table: Vec<(String, String, u64)>,
        cells_inserted_by_type: Vec<(String, &'static str, u64)>,
        skipped_records_by_rel: Vec<SkippedRel>,
        /// `(worker, state, seconds)` for every serial worker, rendered
        /// `walshadow_worker_seconds_total{worker,state}`
        worker_seconds: Vec<(&'static str, WorkerState, f64)>,
        /// Failures by [`ErrorKind`], rendered
        /// `walshadow_errors_total{component,kind}`
        errors: [u64; ErrorKind::COUNT],
        /// Postgres data moved, by [`WalFlow`], rendered
        /// `walshadow_wal_bytes_total{flow}`
        wal_bytes: [u64; WalFlow::COUNT],
        /// Data held, by [`Buffer`], rendered `walshadow_buffer_bytes{buffer}`
        buffer_bytes: [u64; Buffer::COUNT],
        /// Refusal a crossing parked on, rendered as `crossing_wedged`. The
        /// pump keeps publishing rather than exiting into a restart that
        /// re-crosses and re-fails, so this is how the daemon says it is
        /// waiting for an operator
        crossing_blocked_on: &'static str,
        /// Deterministic fail-closed verdict the daemon stopped on or found
        /// persisted at startup, rendered `fail_closed` and
        /// `fail_closed_info{reason,lsn}`. Set only on the way to a terminal
        /// exit, or while `--fail-closed-hold` keeps the endpoint serving
        fail_closed: Option<crate::fail_closed::FailClosed>,
        /// PostgreSQL source system identifier, rendered as a `source_info`
        /// label to hold 64 bits a float64 sample would round
        source_system_id: u64,
        /// Proof the last endpoint swap failed on, from the crossing's own
        /// vocabulary; empty once one lands
        source_endpoint_swap_blocked_on: &'static str,
        /// `crossing_blocked_on`'s own words, which name the pair behind it
        crossing_detail: String,
        /// Both frozen pause numbers were re-derived by this process from a
        /// pause it found already in effect, so a pair read before a restart
        /// is stale
        pause_refrozen: bool,
        /// Every term of the promotion gate holds, so the target may be
        /// promoted
        promotion_ready: bool,
        /// First term that does not, empty once ready
        promotion_blocked_on: &'static str,
        promotion_target_in_recovery: bool,
        /// Target's `pg_last_wal_replay_lsn()`, read while paused
        promotion_target_replay_lsn: u64,
        /// Target's `pg_last_wal_receive_lsn()`, read while paused
        promotion_target_receive_lsn: u64,
        /// WAL positions rendered as `walshadow_position_lsn{at}`, each only
        /// while known (0 is InvalidXLogRecPtr); all read in one status tick
        /// so differences between them carry no scrape skew
        source_received_lsn: Pos<SourceReceived>,
        source_server_wal_end_lsn: Option<u64>,
        filter_lsn: Pos<FilterDispatched>,
        shadow_replay_lsn: Pos<ShadowReplay>,
        decoder_commit_lsn: Pos<Drain>,
        emitter_ack_lsn: Pos<EmitterAck>,
        floor_lsn: Pos<Floor>,
        timeline_switch_lsn: u64,
        pause_consumed_lsn: u64,
        pause_received_lsn: u64,
        catalog_boundary_stalled_lsn: u64,
        /// `xact_time` in PG epoch µs of the newest commit ClickHouse acked
        /// and the newest the pump read, rendered
        /// `walshadow_commit_timestamp_seconds{at}` in Unix seconds, each
        /// only once a commit has been seen
        emitter_ack_commit_timestamp_seconds: Option<i64>,
        source_last_commit_timestamp_seconds: Option<i64>,
    }

    gauge xact_active: u64 = "Active transactions buffered in memory or on spill.",
    gauge xact_bytes_in_memory: u64 = "Allocated bytes held in memory across all buffered xacts.",
    gauge spill_xacts_active: u64 = "Xacts with at least one entry currently in their spill file.",
    gauge spill_bytes_active: u64 = "Bytes currently held across all active xact spill files.",
    gauge drain_resident_bytes: u64 =
        "Bytes resident inside an active commit drain (heads + chunk generations + mirror rows).",
    gauge drain_chunk_resident_bytes: u64 =
        "Chunk-generation share of drain_resident_bytes, held until consumers drop.",
    gauge drain_row_resident_bytes: u64 =
        "Mirror-row share of drain_resident_bytes, held until store put completes.",
    gauge toast_xact_spool_bytes: u64 =
        "Bytes in transaction TOAST body spool files (disk, not resident).",
    gauge resident_payload_bytes: u64 =
        "Bytes held by live memory-budget permits across pipeline stages.",
    gauge resident_payload_peak_bytes: u64 = "High-water mark of resident payload permit bytes.",
    counter memory_budget_waits_total: u64 = "Budget acquisitions that waited for a release.",
    counter memory_budget_overshoots_total: u64 =
        "Requests above a budget compartment, admitted with only the satisfiable share metered.",
    counter memory_budget_big_leaf_waits_total: u64 =
        "Large values that waited for another large value to finish.",
    gauge bootstrap_deferred_bytes: u64 =
        "Resident bytes in the in-memory prefixes of every bootstrap TOAST-deferred spool.",
    gauge bootstrap_deferred_spool_bytes: u64 =
        "Encoded bytes in every bootstrap TOAST-deferred spool file.",
    gauge bootstrap_deferred_replay_bytes: u64 =
        "Total encoded file bytes in active deferred TOAST replays, excluding spool headers.",
    gauge bootstrap_deferred_replayed_bytes: u64 =
        "Encoded file bytes processed by active deferred TOAST replays; excludes prefetched batches and does not imply ClickHouse acknowledgement.",
    counter pending_rows_total: u64 =
        "Undecided backup rows written to ClickHouse pending tables.",
    counter pending_tables_total: u64 = "Pending tables created for undecided backup rows.",
    counter pending_tables_dropped_total: u64 =
        "Pending tables dropped after all transaction outcomes were resolved.",
    counter pending_xacts_settled_total: u64 =
        "Transaction outcomes resolved for pending rows.",
    gauge pending_outstanding_xids: u64 =
        "Transaction ids pending rows still wait on.",
    gauge pending_undecidable_xids: u64 =
        "Outstanding transaction ids absent from shadow pg_xact, leaving rows pending.",
    /// Bootstrap pump stage attribution. Live while a greenfield bootstrap
    /// runs, then frozen at its final values for the rest of the session
    gauge bootstrap_parts_total: u64 =
        "Total tar parts in the object-store base backup; 0 for the direct source.",
    counter bootstrap_parts_done: u64 =
        "Object-store base-backup tar parts fully drained. Against bootstrap_parts_total this is the remaining-work denominator, and it keeps advancing through TOAST-heavy parts unlike bootstrap_bytes_tapped.",
    counter bootstrap_bytes_tapped: u64 =
        "Backup body bytes the bootstrap pump handed to the page-walk sink.",
    counter bootstrap_pages_walked: u64 = "8 KiB heap pages the bootstrap walk framed.",
    counter bootstrap_tuples_emitted: u64 =
        "Live tuples the bootstrap walk decoded off backup pages.",
    counter bootstrap_files_walked: u64 = "User-heap segments the bootstrap walk decoded.",
    counter bootstrap_files_skipped_unmapped: u64 =
        "User-heap segments declined at begin because no mapped relation owns them; their bytes drain unread.",
    counter spill_evictions_total: u64 = "Total evictions in→spill since daemon start.",
    counter xacts_committed_total: u64 =
        "Commits drained that carried buffered rows for mapped tables; walshadow_emitter_xacts_total counts every drained commit.",
    counter xacts_aborted_total: u64 = "Aborts that discarded buffered rows for mapped tables.",
    counter decoder_decoded_total: u64 = "Heap records decoded since daemon start.",
    counter decoder_records_by_op: [u64; 5]
        ["op" = ["insert", "update", "hot_update", "delete", "truncate"]] =
        "Decoded heap row changes by operation.",
    counter decoder_buffer_lock_acquires_total: u64 =
        "Acquisitions of the shared xact-buffer mutex from the per-record decode path, contended or not.",
    counter decoder_buffer_lock_waits_total: u64 =
        "Acquisitions of the shared xact-buffer mutex that found it held and had to block (a subset of acquires).",
    counter decoder_buffer_lock_wait_seconds_total: f64 =
        "Cumulative time the per-record decode path blocked on the xact-buffer mutex. rate() is workers' worth of time lost to it; divided by the waits counter it is per-wait latency.",
    counter decoder_partial_total: u64 = "Decoded tuples with prefix/suffix-from-old elided columns.",
    counter decoder_toast_chunks_total: u64 =
        "TOAST chunks routed into the xact buffer's chunk slot.",
    counter decoder_toast_malformed_total: u64 =
        "TOAST inserts the decoder couldn't reinterpret as a chunk.",
    counter decoder_toast_deletes_total: u64 =
        "DELETE records on toast relations, buffered as tombstone rows.",
    counter decoder_catalog_not_found_total: u64 =
        "Heap records skipped because no descriptor covered their relfilenode.",
    counter decoder_skipped_op_total: u64 =
        "Heap records that decoded to no row change. LOCK, CONFIRM and heap2 page maintenance drop earlier, uncounted.",
    counter decoder_skipped_no_block_total: u64 =
        "Heap records skipped for carrying no block reference.",
    counter toast_chunks_stored_total: u64 =
        "TOAST chunk rows persisted to the CH store; the bootstrap's TOAST-phase progress signal.",
    counter toast_chunk_puts_total: u64 =
        "Chunk-store INSERTs issued. Against the seconds counter this gives per-part commit latency, which caps a TOAST-heavy restore.",
    counter toast_chunk_put_seconds: f64 =
        "Cumulative wall-clock inside chunk-store INSERTs. Divided by toast_chunk_puts_total this is per-part commit latency.",
    counter toast_tombstones_stored_total: u64 =
        "TOAST delete tombstone rows persisted to the CH store.",
    counter toast_values_fetched_total: u64 =
        "Values reassembled out of the CH store rather than the in-xact buffer: pre-window re-emits and the bootstrap's deferred referrers.",
    counter toast_value_fetch_batches_total: u64 =
        "Store fetch round trips. Against toast_values_fetched_total this is values per query, the deferred-resolution batching factor.",
    counter toast_value_fetch_seconds: f64 =
        "Cumulative wall-clock inside chunk-store fetches. Divided by toast_value_fetch_batches_total this is per-query latency.",
    counter toast_values_read_ahead_total: u64 =
        "Values read from the store ahead of planning, off the serial path. The fetch counters include these reads.",
    counter toast_value_wait_seconds: f64 =
        "Cumulative wall-clock planning spent waiting on values read ahead of it, apart from the store time those reads count in toast_value_fetch_seconds.",
    histogram toast_values_per_fetch: HistogramSnapshot =
        "Values requested per chunk-store fetch round trip; the distribution behind the batching factor toast_values_fetched_total / toast_value_fetch_batches_total.",
    histogram replication_latency_seconds: HistogramSnapshot =
        "Seconds from a transaction's commit on the source to ClickHouse confirming it, one observation per confirmed commit: 8ms to 131s, two buckets per doubling. The commit time is the source's clock and the confirmation time is this host's, so clock skew between them shifts every sample. Commits delivered during an archive catch-up are counted at their true, large delay. Initial loads and table backfills are not counted.",
    counter toast_image_rows_mirrored_total: u64 =
        "Chunk rows mirrored from restored page images during a backup window; non-zero means the backup copied TOAST pages mid-write.",
    counter toast_values_filled_superseded_total: u64 =
        "Store-mode values filled after their history merge-collapsed.",
    counter toast_values_filled_mismatch_total: u64 =
        "Store-mode values filled off a dense-but-short store run (partial collapse or generation mixing).",
    counter toast_values_filled_generation_total: u64 =
        "Shadow values replaced with a fill after detecting value-ID reuse.",
    counter toast_values_filled_oversize_total: u64 =
        "Values over inline_value_max replaced with NULL or a column default.",
    counter toast_fetch_miss_total: u64 =
        "TOAST resolution failures caused by missing chunks or size mismatches.",
    counter bootstrap_replay_covered_rows_total: u64 =
        "Backup rows dropped during deferred TOAST resolution because values were unreadable and window replay emitted a tombstone or newer version for each tuple's slot.",
    counter bootstrap_gate_tuples_by_verdict: [u64; GateVerdict::COUNT]
        ["verdict" = GateVerdict::LABELS] =
        "Heap tuples by the bootstrap visibility gate's verdict: emitted (forwarded, from hint bits during the walk or the pg_xact pass after it), gated (dropped as dead), deferred (undecided by hint bits, spooled for the pg_xact pass), pending (writer or deleter still open at backup end, parked for the live stream to settle). A deferred tuple is counted again under the verdict the pg_xact pass gives it, so the verdicts do not sum to tuples seen. Gate pass progress is walshadow_stage_progress{measure=\"work_done\"} over {measure=\"work_total\"} for stage bootstrap_gate.",
    counter bootstrap_gate_chunks_gated_total: u64 =
        "TOAST chunk tuples excluded from mirror writes because hint bits proved them dead.",
    counter bootstrap_gate_multixact_emitted_total: u64 =
        "Heap tuples forwarded by hint-bit visibility checks with multixact xmax.",
    counter toast_mirror_truncates_total: u64 =
        "Mirror wipes from owner TRUNCATE, applied at the reorder barrier.",
    counter toast_mirror_retires_total: u64 =
        "Mirrors emptied because their toast rel dropped (owner DROP / rewrite); table retained.",
    counter toast_rewrite_barriers_total: u64 =
        "Rewrite generations closed with residual O-B tombstones.",
    counter toast_stash_buffered_total: u64 =
        "Records on marker-proven invisible filenodes stashed raw for commit-time resolution.",
    counter raw_stash_deferred_total: u64 =
        "Records held raw because their xact tree wrote catalog state earlier in the stream; resolved at commit.",
    counter toast_stash_decoded_total: u64 =
        "Stashed records decoded at commit against a resolved toast heap.",
    counter toast_stash_discarded_total: u64 =
        "Stashed records discarded: filenode unresolvable post-commit (dropped or rotated away).",
    counter toast_stash_in_place_total: u64 =
        "Stashed toast filenodes that superseded no predecessor, so queued no residual barrier.",
    counter stash_foreign_db_skipped_total: u64 =
        "Stashed filenodes resolved to a foreign database at commit, counted once per filenode.",
    counter xact_plan_rows: u64 = "Routed heaps sealed into transaction plans.",
    /// Sealed plan bytes `[mem, file]`, rendered `storage=` labelled
    counter xact_plan_bytes_by_storage: [u64; 2] ["storage" = ["mem", "file"]] =
        "Sealed transaction-plan bytes by final backing.",
    counter xact_plan_failures_by_reason: [u64; 12] ["reason" = PLAN_FAILURE_REASONS] =
        "Failures during commit planning or deferred encoding.",
    counter raw_stash_bytes_by_storage: [u64; 2] ["storage" = ["mem", "spill"]] =
        "Cumulative raw-stash payload bytes by first landing.",
    counter raw_decode_rows_by_op: [u64; 7] ["op" = HEAP_OP_LABELS] =
        "Rows fanned out of decoded raw records.",
    counter backfill_backup_rows_total: u64 = "Tuples decoded by table backfill backup walks, including TOAST chunks and rows awaiting visibility checks. Cumulative across passes.",
    counter backfill_backup_bytes_total: u64 = "Backup body bytes handed to table backfill page walks, excluding skipped files. Cumulative across passes.",
    counter backfill_copy_rows_total: u64 = "Rows decoded from source COPY for table backfills.",
    counter backfill_copy_bytes_total: u64 = "Field payload bytes decoded from source COPY, excluding binary framing.",
    counter emitter_rows_total: u64 = "Rows the CH emitter has handed to send_data.",
    counter emitter_blocks_total: u64 = "Native blocks the CH emitter has written.",
    counter emitter_xacts_total: u64 = "Xacts the CH emitter has drained.",
    counter emitter_unsupported_relations: u64 =
        "Tuples skipped because the source relation has no mapping in --ch-config.",
    counter emitter_deletes_discarded: u64 =
        "DELETE rows dropped because is_deleted = false leaves no marker column.",
    counter emitter_retries_attempted_total: u64 =
        "Failed ClickHouse operations retried, one per failing operation rather than per attempt.",
    counter emitter_reconnects_total: u64 =
        "ClickHouse client dials after the first, from retries and live endpoint or compression changes.",
    gauge pump_queue_depth: u64 =
        "Records buffered between WAL pump and queueing worker, including records processed only for their positions.",
    counter queue_records_out_total: u64 =
        "Records the queueing/reorder worker has dequeued and dispatched. rate() is the worker's throughput; with pump_queue_depth it tells deep-and-draining from deep-and-stalled.",
    counter queue_jobs_out_total: u64 =
        "DecodeJobs the queueing worker shipped to the decode pool. queue_jobs_out - decode_jobs_in is the worker->pool channel depth.",
    counter decode_jobs_in_total: u64 =
        "DecodeJobs the decode pool has pulled. Pinned at queue_jobs_out ⇒ pool idle; the gap at the channel cap ⇒ the pool is the limiter.",
    counter decode_rows_out_total: u64 =
        "Rows the decode pool routed to the insertbatch builder. decode_rows_out - insertbatch_rows_in is the pool->builder channel depth.",
    counter insertbatch_rows_in_total: u64 =
        "Rows the insertbatch builder accepted before sealing into InsertBatches.",
    counter insertbatch_batches_out_total: u64 =
        "InsertBatches the builder sealed and pushed to the inserter pool.",
    counter inserter_batches_in_total: u64 =
        "InsertBatches an inserter finished draining to ClickHouse. insertbatch_batches_out - inserter_batches_in is the live backlog; their rates show inserter-pool saturation.",
    counter inserter_ch_seconds_total: f64 =
        "Cumulative inserter time inside the ClickHouse INSERT round trip. Against inserter_pool_size x uptime this is CH-side utilization.",
    counter resident_seal_seconds_total: f64 =
        "Cumulative resolver time serializing and compressing sealed Native blocks.",
    counter resident_raw_bytes_total: u64 =
        "Serialized Native block bytes sealed for insertion, before resident compression.",
    counter resident_stored_bytes_total: u64 =
        "Bytes allocated for those sealed blocks while awaiting insertion, including growth slack.",
    counter oracle_resolve_seconds_total: f64 =
        "Cumulative resolver time inside the oracle round trip. Overlaps inserter_ch_seconds_total, so the larger of the two is the tail's limiter.",
    counter process_cpu_seconds_total: f64 =
        "Total user+system CPU seconds consumed by the walshadow process.",
    gauge process_resident_memory_bytes: u64 = "Resident set size of the walshadow process (VmRSS).",
    gauge process_threads: u64 = "OS threads in walshadow, including async and blocking workers.",
    counter oracle_local_columns_total: u64 =
        "Oracle-routed columns the daemon built itself: already-rendered cells against a String target, which PG would hand straight back.",
    counter oracle_blocks_total: u64 =
        "Partial Native blocks the walshadow extension returned and the daemon validated.",
    counter oracle_rows_total: u64 = "Rows carried by those blocks.",
    counter oracle_cells_total: u64 = "Source cells sent for conversion, rows times oracle columns.",
    counter oracle_conversion_errors_total: u64 =
        "Requests the extension failed on one PG Datum it could not convert.",
    counter oracle_errors_total: u64 = "Oracle request, transport, or response-validation failures.",
    counter uptime_seconds: u64 = "Seconds since the daemon began its status loop.",
    gauge process_start_time_seconds: u64 = "Unix time the walshadow process started.",
    gauge bootstrap_attempt: u32 =
        "Which attempt the running initial load is; above 1 means an incomplete one was discarded and re-extracted.",
    counter archive_wal_segments_total: u64 =
        "WAL segments replayed out of the backup archive because the source could not serve the resume point.",
    counter archive_fetch_seconds_total: f64 =
        "Summed archive fetch durations, including download, decompression and local staging; overlapping fetches add.",
    counter archive_wait_seconds_total: f64 =
        "Pump time awaiting next prefetched WAL segment, including waits spanning status ticks.",
    counter archive_replay_seconds_total: f64 =
        "Time filtering and dispatching archived WAL, including downstream backpressure.",
    gauge archive_restore_active: u64 =
        "1 while consuming prefetched archive WAL through the normal pump.",
    gauge source_mode: [u64; SourceMode::COUNT] ["mode" = SourceMode::LABELS] =
        "1 for what the daemon is doing, 0 for the rest: initial_load while the bootstrap builds ClickHouse from a backup, then the pump's state: streaming from the source, catching up from the archive, reconnecting (the first connect at start included), crossing timelines (waiting at the switch included), or paused by an operator. paused outranks archive and crossing.",
    counter source_endpoint_swaps_total: u64 =
        "Source feeds swapped onto a reloaded `[source]` endpoint or slot.",
    counter source_endpoint_swap_failures_total: u64 =
        "Swap attempts refused or unreachable (identity proof, connect, START_REPLICATION, missing slot).",
    gauge source_endpoint_swap_pending: u64 =
        "1 while config names a source endpoint or slot the pump has not reached yet.",
    gauge source_timeline: u32 = "Source WAL timeline the pump is reading.",
    gauge floor_timeline: u32 = "Timeline owning the durable floor, which restart resumes on.",
    counter timeline_switches_total: u64 = "Source timeline crossings completed.",
    /// Crossings refused, rendered `reason=` labelled; order matches
    /// [`SWITCH_FAILURE_REASONS`]
    counter timeline_switch_failures_by_reason: [u64; SWITCH_FAILURE_REASONS.len()]
        ["reason" = SWITCH_FAILURE_REASONS] =
        "Crossings refused; the stream stays on the ancestor.",
    counter timeline_prefix_bytes_verified_total: u64 =
        "Descendant bytes compared against the retained ancestor fork prefix.",
    counter timeline_transition_seconds_total: f64 = "Seconds spent inside timeline crossings.",
    gauge shadow_served_timeline: u32 = "Timeline the shadow-facing walsender advertises.",
    /// Branch the shadow is replaying, which is how a shadow that followed the
    /// chain reads differently from one that merely survived
    gauge shadow_replay_timeline: u32 = "Timeline the shadow is replaying.",
    /// `source_received_lsn - min_apply_lsn` across active shadow walreceivers.
    /// Holds its last value while no apply LSN is known (before the first
    /// walreceiver status after a daemon start).
    /// Caller saturates to 0 when shadow is ahead; passes `source_received_lsn`
    /// when none connected (disconnect = max lag)
    gauge shadow_apply_lag_bytes: u64 =
        "Bytes between source_received_lsn and the min apply LSN reported by active shadow walreceivers.",
    /// `shadow_apply_lag_bytes` / rolling 30s WAL byte-rate estimate.
    /// `f64::INFINITY` (renders `+Inf`) when rate is 0
    gauge shadow_apply_lag_seconds: f64 =
        "Estimated seconds shadow trails source, by source byte rate over last 30s.",
    gauge shadow_replay_stalled_seconds: f64 =
        "Seconds shadow replay has not advanced while more than a page of WAL waits for it, 0 otherwise. Counts within one shadow postmaster run.",
    gauge shadow_stream_active_connections: u64 =
        "Currently-attached walreceiver connections to walshadow's walsender.",
    counter shadow_stream_sockets_by_event: [u64; SocketEvent::COUNT]
        ["event" = SocketEvent::LABELS] =
        "Walsender socket lifecycle events: accepted (entered the handshake, START_REPLICATION or not), closed_slow_client (counted when the send queue cap is hit, before the socket itself is torn down), closed_by_client (EOF, Terminate or CopyDone), closed_error (handshake, I/O, protocol failure or refused START_REPLICATION). accepted minus the closed events is sockets alive.",
    counter catalog_boundary_holds_total: u64 =
        "Publication holds released at catalog-mutating commit boundaries.",
    counter catalog_boundary_hold_failures_total: u64 =
        "Catalog-boundary holds interrupted by decoder worker failure.",
    counter catalog_boundary_hold_seconds_total: f64 =
        "Cumulative seconds the pump parked in released catalog-boundary holds.",
}

/// `TimestampTz` (microseconds since 2000-01-01) as Unix seconds
fn unix_seconds(pg_us: i64) -> f64 {
    pg_us.saturating_add(walrus::pg::replication::PG_EPOCH_USEC) as f64 / 1e6
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SkippedRel {
    pub database: String,
    pub rel_node: String,
    pub op: &'static str,
    pub reason: &'static str,
    pub records: u64,
}

/// Declares [`DbSeries`] and the families a scrape renders off it, one
/// `database=` labelled sample per followed database. Same field syntax as
/// [`snapshot!`]; a `["key" = LABELS]` array carries its own label beside the
/// database's
macro_rules! db_snapshot {
    (
        custom { $($(#[doc = $custom_doc:literal])* $custom:ident: $custom_ty:ty,)* }
        $(
            $(#[doc = $doc:literal])*
            $kind:ident $field:ident: $ty:ty $([$key:literal = $labels:expr])? = $help:literal,
        )*
    ) => {
        /// One source database's share of the work: its bridge sockets,
        /// descriptor log, catalog capture and config overlay. Values are
        /// that database's own, never a cluster total
        #[derive(Debug, Default, Clone)]
        pub struct DbSeries {
            /// `database=` label value, from `[source] databases`
            pub database: String,
            $($(#[doc = $custom_doc])* pub $custom: $custom_ty,)*
            $(
                #[doc = $help]
                $(#[doc = $doc])*
                pub $field: $ty,
            )*
        }

        fn encode_db_fields(dbs: &[DbSeries], enc: &mut DescriptorEncoder<'_>) -> fmt::Result {
            $(encode_db_metric!(
                enc,
                dbs,
                $kind,
                concat!("walshadow_", stringify!($field)),
                $help,
                $field
                $(, $key, $labels)?
            );)*
            Ok(())
        }
    };
}

db_snapshot! {
    custom {
        /// This database's `initial_load` backfills recorded in the ledger
        /// but not yet complete. Only `ctl status` reads it; the scrape
        /// renders the `mode=` split beside it
        config_backfills_pending: u64,
        /// Bridge round-trip wall time per request and op, lock wait
        /// included, rendered `walshadow_request_duration_seconds{target="bridge",op}`
        request_duration_seconds: [HistogramSnapshot; OP_COUNT],
    }

    gauge bridge_up: u64 =
        "1 while the pgext bridge worker answered the last request over its socket.",
    /// Per-op, rendered `op=` labelled; order matches
    /// [`OP_LABELS`].
    counter bridge_requests_by_op: [u64; OP_COUNT] ["op" = OP_LABELS] =
        "Requests sent to the pgext bridge worker.",
    counter bridge_errors_by_op: [u64; OP_COUNT] ["op" = OP_LABELS] =
        "Bridge requests that failed, transport or worker-side.",
    counter bridge_request_seconds_by_op: [f64; OP_COUNT] ["op" = OP_LABELS] =
        "Wall time spent in bridge round trips.",
    /// Queued behind another caller on the single bridge socket
    counter bridge_lock_wait_seconds_by_op: [f64; OP_COUNT] ["op" = OP_LABELS] =
        "Wall time bridge callers spent queued for the socket. Against bridge_service_seconds this says whether the worker or the funnel in front of it is the limiter.",
    /// Wire time with the socket held
    counter bridge_service_seconds_by_op: [f64; OP_COUNT] ["op" = OP_LABELS] =
        "Wall time on the wire with the bridge socket held: worker conversion plus transfer.",
    counter bridge_request_bytes_by_op: [u64; OP_COUNT] ["op" = OP_LABELS] =
        "Request frame bytes written to the bridge socket.",
    counter bridge_response_bytes_by_op: [u64; OP_COUNT] ["op" = OP_LABELS] =
        "Response frame bytes read back off the bridge socket.",
    counter bridge_reconnects_total: u64 =
        "Bridge sockets redialled after a worker exit or transport error.",
    counter bridge_scan_rows_total: u64 = "Catalog rows the bridge's overlay scans returned.",
    counter bridge_scan_subtrans_mismatch_total: u64 =
        "Overlay tuples whose writer did not resolve to the requested top xid; trusted as ours only on rel-scoped catalogs.",
    counter bridge_scan_replay_moved_total: u64 =
        "Bridge scans that found shadow replay off the position their read pinned; committed reads answer these off SQL instead.",
    counter bridge_native_bytes_total: u64 =
        "Native block bytes the bridge returned for ENCODE_NATIVE requests.",
    counter desc_capture_sql_total: u64 = "Catalog boundaries captured via shadow SQL fan-out.",
    counter desc_capture_log_replay_total: u64 =
        "Catalog boundaries replayed from stored descriptor-log batches.",
    counter desc_capture_skipped_covered_total: u64 =
        "Boundaries at or below the seed's covered_through, skipped.",
    counter desc_capture_all_total: u64 =
        "Capture-all boundaries (whole-relcache inval / pg_namespace write).",
    counter desc_capture_rels_total: u64 = "Descriptors fetched across SQL captures.",
    counter desc_capture_seconds_total: f64 =
        "Cumulative seconds inside descriptor capture (within the boundary hold).",
    counter desc_events_added_total: u64 = "Added schema events produced by descriptor capture.",
    counter desc_events_changed_total: u64 = "Changed schema events produced by descriptor capture.",
    counter desc_events_dropped_total: u64 = "Dropped schema events produced by descriptor capture.",
    counter pending_captures_total: u64 =
        "Command boundaries read into the pending catalog timeline.",
    counter pending_rels_total: u64 = "Descriptors read across command boundaries.",
    counter pending_skipped_total: u64 =
        "Command boundaries left unread because WAL showed no row needs them.",
    counter pending_holds_total: u64 = "Publication holds taken for a command boundary.",
    counter pending_hold_seconds_total: f64 =
        "Cumulative seconds the pump parked in command-boundary holds.",
    counter pending_entries_promoted_total: u64 =
        "Pending slots folded into a commit's descriptor-log batch.",
    counter pending_entries_dropped_abort_total: u64 =
        "Pending slots dropped with an aborted transaction tree.",
    counter pending_degraded_by_reason: [u64; DegradeReason::ALL.len()]
        ["reason" = DegradeReason::ALL.map(|reason| reason.label())] =
        "Transactions with missed catalog reads, grouped by reason for the first miss.",
    gauge desc_log_entries: u64 = "Descriptor-log index entries resident.",
    gauge desc_log_tail_bytes: u64 = "Descriptor-log tail bytes since last checkpoint.",
    gauge desc_log_batches: u64 = "Descriptor-log batches resident.",
    counter desc_log_gc_total: u64 = "Descriptor-log checkpoint compactions.",
    counter desc_log_gc_dropped_entries_total: u64 = "Entries dropped by descriptor-log GC.",
    counter desc_lookups_present_total: u64 = "Descriptor lookups answered Present.",
    counter desc_lookups_dropped_total: u64 = "Descriptor lookups answered Dropped.",
    counter desc_lookups_retired_total: u64 =
        "Descriptor lookups answered Retired (rotated-away filenode).",
    counter desc_lookups_ambiguous_total: u64 =
        "Descriptor lookups landing in an ambiguity interval.",
    counter descriptor_ambiguous_total: u64 =
        "Ambiguity intervals published at capture for unproven in-place changes.",
    counter desc_lookups_not_covered_total: u64 = "Descriptor lookups answered NotCovered.",
    counter desc_lookups_foreign_db_total: u64 =
        "Descriptor lookups on a foreign database's filenode.",
    gauge config_pending_decl_rels: u64 =
        "Forward-declared per-table opt-ins awaiting their CREATE TABLE.",
    /// Cumulative `replicate=true` materialisations / `replicate=false`
    /// exclusions applied via the config overlay.
    counter config_replicate_opt_in_total: u64 =
        "Total config_table.replicate=true materialisations applied.",
    counter config_replicate_opt_out_total: u64 =
        "Total config_table.replicate=false / removals applied.",
    gauge config_backfills_pending_by_mode: [u64; 3] ["mode" = BACKFILL_MODES] =
        "initial_load backfills recorded in the ledger but not yet complete.",
}

pub const STATE_DETAIL_MAX_CHARS: usize = 200;

#[derive(Debug)]
struct StateTrack {
    mode: [u64; SourceMode::COUNT],
    since: Instant,
    reason: &'static str,
    detail: String,
    started: Instant,
    started_unix: u64,
}

impl Default for StateTrack {
    fn default() -> Self {
        let now = Instant::now();
        Self {
            mode: SourceMode::Starting.one_hot(),
            since: now,
            reason: "",
            detail: String::new(),
            started: now,
            started_unix: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_secs()),
        }
    }
}

impl StateTrack {
    fn observe(&mut self, mode: [u64; SourceMode::COUNT]) {
        if mode != [0; SourceMode::COUNT] && self.mode != mode {
            self.mode = mode;
            self.since = Instant::now();
            self.reason = "";
            self.detail.clear();
        }
    }

    fn reason(&self) -> &'static str {
        if self.reason.is_empty() && self.mode == SourceMode::Reconnecting.one_hot() {
            "source_unreachable"
        } else {
            self.reason
        }
    }
}

pub fn sanitize_state_detail(text: &str) -> String {
    let words = text.split_whitespace().map(|word| {
        let word = if let Some(scheme) = word.find("://")
            && let Some(user_end) = word[scheme..].rfind('@')
        {
            format!("{}://***{}", &word[..scheme], &word[scheme + user_end..])
        } else {
            word.to_owned()
        };
        if let Some(at) = word.to_ascii_lowercase().find("password=") {
            format!("{}password=***", &word[..at])
        } else {
            word
        }
    });
    let line = words.collect::<Vec<_>>().join(" ");
    line.chars().take(STATE_DETAIL_MAX_CHARS).collect()
}

#[derive(Debug, Clone, Default)]
pub struct MetricsRegistry {
    inner: Arc<RwLock<MetricsSnapshot>>,
    stages: Arc<Stages>,
    log_events: LogEvents,
    state: Arc<std::sync::Mutex<StateTrack>>,
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Stage timings this registry reports
    pub fn stages(&self) -> Arc<Stages> {
        self.stages.clone()
    }

    /// Tracing layer feeding this registry's log event counts
    pub fn log_events(&self) -> LogEvents {
        self.log_events.clone()
    }

    /// Single writer (status-line loop), so the write lock is uncontended.
    pub async fn set(&self, mut snap: MetricsSnapshot) {
        let mut inner = self.inner.write().await;
        if snap.source_mode == [0; SourceMode::COUNT] {
            snap.source_mode = inner.source_mode;
        }
        self.track().observe(snap.source_mode);
        *inner = snap;
    }

    pub async fn update(&self, edit: impl FnOnce(&mut MetricsSnapshot)) {
        let mut inner = self.inner.write().await;
        edit(&mut inner);
        self.track().observe(inner.source_mode);
    }

    pub fn set_state_reason(&self, reason: &'static str, detail: &str) {
        let mut track = self.track();
        track.reason = reason;
        track.detail = sanitize_state_detail(detail);
    }

    pub async fn snapshot(&self) -> MetricsSnapshot {
        let mut snap = self.inner.read().await.clone();
        let track = self.track();
        snap.source_mode = track.mode;
        snap.state_secs = track.since.elapsed().as_secs();
        snap.state_reason = track.reason();
        snap.state_detail = track.detail.clone();
        snap.process_uptime_seconds = track.started.elapsed().as_secs();
        snap.process_start_time_seconds = track.started_unix;
        snap
    }

    fn track(&self) -> std::sync::MutexGuard<'_, StateTrack> {
        self.state.lock().expect("state track poisoned")
    }
}

/// Rolling 30s ring of `(timestamp, source_received_lsn)` samples, deriving a
/// coarse WAL byte-rate for `shadow_apply_lag_seconds`.
#[derive(Debug)]
pub struct RateEstimator {
    window: Duration,
    samples: VecDeque<(Instant, u64)>,
}

impl RateEstimator {
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            samples: VecDeque::new(),
        }
    }

    /// Push a sample, prune entries older than `window`.
    pub fn observe(&mut self, now: Instant, received_lsn: u64) {
        self.samples.push_back((now, received_lsn));
        let cutoff = now.checked_sub(self.window);
        while let Some(&(t, _)) = self.samples.front()
            && cutoff.is_some_and(|c| t < c)
            && self.samples.len() > 1
        {
            self.samples.pop_front();
        }
    }

    /// Bytes-per-second across the ring. `None` if < 2 samples or zero elapsed.
    pub fn rate(&self) -> Option<f64> {
        let (front_t, front_lsn) = *self.samples.front()?;
        let (back_t, back_lsn) = *self.samples.back()?;
        let elapsed = back_t.saturating_duration_since(front_t).as_secs_f64();
        if elapsed <= 0.0 {
            return None;
        }
        let delta = back_lsn.saturating_sub(front_lsn);
        if delta == 0 {
            return None;
        }
        Some(delta as f64 / elapsed)
    }

    /// Lag bytes → seconds against current rate. `0.0` for zero lag,
    /// `INFINITY` for unknown rate.
    pub fn seconds_for(&self, lag_bytes: u64) -> f64 {
        if lag_bytes == 0 {
            return 0.0;
        }
        match self.rate() {
            Some(r) if r > 0.0 => lag_bytes as f64 / r,
            _ => f64::INFINITY,
        }
    }
}

impl Default for RateEstimator {
    fn default() -> Self {
        Self::new(Duration::from_secs(30))
    }
}

/// `reason=` label order of `MetricsSnapshot::xact_plan_failures_by_reason`,
/// matching [`crate::emit::pipeline::planner::drain_reason`]
const PLAN_FAILURE_REASONS: [&str; 12] = [
    "spool",
    "fail_closed_image_only",
    "fail_closed_malformed",
    "fail_closed_unsupported_op",
    "stash_ambiguous",
    "incomplete_toast",
    "missing_stash_resolution",
    "detoast",
    "partial_update",
    "view",
    "encode",
    "drain",
];

pub fn source_server_wal_end(wal_end: Option<u64>) -> Option<u64> {
    wal_end.filter(|&end| end != 0)
}

/// `mode=` label order of [`DbSeries::config_backfills_pending_by_mode`]
const BACKFILL_MODES: [&str; 3] = ["copy", "base_backup", "object_store"];

/// `kind=`/`op=` grid over [`HEAP_OP_LABELS`]
fn counter_kind_op(
    enc: &mut DescriptorEncoder<'_>,
    name: &str,
    help: &str,
    kinds: [&str; 2],
    grid: &[[u64; 7]; 2],
) -> fmt::Result {
    let mut family = declare(enc, name, help, MetricType::Counter)?;
    for (kind, ops) in kinds.into_iter().zip(grid) {
        for (op, value) in HEAP_OP_LABELS.into_iter().zip(ops) {
            family
                .encode_family(&[("kind", kind), ("op", op)])?
                .encode_counter::<NoLabelSet, _, u64>(value, None)?;
        }
    }
    Ok(())
}

/// `database=`/`key=` grid, one row of `(label, value)` pairs per database
fn counter_grid<'a, V, I>(
    enc: &mut DescriptorEncoder<'_>,
    name: &str,
    help: &str,
    key: &str,
    rows: impl IntoIterator<Item = (&'a str, I)>,
) -> fmt::Result
where
    V: EncodeCounterValue,
    I: IntoIterator<Item = (&'a str, V)>,
{
    let mut family = declare(enc, name, help, MetricType::Counter)?;
    for (database, series) in rows {
        for (label, value) in series {
            family
                .encode_family(&[("database", database), (key, label)])?
                .encode_counter::<NoLabelSet, _, u64>(&value, None)?;
        }
    }
    Ok(())
}

fn gauge_grid<'a, V, I>(
    enc: &mut DescriptorEncoder<'_>,
    name: &str,
    help: &str,
    key: &str,
    rows: impl IntoIterator<Item = (&'a str, I)>,
) -> fmt::Result
where
    V: EncodeGaugeValue,
    I: IntoIterator<Item = (&'a str, V)>,
{
    let mut family = declare(enc, name, help, MetricType::Gauge)?;
    for (database, series) in rows {
        for (label, value) in series {
            family
                .encode_family(&[("database", database), (key, label)])?
                .encode_gauge(&value)?;
        }
    }
    Ok(())
}

/// Snapshot owned for the length of a scrape, so encoding runs without the
/// registry lock
#[derive(Debug)]
struct SnapshotCollector(MetricsSnapshot);

impl Collector for SnapshotCollector {
    fn encode(&self, mut enc: DescriptorEncoder) -> fmt::Result {
        encode_snapshot(&self.0, &mut enc)
    }
}

/// `snapshot!`-declared families, then the `custom` ones
fn encode_snapshot(snap: &MetricsSnapshot, enc: &mut DescriptorEncoder<'_>) -> fmt::Result {
    encode_fields(snap, enc)?;

    counter_pairs(
        enc,
        "walshadow_cells_inserted",
        "Cells inserted per ClickHouse column type, split by whether the shadow oracle encoded them.",
        ["type", "encoding"],
        snap.cells_inserted_by_type
            .iter()
            .map(|(ty, encoding, n)| ([ty.as_str(), *encoding], *n)),
    )?;

    counter_pairs(
        enc,
        "walshadow_table_rows_inserted",
        "Rows inserted per source table, initial load and CDC alike.",
        ["database", "table"],
        snap.rows_inserted_by_table
            .iter()
            .map(|(database, table, n)| ([database.as_str(), table.as_str()], *n)),
    )?;

    counter_pairs(
        enc,
        "walshadow_decoder_skipped_records",
        "Records skipped by the decoder or dropped by the filter, by relfilenode, op and reason. Heaviest series only.",
        ["database", "rel_node", "op", "reason"],
        snap.skipped_records_by_rel.iter().map(|r| {
            (
                [r.database.as_str(), r.rel_node.as_str(), r.op, r.reason],
                r.records,
            )
        }),
    )?;

    gauge(
        enc,
        "walshadow_crossing_wedged",
        "1 while a crossing is parked on a refusal only an operator can clear.",
        u64::from(!snap.crossing_blocked_on.is_empty()),
    )?;

    gauge(
        enc,
        "walshadow_fail_closed",
        "1 once the daemon stopped on a deterministic fail-closed verdict that only an operator can clear; a restart refuses until the spill-dir marker is cleared.",
        u64::from(snap.fail_closed.is_some()),
    )?;
    if let Some(v) = &snap.fail_closed {
        declare(
            enc,
            "walshadow_fail_closed_info",
            "Reason label and commit LSN of the fail-closed verdict.",
            MetricType::Gauge,
        )?
        .encode_family(&[
            ("reason", v.reason.as_str()),
            ("lsn", v.lsn_text().as_str()),
        ])?
        .encode_gauge(&1u64)?;
    }

    let worker_rows = snap
        .worker_seconds
        .iter()
        .map(|(worker, state, secs)| ([*worker, state.label()], *secs));
    let error_rows = ErrorKind::ALL
        .into_iter()
        .map(|e| (e.pair(), snap.errors[e.index()]));
    counter_pairs(
        enc,
        "walshadow_errors_total",
        "Failures by component and kind. source: one per lost or refused stream, wal_removed is SQLSTATE 58P01 (the source recycled WAL walshadow still needed, counted once per outage whether the stream or a redial reports it), disconnect an I/O failure, peer close or receive timeout, walsender_exit a clean end of stream, other anything else. Other redial failures during an outage are not counted.",
        ["component", "kind"],
        error_rows,
    )?;

    let wal_flows = WalFlow::ALL
        .into_iter()
        .map(|f| (f.label(), snap.wal_bytes[f.index()]));
    counter_series(
        enc,
        "walshadow_wal_bytes_total",
        "Postgres data moved, by flow. walsender_backfill is WAL replayed from the retained wire buffer to a reconnecting shadow walreceiver.",
        "flow",
        wal_flows,
    )?;

    let buffers = Buffer::ALL
        .into_iter()
        .map(|b| (b.label(), snap.buffer_bytes[b.index()]));
    gauge_series(
        enc,
        "walshadow_buffer_bytes",
        "Data held right now, by buffer. walsender_send_queue is the largest unsent walsender queue across connections with the reconnect backfill left out, read against the slow-client cap. insert_output is every insert tail's output pool: queued column slabs, sealed blocks awaiting acknowledgement, and seal workspace. batcher_open is allocated column slab bytes in batches still open for more rows.",
        "buffer",
        buffers,
    )?;

    counter_pairs(
        enc,
        "walshadow_worker_seconds_total",
        "Wall time of each serial worker by state: busy is doing its own work, idle is waiting for input, blocked_in is waiting on a result it already requested (the queue's decode job, the pump's catalog boundary hold), blocked_out is waiting to hand work downstream or for downstream memory budget. For pump and queue the states are disjoint and sum to about 1 s/s; busy near 1 s/s names the bottleneck. Time is credited when a span ends, so a stall longer than the scrape interval reads 0 and then one burst. The oracle resolver pool between batcher and inserter has no row: batcher blocked_out with idle inserters points at it. batcher is summed over every running tail (one live, more during a bootstrap or backfill). inserter is summed over the pool and its busy includes the ClickHouse round trip, failed attempts included. backup_tap and backup_walk run once per backup part in parallel, and backup_tap busy includes its wait on backup_walk.",
        ["worker", "state"],
        worker_rows,
    )?;

    let positions = [
        (
            Position::SourceHead,
            snap.source_server_wal_end_lsn.unwrap_or(0),
        ),
        (Position::Received, snap.source_received_lsn.get()),
        (Position::Filter, snap.filter_lsn.get()),
        (Position::DecoderCommit, snap.decoder_commit_lsn.get()),
        (Position::Ack, snap.emitter_ack_lsn.get()),
        (Position::ShadowReplay, snap.shadow_replay_lsn.get()),
        (Position::Floor, snap.floor_lsn.get()),
        (Position::PauseConsumed, snap.pause_consumed_lsn),
        (Position::PauseReceived, snap.pause_received_lsn),
        (
            Position::PromotionTargetReplay,
            snap.promotion_target_replay_lsn,
        ),
        (
            Position::PromotionTargetReceive,
            snap.promotion_target_receive_lsn,
        ),
        (Position::TimelineSwitch, snap.timeline_switch_lsn),
        (
            Position::CatalogBoundaryStalled,
            snap.catalog_boundary_stalled_lsn,
        ),
    ];
    let known_positions = positions
        .into_iter()
        .filter(|(_, lsn)| *lsn != 0)
        .map(|(at, lsn)| (at.label(), lsn));
    gauge_series(
        enc,
        "walshadow_position_lsn",
        "WAL byte positions, all published in one status tick so any two subtract without scrape skew. source_head is the newest server_wal_end heard on the source socket (present only while walshadow_source_mode is streaming: archive catch-up, reconnects, pauses and timeline crossings leave it out, and so does a fresh connection until its first message; after a pause or crossing on the same connection it holds the previous head until the next message); received the source head floored at the filter dispatch frontier; filter the last dispatched filtered byte; decoder_commit the highest commit drained; ack the ClickHouse watermark; shadow_replay the shadow Postgres replay position; floor the durable resume floor. pause_consumed and pause_received are the frontiers frozen by a pause, promotion_target_replay and promotion_target_receive the target's positions read while paused, timeline_switch the fork of the last crossing, catalog_boundary_stalled the replay target of a catalog boundary the shadow has not reached. A member is absent while its position is unknown (0).",
        "at",
        known_positions,
    )?;

    let commit_clocks = [
        (
            CommitPoint::Source,
            snap.source_last_commit_timestamp_seconds,
        ),
        (CommitPoint::Ack, snap.emitter_ack_commit_timestamp_seconds),
    ];
    let known_clocks = commit_clocks
        .into_iter()
        .filter_map(|(at, ts)| ts.map(|pg_us| (at.label(), unix_seconds(pg_us))));
    gauge_series(
        enc,
        "walshadow_commit_timestamp_seconds",
        "Commit time in Unix seconds of the newest transaction at each point: source is the newest commit record the pump has read off the source, ack the newest transaction ClickHouse has acked. source minus ack is how far ClickHouse is behind what the pump has read, correct on an idle source but blind to WAL the pump has yet to read; time() minus ack covers that too and also counts source idleness. A member is absent until its first commit.",
        "at",
        known_clocks,
    )?;

    let mut records = declare(
        enc,
        "walshadow_filter_records_total",
        "Records observed by the filter, labeled by rmgr + route.",
        MetricType::Counter,
    )?;
    for ((rm, route), n) in &snap.records_by_rm_route {
        records
            .encode_family(&[("rmgr", rm.as_str()), ("route", *route)])?
            .encode_counter::<NoLabelSet, _, u64>(n, None)?;
    }

    counter_kind_op(
        enc,
        "walshadow_raw_stash_records_total",
        "Records stashed raw for commit-time resolution.",
        ["dirty", "marker"],
        &snap.raw_stash_records_by_kind_op,
    )?;
    counter_kind_op(
        enc,
        "walshadow_raw_decode_records_total",
        "Stashed records decoded at commit resolution.",
        ["toast", "ordinary"],
        &snap.raw_decode_records_by_kind_op,
    )?;

    // Label preserves 64-bit identifier beyond float64 precision
    declare(
        enc,
        "walshadow_source_info",
        "Source cluster the pump is reading.",
        MetricType::Gauge,
    )?
    .encode_family(&[("system_id", snap.source_system_id)])?
    .encode_gauge(&1u64)?;

    encode_db_fields(&snap.by_database, enc)?;

    let mut durations = declare(
        enc,
        "walshadow_request_duration_seconds",
        "Round-trip wall time of requests to an external service, by target and op. bridge is the pgext bridge worker over its socket, lock wait included; it gives the quantiles the per-op seconds and request counters can only average.",
        MetricType::Histogram,
    )?;
    for db in &snap.by_database {
        let database = db.database.as_str();
        for (op, value) in OP_LABELS.iter().zip(&db.request_duration_seconds) {
            let labels = [("database", database), ("target", "bridge"), ("op", *op)];
            let mut series = durations.encode_family(&labels)?;
            let buckets = value.encoded_buckets();
            series.encode_histogram::<NoLabelSet>(value.sum, value.count, buckets, None)?;
        }
    }
    Ok(())
}

/// Snapshot families, stage timings, log counts, then the OpenMetrics `# EOF` marker
pub fn render(snap: MetricsSnapshot, stages: Arc<Stages>, log_events: LogEvents) -> String {
    let mut registry = Registry::default();
    registry.register_collector(Box::new(SnapshotCollector(snap)));
    registry.register_collector(Box::new(StageCollector(stages)));
    registry.register_collector(Box::new(log_events));
    let mut out = String::with_capacity(16 << 10);
    text::encode(&mut out, &registry).expect("String write cannot fail");
    out
}

/// Returns the bound address (resolves `:0` ephemeral ports) and join handle.
/// Task runs until `listener.accept` errors or the runtime tears down.
pub async fn serve(
    addr: SocketAddr,
    registry: MetricsRegistry,
) -> Result<(SocketAddr, AbortOnDropHandle<()>), MetricsError> {
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| MetricsError::Bind {
            addr: addr.to_string(),
            source: e,
        })?;
    let local = listener.local_addr()?;
    Ok((local, accept_loop(listener, registry)))
}

/// Serve every accepted client until `accept` errors
fn accept_loop(listener: TcpListener, registry: MetricsRegistry) -> AbortOnDropHandle<()> {
    task_scope::spawn(async move {
        let mut clients = JoinSet::new();
        loop {
            while clients.try_join_next().is_some() {}
            let (mut socket, _peer) = match listener.accept().await {
                Ok(p) => p,
                Err(e) => {
                    tracing::warn!(
                        target: "walshadow::metrics",
                        error = %e,
                        "accept failed; metrics server exiting",
                    );
                    return;
                }
            };
            let reg = registry.clone();
            clients.spawn(async move {
                if let Err(e) = handle_client(&mut socket, &reg).await {
                    tracing::debug!(
                        target: "walshadow::metrics",
                        error = %e,
                        "metrics client errored",
                    );
                }
                let _ = socket.shutdown().await;
            });
        }
    })
}

async fn handle_client(
    socket: &mut tokio::net::TcpStream,
    registry: &MetricsRegistry,
) -> io::Result<()> {
    // Don't parse the request; serve the same body for any path, so even
    // `curl http://host:port/` works
    let mut buf = [0u8; 1024];
    let n = socket.read(&mut buf).await?;
    let _ = n;
    let body = render(
        registry.snapshot().await,
        registry.stages(),
        registry.log_events.clone(),
    );
    let resp = format!(
        "HTTP/1.0 200 OK\r\n\
         Content-Type: application/openmetrics-text; version=1.0.0; charset=utf-8\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {body}",
        body.len()
    );
    socket.write_all(resp.as_bytes()).await?;
    socket.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(snap: MetricsSnapshot) -> String {
        super::render(snap, Arc::default(), LogEvents::default())
    }
    use crate::atomic_stats::Histogram;

    /// Every family encodes through `?`, so a writer that gives out partway
    /// has to surface as an error rather than a panic or a truncated scrape
    #[test]
    fn encode_propagates_a_failing_writer_at_every_family() {
        struct FailAfter {
            writes: usize,
            out: String,
        }
        impl fmt::Write for FailAfter {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                if self.writes == 0 {
                    return Err(fmt::Error);
                }
                self.writes -= 1;
                self.out.push_str(s);
                Ok(())
            }
        }

        // Encoder buffers small writes; a label past its buffer reaches the
        // writer inside its own family
        let huge = "x".repeat(1 << 16);
        let mut snap = MetricsSnapshot {
            crossing_blocked_on: "slot_missing",
            source_endpoint_swap_blocked_on: "slot_missing",
            promotion_blocked_on: "not_paused",
            unmapped_rows_by_table: vec![("app".into(), "public.noise".into(), 5)],
            rows_inserted_by_table: vec![("app".into(), huge.clone(), 9)],
            cells_inserted_by_type: vec![(huge.clone(), "local", 9)],
            skipped_records_by_rel: vec![SkippedRel {
                database: "app".into(),
                rel_node: huge,
                op: "update",
                reason: "not_covered",
                records: 3,
            }],
            by_database: vec![DbSeries {
                database: "app".into(),
                ..DbSeries::default()
            }],
            ..MetricsSnapshot::default()
        };
        snap.records_by_rm_route
            .insert(("Heap".into(), "to_decoder"), 3);

        let mut registry = Registry::default();
        registry.register_collector(Box::new(SnapshotCollector(snap)));
        registry.register_collector(Box::new(LogEvents::default()));
        registry.register_collector(Box::new(StageCollector(Arc::default())));
        let mut whole = FailAfter {
            writes: usize::MAX,
            out: String::new(),
        };
        text::encode(&mut whole, &registry).unwrap();
        let total = usize::MAX - whole.writes;
        for writes in 0..total {
            let mut w = FailAfter {
                writes,
                out: String::new(),
            };
            let failed = text::encode(&mut w, &registry).is_err();
            assert!(failed, "prefix length {writes} must surface the failure");
            assert!(
                w.out.len() < whole.out.len(),
                "a failed encode cannot be complete"
            );
        }
    }

    /// Stage and log families span more than one encoder buffer, so a leading
    /// pad of swept length lands the first and the second flush, refused, in
    /// each of them
    #[test]
    fn stage_and_log_families_propagate_a_refused_flush() {
        #[derive(Debug)]
        struct Pad(String);
        impl Collector for Pad {
            fn encode(&self, mut enc: DescriptorEncoder) -> fmt::Result {
                gauge(&mut enc, "walshadow_pad", &self.0, 0u64)
            }
        }
        /// Refuses the write after `allow` accepted ones, keeping the bytes
        /// offered up to and including the refused chunk
        struct Refuse {
            allow: usize,
            offered: usize,
        }
        impl fmt::Write for Refuse {
            fn write_str(&mut self, s: &str) -> fmt::Result {
                self.offered += s.len();
                if self.allow == 0 {
                    return Err(fmt::Error);
                }
                self.allow -= 1;
                Ok(())
            }
        }
        let name_at = |text: &str| text.split(' ').next().unwrap().to_owned();
        let mut families = std::collections::BTreeSet::new();
        let mut refused_in = std::collections::BTreeSet::new();
        for allow in 0..2 {
            for pad in (0..4096).step_by(8) {
                let mut registry = Registry::default();
                registry.register_collector(Box::new(Pad("p".repeat(pad))));
                registry.register_collector(Box::new(StageCollector(Arc::default())));
                registry.register_collector(Box::new(LogEvents::default()));
                let mut whole = String::new();
                text::encode(&mut whole, &registry).unwrap();
                let mut refuse = Refuse { allow, offered: 0 };
                text::encode(&mut refuse, &registry).unwrap_err();
                let (head, _) = whole[..refuse.offered].rsplit_once("# HELP ").unwrap();
                refused_in.insert(name_at(&whole[head.len() + "# HELP ".len()..]));
                families.extend(whole.split("# HELP ").skip(1).map(name_at));
            }
        }
        refused_in.remove("walshadow_pad");
        families.remove("walshadow_pad");
        assert_eq!(refused_in, families);
    }

    #[test]
    fn render_omits_unknown_positions() {
        let body = render(MetricsSnapshot {
            emitter_ack_lsn: 0x47FD_FB00_0000.into(),
            pause_received_lsn: 77,
            ..MetricsSnapshot::default()
        });
        assert!(body.contains("# TYPE walshadow_position_lsn gauge"));
        assert!(body.contains("walshadow_position_lsn{at=\"ack\"} 79156163379200"));
        assert!(body.contains("walshadow_position_lsn{at=\"pause_received\"} 77"));
        for at in [
            "source_head",
            "received",
            "filter",
            "shadow_replay",
            "decoder_commit",
            "floor",
            "pause_consumed",
            "promotion_target_replay",
            "promotion_target_receive",
            "timeline_switch",
        ] {
            let line = format!("walshadow_position_lsn{{at=\"{at}\"}}");
            assert!(!body.contains(&line), "{at} rendered at LSN 0: {body}");
        }
    }

    #[test]
    fn source_server_wal_end_is_absent_until_heard() {
        for unknown in [None, Some(0)] {
            assert_eq!(source_server_wal_end(unknown), None);
            let body = render(MetricsSnapshot {
                source_server_wal_end_lsn: source_server_wal_end(unknown),
                ..MetricsSnapshot::default()
            });
            assert!(
                !body.contains("walshadow_position_lsn{at=\"source_head\"}"),
                "{body}"
            );
        }
        let body = render(MetricsSnapshot {
            source_server_wal_end_lsn: source_server_wal_end(Some(1_000)),
            ..MetricsSnapshot::default()
        });
        assert!(body.contains("walshadow_position_lsn{at=\"source_head\"} 1000"));
    }

    #[test]
    fn render_includes_help_type_lines() {
        let mut snap = MetricsSnapshot {
            source_received_lsn: 0xCAFE_BABE.into(),
            filter_lsn: 0xC0FFEE.into(),
            xact_active: 3,
            uptime_seconds: 42,
            ..MetricsSnapshot::default()
        };
        snap.records_by_rm_route
            .insert(("Heap".into(), "to_decoder"), 17);

        let body = render(snap);
        assert!(body.contains("# HELP walshadow_position_lsn"));
        assert!(body.contains("# TYPE walshadow_position_lsn gauge"));
        assert!(body.contains("walshadow_position_lsn{at=\"received\"} 3405691582"));
        assert!(body.contains("walshadow_position_lsn{at=\"filter\"} 12648430"));
        assert!(
            body.contains("walshadow_filter_records_total{rmgr=\"Heap\",route=\"to_decoder\"} 17")
        );
        assert!(body.contains("walshadow_xact_active 3"));
        assert!(body.contains("walshadow_uptime_seconds_total 42"));
    }

    #[test]
    fn render_labels_per_table_and_cell_series() {
        let body = render(MetricsSnapshot::default());
        assert!(
            !body.contains("walshadow_table_rows_inserted_total{"),
            "{body}"
        );

        let body = render(MetricsSnapshot {
            cells_inserted_by_type: vec![("Decimal(38, 9)".into(), "oracle", 7)],
            rows_inserted_by_table: vec![("app".into(), "public.orders".into(), 4096)],
            skipped_records_by_rel: vec![SkippedRel {
                database: "app".into(),
                rel_node: "16400".into(),
                op: "update",
                reason: "not_covered",
                records: 3,
            }],
            ..MetricsSnapshot::default()
        });
        for want in [
            "walshadow_cells_inserted_total{type=\"Decimal(38, 9)\",encoding=\"oracle\"} 7",
            "walshadow_table_rows_inserted_total{database=\"app\",table=\"public.orders\"} 4096",
            "walshadow_decoder_skipped_records_total{database=\"app\",rel_node=\"16400\",op=\"update\",reason=\"not_covered\"} 3",
        ] {
            assert!(body.contains(want), "{want} missing from {body}");
        }
    }

    #[test]
    fn render_emits_plan_families_labelled() {
        let snap = MetricsSnapshot {
            xact_plan_rows: 9,
            xact_plan_bytes_by_storage: [100, 200],
            xact_plan_failures_by_reason: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            worker_seconds: vec![
                ("queue", WorkerState::Busy, 1.5),
                ("queue", WorkerState::Idle, 2.5),
                ("pump", WorkerState::BlockedOut, 0.25),
            ],
            ..MetricsSnapshot::default()
        };
        let body = render(snap);
        assert!(body.contains("# TYPE walshadow_worker_seconds counter"));
        assert!(
            body.contains("walshadow_worker_seconds_total{worker=\"queue\",state=\"busy\"} 1.5")
        );
        assert!(
            body.contains("walshadow_worker_seconds_total{worker=\"queue\",state=\"idle\"} 2.5")
        );
        assert!(body.contains(
            "walshadow_worker_seconds_total{worker=\"pump\",state=\"blocked_out\"} 0.25"
        ));
        assert!(body.contains("# TYPE walshadow_xact_plan_bytes counter"));
        assert!(body.contains("walshadow_xact_plan_bytes_total{storage=\"mem\"} 100"));
        assert!(body.contains("walshadow_xact_plan_bytes_total{storage=\"file\"} 200"));
        assert!(body.contains("walshadow_xact_plan_rows_total 9"));
        for (i, reason) in PLAN_FAILURE_REASONS.iter().enumerate() {
            let want = format!(
                "walshadow_xact_plan_failures_total{{reason=\"{reason}\"}} {}",
                i + 1
            );
            assert!(body.contains(&want), "{want}");
        }
    }

    /// Bootstrap stage attribution reaches `/metrics`. `BootstrapOutcome`
    /// counters used to stop at a log line, which is what made a slow
    /// initial load unattributable
    #[test]
    fn render_exposes_bootstrap_stage_attribution() {
        let snap = MetricsSnapshot {
            backfill_backup_rows_total: 7,
            backfill_backup_bytes_total: 8192,
            backfill_copy_rows_total: 3,
            backfill_copy_bytes_total: 23,
            bootstrap_bytes_tapped: 1 << 30,
            bootstrap_pages_walked: 131_072,
            bootstrap_files_skipped_unmapped: 297,
            worker_seconds: vec![("backup_walk", WorkerState::BlockedOut, 3.25)],
            inserter_ch_seconds_total: 41.5,
            oracle_resolve_seconds_total: 8.25,
            ..MetricsSnapshot::default()
        };
        let body = render(snap);
        for want in [
            "walshadow_backfill_backup_rows_total 7",
            "walshadow_backfill_backup_bytes_total 8192",
            "walshadow_backfill_copy_rows_total 3",
            "walshadow_backfill_copy_bytes_total 23",
            "walshadow_bootstrap_bytes_tapped_total 1073741824",
            "walshadow_bootstrap_pages_walked_total 131072",
            "walshadow_bootstrap_files_skipped_unmapped_total 297",
            "walshadow_worker_seconds_total{worker=\"backup_walk\",state=\"blocked_out\"} 3.25",
            "walshadow_inserter_ch_seconds_total 41.5",
            "walshadow_oracle_resolve_seconds_total 8.25",
        ] {
            assert!(body.contains(want), "missing {want}");
        }
    }

    #[test]
    fn render_names_the_bootstrap_part_progress_pair() {
        let body = render(MetricsSnapshot {
            bootstrap_parts_total: 392,
            bootstrap_parts_done: 117,
            bootstrap_deferred_replay_bytes: 1000,
            bootstrap_deferred_replayed_bytes: 250,
            ..MetricsSnapshot::default()
        });
        for want in [
            "walshadow_bootstrap_parts_total 392",
            "walshadow_bootstrap_parts_done_total 117",
            "walshadow_bootstrap_deferred_replay_bytes 1000",
            "walshadow_bootstrap_deferred_replayed_bytes 250",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
    }

    /// Prometheus rejects a family declared twice; `descriptor_ambiguous_total`
    /// was emitted bare and labelled with contradicting HELP text
    #[test]
    fn render_declares_each_family_once() {
        let body = render(MetricsSnapshot::default());
        let mut seen: foldhash::HashMap<&str, usize> = foldhash::HashMap::default();
        for line in body.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ")
                && let Some(name) = rest.split_whitespace().next()
            {
                *seen.entry(name).or_default() += 1;
            }
        }
        let dupes: Vec<&&str> = seen
            .iter()
            .filter(|(_, n)| **n > 1)
            .map(|(name, _)| name)
            .collect();
        assert!(dupes.is_empty(), "families declared twice: {dupes:?}");
        let helps = body.lines().filter(|l| l.starts_with("# HELP ")).count();
        assert_eq!(helps, seen.len(), "one HELP per TYPE");
    }

    #[tokio::test]
    async fn registry_tracks_state_across_mode_changes() {
        let registry = MetricsRegistry::new();
        let snap = registry.snapshot().await;
        assert_eq!(SourceMode::label_of(&snap.source_mode), "starting");
        assert!(snap.process_start_time_seconds > 0);
        assert_eq!(snap.state_reason, "");
        assert_eq!(snap.source_mode, SourceMode::Starting.one_hot());
        registry.set_state_reason("kept", "");
        registry
            .update(|snap| snap.source_mode = SourceMode::Starting.one_hot())
            .await;
        assert_eq!(registry.snapshot().await.state_reason, "kept");

        registry
            .update(|snap| snap.source_mode = SourceMode::WaitingDestination.one_hot())
            .await;
        registry.set_state_reason(
            "destination_unreachable",
            "io: refused\n clickhouse://app:secret@ch:9440 PASSWORD=hunter2",
        );
        registry.set(MetricsSnapshot::default()).await;
        let snap = registry.snapshot().await;
        assert_eq!(
            SourceMode::label_of(&snap.source_mode),
            "waiting_destination"
        );
        assert_eq!(snap.state_reason, "destination_unreachable");
        assert_eq!(
            snap.state_detail,
            "io: refused clickhouse://***@ch:9440 password=***"
        );

        registry
            .update(|snap| snap.source_mode = SourceMode::Reconnecting.one_hot())
            .await;
        let snap = registry.snapshot().await;
        assert_eq!(snap.state_reason, "source_unreachable");
        assert_eq!(snap.state_detail, "");

        registry
            .set(MetricsSnapshot {
                source_mode: SourceMode::Streaming.one_hot(),
                ..MetricsSnapshot::default()
            })
            .await;
        let snap = registry.snapshot().await;
        assert_eq!(SourceMode::label_of(&snap.source_mode), "streaming");
        assert_eq!(snap.state_reason, "");
        assert_eq!(
            sanitize_state_detail(&"x".repeat(500)).len(),
            STATE_DETAIL_MAX_CHARS
        );
        assert_eq!(
            sanitize_state_detail("clickhouse://app:secret@ch:9440/db?password=hunter2"),
            "clickhouse://***@ch:9440/db?password=***"
        );
    }

    #[test]
    fn render_emits_source_mode_families() {
        let snap = MetricsSnapshot {
            source_mode: SourceMode::Archive.one_hot(),
            errors: [2, 3, 6, 4],
            ..MetricsSnapshot::default()
        };
        let body = render(snap);
        assert!(body.contains("walshadow_source_mode{mode=\"archive\"} 1"));
        assert!(body.contains("walshadow_source_mode{mode=\"streaming\"} 0"));
        assert!(body.contains("walshadow_source_mode{mode=\"initial_load\"} 0"));
        assert!(body.contains("walshadow_source_mode{mode=\"starting\"} 0"));
        assert!(body.contains("walshadow_source_mode{mode=\"waiting_destination\"} 0"));
        assert!(body.contains("walshadow_process_start_time_seconds 0"));
        assert!(body.contains("# TYPE walshadow_errors counter"));
        assert!(
            body.contains("walshadow_errors_total{component=\"source\",kind=\"wal_removed\"} 2")
        );
        assert!(
            body.contains("walshadow_errors_total{component=\"source\",kind=\"walsender_exit\"} 6")
        );
        assert!(body.contains("walshadow_errors_total{component=\"source\",kind=\"other\"} 4"));
    }

    #[test]
    fn render_emits_raw_families_labelled() {
        let mut snap = MetricsSnapshot {
            raw_stash_bytes_by_storage: [11, 12],
            raw_decode_rows_by_op: [1, 2, 3, 4, 5, 6, 7],
            decoder_records_by_op: [41, 42, 43, 44, 45],
            by_database: vec![DbSeries {
                database: "app".into(),
                descriptor_ambiguous_total: 21,
                desc_lookups_ambiguous_total: 22,
                ..DbSeries::default()
            }],
            ..MetricsSnapshot::default()
        };
        snap.raw_stash_records_by_kind_op[0][0] = 31; // dirty insert
        snap.raw_stash_records_by_kind_op[1][5] = 32; // marker multi_insert
        snap.raw_decode_records_by_kind_op[0][0] = 33; // toast insert
        snap.raw_decode_records_by_kind_op[1][2] = 34; // ordinary update
        let body = render(snap);
        assert!(
            body.contains("walshadow_raw_stash_records_total{kind=\"dirty\",op=\"insert\"} 31")
        );
        assert!(
            body.contains(
                "walshadow_raw_stash_records_total{kind=\"marker\",op=\"multi_insert\"} 32"
            )
        );
        assert!(body.contains("walshadow_raw_stash_bytes_total{storage=\"mem\"} 11"));
        assert!(body.contains("walshadow_raw_stash_bytes_total{storage=\"spill\"} 12"));
        assert!(
            body.contains("walshadow_raw_decode_records_total{kind=\"toast\",op=\"insert\"} 33")
        );
        assert!(
            body.contains("walshadow_raw_decode_records_total{kind=\"ordinary\",op=\"update\"} 34")
        );
        assert!(body.contains("walshadow_raw_decode_rows_total{op=\"multi_insert\"} 6"));
        assert!(body.contains("walshadow_decoder_records_total{op=\"hot_update\"} 43"));
        // Published intervals and lookups landing in one stay distinct
        // families
        assert!(body.contains("walshadow_descriptor_ambiguous_total{database=\"app\"} 21"));
        assert!(body.contains("walshadow_desc_lookups_ambiguous_total{database=\"app\"} 22"));
    }

    #[test]
    fn render_keeps_each_database_on_its_own_series() {
        let body = render(MetricsSnapshot {
            by_database: vec![
                DbSeries {
                    database: "app".into(),
                    bridge_up: 1,
                    bridge_requests_by_op: [3, 0, 0, 0, 0],
                    desc_log_entries: 9,
                    config_backfills_pending_by_mode: [2, 0, 0],
                    ..DbSeries::default()
                },
                DbSeries {
                    database: "billing".into(),
                    bridge_up: 0,
                    bridge_requests_by_op: [5, 0, 0, 0, 0],
                    desc_log_entries: 11,
                    config_backfills_pending_by_mode: [0, 0, 7],
                    ..DbSeries::default()
                },
            ],
            ..MetricsSnapshot::default()
        });
        for want in [
            "walshadow_bridge_up{database=\"app\"} 1",
            "walshadow_bridge_up{database=\"billing\"} 0",
            &format!(
                "walshadow_bridge_requests_total{{database=\"app\",op=\"{}\"}} 3",
                OP_LABELS[0]
            ),
            &format!(
                "walshadow_bridge_requests_total{{database=\"billing\",op=\"{}\"}} 5",
                OP_LABELS[0]
            ),
            "walshadow_desc_log_entries{database=\"app\"} 9",
            "walshadow_desc_log_entries{database=\"billing\"} 11",
            "walshadow_config_backfills_pending{database=\"app\",mode=\"copy\"} 2",
            "walshadow_config_backfills_pending{database=\"billing\",mode=\"object_store\"} 7",
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
        // Cluster WAL and process-wide work is counted once, unlabelled
        assert!(body.contains("walshadow_xacts_committed_total 0"), "{body}");
        assert!(body.contains("walshadow_pump_queue_depth 0"), "{body}");
    }

    #[test]
    fn histogram_sub_steps_split_each_doubling() {
        let h = Histogram::<8, 5, 2>::default();
        for v in [8, 9, 13, 30, 40] {
            h.observe(v);
        }
        let snap = h.snapshot(1.0);
        assert_eq!(
            snap.buckets.iter().map(|b| b.0).collect::<Vec<_>>(),
            [8.0, 12.0, 16.0, 24.0, 32.0, f64::INFINITY]
        );
        assert_eq!(
            snap.buckets.iter().map(|b| b.1).collect::<Vec<_>>(),
            [1, 1, 1, 0, 1, 1]
        );
    }

    #[test]
    fn histograms_render_cumulative_buckets_per_series() {
        let h = Histogram::<10, 3>::default();
        for v in [5, 10, 11, 20, 5000] {
            h.observe(v);
        }
        let snap = h.snapshot(1.0);
        assert_eq!(snap.count, 5);
        assert_eq!(snap.sum, 5046.0);
        assert_eq!(
            snap.buckets.iter().map(|b| b.1).collect::<Vec<_>>(),
            [2, 2, 0, 1]
        );

        let mut folded = HistogramSnapshot::default();
        folded.merge(snap.clone());
        folded.merge(snap.clone());
        assert_eq!(folded.count, 10);
        assert_eq!(folded.buckets[1].1, 4);

        let mut bridge = [
            HistogramSnapshot::default(),
            HistogramSnapshot::default(),
            HistogramSnapshot::default(),
            HistogramSnapshot::default(),
            HistogramSnapshot::default(),
        ];
        bridge[1] = snap.clone();
        let body = render(MetricsSnapshot {
            toast_values_per_fetch: snap,
            by_database: vec![DbSeries {
                database: "app".into(),
                request_duration_seconds: bridge,
                ..DbSeries::default()
            }],
            ..MetricsSnapshot::default()
        });
        let latency = crate::bridge::RequestLatency::default();
        latency.observe(6_400_000);
        let latency = latency.snapshot(1e9);
        assert_eq!(latency.buckets[0].0, 0.000025);
        assert_eq!(latency.buckets[8], (0.0064, 1));
        let op = OP_LABELS[1];
        for want in [
            "# TYPE walshadow_toast_values_per_fetch histogram".to_string(),
            "walshadow_toast_values_per_fetch_bucket{le=\"10.0\"} 2".to_string(),
            "walshadow_toast_values_per_fetch_bucket{le=\"20.0\"} 4".to_string(),
            "walshadow_toast_values_per_fetch_bucket{le=\"+Inf\"} 5".to_string(),
            "walshadow_toast_values_per_fetch_count 5".to_string(),
            "# TYPE walshadow_request_duration_seconds histogram".to_string(),
            format!(
                "walshadow_request_duration_seconds_bucket{{le=\"40.0\",database=\"app\",target=\"bridge\",op=\"{op}\"}} 4"
            ),
            format!(
                "walshadow_request_duration_seconds_count{{database=\"app\",target=\"bridge\",op=\"{op}\"}} 5"
            ),
        ] {
            assert!(body.contains(&want), "missing {want}\n{body}");
        }
    }

    /// A database name is a PG identifier, so a quote in it must not end the
    /// label and truncate the scrape
    #[test]
    fn render_escapes_a_database_label() {
        let body = render(MetricsSnapshot {
            by_database: vec![DbSeries {
                database: "we\"ird\\name\n".into(),
                bridge_up: 1,
                bridge_requests_by_op: [3, 0, 0, 0, 0],
                desc_log_entries: 4,
                config_backfills_pending_by_mode: [2, 0, 0],
                ..DbSeries::default()
            }],
            ..MetricsSnapshot::default()
        });
        for want in [
            r#"walshadow_bridge_up{database="we\"ird\\name\n"} 1"#,
            r#"walshadow_desc_log_entries{database="we\"ird\\name\n"} 4"#,
            &format!(
                r#"walshadow_bridge_requests_total{{database="we\"ird\\name\n",op="{}"}} 3"#,
                OP_LABELS[0]
            ),
            r#"walshadow_config_backfills_pending{database="we\"ird\\name\n",mode="copy"} 2"#,
        ] {
            assert!(body.contains(want), "missing {want}\n{body}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn registry_set_and_snapshot_round_trip() {
        let reg = MetricsRegistry::new();
        let snap = MetricsSnapshot {
            filter_lsn: 7.into(),
            xacts_committed_total: 11,
            ..MetricsSnapshot::default()
        };
        reg.set(snap.clone()).await;
        let got = reg.snapshot().await;
        assert_eq!(got.filter_lsn, 7);
        assert_eq!(got.xacts_committed_total, 11);
    }

    #[test]
    fn render_emits_shadow_apply_lag_lines() {
        let snap = MetricsSnapshot {
            shadow_apply_lag_bytes: 12345,
            shadow_apply_lag_seconds: 1.23456,
            shadow_stream_active_connections: 2,
            shadow_stream_sockets_by_event: [9, 5, 3, 1],
            wal_bytes: [4096],
            buffer_bytes: [777, 5, 6],
            ..MetricsSnapshot::default()
        };
        let body = render(snap);
        assert!(body.contains("# HELP walshadow_shadow_apply_lag_bytes"));
        assert!(body.contains("# TYPE walshadow_shadow_apply_lag_bytes gauge"));
        assert!(body.contains("walshadow_shadow_apply_lag_bytes 12345"));
        assert!(body.contains("# HELP walshadow_shadow_apply_lag_seconds"));
        assert!(body.contains("# TYPE walshadow_shadow_apply_lag_seconds gauge"));
        assert!(body.contains("walshadow_shadow_apply_lag_seconds 1.23456"));
        assert!(body.contains("# HELP walshadow_shadow_stream_active_connections"));
        assert!(body.contains("# TYPE walshadow_shadow_stream_active_connections gauge"));
        assert!(body.contains("walshadow_shadow_stream_active_connections 2"));
        assert!(body.contains("# TYPE walshadow_shadow_stream_sockets counter"));
        assert!(body.contains("walshadow_shadow_stream_sockets_total{event=\"accepted\"} 9"));
        assert!(
            body.contains("walshadow_shadow_stream_sockets_total{event=\"closed_slow_client\"} 5")
        );
        assert!(
            body.contains("walshadow_shadow_stream_sockets_total{event=\"closed_by_client\"} 3")
        );
        assert!(body.contains("walshadow_shadow_stream_sockets_total{event=\"closed_error\"} 1"));
        assert!(body.contains("# TYPE walshadow_wal_bytes counter"));
        assert!(body.contains("walshadow_wal_bytes_total{flow=\"walsender_backfill\"} 4096"));
        assert!(body.contains("# TYPE walshadow_buffer_bytes gauge"));
        assert!(body.contains("walshadow_buffer_bytes{buffer=\"walsender_send_queue\"} 777"));
        assert!(body.contains("walshadow_buffer_bytes{buffer=\"insert_output\"} 5"));
        assert!(body.contains("walshadow_buffer_bytes{buffer=\"batcher_open\"} 6"));
    }

    /// Unknown rate stays infinite on the wire. prometheus-client spells it
    /// `inf` where the hand-rolled encoder spelled it `+Inf`; Prometheus
    /// parses either through Go's ParseFloat
    #[test]
    fn render_emits_infinity_for_unknown_rate() {
        let snap = MetricsSnapshot {
            shadow_apply_lag_seconds: f64::INFINITY,
            ..MetricsSnapshot::default()
        };
        let body = render(snap);
        assert!(
            body.contains("walshadow_shadow_apply_lag_seconds inf"),
            "{body}"
        );
    }

    #[test]
    fn render_omits_commit_timestamps_until_the_first() {
        let body = render(MetricsSnapshot {
            // 2000-01-01T00:00:00Z plus 1.5 s
            emitter_ack_commit_timestamp_seconds: Some(1_500_000),
            ..MetricsSnapshot::default()
        });
        assert!(
            body.contains("# TYPE walshadow_commit_timestamp_seconds gauge"),
            "{body}"
        );
        assert!(
            body.contains("walshadow_commit_timestamp_seconds{at=\"ack\"} 946684801.5"),
            "{body}"
        );
        assert!(
            !body.contains("walshadow_commit_timestamp_seconds{at=\"source\"}"),
            "{body}"
        );
    }

    #[test]
    fn rate_estimator_rate_across_window() {
        let mut e = RateEstimator::new(Duration::from_secs(30));
        let t0 = Instant::now();
        e.observe(t0, 0);
        e.observe(t0 + Duration::from_secs(10), 10_000);
        let r = e.rate().expect("rate");
        assert!((r - 1000.0).abs() < 1e-6, "expected ~1000 B/s got {r}");
    }

    #[test]
    fn rate_estimator_prunes_outside_window() {
        let mut e = RateEstimator::new(Duration::from_secs(5));
        let t0 = Instant::now();
        e.observe(t0, 0);
        e.observe(t0 + Duration::from_secs(1), 1_000);
        e.observe(t0 + Duration::from_secs(10), 10_000);
        let (front_t, _) = *e.samples.front().unwrap();
        assert!(front_t >= t0 + Duration::from_secs(1));
    }

    #[test]
    fn rate_estimator_seconds_for_zero_lag() {
        let mut e = RateEstimator::new(Duration::from_secs(30));
        e.observe(Instant::now(), 0);
        assert_eq!(e.seconds_for(0), 0.0);
    }

    #[test]
    fn rate_estimator_seconds_for_unknown_rate_is_infinity() {
        let e = RateEstimator::new(Duration::from_secs(30));
        assert!(e.seconds_for(1024).is_infinite());
    }

    #[test]
    fn rate_estimator_seconds_for_known_rate() {
        let mut e = RateEstimator::new(Duration::from_secs(30));
        let t0 = Instant::now();
        e.observe(t0, 0);
        e.observe(t0 + Duration::from_secs(10), 10_000);
        // rate = 1000 B/s, lag 5000 B → 5 s
        let s = e.seconds_for(5_000);
        assert!((s - 5.0).abs() < 1e-6, "expected 5.0 got {s}");
    }

    /// Wire shape rather than substrings: every sample belongs to the family
    /// declared above it, counter samples carry `_total`, labels are quoted,
    /// values parse, and one EOF marker closes the body after stage families
    #[test]
    fn exposition_parses_as_openmetrics() {
        let mut snap = MetricsSnapshot {
            shadow_apply_lag_seconds: f64::INFINITY,
            uptime_seconds: 7,
            source_system_id: u64::MAX,
            by_database: vec![
                DbSeries {
                    database: "app".into(),
                    ..DbSeries::default()
                },
                DbSeries {
                    database: "billing".into(),
                    ..DbSeries::default()
                },
            ],
            ..MetricsSnapshot::default()
        };
        snap.records_by_rm_route
            .insert(("Heap".into(), "to_shadow"), 3);
        let body = render(snap);

        let (families, tail) = body.split_once("# EOF\n").expect("EOF marker");
        assert!(tail.is_empty(), "bytes after EOF: {tail:?}");
        assert!(families.contains(
            "walshadow_stage_completed_total{stage=\"copy\",title=\"Table COPY\",order=\"070\"} 0"
        ));

        let mut declared: Option<(&str, &str)> = None;
        let mut helped = "";
        for line in families.lines() {
            if let Some(rest) = line.strip_prefix("# HELP ") {
                let (name, help) = rest.split_once(' ').expect("HELP text");
                assert!(!help.is_empty(), "{name} declared with empty help");
                helped = name;
                continue;
            }
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let (name, kind) = rest.split_once(' ').expect("TYPE keyword");
                assert_eq!(name, helped, "TYPE without its own HELP: {line}");
                assert!(matches!(kind, "counter" | "gauge" | "histogram"), "{line}");
                declared = Some((name, kind));
                continue;
            }
            let (head, value) = line.rsplit_once(' ').expect("sample value");
            let (name, labels) = match head.split_once('{') {
                Some((name, labels)) => (name, labels.strip_suffix('}').expect("closing brace")),
                None => (head, ""),
            };
            let (family, kind) = declared.expect("sample ahead of its declaration");
            if kind == "histogram" {
                assert!(
                    ["_sum", "_count", "_bucket"]
                        .iter()
                        .any(|suffix| name == format!("{family}{suffix}")),
                    "sample outside its family: {line}"
                );
            } else {
                let want = match kind {
                    "counter" => format!("{family}_total"),
                    _ => family.to_owned(),
                };
                assert_eq!(name, want, "sample outside its family: {line}");
            }
            for label in labels.split_terminator(',') {
                let (key, val) = label.split_once('=').expect("key=value label");
                assert!(!key.is_empty(), "{line}");
                assert!(
                    val.len() >= 2 && val.starts_with('"') && val.ends_with('"'),
                    "{line}"
                );
            }
            assert!(value.parse::<f64>().is_ok(), "unparseable value: {line}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn http_serve_returns_text_format_body() {
        let reg = MetricsRegistry::new();
        let snap = MetricsSnapshot {
            filter_lsn: 0xDEAD.into(),
            ..MetricsSnapshot::default()
        };
        reg.set(snap).await;
        let (addr, _handle) = serve("127.0.0.1:0".parse().unwrap(), reg).await.unwrap();

        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        sock.write_all(b"GET /metrics HTTP/1.0\r\n\r\n")
            .await
            .unwrap();
        let mut buf = Vec::new();
        sock.read_to_end(&mut buf).await.unwrap();
        let resp = String::from_utf8(buf).unwrap();
        assert!(resp.starts_with("HTTP/1.0 200 OK\r\n"), "{resp}");
        assert!(resp.contains("Content-Type: application/openmetrics-text"));
        assert!(
            resp.contains("walshadow_position_lsn{at=\"filter\"} 57005"),
            "{resp}"
        );
        let taken = serve(addr, MetricsRegistry::new()).await.unwrap_err();
        assert!(matches!(taken, MetricsError::Bind { .. }), "{taken}");
    }

    /// Reset client errors only its own connection, dead listener ends server
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn accept_loop_outlives_reset_client_and_exits_on_dead_listener() {
        use std::os::fd::AsFd;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let fd = listener.as_fd().try_clone_to_owned().unwrap();
        let handle = accept_loop(listener, MetricsRegistry::new());

        let reset = tokio::net::TcpStream::connect(addr).await.unwrap();
        reset.set_zero_linger().unwrap();
        drop(reset);
        let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
        sock.write_all(b"GET / HTTP/1.0\r\n\r\n").await.unwrap();
        let mut buf = Vec::new();
        sock.read_to_end(&mut buf).await.unwrap();
        assert!(buf.starts_with(b"HTTP/1.0 200 OK\r\n"));

        // Shutting down a listening socket fails its pending accept with EINVAL
        std::net::TcpStream::from(fd)
            .shutdown(std::net::Shutdown::Read)
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), handle)
            .await
            .unwrap()
            .unwrap();
    }
}

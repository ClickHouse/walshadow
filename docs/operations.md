# Operate walshadow

Keep daemon state on persistent storage, monitor lag and backfills, and use
pause only for bounded maintenance windows

## Check status

```bash
walshadow-stream ctl status
```

Primary fields:

| Field | Meaning |
|---|---|
| `paused` | source consumption intentionally frozen |
| `dbname` | source database `[source]` names |
| `databases` | every replicated database and its selected tables |
| `rows_synced` | rows sent since process start |
| `backfills_pending` | tables still loading existing rows |
| `lag_bytes`, `lag_seconds` | shadow replay distance from source |
| `source_received` | newest source position received |
| `drain` | newest committed position decoded |
| `emitter_ack` | newest contiguous position acknowledged by ClickHouse |
| `shadow_replay` | newest position applied by managed shadow |
| `state` | what the daemon is doing: `starting`, `waiting_destination`, `initial_load`, `streaming`, `archive`, `reconnecting`, `crossing`, `paused` |
| `state_reason` | `destination_unreachable` or `destination_rejected` while `waiting_destination`, `source_unreachable` while `reconnecting`, empty otherwise |
| `state_detail` | last error behind `state_reason`, one line, at most 200 characters |
| `state_secs` | seconds since `state` last changed |
| `shadow_stream_connected` | managed shadow holds a streaming connection; `false` is expected in `archive` |
| `uptime_secs` | seconds since the current session finished starting |
| `process_uptime_secs` | seconds since the process started |
| `source_swap_pending` | requested source endpoint has not completed handoff |
| `crossing_blocked_on` | timeline crossing is parked on named proof |
| `fail_closed` | deterministic fail-closed verdict (`reason`, `lsn`, `error`) the daemon stopped on; empty table otherwise. See [Fail-closed stops](#fail-closed-stops) |

Each replicated relation is one `[[tables]]` entry:

| Field | Meaning |
|---|---|
| `source_table` | `<dbname>.<schema>.<table>` on the source |
| `destination_instance` | ClickHouse connection name; `default` selects `[ch]` |
| `destination_table` | `<database>.<table>` in ClickHouse, after `target_database` / `target_table` overrides |
| `initial_load` | configured mode: `none`, `copy`, `base_backup`, `object_store` |
| `cdc` | relation is in CDC scope |

Healthy steady state has `drain`, `emitter_ack`, and `shadow_replay` moving
toward `source_received`. Short differences are expected while batches flush

## Monitor with Prometheus and Grafana

WAL positions are one family, `walshadow_position_lsn{at}`, all from
walshadow's own view and all written in one status tick:

| `at` | Meaning |
|---|---|
| `source_head` | newest `server_wal_end` heard from the source socket; present only while `walshadow_source_mode{mode="streaming"}` is 1: archive catch-up, reconnects, pauses and timeline crossings leave it out, and so does a fresh connection until its first message. After a pause or a crossing on the same connection it shows the previous head until the next message |
| `received` | the further of the reported source head and the pump's dispatch frontier (what the pump has pushed into the decode queue), not WAL held locally |
| `filter`, `decoder_commit`, `ack` | filter dispatch, highest drained commit, and ClickHouse ack positions |
| `shadow_replay`, `floor` | shadow Postgres replay position and the durable resume floor |
| `pause_consumed`, `pause_received`, `promotion_target_replay`, `promotion_target_receive`, `timeline_switch` | present only during a pause, a promotion check, or after a timeline crossing |
| `catalog_boundary_stalled` | replay target of a catalog boundary the shadow has not reached; present only while one is stalled |

A member is absent while its position is unknown. Because every member comes
from the same tick, `walshadow_position_lsn{at="source_head"} - ignoring(at)
walshadow_position_lsn{at="ack"}` has no scrape skew, while subtracting the ack from a
primary LSN scraped elsewhere shows a sawtooth at high WAL rates. A gap in
`source_head` means walshadow cannot see the source head, not that it has
caught up.

Lag in time rather than bytes:

| `walshadow_commit_timestamp_seconds{at}` | Meaning |
|---|---|
| `at="source"` | commit time of the newest source transaction the pump has read; absent until the first commit |
| `at="ack"` | commit time of the newest transaction ClickHouse has acknowledged; advances when `position_lsn{at="ack"}` passes a commit and holds while the ack moves over idle WAL, absent until the first acked commit |

`commit_timestamp_seconds{at="source"} - ignoring(at) commit_timestamp_seconds{at="ack"}`
is how far ClickHouse is behind what the pump has read, and stays correct while
the source is idle. It does not include WAL the pump has yet to read, so it
under-reports during archive catch-up or a restart catch-up.
`time() - commit_timestamp_seconds{at="ack"}` covers that too, and also counts
source idleness as lag. The two views answer different questions: bytes say how
much WAL is still to process, seconds say how stale the destination is.

`walshadow_replication_latency_seconds` is a histogram of the delay of each
transaction: the time from its commit on the source to ClickHouse confirming
it, observed once per confirmed commit. Read it as quantiles:

```promql
histogram_quantile(0.99, sum by (le) (rate(walshadow_replication_latency_seconds_bucket[5m])))
```

Buckets run from 8 ms to 131 s, two per doubling. The commit time comes from the
source's clock and the confirmation time from the walshadow host's, so clock
skew between the two shifts every sample by the same amount. Commits delivered
during an archive catch-up are counted at their true delay, which lands in the
top buckets. Initial loads and table backfills are not counted. It has no
samples while the source commits nothing.

Set `--metrics-bind` to expose OpenMetrics text metrics, which Prometheus
scrapes directly. Counter series carry `_total`. Docker deployment uses port
9484 and includes optional provisioned dashboard

```bash
docker compose -f docker/docker-compose.yml \
    -f docker/docker-compose.grafana.yml up -d
```

Watch:

- source receive and shadow apply lag
- ClickHouse acknowledgement backlog
- row and byte throughput
- decoder queue depth
- resident memory and spill usage
- pending backfills
- timeline crossing and endpoint swap failures

`walshadow_shadow_replay_stalled_seconds` counts time shadow replay has not
moved while WAL waits for it. It resets when the shadow postmaster restarts,
crash restarts included, since replay starts over from its restartpoint. A
replay pause, such as `pg_wal_replay_pause()`, does not count. A stall logs
one warning on target `walshadow::shadow` with the replay and walsender
positions. Restarting
shadow cannot supply missing WAL, so read shadow's `startup.log` for the
position it waits on

If decoder queue stays deep, check `walshadow_queue_records_out_total` for
progress. Use rate of `walshadow_decoder_buffer_lock_wait_seconds_total` to
measure time spent waiting for transaction buffer lock

An initial load reports its phase through `walshadow_stage_active{stage}`:
`bootstrap` spans the whole load, and inside it `bootstrap_walk` (page walk
off the backup), `bootstrap_window` (replay of the backup window's WAL,
streamed live beside the walk or read back from the landed WAL after it),
`bootstrap_deferred` (TOAST referrers resolved against the chunk store) and
`bootstrap_gate` (undecided tuples resolved against pg_xact) light up in
turn. `walshadow_stage_seconds_total` and `_completed_total` carry the same
labels. Every bootstrap gauge keeps updating until the load hands off to
streaming, so a frozen `bootstrap_pages_walked_total` under an active
`bootstrap_gate` is expected: the walk is over, the gate pass is running.
Gate pass progress is `walshadow_stage_progress{measure="work_done"}` against
`{measure="work_total"}` for `stage="bootstrap_gate"`, and its decisions
accrue live in `walshadow_bootstrap_gate_tuples_total{verdict}`.

The daemon also logs its replication scope once at start and every hour
after, on target `walshadow::config`: per source database one
`event="shadow config"` line with the source endpoint, version, system id and
table count, then one `event="table config"` line per replicated table with
its destination. Log
pipelines can render the current table list from the newest of these lines
without a per-table metric series.

Metrics for work a source database owns carry a `database=` label: bridge
requests, descriptor log and capture counters, and config overlay counters.
Sum them when a panel wants one number for the daemon. Cluster WAL positions,
transaction buffer, insert pipeline, and process resource metrics stay
unlabelled, they are shared by every database

Alert on sustained failure to advance, not just process availability. Shadow
replay lag measures catalog progress; ClickHouse acknowledgement backlog measures
destination progress. Either can stall while daemon still answers status requests
Choose thresholds from workload's normal lag and retained-WAL budget

Grafana reads walshadow metrics only. It does not connect to source or
ClickHouse

## Pause and resume

```bash
walshadow-stream ctl pause
walshadow-stream ctl status
walshadow-stream ctl resume
```

Pause stops new WAL consumption while already accepted work can drain. Source
keeps producing WAL, so replication slot or archive usage can grow throughout
pause. Keep maintenance window bounded and verify available storage before
pausing a busy source

Pause persists in config and survives restart

## Reload config

Edit base config or operator-owned fragment, then run:

```bash
walshadow-stream ctl reload
```

SIGHUP performs same reload. Prefer `ctl apply` when several values must change
atomically or validation rollback is useful

## Restart safely

Normal stop and start resumes from persisted manifest. Keep together:

- managed shadow data directory
- filtered WAL directory
- spill directory and manifests
- config and fragment directory

Keep descriptor history, backfill ledgers, and deferred TOAST retirement state
alongside manifest. Do not empty spill directory between starts.
Daemon clears scratch directory at startup and rebuilds transaction spill from WAL

`--scratch-dir` defaults to `<spill-dir>/scratch`. It holds temporary transaction
spill, body spools and insert plans. Use local temporary storage or a separate
mount point if desired. Scratch directory must not contain spill directory or
overlap filtered WAL, shadow data or socket directories

Filtered-WAL cleanup also preserves shadow restartpoint. Do not delete segments
solely because current replay position is newer; restarted shadow may still
need them. Disabling configured retention leaves filtered segments on disk

Do not reuse state against unrelated PostgreSQL cluster. Source system-ID
mismatch fails startup

`--ignore-cursor` and `--start-lsn` intentionally discard normal resume
position. Reserve them for recovery drills or operator-directed rebuilds

## Fail-closed stops

Some verdicts depend only on source WAL. Replaying the same records from the
same floor reaches the same verdict, so restarting cannot help:

| Reason | Cause |
|---|---|
| `stash_ambiguous` | deferred row falls inside a descriptor ambiguity interval; no schema is proven safe for it |
| `fail_closed_image_only`, `fail_closed_malformed`, `fail_closed_unsupported_op` | operation policy refused a deferred record |
| `partial_update` | UPDATE elides tuple bytes no reconstruction path provides |
| `missing_stash_resolution` | transaction stashed records but reached drain without a resolution |
| `incomplete_toast` | TOAST generation observed without its creation marker |
| `foreign_xid` | drained row carries an xid outside its owning transaction |

On one of these, walshadow writes `fail_closed.json` (reason, commit LSN,
error, time) into the spill directory and exits with status **65**. Every
other failure, including source, ClickHouse and local I/O errors, keeps exit
status 1 and stays retryable

The systemd drop-in sets `RestartPreventExitStatus=65`, so the unit stays
`failed` with `ExecMainStatus=65` instead of restarting. Any later start that
finds the marker refuses before reading WAL and exits 65 again, naming the
verdict. Alert on this separately from source reachability:

- `systemctl show -p ExecMainStatus walshadow` reports `65`
- `walshadow_fail_closed` is 1, and `walshadow_fail_closed_info{reason,lsn}`
  names the verdict
- `ctl status` shows the verdict under `fail_closed`

The process exits right after publishing, so a scrape may miss the metrics.
Pass `--fail-closed-hold` (or set `WALSHADOW_FAIL_CLOSED_HOLD=true`) to keep
the metrics endpoint and control socket serving the verdict until SIGTERM.
The process still exits 65 when it stops

To recover:

1. Read the verdict:

   ```bash
   walshadow-stream fail-closed show --spill-dir /var/lib/walshadow/spill
   ```

   It exits 65 while a marker is present and 0 when there is none
2. Resolve the cause. For `stash_ambiguous` and the other snapshot-class
   verdicts this usually means a fresh baseline for the affected tables, or
   an operator-directed `--start-lsn` past the failing commit once its rows are
   reloaded by other means. Clearing the marker without changing anything only
   reproduces the same stop
3. Clear the marker and start the unit:

   ```bash
   walshadow-stream fail-closed clear --spill-dir /var/lib/walshadow/spill
   ```

   ```bash
   systemctl reset-failed walshadow && systemctl start walshadow
   ```

## Retain source WAL

Configure a physical replication slot when not using object storage. With
object storage, archive already covers WAL retention and slots are not
necessary:

```sql
SELECT pg_create_physical_replication_slot('walshadow');
```

Then include slot in source URL or config

```toml
[source]
slot = "walshadow"
```

At startup walshadow creates configured slot when absent and reserves WAL
immediately. `init` reports SQL above so slot can exist before daemon starts

Live source moves never create target slot because a new slot cannot protect
earlier resume position. Pre-create target slot before planned switchover

Without slot, ensure object-storage archive or `wal_keep_size` covers
worst-case outage and backlog. Missing source WAL stops replication rather
than skipping data

## ClickHouse interruptions

walshadow retries bounded ClickHouse failures with reconnect and backoff. Once
retry budget expires, daemon exits and relies on process supervisor restart

Restart replays from durable floor, and generated `ReplacingMergeTree` tables
converge duplicate row versions by `_lsn`

An outage can grow source slot retention, local filtered WAL, and spill usage
Monitor all three alongside destination backlog. If required source WAL is lost,
recovery needs retained archive coverage or a fresh baseline

If ClickHouse remains unavailable:

1. Keep source WAL available through slot or archive
2. Restore ClickHouse connectivity
3. Restart walshadow if supervisor stopped retrying
4. Confirm `emitter_ack` advances
5. Confirm lag returns toward zero

## Managed shadow

Keep shadow in recovery. Do not promote it, vacuum it locally, or write into its
catalogs. Source catalog vacuum and maintenance arrive through filtered WAL
Shadow is not a data-bearing source replica

Shadow's replication connection to walshadow requires a live stream for catalog
boundary capture; archive files provide recovery fallback, not an equivalent
startup mode. Keep connection timeout enabled and investigate attachment failure
instead of bypassing it

Walshadow's shadow-facing sender trusts its client and lacks TLS/SCRAM
Keep that listener on loopback or an otherwise isolated local deployment
Source PostgreSQL and ClickHouse connection security are separate settings

Avoid long-running diagnostic queries on shadow. Sender ignores hot-standby
feedback, so query conflicts can still be canceled by recovery. Type conversion
pins output settings, but matching extension and timezone-data versions remains
a deployment responsibility

## Common startup failures

| Message | Action |
|---|---|
| PostgreSQL version below 16 | upgrade source or use compatible walshadow release |
| `wal_level` is not `logical` | change setting and restart PostgreSQL |
| no usable row key | add primary key, choose replica identity index, or use `FULL` |
| slot missing | create named physical slot or remove slot setting |
| shadow major mismatch | rebuild image with matching `PG_MAJOR` |
| source system ID mismatch | restore correct state/source pairing or perform explicit rebuild |
| source WAL missing | restore archive coverage or rebuild from fresh baseline |
| unsupported source type change | migrate ClickHouse column and set type override |
| `refusing to start: spill directory holds a fail-closed verdict` (exit 65) | earlier run stopped on deterministic verdict; follow [Fail-closed stops](#fail-closed-stops) |

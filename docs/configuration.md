# Configure walshadow

Use `walshadow-stream init` for first config, then choose file edits, live
control commands, or optional source-side config tables

## Connection URLs

Accepted PostgreSQL form:

```text
postgres://user:password@host:5432/database?sslmode=require&slot=walshadow
```

Accepted ClickHouse forms:

```text
clickhouse://user:password@host:9000/database
clickhouses://user:password@host:9440/database
```

Environment variables keep credentials out of command history:

```bash
export WALSHADOW_PG_URL='postgres://replicator:secret@source/app?sslmode=require'
export WALSHADOW_CH_URL='clickhouses://default:secret@clickhouse.example/cdc'
```

## Config file

Minimal standalone config:

```toml
[source]
host = "source.internal"
port = 5432
user = "replicator"
password = "secret"
dbname = "app"
sslmode = "require"
slot = "walshadow"

[ch]
host = "clickhouse.internal"
port = 9000
database = "cdc"
user = "default"
password = "secret"

[stream]
replicate_all = false

[table.public.orders]
replicate = true
initial_load = "copy"
```

Example above names its scope. Omit `[stream]` to replicate every user table,
including tables created later. `init` writes `[source]`, `[ch]`, and chosen
`[table.*]` blocks, leaving that broad default in place

`[table.<schema>.<relname>]` names a table in source database selected by
`dbname` in `[source]`. Use `[database.<dbname>.table.<schema>.<relname>]` to
name a table in another database of the same cluster, which one process
replicates alongside. See [several databases](multi-database.md)

Pass file with `--ch-config`. Loader also merges sibling directory formed by
replacing `.toml` with `.d`, for example `ch-config.d/*.toml`

Invalid values and incompatible mapping fields fail validation instead of
falling back silently. Unknown keys in `[table.*]`, `[namespace.*]`, and
`[database.*]` are errors; other sections ignore them, so check spelling there
when a setting has no effect

## Precedence

Highest value wins:

1. explicit CLI flag
2. optional source PostgreSQL config row
3. merged TOML files

Connection URLs provide defaults below config file values

Use `ctl show` to inspect effective config with passwords masked

```bash
walshadow-stream ctl show
```

## Live control

Common changes apply without restart:

```bash
walshadow-stream ctl add public orders --initial-load copy
walshadow-stream ctl remove public audit_log
walshadow-stream ctl pause
walshadow-stream ctl resume
walshadow-stream ctl source 'postgres://repl@new-primary/app?sslmode=require&slot=ws_new'
walshadow-stream ctl dest 'clickhouses://default@clickhouse.example/cdc'
walshadow-stream ctl reload
```

Apply several values atomically with TOML on stdin:

```bash
walshadow-stream ctl apply <<'EOF'
[ch]
flush_timeout_ms = 250
retry_max_attempts = 8

[namespace.events]
target_database = "event_store"
EOF
```

Control writes `50-api.toml` in config fragment directory, override with
`--control-fragment`. Invalid merged config is rejected and previous fragment is
restored

## Live and startup-only settings

Apply live:

- table and column rules
- per-table metadata column names, `order_by`, `primary_key`, and
  `partition_by`, applied when walshadow creates a table, see
  [Query destination data](destination-tables.md)
- namespace destinations, drop policy, and detach policy
- whether a source `TRUNCATE` clears ClickHouse rows
- pause state
- batch sizes, flush timeout, compression, and retry count
- source and ClickHouse endpoints
- `[stream] skip_attribution` (default `false`): count expected skips and
  filter-dropped records per relation in
  `walshadow_decoder_skipped_records_total`. Adds a map lookup per counted
  record. Skips that can lose rows are always counted and logged as warnings.
  Row locks and page maintenance are not counted

Require restart:

- `replicate_all`
- runtime-config schema
- cluster-wide `[system_columns]` names
- soft-delete mode and TOAST buffering settings
- worker-pool sizes, `--worker-threads`, and memory limits
- backup and shadow bootstrap choices, `--shadow-conf-dir`

Run `walshadow-stream --help` for process and recovery flags. Run
`walshadow-stream ctl help` for live-control commands

## Source-side runtime config

Optional config tables let DBAs change routing and batching with SQL, ordered
at same commit boundary as source data

Install tables, choosing schema if needed:

```bash
psql "$WALSHADOW_PG_URL" \
    -v walshadow_schema=walshadow \
    -f sql/runtime_config_install.sql
```

Enable schema in TOML:

```toml
[runtime_config]
schema = "walshadow"
```

Add a table from PostgreSQL:

```sql
INSERT INTO walshadow.config_table
    (namespace, relname, replicate, initial_load)
VALUES
    ('public', 'orders', true, 'copy');
```

`config_table` also configures destination tables: `order_by` and `primary_key`
as `text[]`, `engine`, and `partition_by`. Use `route` to control
[partition routing](table-selection.md#replicate-partitioned-tables), and
`lsn`, `xid`, `commit_ts`, `is_deleted`, and `leaf` to name metadata columns.
See [Query destination data](destination-tables.md)

`config_namespace` carries namespace defaults: `target_database`, `auto_create`,
`auto_create_name` (the derived-name template, see
[Name auto-created tables](destination-tables.md#name-auto-created-tables)),
`drop_table_strategy`, and `detach_strategy`. Cluster-wide
`[stream] auto_create_name_all` applies only at startup, like `replicate_all`,
so runtime configuration has no column for it

Use `config_column` to configure individual columns. Set `namespace` to schema
name, `relname` to table name, and `attname` to column name. Use `match` for
name patterns and `target_type` to choose a ClickHouse type. Set `nan`,
`pos_inf`, and `neg_inf` to choose
[NaN and infinity substitutes](table-selection.md#replace-nan-and-infinity).
Leave a field NULL to use its TOML setting. An invalid substitute produces a
warning and acts as `reject`, even if another rule supplies a valid substitute

Replace `NaN` with zero and infinities with maximum and minimum decimal values:

```sql
INSERT INTO walshadow.config_column
    (namespace, relname, attname, nan, pos_inf, neg_inf)
VALUES
    ('public', 'orders', 'amount', '0', 'max', 'min');
```

walshadow reads these tables but never writes them. Keep archive credentials
and bootstrap configuration in TOML, not source-side tables

## TOAST buffering

Tune chunk-store buffering independently of inserter count, restart daemon to apply

| `[toast]` setting | Default | Effect |
|---|---:|---|
| `mode` | `clickhouse` | Choose `clickhouse`, `local`, `shadow`, or `disabled` storage for external values |
| `new_mode` | unset | Under `shadow` or `clickhouse`, set `local` to fill the local store while the old mode serves reads |
| `local_dir` | `<spill-dir>/toast` | Directory holding the `local` store |
| `put_batch_rows` | 65,536 | Seal chunk INSERT after this many rows |
| `put_batch_bytes` | 67,108,864 | Seal chunk INSERT after this many body bytes |
| `connections` | `ch.inserter_pool_size` | Limit concurrent chunk-store connections |
| `read_ahead` | `true` | Fetch and decode external values ahead of planning |
| `source_horizon_pin` | `true` | In `shadow` mode, hold source vacuum horizon for values still pending |

Builds with cargo feature `rocksdb` accept `[toast.rocksdb]`. Its presence makes
RocksDB under `<local_dir>/index.rocksdb` the index of the `local` store: puts
and lookups skip the built-in index, and body compaction learns freed bytes
from RocksDB compactions. An existing store is converted on first start. The
conversion is one way: without the table, or with `shadow`, a converted store
refuses to open. Remove `local_dir` and bootstrap again to go back. Other builds
reject the table

| `[toast.rocksdb]` setting | Default | Effect |
|---|---:|---|
| `cache_bytes` | 1,073,741,824 | Block cache, lookups slow once the decompressed index outgrows it |
| `block_bytes` | 4,096 | Data block size, larger blocks compress better and cost more per cache miss |
| `write_buffer_bytes` | 268,435,456 | Memtable size per column family, two families, larger buffers write fewer index bytes |
| `merge_width` | 4 | Runs merged at once, wider merges write less and release old versions later |
| `compression` | `zstd` | `zstd` or `lz4` |
| `shadow` | `false` | Keep the built-in index serving reads and compare every lookup against RocksDB, for testing |

Both seals apply to bootstrap and WAL chunk writes. Each bootstrap drain holds
its own batch, so more lanes can multiply buffered chunk bodies. A byte seal
can overshoot by one chunk. Smaller seals reduce buffering and create more
ClickHouse parts; fewer connections reduce concurrent INSERT buffers but can
reduce throughput

For smaller buffers, retain connection parallelism and lower batch limits:

```toml
[toast]
put_batch_rows = 256
put_batch_bytes = 4194304
```

The three buffering settings require positive integers.
`[bootstrap] lanes` and `[ch] inserter_pool_size` controls are independent

Read-ahead overlaps external-value reads and decoding with WAL processing.
It allows one concurrent read per bridge worker and up to 4096 queued requests.
In `shadow` mode, queued reads of one TOAST relation share a round trip, up to
256 values or 64 MiB each, and up to 65,536 requests queue.
A shared round trip carries only reads the shadow has already replayed past; a
read ahead of replay goes alone.
A row planned while its read is still queued fetches the value itself.
Set `[toast] read_ahead = false` to disable it.

Read-ahead shares `[memory] resident_payload_max` with foreground processing.
It preserves foreground value-reserve space and yields memory when foreground
work needs it. Requests that cannot fit, have not started when needed, or fail
to resolve a value fall back to foreground resolution.

Use `toast_values_read_ahead_total` to count reads started early and
`toast_value_wait_seconds` to measure planning's wait for their results.
Fetch counters include reads started early.

### Value mode

`mode = "clickhouse"` stores large values in ClickHouse. This is default and
keeps value history outside shadow PostgreSQL

`mode = "local"` keeps the same chunk history in an append-only log under
`local_dir` walshadow owns. Reads are local lookups, chunks arrive from decoded
WAL and bootstrap like the ClickHouse mirror, and versions a newer one replaced
drop once the persisted floor passes it. Startup refuses a store whose
coverage does not reach the resume position, so restore it together with
`--spill-dir`. Losing the directory loses values, so recovery needs a fresh
bootstrap. Buffering settings above apply, except
`connections`

#### Migrate from ClickHouse to local

1. Set `new_mode = "local"` beside `mode = "clickhouse"` and restart. The
   mirror keeps serving reads and taking chunks. Every commit from the
   resumed floor on also writes its chunks to the local store, and walshadow
   copies every mirror row into it
2. Wait for log line `local TOAST store caught up`, which follows the copy
3. Set `mode = "local"`, remove `new_mode` and restart. Boot refuses a store
   that never caught up

The local store holds what the mirror held, so a version a merge already
collapsed stays lost. In `local` mode walshadow neither reads nor writes
mirror tables `pg_toast_<database oid>_<toast oid>`, so drop them after
step 3. Restarting in plain `clickhouse` mode before step 3 discards the
local store, so a later migration starts over. A fresh bootstrap restarts it
too

`mode = "disabled"` keeps no value store and writes no chunks. A value can
still be restored when its chunks appear in the same transaction's WAL.
Otherwise, it becomes NULL, or the column type's default when target is not
Nullable, and increments `toast_values_filled_default`. Bootstrap skips TOAST
relations, so existing external values load as NULL. Use this when ClickHouse
does not need large values and their storage cost is not justified

`mode = "shadow"` is deprecated. Use `mode = "local"` to keep large values on
local disk. Existing deployments can [migrate to local](#migrate-from-shadow-to-local)
without a fresh bootstrap

**Costs and constraints:**

- Shadow stores TOAST heaps and indexes while it runs. For a TOAST-heavy
  database, these files may account for most database storage. User heaps
  present at bootstrap stream without being copied to disk
- Shadow also stores every relation created after bootstrap, including plain
  heaps. This increases shadow disk use and replay work
- Shadow can remove a value before ClickHouse writes its row during heavy lag,
  table maintenance, truncate, drop, or restart. Affected destination value
  becomes NULL, or column default when destination column is not Nullable
- `source_horizon_pin` stops source VACUUM from removing values pending rows
  still reference, by reporting an xmin as hot-standby feedback. It samples
  source snapshot every second over one more SQL connection. It holds back
  cleanup of every table in source cluster while ClickHouse lags. Set
  `[source] slot` so pin holds while walshadow is disconnected, and watch
  `SELECT age(xmin) FROM pg_replication_slots` against
  `autovacuum_freeze_max_age`. Setting it `false` releases xmin slot holds
- Buffering settings above have no effect because this mode writes no chunks
- Changing mode requires a fresh bootstrap, except the migration to `local`
  below

#### Migrate from shadow to local

1. Set `new_mode = "local"` beside `mode = "shadow"` and restart. Shadow keeps
   serving reads. Every commit from the resumed floor on writes its chunks to
   the local store, and walshadow copies each source TOAST heap shadow holds
   into it, which needs the same source grants as a COPY load
2. Wait for log line `local TOAST store caught up`. It follows once the
   resolved floor passes the source position after the last copy
3. Set `mode = "local"`, remove `new_mode` and restart. Boot refuses a store
   that never caught up

The switch is one-way: in `local` mode shadow stops replaying TOAST heaps.
Restarting in plain `shadow` mode before step 3 discards the local store, so
a later migration starts over. A fresh bootstrap restarts it too

See [shadow value mode limitations](limitations.md#shadow-value-mode)

### Value size cap

`[memory] inline_value_max` (default 1 GiB) caps decoded size of one external
value. walshadow does not fetch values over cap. By default, it writes NULL, or
column type's default for a non-Nullable column, and increments
`toast_values_filled_oversize`. Set `inline_value_overflow = "error"` to fail
transaction instead

```toml
[memory]
inline_value_max = 67108864
inline_value_overflow = "error"
```

Both settings apply to initial load and WAL processing in every value mode

### Memory budget

`[memory] resident_payload_max` controls backpressure for payload bytes held
while decoding, planning and batching rows. A ClickHouse tail's output pool
covers them once sealed into an INSERT. New work waits when its pool is full.
Default is one half of cgroup memory limit, or host memory without a cgroup limit, with
a 512 MiB minimum. This default assumes a dedicated host or container. Set an
explicit limit in shared environments

Each decoder reserves `[memory] value_reserve` bytes (default 64 MiB) for value
resolution. Other pipeline work cannot use this memory. Total reserved memory
is `decoder_pool_size * value_reserve`

`inline_value_max` rejects values; it does not contribute to reserved memory.
A decode request larger than total reserved memory runs alone and may
temporarily take payload use above `resident_payload_max`. Such requests
increment `memory_budget_overshoots_total`; waits behind them increment
`memory_budget_big_leaf_waits_total`. Raise `value_reserve` when these waits are
common and more memory is available

```toml
[memory]
resident_payload_max = 1073741824
value_reserve = 67108864
```

Both settings apply at startup. Total reserved memory must fit within half of
`resident_payload_max`, and remaining memory must hold one pending batch.
walshadow rejects invalid combinations

ClickHouse tails bound sealed encoder buffers by startup `[ch] byte_budget`,
including spare vector capacity. Each batch targets that budget divided by
inserter count, keeping concurrent inserts within a byte limit. Partial batches
across tables share another `byte_budget`; a producer waiting to hand off a
sealed batch can hold one additional batch. A batch above `byte_budget` waits
until no other batch holds budget. Native client buffers remain additional costs

Sealed-buffer permits stay held through resolution, retries and insert completion.
After resolution each Native block is serialized once, compressed with
`[ch] compression`, and kept in that form until every destination acknowledges
its INSERT. Its permit then settles to memory those bytes occupy, which can
exceed their length. Output beyond what a batch reserved, such as frame overhead
on incompressible data, is held without waiting. Each resolver also reserves
workspace on top of `byte_budget` for one block's compressed output and frame
scratch, plus 64 MiB for oracle request and response when the tail has an
oracle. Resolver count follows oracle bridge concurrency, or one without an
oracle. Blocks needing more workspace than that reserve seal one at a time.
An INSERT carries several blocks, sealed at 1,048,576 rows, 16 MiB of column
bytes, or once oracle request size fills, while batch limits still bound each
INSERT. `walshadow_resident_raw_bytes_total` over
`walshadow_resident_stored_bytes_total` reports how far sealing shrinks held
blocks. `walshadow_buffer_bytes{buffer="insert_output"}` and
`walshadow_buffer_bytes{buffer="batcher_open"}` report bytes held by output
pools and open batches
This pool is separate from decoded-payload admission to avoid circular waits.
Live byte-budget reductions lower flush thresholds; increasing sealed-buffer
capacity requires restarting walshadow

`walshadow_process_threads` reports OS threads

## Shadow PostgreSQL settings

When walshadow starts shadow, it rewrites `postgresql.conf` and clears
`postgresql.auto.conf`, discarding `ALTER SYSTEM` changes. To keep custom
settings across restarts, set `--shadow-conf-dir` to an existing directory
of `*.conf` files. Keep it separate from `--bootstrap-shadow-data-dir` so
configuration files survive shadow recreation

```text
# /etc/walshadow/shadow.d/tune.conf
shared_buffers = '4GB'
max_wal_size = '16GB'
checkpoint_timeout = '15min'
```

PostgreSQL loads these files through `include_dir` after walshadow's defaults
for `shared_buffers` (256 MB), `max_wal_size` (512 MB) and `min_wal_size`
(128 MB). Required settings for recovery, sockets, `fsync` and bridge loading
come last and take precedence. Check `pg_settings.sourcefile` on shadow to
see where a setting came from

Run `SELECT pg_reload_conf()` after editing reloadable settings in an included
file. A new `--shadow-conf-dir` path takes effect when walshadow next starts
shadow PostgreSQL. With `--keep-shadow-running`, walshadow can reuse the running
server and its existing configuration

## Backup archive

Configure wal-g-compatible object storage for object-store bootstrap, WAL
refill, or object-store table loads

```toml
[backup]
archive = "s3://my-bucket/walshadow"
region = "us-east-1"

[bootstrap]
mode = "object_store"
backup_name = "LATEST"
object_store_parallelism = 8
```

Supported archive schemes are `s3://`, `gs://`, and `file://`. Prefer ambient
cloud credentials. When using static S3 credentials, set both `access_key` and
`secret_key`

### Process-only deployment

Pass `--keep-shadow-running` or set `WALSHADOW_KEEP_SHADOW_RUNNING=true` to
leave managed shadow PostgreSQL running when walshadow exits. On startup,
walshadow checks recovery mode, data directory, restore command and bridge
configuration before adopting it, and fails startup rather than restarting
PostgreSQL. A changed shadow port or socket directory surfaces as a connection
failure during that check, not as a named mismatch. Extension replacement and
increases in bridge worker count still require a separately planned PostgreSQL
restart. `primary_conninfo` needs no restart: walshadow repoints an adopted
shadow at its own walsender by reload.

For systemd, install `deploy/walshadow.service.d/process-restart.conf` as
`/etc/systemd/system/walshadow.service.d/process-restart.conf` and run
`systemctl daemon-reload`. Launcher must `exec` walshadow, so MainPID receives
SIGTERM. Drop-in scopes signals to walshadow; stopping unit deliberately leaves
shadow running. Stop shadow explicitly with `pg_ctl` when retiring instance.

When upgrading from a binary without `--keep-shadow-running` support, install
replacement binary and drop-in, reload systemd, then signal only running MainPID
with
`systemctl kill --kill-who=main --signal=SIGKILL walshadow`. Automatic restart
launches replacement binary and adopts running shadow from last durable cursor.
When running binary supports shadow preservation, use normal
`systemctl restart walshadow` and graceful checkpointing.

`--archive-prefetch` controls concurrent archive downloads, default 4, range
1–64. Downloads overlap filtering and decoding, with ordered consumption and
a bounded queue. At most approximately `(prefetch + 2) * 16 MiB` of decoded WAL
is retained, plus decompressor and pipeline buffers. That memory is not charged
to `[memory] resident_payload_max`, so raise this only where the unmetered half
of the host has room. Segments decode straight into memory over the same
decrypt and decompress path as `wal-fetch`, so recovery writes no staging files
and an interrupted leg leaves none behind.

Archive recovery runs through normal checkpoint, pause, metrics and signal
handling. Restart cursor remains bounded by durable WAL, shadow replay and
oldest unacknowledged transaction. Graceful exit drains pipeline and writes a
final checkpoint. Prefetched bytes never advance durable cursor.

Object-store table backfills honor `[bootstrap] object_store_parallelism`,
defaulting to 8 when absent. This controls concurrent parts, not ClickHouse
inserter count.

A backup pass that fails before reading any backup data, such as a backup it
cannot resolve, a delta backup, a lineage mismatch or an archive gap, keeps its
tables pending and retries the pass: first after 30 seconds, then at doubling
intervals up to 10 minutes, logging an error each time. The source database is
not read.

`[bootstrap] copy_fallback` defaults to `true`. A `base_backup` or
`object_store` pass that fails after it started reading backup data retries its
tables through source COPY, one table at a time. Set `copy_fallback = false` to
leave such failures pending until restart. Fallback preserves original load LSN
and persists COPY mode before reading source; restarts resume recorded mode even
if fallback is subsequently disabled. COPY adds source database read load.
Completed or publishing staging tables never fall back. This option does not
apply to greenfield bootstrap or publication failures. Failed COPY remains
pending until restart.

`walshadow_archive_fetch_seconds_total` sums fetch durations across concurrent
requests, including decrypt and decompression. `walshadow_archive_replay_seconds_total`
measures filter/dispatch time including downstream backpressure. Compare rates
with archive segments and queue depth to locate remaining serialization.

`walshadow_archive_wait_seconds_total` measures pump waits for prefetched WAL;
`walshadow_worker_seconds_total{worker="pump",state="blocked_out"}` measures
sends blocked behind the decoder queue. These distinguish insufficient fetch
concurrency from downstream backpressure.

`walshadow_worker_seconds_total{worker,state}` is the wall time of every serial
worker (`pump`, `queue`, `batcher`, `inserter` summed over the pool, and
`backup_tap`, `backup_walk` during a bootstrap) split into states: `busy` (its
own work), `idle` (waiting for input), `blocked_in` (waiting on a result it
already requested: the queue's decode job, the pump's catalog boundary hold)
and `blocked_out` (waiting to hand work downstream or for its memory budget). For
`pump` and `queue` the states are disjoint and sum to ~1 s/s; the worker whose
`busy` is near 1 s/s is the bottleneck. `batcher` is summed over every running
tail: one live, more during a bootstrap or backfill. Time is credited when a
span ends, so a stall longer than the scrape interval reads 0 and then one
burst. The resolver pool between batcher and inserter, which calls the oracle
and compresses blocks, has no row:
`batcher` `blocked_out` with idle inserters points at it. `inserter` busy includes
the ClickHouse round trip, failed attempts included. `backup_tap` and
`backup_walk` run once per backup part in parallel, and `backup_tap` busy
includes its wait on `backup_walk`. `queue` busy includes TOAST fetches.

### Object-store backfill restart

`spill/backup_backfill/backup_replay.json` carries an object-store pass across
a restart. It pins the backup name, the relation mappings and the staging table
UUIDs; a mismatch on any of them discards the file and restarts the pass.
Staging tables and TOAST mirrors survive, so a resumed pass keeps the rows an
earlier attempt inserted. ClickHouse may receive duplicate rows after a crash;
`ReplacingMergeTree` resolves them at unchanged row keys and `_lsn` values.

Every phase records only behind proven inserts, so a restart repeats work and
never skips it:

- page walk, per heap file. An archive part holding no `pg_xact` or
  `pg_multixact` segment and no unrecorded heap file is not fetched again.
  Transaction-status files are always re-read: the visibility gate rebuilds its
  whole view on each attempt
- deferred TOAST replay, as a byte offset into the spool
- WAL gap replay, as the lowest LSN a resumed replay must re-read. That is the
  oldest transaction still buffered when the last segment closed, so a
  transaction spanning the boundary replays whole

Checkpoint after completed batches, targeting 30 seconds between saves. Slow
fetches or inserts can extend that interval. Restart repeats archive
validation.

Runs without a checkpoint repeat the backup walk. Do not synthesize
an offset from read progress: prefetched rows may not have reached ClickHouse.
Passes producing undecided visibility rows restart their pass from whatever
walk progress they recorded.

A resumed pass logs what it skipped under `walshadow::backfill` at info:
`resuming backup page walk` names the recorded file count before the walk
starts, `backup page walk resumed` names the heap files declined and the
archive parts never fetched once it ends.

### Resumable COPY

`initial_load = 'copy'` reads the table in heap-block chunks, one
`COPY (SELECT … WHERE ctid >= … AND ctid < …)` per chunk under its own insert
tail. `backfills.toml` records the next block only once that tail proved its
rows durable, so a restart repeats at most one chunk. Repeated rows carry the
same `_lsn = S` and collapse.

`[bootstrap] copy_chunk_blocks` sets the chunk size in 8 KiB pages, defaulting
to 131072 (1 GiB, PostgreSQL's segment size). A table smaller than one chunk
issues a single unqualified COPY.

The cursor is paired with the relation's filenode. `VACUUM FULL`, `CLUSTER`,
`TRUNCATE` and rewriting `ALTER TABLE` relocate rows, so a filenode change
between chunks restarts the table rather than resuming into pages that no
longer hold the same rows. Chunk predicates need a TID range scan; leave
`enable_tidscan` on at the source.

COPY rows arrive detoasted, but later updates that leave a large value
unchanged carry its TOAST pointer, which resolves only from the chunk mirror.
In `clickhouse` and `local` value modes a COPY load therefore first copies the
table's TOAST heap into the mirror at `_lsn = S`. For a selection applied live, streaming
waits at the selection point until that copy finishes, so size maintenance
windows for large TOAST heaps. A load falling back from `base_backup` or
`object_store` copies it once COPY starts, after streaming has moved on;
updates applied in between can still store NULL. The source role needs `USAGE`
on schema `pg_toast` and `SELECT` on TOAST heaps, which `pg_read_all_data`
grants; without it the load fails and stays pending. `backfills.toml` records
the copy, so a restart does not repeat it.

The COPY session pins `TimeZone`, `DateStyle`, `IntervalStyle`,
`extra_float_digits` and `bytea_output` to the values the shadow bridge worker
uses, so values selected as text render as streamed rows do regardless of role
or database defaults.

Spill-dir state files `backfills.toml`, `toast_retires.toml` and
`visibility_carry.toml` record the source system identifier; boot rejects
files another source wrote. A file without the field loads
once and is rewritten with it. An unreadable `backfills.toml` stops boot:
removing it re-runs every load and can orphan `__wsstg` staging tables.
Greenfield bootstrap records every table it loaded as done there, so the first
live boot streams those tables instead of loading them again.

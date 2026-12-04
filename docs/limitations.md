# Limits

Review these limits before production use

## PostgreSQL

- PostgreSQL 16, 17, 18, and 19, daemon rejects unaudited majors
- shadow PostgreSQL major must match source major
- one process replicates every database its config names
  ([several databases](multi-database.md)); adding or removing one needs a
  restart, and existing rows load from a backup only for the database
  `[source] dbname` names
- `wal_level = logical` required
- every replicated table needs usable replica identity
- prepared transactions are not supported for production use; commit and abort
  records are handled, but full restart and bootstrap cases are unvalidated
- sequence state is not replicated, values already stored in table rows still replicate
- shadow keeps every tablespace inside its own data dir, as PostgreSQL's
  in-place tablespace, so catalogs of a database stored in a user tablespace
  count toward shadow disk use. `ALTER DATABASE … SET TABLESPACE` fails on
  source while a bootstrap or backfill session holds that database; retry
  once it finishes
- partitions replicate through their root only; see
  [partitioned tables](table-selection.md#replicate-partitioned-tables). Root
  renames, root replica identity changes, and attaching a partitioned table as
  subtree leave partitions using old root information until each
  partition's next schema change. A deployment bootstrapped before partition
  routing refuses to start once its database holds a partition; re-bootstrap it
- unplanned primary promotion is not supported

Unsupported behavior is not uniformly rejected at startup. Review source schema
and workload limits before attaching

## ClickHouse

- destination uses ClickHouse Native protocol
- [key column type changes](schema-changes.md#migrate-a-rejected-key-type-change)
  ClickHouse refuses require manual migration
- `CREATE TABLE` omits a fast default only shadow PostgreSQL can render (raw
  arrays); the table it creates is empty, and `ADD COLUMN` resolves the
  default through the oracle
- `time` mapping requires ClickHouse `Time64` support
- [NaN and infinity substitutes](table-selection.md#replace-nan-and-infinity)
  for decimals do not apply to column defaults or array elements. Adding a
  decimal column with a `NaN` default fails in ClickHouse. A decimal array
  containing `NaN` or either infinity stops replication
- extra decimal places are discarded without rounding. Values exceeding
  configured decimal precision may still replicate; replication stops only
  when a value is too large for underlying decimal storage
- date and timestamp values are written without checking ClickHouse calendar
  limits. Values outside supported ranges can return incorrect dates or times
  without stopping replication
- same-named tables from different PostgreSQL databases share one destination
  and merge their rows into it, silently. Derived names carry `$schema$`, so
  schemas do not collide, but databases do. Separate them with
  `target_database`, `target_table`, or an `auto_create_name` carrying
  `$database$`, see
  [Choose shared or separate destinations](multi-database.md)
- `base_backup` and `object_store` table loads publish with staging-table swap, database must support `EXCHANGE TABLES`
- backup rows inserted into staging do not fire destination materialized views, live rows copied back after swap can fire twice

## Types shadow PostgreSQL converts

Values outside walshadow's own codec set (arrays beyond
[built-in elements in one layer](destination-tables.md#default-type-mapping), `hstore`, enums,
ranges, domains, extension types) are converted by shadow PostgreSQL in
batches, one request per Native block needing conversion. Native map
destination types still require this conversion; prepared sending and
compression do not remove shadow requests

- a value shadow PostgreSQL cannot convert stops the batch and names the
  column and row, rather than writing a substituted value
- a multidimensional array does not fit the default one-layer `Array(...)`
  mapping; map the column to a matching nested `Array(Array(...))` instead
- greenfield bootstrap runs before shadow exists, so it starts temporary
  PostgreSQL to convert these values, copying source catalog rows needed for
  mapped column types

## Ordering and consistency

- committed end state converges by source row key and `_lsn`
- updates from different tables inside one PostgreSQL transaction may become visible in ClickHouse at different moments
- restart can resend acknowledged-nearby rows, generated table engine deduplicates them during merge or `FINAL`
- `tee` tables using engines other than `ReplacingMergeTree` keep duplicate rows after retries
- destination queries without `FINAL` can observe multiple row versions until background merge
- initial-load rows use backup start as `_lsn` and can show stale or incorrect
  values until backup-window replay writes newer row versions, see
  [large values](#large-values)
- bounded ClickHouse retry exhaustion stops daemon, supervisor restart continues from persisted floor

## Initial loads

- transactions open past greenfield handoff resume from their first buffered
  record, using source or archived WAL; missing history stops replication.
  Rows written before replay starts wait in `<table>__wspending` until commit
  or abort determines visibility
- retain shadow transaction history across restarts; missing `pg_xact` status
  leaves pending rows unpublished. Boot logs unresolved xids and reports
  `walshadow_pending_undecidable_xids` alongside `walshadow_pending_outstanding_xids`
- backup rows with mapped external TOAST values render from walked chunk mirrors
  without source SQL scans. They spool to bootstrap scratch until every walk
  lane flushed its chunks and the backup-window leg replayed; inline values and
  unmapped external columns need no wait
- restored TOAST page images in backup-window WAL mirror every chunk they
  carry, repairing pages the backup copied mid-write. They date from the page's
  own version or earlier: a chunk's own insert in the window, or backup start
  for chunks written before it. Walked chunks never outrank them
- greenfield bootstrap reads deferred external values at heap page LSN or
  backup start, whichever is later. It skips a backup row whose value cannot be
  reassembled only if backup-window replay deleted or updated that row's heap
  slot on a route that keeps deletes. Skipped rows increment
  `walshadow_bootstrap_replay_covered_rows_total`. Other failures stop loading,
  as do all such failures during per-table loads. Use a newer backup or
  `initial_load = 'copy'`
- a multixact xmax the backup's `pg_multixact` cannot bound stops the load, with
  the same remedies
- walked rows stream through bounded channels into configured inserter pool;
  user table data never lands in shadow catalog. Unknown visibility spills to
  bootstrap scratch files until transaction logs arrive
- `--bootstrap-max-rate-kib` caps direct backup transfer at configured rate;
  window WAL stays unthrottled
- `--bootstrap-wind-down-secs` controls live window wait for transactions open
  across handoff (default 5, zero skips waiting). Timeout resumes pump below
  `end_lsn` at oldest buffered record; increasing wait reduces these rewinds
- DDL during greenfield bootstrap is unsupported; affected relations may be
  skipped or fail the load
- `copy`, selected by default by `init`, scans selected table through PostgreSQL
  SQL path, source account must be able to read every row
  Rows hidden by row security are skipped without an error
- `copy` in `clickhouse` value mode also copies the table's TOAST heap, needing
  `pg_read_all_data` at source; a live selection holds streaming at the
  selection point until it finishes. COPY falling back from a backup load
  copies it later, so updates between can store NULL for unchanged large values
- `base_backup` transfers cluster-sized backup even for one table
- `object_store` requires full wal-g backup and continuous archived WAL, including archived
  timeline history, to selection point
- promotion between object-store backup and selection point follows the branch the
  stream proved, which gap replay requires archived history to match; reject backups
  extending beyond ancestor fork point
- old object-store backup with intervening catalog changes can be rejected, use newer backup or `copy`
- an interrupted `object_store` load allows up to three attempts using same backup
  to avoid duplicate rows. If checkpoint and temporary data files survive, retry skips
  extraction. Otherwise, it discards partial data and extracts again. Failed cleanup
  counts as an attempt and keeps chosen backup. Manual intervention is required after
  three attempts, if saved recovery state is unreadable or names no backup, or if load
  uses another mode
- `initial_load = "none"` never reconstructs rows which existed before selection and receive no later change

## Large values

Default `clickhouse` value mode uses persistent TOAST chunk mirrors. Missing
required mirror tables stop replication, see
[large toasted values](destination-tables.md#large-toasted-values)

PostgreSQL reuses a TOAST value ID only after all chunks of its previous value
are gone. During backup, chunk mirrors can contain both old and new values
under that ID. Initial-load rows read values at heap page LSN or backup start,
so chunks from restored page images can cause them to read an old value.
Backup-window replay writes correct values at commit LSN. If reassembly fails,
greenfield bootstrap skips a backup row only when replay deleted or updated its
slot.
After replay, `FINAL` returns correct values; reads without it can still return
old values until merges finish

### Shadow value mode

`[toast] mode = "shadow"` is deprecated. Existing deployments can
[migrate to local mode](configuration.md#migrate-from-shadow-to-local)
without a fresh bootstrap. Shadow mode serves greenfield bootstrap and live CDC
with these limitations:

- **Partial reclamation fence.** `[toast] source_horizon_pin` holds source
  xmin so prune and vacuum keep values pending rows reference. It does not
  cover `TRUNCATE`, `DROP TABLE`, rewrites, bootstrap window, slot
  invalidation, or time disconnected without `[source] slot`. Shadow applies those
  as soon as WAL arrives, while rows wait for ClickHouse. If shadow removes a
  value before ClickHouse writes its row, the value becomes NULL and increments
  `toast_values_filled_superseded`. Pin also delays cleanup and freezing
  across source cluster for as long as ClickHouse lags
- **Shadow stores required data, not only catalog state.** Losing shadow does
  not lose a ClickHouse chunk mirror, but it does lose values stored by this
  mode. Recovery requires a fresh bootstrap
- **One-way migration.** After switching to `local`, returning to `shadow`
  requires a fresh bootstrap

Shadow reads current generation directly, avoiding mirror's mixed-generation
ambiguity described above. A reused value ID can still return a newer value.
PostgreSQL reissues an ID only after all its chunks are gone, so replacement
chunks postdate referring record. Reads compare chunk `xmin` with highest
transaction ID assigned when that record was written. Newer chunks increment
`toast_values_filled_generation` instead of returning replacement bytes,
whether complete or partial. Sampling at 1 MiB WAL intervals and frozen `xmin`
values can hide reuse, so passing this check does not prove a value is original

### Local value mode

`[toast] mode = "local"` follows mirror semantics, including generation
ambiguity during backup described above. Differences:

- **Store is required data.** Losing `local_dir` loses values. Recovery
  requires a fresh bootstrap
- **Versions drop at the resolved floor.** Reads below the persisted floor can
  miss an older version, where a ClickHouse mirror could still hold it until
  a merge
- **Migration from shadow is one-way.** Local mode stops replaying TOAST heaps
  into shadow, so returning to `shadow` requires a fresh bootstrap. The
  migration copies TOAST heaps from source, not shadow
- **Migration from ClickHouse is one-way.** Local mode stops writing the
  mirror, so returning to `clickhouse` requires a fresh bootstrap. The
  migration copies mirror rows as merges left them

## Not an HA system

walshadow consumes PostgreSQL failover decisions, it does not make them. It
does not provide leader election, old-primary fencing, synchronous durability,
DNS movement, or promotion orchestration

Use [planned switchover protocol](failover.md) and retain independent source
backups

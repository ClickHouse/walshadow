# Transactions crossing bootstrap

Prove pending-row recovery across load modes and transaction outcomes. Row WAL
can predate backup redo while commit or abort lands after handoff, leaving replay
unable to reconstruct those rows

Pending tables, durable outcome ledger, live settlement, and boot recovery exist
See [initial-load architecture](../architecture/bootstrap.md),
[pending storage](../src/backfill/visibility_pending.rs), and
[initial-load limits](../docs/limitations.md#initial-loads)

## Retain deciding evidence

Define recovery when required transaction status ages out. Pending copies receive
neither vacuum's frozen hints nor removal of aborted tuples, so missing status
leaves rows unpublished indefinitely. Keep value history available until pending
rows settle, including across restart

Investigate using `XLOG_RUNNING_XACTS` to bound outstanding xids. Extend
[`parse_running_xacts`](../src/filter/main_data.rs) to read the xid array and
respect `subxid_overflow`. Absence from a snapshot cannot distinguish commit
from abort. Records arrive from bgwriter and checkpoints

Coordinate [parallel bootstrap decode](performance.md) completion with pending
rows and deferred TOAST. Scratch writes alone cannot acknowledge deferred tuples

## Completion

[Pending-row tests](../tests/bootstrap_pending_shapes_ch.rs) cover updates,
deletes, multixact updaters, subtransactions, and external values during direct
bootstrap. Add transactions begun during backup. Repeat for object-store
bootstrap and per-table backup loads, stating which WAL history must remain
available

Hold one row under two concurrent lockers across backup and resolution, so its
xmax is a lock-only multixact, and assert row reaches ClickHouse. Add
counter-boundary drills for multixact wraparound, truncated or unwritten
multixact members, and pending xids crossing an epoch. Derive segment geometry
from PostgreSQL major and isolate each reset in a fresh stopped cluster.
[Truncated pg_xact](../tests/pending_wraparound_ch.rs) covers pending xids whose
status segment shadow removed

Restart before settlement and after promotion but before ledger persistence.
Interrupt pending-table cleanup and staged publication. Cover outcomes arriving
between replay cut and ledger registration, including failure of source status
query. Assert exact rows, deletion state, original load version, restart position,
and pending-table cleanup. Keep per-table load rejection coverage separate

DDL during initial load remains unsupported. Define cancellation or restart for
destructive and type-changing DDL before adding support, preserving staging and
convergence boundaries

## Reduce source SQL reads

Backup-based initial loads issue no source SQL scans for user rows. Explicit
`initial_load = "copy"` still scans selected table and remains `init`'s default.
Backup rows read external values from chunk mirrors populated during page walk
and window replay. [Bootstrap ordering](bootstrap_ordering.md) covers read
bounds and replacement evidence. Keep WAL replay behind required chunk writes

To remove all source SQL, also build descriptors from copied catalogs, convert
types while preserving source OIDs without reading source catalogs, and replace
slot, preflight, and runtime-config queries. Keep these dependencies explicit.
Copying all user heaps into shadow to serve COPY would make it a full replica

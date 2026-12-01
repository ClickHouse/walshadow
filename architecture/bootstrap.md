# Initial loads

![Bootstrap data paths](bootstrap.svg)

An initial load combines existing rows with changes arriving while they are
read. A physical backup is a mixture of page states, so walking heap pages alone
cannot produce a consistent destination

## Greenfield bootstrap

Backup files feed two paths: catalog and recovery files build shadow, while
selected user pages become candidate destination rows. A visibility gate uses
tuple hints, backup transaction logs, and backup-window WAL outcomes to decide
which rows belong in initial state. User tablespaces land inside shadow's data
dir as in-place `pg_tblspc/<oid>` directories, since their source locations do
not exist here. Streamed `CREATE TABLESPACE` lands the same way

Concurrent WAL replay covers changes during backup. Walked rows carry an older
coverage version so later committed changes win at destination. Bounded channels
and spill constrain memory while backup and insertion proceed independently

Shadow is not ready during this phase. Start temporary PostgreSQL and copy source
catalog rows needed to convert mapped column types. Use this instance for values
that need PostgreSQL's type conversion

Rows with external values wait until page walk and window replay finish writing
chunk mirrors. Window page images restore missing chunks from every tuple on
each image, including tuples outside that WAL record's operation, except slot an
insert fills, which mirrors at insert LSN. Other image tuples date from their
slot's birth: its last replayed insert, else backup start, capped by page LSN.
Walked and inserted rows for a slot then share or precede that version, so a
merge collapsing them cannot lift a chunk above its referrers' bounds.
Committed window inserts hide walked
copies of their slots below insert LSN, so a copy taken after value-ID reuse
cannot splice into reads of older value. Read mirrors at heap page LSN or backup
start, whichever is later: late page copies can reference chunks recovered only
by window WAL, while later reads could see a reused value ID. Keep backup start
as row version and resume position. If a value cannot be reassembled, drop its
row only when window replay emitted a tombstone or newer version for that
tuple's slot. Otherwise retry all row values at backup start and stop loading if
they remain unreadable

Rows written before backup redo can remain undecided after handoff. Retain them
in pending tables beside destinations until commit or abort decides visibility.
Promote survivors at original coverage version so later streamed changes win

Handoff waits for required insertion and recovery work, then persists restart
position before steady streaming advances it. Transactions still open can lower
resume position into backup window. See
[remaining visibility work](../plans/bootstrap.md)

## Per-table loads

`initial_load = "copy"`, selected by default by `init`, scans selected table
through PostgreSQL for visible rows and detoasted values. Backup-based loads
use page walk and WAL replay without replacing existing shadow. Destination
staging separates partial initial state from published table

Replay of archived WAL between backup and selection point follows the branch the
stream proved, cross-checked against archived history. Reject backups whose redo
or finish lies outside that branch, including loads without gap replay

For backup-based table loads, a durable ledger tracks load and swap progress
After staged rows are ready, table exchange publishes them and live changes are
reconciled. Restart must distinguish a swap that has already happened from one
still pending; otherwise retry can replace newer destination state

An interrupted load resumes rather than repeating. Each phase records progress
only behind rows the destination has proven durable, so a restart replays a
bounded overlap and the load version collapses the repeats. Recording ahead of
that proof would instead skip rows, so ordering between walk, gate and
destination acknowledgement is what the resume state rests on. Staging tables
and chunk mirrors are retained across the restart, which makes the recorded
progress meaningful. Anything that could have relocated rows underneath it,
a fresh backup, changed mappings, a rewritten source relation, discards the
state instead

Staging changes what destination materialized views observe. See
[table selection](../docs/table-selection.md) and
[initial-load limits](../docs/limitations.md#initial-loads) before deployment

## Implementation

Start in [bootstrap](../src/backfill/backfill_bootstrap.rs),
[window replay](../src/backfill/bootstrap_window.rs),
[visibility gate](../src/backfill/visibility_gate.rs),
[pending visibility](../src/backfill/visibility_pending.rs),
[table backfill](../src/backfill/backup_backfill.rs), and
[staging](../src/backfill/backfill_staging.rs)

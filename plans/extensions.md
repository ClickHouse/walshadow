# Optional capabilities

Keep these ideas scoped to a consumer and a proof of value. Retain proposed
interfaces and dependencies so other workstreams can account for them before
a deployment promotes one into a standalone implementation plan

## Independent destination progress

[Named ClickHouse instances](../docs/destination-tables.md#route-to-named-clickhouse-instances)
share acknowledgement. Let each destination make progress during another's
outage only if the shared source slot can release WAL safely. Track contiguous
acknowledgements per destination. Bound lag and disk use, and report which
destination is blocked

Persist per-destination queues of rows, schema and control events, route
snapshots, and required TOAST history before releasing source WAL. Define
checkpoint and deletion order. Test partial destination failure, restart, and
route changes with work in flight

Build queue files on ToastDb's log discipline: CRC32C-framed batches in rolled
segments, appends unsynced until a cover fsyncs them ahead of the persisted
resume floor, replay stopping at an unreadable tail. Extract that framing from
`toastdb::log` instead of reusing its TOAST entry or manifest types. A queue
reads in order and deletes whole segments behind the slowest destination cursor,
so it needs no index, and ToastDb's sorted runs and merges do not apply
Under `[toast] mode = "local"`, satisfy TOAST dependencies by gating ToastDb's
release floor on the slowest destination instead of copying values into queues

Per-destination cursor positions can avoid replay to destinations already ahead
A global minimum is usable only when every replayed effect remains idempotent,
including DDL and routing changes. Version cursor format and map legacy state
to default destination. Keep endpoint credentials local; expose logical route
rules through [runtime config](runtime_config.md)

## Fan-in

Fan-in needs source identity in destination key when source key domains overlap
`_lsn` and `_xid` do not by themselves prevent equal primary keys from collapsing
Validate sorting key, projection, and DDL ownership before activating route
Tablespace predicates match each descriptor's resolved tablespace OID. Cache
OID/name mapping and compare database default explicitly instead of querying
names for each row

## Schema export

Add schema-only SQL export from shadow when a concrete consumer needs it
Prove a consistent catalog snapshot at requested boundary and restore into a
fresh compatible PostgreSQL instance. State extension, ownership, and privilege
requirements explicitly

Do not promise source sequence values from schema-only export; sequence state
is not currently replicated. Exporting a bootable hollow data directory is a
separate physical-recovery feature, not an extension of pg_dump output

Start with SQL payload from `pg_dump --schema-only` against shadow. Exact-LSN
export needs replay pinned at valid catalog boundary while snapshot is acquired;
`wait_for_replay(X)` only proves replay reached X and may already be ahead
Coordinate snapshot lifetime with [capture holds](custom_rmgr.md), cancellation,
and recovery conflicts. Record source identity, actual boundary, PostgreSQL
major, extension versions, and export scope with payload

Test enums, composites, defaults, checks, indexes, foreign keys, and explicit
ACL/ownership policy by restoring and inspecting fresh target. Extension SQL
does not supply extension binaries. Sequence definitions do not supply sequence
values. A later DDL relay needs its own destination lifecycle and recovery policy

Keep hollow-directory export parked as separate investigation: prove valid empty
heaps/indexes, control/WAL consistency, extension storage, and isolation from live
shadow on disposable clone. File truncation and temporary promotion of active
catalog-only shadow are not an implementation recipe. Schema export cannot
replace data-bearing backup for witness recovery

## Synchronous durability witness

A witness must retain unfiltered source WAL durably and make it available to
a data-bearing PostgreSQL survivor. Filtered shadow WAL cannot restore user
data. Existing walsender transport does not establish this durability contract

Before exposing synchronous acknowledgement, prove raw-WAL fsync, retention,
relay, timeline lineage, and external fencing through primary-loss drills
Define disk-full and quorum behavior. Report actual durability positions rather
than claiming replay that never occurred. Do not promote catalog-only shadow
into an application primary

Persist byte-identical raw WAL before filter mutation in separate archive with
validated system identity and timeline history. Advance witness flush only after
fsync, independently of ClickHouse acknowledgement and filtered-shadow replay
Do not advertise replay for raw bytes merely retained on disk; explicitly scope
supported synchronous commit modes in experiment and eventual configuration

On primary loss, external orchestrator fences old primary, identifies durable
witness frontier F1 and surviving data-bearing standby frontier F2, relays complete
history between them, verifies survivor caught up, then authorizes promotion
Prototype archive fetch/restore path first or reuse walsender transport with raw
WAL source. Existing filtered sender is transport substrate, not durability proof

Test witness crash around fsync/ack, disk exhaustion, quorum reconnect, archive
gaps, partial tail, timeline change, and loss of primary while full standby lags
Retain raw history until consumers and recovery contract release it. Rebind shadow
only after [lineage proof](failover.md); source slot availability remains separate
promotion-target precondition

## QBit vector storage

Consider QBit as default for `vector(N)` on compatible servers. Keep
`Array(Float32)` for vectors without a fixed dimension and for existing tables.
See [supported vector mappings](../docs/destination-tables.md#default-type-mapping)

Support `halfvec` overrides through pg-clickhouse-c. Convert IEEE half to
Float32 before converting to BFloat16

## Other opt-in behavior

Add TLS and SCRAM to shadow-facing walsender before supporting untrusted remote
clients. Source connection authentication already exists. Define whether and how
hot-standby feedback from shadow should influence retention; current sender
ignores it. Test authentication, reconnect, timeout, and recovery conflicts

Query-time TOAST reconstruction would move cost from ingestion into destination
queries and require a stable pointer representation plus decompression support
Streaming values beyond current inline cap also needs a destination path that
does not materialize whole values

Sequence-state replication needs a consumer and an explicit consistency contract
Cross-table atomic visibility needs destination support beyond independent
inserts. Debug row sampling needs an explicit policy with replay and lifecycle
tests

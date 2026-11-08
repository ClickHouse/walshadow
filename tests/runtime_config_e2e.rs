//! Runtime-config overlay e2e drills (docs/configuration.md):
//! operator writes to source-PG `walshadow.config_table`
//! drive per-table scope live off the WAL stream.
//!
//! 1. `opt_in_via_config_table_replicates_new_table`
//!    * Pre-existing empty `app.events`, no TOML mapping.
//!    * Operator inserts `config_table (replicate=true, initial_load='copy')`.
//!    * Expect: daemon auto-creates the CH table from the descriptor and
//!      subsequent inserts land — no TOML edit, no CH DDL, no restart.
//!
//! 2. `opt_out_mid_stream_drains_and_halts`
//!    * `app.orders` TOML-mapped and replicating.
//!    * Operator inserts `config_table (replicate=false)` between two
//!      multi-row INSERTs.
//!    * Expect: the xact committed before the opt-out drains whole, the one
//!      after never emits (no partial xact either side), CH target retained.
//!
//! 3. `forward_decl_materializes_on_create_table`
//!    * Operator inserts `config_table (replicate=true)` for a table that
//!      does not exist; row parks as a forward-declaration.
//!    * Source later runs `CREATE TABLE`; the parked row materialises and
//!      subsequent inserts land on CH under the declared config.
//!
//! 4. `opt_in_non_empty_backfills_pre_opt_in_rows`
//!    * `app.inventory` populated before the WAL stream ever starts (rows
//!      unreachable via WAL), then opted in with `initial_load='copy'`.
//!    * Expect: COPY backfill lands the pre-opt-in rows at `_lsn = S`; a
//!      post-opt-in UPDATE outranks the COPY baseline by `commit_lsn > S`;
//!      a post-opt-in INSERT streams normally. Exercises native
//!      (int8/timestamptz), numeric-as-text, and cast-to-text (jsonb) wire
//!      decode paths, none of which need an oracle.
//!
//! 5. `opt_in_then_alter_add_column_reaches_ch`
//!    * `app.gadgets` opted in via `config_table`, then source runs
//!      `ALTER TABLE ... ADD COLUMN`.
//!    * Expect: ALTER diffs against durable source descriptor history,
//!      adds destination column, and trailing INSERT carries its value
//!
//! 6. `existing_destination_type_beats_configured_type`
//!    * CH dest pre-created `Decimal(38, 2)`, TOML maps the stale
//!      `Decimal(38, 0)`, operator inserts a `config_column.target_type`
//!      naming it too.
//!    * Expect: rows encode at the destination's scale, the stored
//!      `123.45` (vs a scale-0 `123`) proves the mapping took the type
//!      ClickHouse holds (`docs/configuration.md`).
//!
//! 7. `auto_create_namespace_via_config_namespace`
//!    * Operator inserts `config_namespace (auto_create=true)`, no
//!      `config_table` row and no TOML mapping.
//!    * Source `CREATE TABLE` in the namespace + INSERT.
//!    * Expect: the namespace flag alone auto-creates the CH table, named
//!      `app_thing` off the source namespace, and the row lands.
//!
//! 8. `pre_opt_in_xact_discards_post_opt_in_routes`
//!    * No TOML mapping, no `initial_load`: a row committed before the
//!      `config_table` opt-in plans against no route (counted discard),
//!      a row committed after routes and lands.
//!    * Route snapshots attach at planning: a transaction planned before
//!      the opt-in never re-routes, one planned after routes whole.
//!
//! 9. `pattern_row_scopes_tables_by_glob`
//!    * Glob rules include matching tables and exclude guarded tables
//! 10. `opt_in_row_pins_order_by_and_primary_key`
//!    * `config_table` row opts a table in and names `order_by` /
//!      `primary_key` in the same row.
//!    * Expect: the auto-created CH table keys on the operator's columns,
//!      not the declared PK order, with the index prefix they asked for
//!      (docs/destination-tables.md).
//!
//! 10. `pattern_row_shapes_auto_created_tables`
//!    * `config_table` row with `match = 'glob'` names system columns and
//!      the sort key for `app.events_*` before those tables exist.
//!    * Expect: the auto-created CH table carries the renamed LSN column,
//!      no delete marker, and the operator sort key, while a relation the
//!      pattern misses keeps the cluster-wide names.
//!
//! 11. `copy_load_resolves_unchanged_toast_after_update`
//!    * COPY-loaded row with an out-of-line value, then an UPDATE of another
//!      column carrying the unchanged TOAST pointer.
//!    * Expect: the value resolves from the chunk mirror the load seeded.
//!
//! 12. `copy_load_pins_output_settings`
//!    * `ALTER DATABASE … SET intervalstyle = iso_8601` before a COPY load.
//!    * Expect: COPY and WAL rows render the same interval identically.
//!
//! 13. `copy_load_matches_wal_for_oracle_types`
//!    * COPY loads rows of types only the oracle converts, binary I/O ones
//!      by `typsend`/`typreceive`, aclitem by text; WAL inserts the same.
//!    * Expect: COPY and WAL rows, NULL rows included, read identically.
//!
//! 14. `copy_load_matches_wal_for_postgis`
//!    * COPY and WAL rows of each PostGIS subtype, plus a NULL row of each.
//!    * Expect: 2-D subtypes land in CH geo columns, the rest as `ST_AsText`
//!      WKT, and COPY rows read like WAL rows.
//!
//! Source-side `config_*` install runs the real `sql/runtime_config_install.sql`

//! inside the bootstrap schema dump, so the drills double as install-script
//! coverage (psql `\if` default-schema guard included).

#![cfg(target_os = "linux")]

#[path = "common/inproc_harness.rs"]
mod fx;

use std::time::Duration;

use walshadow::mapping::ColumnMapping;
use walshadow::mapping::TableTarget;
use walshadow::schema::RelName;

const INSTALL_SQL: &str = include_str!("../sql/runtime_config_install.sql");

fn overlay_ddl_args() -> fx::DdlPipelineArgs {
    fx::DdlPipelineArgs {
        config_schema: Some("walshadow".into()),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opt_in_via_config_table_replicates_new_table() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.events (id bigint PRIMARY KEY, body text);\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    // No TOML mapping — the config row alone brings app.events into scope.
    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings: vec![],
        app_name: "walshadow-config-opt-in",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate, initial_load) \
             VALUES ('app', 'events', true, 'copy')"
                .into(),
            "INSERT INTO app.events (id, body) VALUES (1, 'in-scope')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let tbls = ch
        .query(
            "SELECT name FROM system.tables WHERE database = 'walshadow_test' AND name = 'app_events'",
        )
        .expect("ch table existence");
    assert_eq!(tbls, "app_events", "opt-in must auto-create the CH table");

    let n = ch
        .query("SELECT count() FROM walshadow_test.app_events FINAL WHERE _is_deleted = 0")
        .expect("ch count");
    assert_eq!(n, "1", "post-opt-in insert must reach CH");

    let body = ch
        .query(
            "SELECT argMax(body, _lsn) FROM walshadow_test.app_events \
             WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch body");
    assert_eq!(body, "in-scope");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opt_out_mid_stream_drains_and_halts() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.orders (id bigint PRIMARY KEY, note text);\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");
    ch.query(
        "CREATE OR REPLACE TABLE walshadow_test.orders (\
            id Int64,\
            note Nullable(String),\
            _lsn UInt64,\
            _xid UInt32,\
            _commit_ts DateTime64(6, 'UTC'), _is_deleted Bool\
         ) ENGINE = ReplacingMergeTree(_lsn, _is_deleted) ORDER BY id",
    )
    .expect("create dest");

    let mappings = vec![fx::TableMappingSpec {
        source_table: RelName::new("app", "orders"),
        target_table: TableTarget::new("walshadow_test", "orders"),
        columns: vec![
            ColumnMapping {
                src_attnum: 1,
                target_name: "id".into(),
                target_type: "Int64".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 2,
                target_name: "note".into(),
                target_type: "Nullable(String)".into(),
                type_pinned: false,
            },
        ],
    }];

    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings,
        app_name: "walshadow-config-opt-out",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    // Commit order fixes semantics: id=1 precedes the opt-out (drains to CH),
    // id=2 follows it (never emits). The opt-out applies inside the barrier
    // fence, after id=1 is durable.
    // Multi-row xacts on both sides of the boundary: whole-transaction route
    // granularity means each side lands or discards as a unit, never partial.
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO app.orders (id, note) \
             SELECT i, 'before opt-out' FROM generate_series(1, 5) AS i"
                .into(),
            "INSERT INTO walshadow.config_table (namespace, relname, replicate) \
             VALUES ('app', 'orders', false)"
                .into(),
            "INSERT INTO app.orders (id, note) \
             SELECT i, 'after opt-out' FROM generate_series(6, 10) AS i"
                .into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    // Source has both xacts; CH stopped at the opt-out boundary with the
    // before-xact complete — no partial transaction on either side.
    let src = source.psql_one("SELECT count(*) FROM app.orders").unwrap();
    assert_eq!(src, "10");
    let n = ch
        .query("SELECT count() FROM walshadow_test.orders FINAL WHERE _is_deleted = 0")
        .expect("ch count");
    assert_eq!(n, "5", "before-xact whole, after-xact absent");
    let ids = ch
        .query("SELECT max(id) FROM walshadow_test.orders FINAL WHERE _is_deleted = 0")
        .expect("ch ids");
    assert_eq!(ids, "5", "no row committed after replicate=false emits");

    // Target retained (opt-out is a routing change, not a DROP).
    let exists = ch
        .query(
            "SELECT count() FROM system.tables WHERE database = 'walshadow_test' AND name = 'orders'",
        )
        .expect("ch system.tables");
    assert_eq!(exists, "1", "opt-out must retain the CH target");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forward_decl_materializes_on_create_table() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!("{INSTALL_SQL}\nCREATE SCHEMA app;\n");
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings: vec![],
        app_name: "walshadow-config-fwd-decl",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    // Phase A: the config row lands and applies while `app.later` does not
    // exist anywhere — deterministically parks as a forward-declaration.
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate) \
             VALUES ('app', 'later', true)"
                .into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );
    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "phase A: no segments shipped in 45s");

    // Parked: nothing materialised yet.
    let pre = ch
        .query(
            "SELECT count() FROM system.tables WHERE database = 'walshadow_test' AND name = 'app_later'",
        )
        .expect("ch system.tables");
    assert_eq!(pre, "0", "forward-decl must not create a CH table yet");

    // Phase B: CREATE TABLE arrives; the parked row materialises inside the
    // same barrier, so the trailing insert routes.
    let driver = fx::spawn_workload(
        &source,
        vec![
            "CREATE TABLE app.later (id bigint PRIMARY KEY, body text)".into(),
            "INSERT INTO app.later (id, body) VALUES (1, 'declared-first')".into(),
            "DELETE FROM walshadow.config_table WHERE namespace = 'app' AND relname = 'later'"
                .into(),
            "INSERT INTO app.later (id, body) VALUES (2, 'opted-out')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );
    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "phase B: no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let tbls = ch
        .query(
            "SELECT name FROM system.tables WHERE database = 'walshadow_test' AND name = 'app_later'",
        )
        .expect("ch table existence");
    assert_eq!(
        tbls, "app_later",
        "CREATE TABLE must materialise the parked opt-in"
    );

    let body = ch
        .query(
            "SELECT argMax(body, _lsn) FROM walshadow_test.app_later \
             WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch body");
    assert_eq!(body, "declared-first");
    let n = ch
        .query("SELECT count() FROM walshadow_test.app_later FINAL WHERE _is_deleted = 0")
        .expect("ch count");
    assert_eq!(n, "1", "insert after config row removal must not land");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opt_in_non_empty_backfills_pre_opt_in_rows() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    // Rows land before the WAL stream ever starts, so COPY is the only path
    // that can carry them to CH. Column mix drives all three wire-decode
    // paths: int8/text/timestamptz/bytea native, numeric via ::text, jsonb cast.
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.inventory (\
            id bigint PRIMARY KEY,\
            name text,\
            price numeric(10,2),\
            added_at timestamptz,\
            meta jsonb,\
            weight numeric,\
            blob bytea,\
            note text);\n\
         INSERT INTO app.inventory VALUES\
            (1, 'anvil',  10.00, '2024-01-02 03:04:05+00', '{{\"a\": 1}}',\
             1.5, NULL, NULL),\
            (2, 'bolt',   12.50, '2024-01-02 03:04:06+00', '{{\"b\": 2}}',\
             'NaN', decode(repeat('ab', 30000), 'hex'), repeat('z', 120000)),\
            (3, 'crate',  99.99, NULL, NULL, 'Infinity', NULL, NULL),\
            (4, 'quoin',   0.01, '2024-01-02 03:04:07+00', NULL,\
             '-Infinity', NULL, NULL);\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters_with_bridge(
        &tmp,
        &schema_sql,
        slot.source,
        slot.shadow,
        slot.walsender,
    )
    .await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    // Every column the COPY carries decodes locally, `meta jsonb` included,
    // so the backfill tail runs without an oracle
    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings: vec![],
        app_name: "walshadow-config-backfill",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    // Opt-in commits at S; the UPDATE + INSERT commit after S so they ride
    // WAL with commit_lsn > S and outrank the COPY baseline at _lsn = S.
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate, initial_load) \
             VALUES ('app', 'inventory', true, 'copy')"
                .into(),
            "UPDATE app.inventory SET name = 'anvil-v2' WHERE id = 1".into(),
            "INSERT INTO app.inventory (id, name, price) VALUES (100, 'dowel', 0.25)".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    // Backfill runs as a detached task on its own CH tail; poll for
    // convergence (4 COPY rows + 1 streamed row) rather than racing it.
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut n = String::new();
    while std::time::Instant::now() < deadline {
        n = ch
            .query("SELECT count(DISTINCT id) FROM walshadow_test.app_inventory FINAL WHERE _is_deleted = 0")
            .unwrap_or_default();
        if n == "5" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(n, "5", "4 backfilled + 1 streamed row must reach CH");

    // Untouched pre-opt-in row: COPY carried every column faithfully.
    let bolt = ch
        .query(
            "SELECT argMax(name, _lsn), argMax(price, _lsn), argMax(added_at, _lsn), \
                    argMax(meta, _lsn) \
             FROM walshadow_test.app_inventory WHERE _is_deleted = 0 AND id = 2",
        )
        .expect("ch backfilled row");
    assert_eq!(bolt, "bolt\t12.5\t2024-01-02 03:04:06.000000\t{\"b\": 2}");

    // TOAST-sized values survive COPY.
    let big = ch
        .query(
            "SELECT length(argMax(blob, _lsn)), length(argMax(note, _lsn)) \
             FROM walshadow_test.app_inventory WHERE _is_deleted = 0 AND id = 2",
        )
        .expect("ch large values");
    assert_eq!(big, "30000\t120000");

    // Non-finite numerics survive text decoding.
    let weights = ch
        .query(
            "SELECT argMaxIf(weight, _lsn, id = 2), argMaxIf(weight, _lsn, id = 3), \
                    argMaxIf(weight, _lsn, id = 4) \
             FROM walshadow_test.app_inventory WHERE _is_deleted = 0",
        )
        .expect("ch numeric specials");
    assert_eq!(weights, "NaN\tInfinity\t-Infinity");

    // NULLs survive the wire.
    let crate_row = ch
        .query(
            "SELECT argMax(name, _lsn), isNull(argMax(added_at, _lsn)), \
                    isNull(argMax(meta, _lsn)) \
             FROM walshadow_test.app_inventory WHERE _is_deleted = 0 AND id = 3",
        )
        .expect("ch null row");
    assert_eq!(crate_row, "crate\t1\t1");

    // Post-opt-in UPDATE (commit_lsn > S) beats the COPY baseline.
    let anvil = ch
        .query(
            "SELECT argMax(name, _lsn) FROM walshadow_test.app_inventory \
             WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch mutated row");
    assert_eq!(
        anvil, "anvil-v2",
        "WAL mutation must outrank the COPY baseline"
    );

    // Post-opt-in INSERT streams via WAL, no COPY involvement.
    let dowel = ch
        .query(
            "SELECT argMax(name, _lsn) FROM walshadow_test.app_inventory \
             WHERE _is_deleted = 0 AND id = 100",
        )
        .expect("ch streamed row");
    assert_eq!(dowel, "dowel");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opt_in_then_alter_add_column_reaches_ch() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.gadgets (id bigint PRIMARY KEY, name text);\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    // No TOML mapping — scope and baseline both come from the config row.
    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings: vec![],
        app_name: "walshadow-config-opt-in-alter",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    // Commit order fixes semantics: the opt-in records the two-column
    // baseline, id=1 routes at that shape, the ALTER diffs against it
    // (Changed → CH ADD COLUMN inside the barrier), id=2 carries qty.
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate) \
             VALUES ('app', 'gadgets', true)"
                .into(),
            "INSERT INTO app.gadgets (id, name) VALUES (1, 'pre-alter')".into(),
            "ALTER TABLE app.gadgets ADD COLUMN qty integer".into(),
            "INSERT INTO app.gadgets (id, name, qty) VALUES (2, 'post-alter', 7)".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    // qty on CH proves the ALTER surfaced as Changed: the opt-in CREATE
    // pre-dates the ALTER, so only an applied CH ADD COLUMN puts it there.
    let qty_col = ch
        .query(
            "SELECT count() FROM system.columns \
             WHERE database = 'walshadow_test' AND table = 'app_gadgets' AND name = 'qty'",
        )
        .expect("ch column existence");
    assert_eq!(qty_col, "1", "post-opt-in ALTER must ADD COLUMN on CH");

    // Post-ALTER row carries the new column (mapping extended with the DDL).
    let post = ch
        .query(
            "SELECT argMax(name, _lsn), argMax(qty, _lsn) \
             FROM walshadow_test.app_gadgets WHERE _is_deleted = 0 AND id = 2",
        )
        .expect("ch post-alter row");
    assert_eq!(post, "post-alter\t7");

    // Pre-ALTER row backfills NULL for the added column.
    let pre = ch
        .query(
            "SELECT argMax(name, _lsn), isNull(argMax(qty, _lsn)) \
             FROM walshadow_test.app_gadgets WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch pre-alter row");
    assert_eq!(pre, "pre-alter\t1");
}

/// Drill 7: `config_namespace.auto_create = true` alone (no `config_table`
/// row, no TOML mapping) authorises namespace-wide auto-create. A source
/// `CREATE TABLE` in the flagged namespace must run `CREATE TABLE` on CH and
/// the trailing INSERT must land — proving the overlay's namespace layer
/// drives auto-create, not just the per-table `replicate=true` opt-in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_create_namespace_via_config_namespace() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!("{INSTALL_SQL}\nCREATE SCHEMA app;\n");
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    // No TOML namespaces — the config_namespace row alone authorises it.
    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings: vec![],
        app_name: "walshadow-config-ns-auto-create",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    // The auto_create row commits before the CREATE TABLE, so `apply_added`
    // sees the namespace in `auto_create_namespaces` when the DDL drains.
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_namespace (namespace, target_database, auto_create) \
             VALUES ('app', 'walshadow_test', true)"
                .into(),
            "CREATE TABLE app.thing (id bigint PRIMARY KEY, body text)".into(),
            "INSERT INTO app.thing (id, body) VALUES (1, 'ns-auto')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let tbls = ch
        .query(
            "SELECT name FROM system.tables \
             WHERE database = 'walshadow_test' AND name = 'app_thing'",
        )
        .expect("ch table existence");
    assert_eq!(
        tbls, "app_thing",
        "config_namespace.auto_create must create the CH table, named from the namespace"
    );

    let body = ch
        .query(
            "SELECT argMax(body, _lsn) FROM walshadow_test.app_thing \
             WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch body");
    assert_eq!(body, "ns-auto");
}

/// Drill 6: an existing destination column keeps its type over TOML and
/// `config_column.target_type` (`docs/configuration.md`). CH dest
/// pre-created with `Decimal(38, 2)` while TOML and a rule landing via WAL
/// before the DML map the stale bridge default `Decimal(38, 0)`. Stored
/// value is the witness: scale 2 keeps `123.45`, scale 0 stores `123`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn existing_destination_type_beats_configured_type() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.ledger (id bigint PRIMARY KEY, amount numeric);\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");
    // Operator-migrated dest type the mapping must adopt
    ch.query(
        "CREATE OR REPLACE TABLE walshadow_test.ledger (\
            id Int64,\
            amount Decimal(38, 2),\
            _lsn UInt64,\
            _xid UInt32,\
            _commit_ts DateTime64(6, 'UTC'), _is_deleted Bool\
         ) ENGINE = ReplacingMergeTree(_lsn, _is_deleted) ORDER BY id",
    )
    .expect("create dest");

    let mappings = vec![fx::TableMappingSpec {
        source_table: RelName::new("app", "ledger"),
        target_table: TableTarget::new("walshadow_test", "ledger"),
        columns: vec![
            ColumnMapping {
                src_attnum: 1,
                target_name: "id".into(),
                target_type: "Int64".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 2,
                target_name: "amount".into(),
                target_type: "Decimal(38, 0)".into(),
                type_pinned: false,
            },
        ],
    }];

    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings,
        app_name: "walshadow-config-column-override",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_column (namespace, relname, attname, target_type) \
             VALUES ('app', 'ledger', 'amount', 'Decimal(38, 0)')"
                .into(),
            "INSERT INTO app.ledger (id, amount) VALUES (1, 123.45)".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let amount = ch
        .query(
            "SELECT argMax(amount, _lsn) \
             FROM walshadow_test.ledger WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch row");
    assert_eq!(amount, "123.45", "destination scale drives the encode");
}

/// Drill 8: transaction planned before the opt-in discards, one planned
/// after routes. No TOML mapping and no `initial_load`, so the pre-opt-in
/// row has exactly one path to CH — a route resolved at planning — and it
/// must not take it. The post-opt-in row proves the opt-in commit preceding
/// heap rows in WAL routes those rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pre_opt_in_xact_discards_post_opt_in_routes() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.metrics (id bigint PRIMARY KEY, v text);\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    let mut pipeline = fx::build_pipeline_with(
        fx::BuildPipelineArgs {
            tmp: &tmp,
            source: &source,
            shadow: &shadow,
            shadow_filter_dir: &shadow_filter_dir,
            shadow_stream_state,
            ch_database: "walshadow_test",
            ch_tcp_port: slot.ch_tcp,
            mappings: vec![],
            app_name: "walshadow-config-pre-opt-in-discard",
            ddl: Some(overlay_ddl_args()),
        },
        |c| c.replicate_all = false,
    )
    .await;

    // Commit order fixes semantics: id=1 plans against no route (discard),
    // the opt-in applies inside the barrier fence, id=2 plans after it.
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO app.metrics (id, v) VALUES (1, 'pre-opt-in')".into(),
            "INSERT INTO walshadow.config_table (namespace, relname, replicate) \
             VALUES ('app', 'metrics', true)"
                .into(),
            "INSERT INTO app.metrics (id, v) VALUES (2, 'post-opt-in')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    let discarded = pipeline
        .stats
        .unsupported_relations
        .load(std::sync::atomic::Ordering::Relaxed);
    pipeline.shutdown().await.expect("pipeline drains clean");

    assert!(discarded >= 1, "pre-opt-in xact must be a counted discard");

    let n = ch
        .query("SELECT count() FROM walshadow_test.app_metrics FINAL WHERE _is_deleted = 0")
        .expect("ch count");
    assert_eq!(n, "1", "exactly the post-opt-in row lands");

    let gone = ch
        .query("SELECT count() FROM walshadow_test.app_metrics WHERE id = 1")
        .expect("ch pre-opt-in row");
    assert_eq!(gone, "0", "pre-opt-in row must never reach CH");

    let v = ch
        .query(
            "SELECT argMax(v, _lsn) FROM walshadow_test.app_metrics \
             WHERE _is_deleted = 0 AND id = 2",
        )
        .expect("ch v");
    assert_eq!(v, "post-opt-in");
}

/// Drill 9: glob rules scope tables created later
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pattern_row_scopes_tables_by_glob() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!("{INSTALL_SQL}\nCREATE SCHEMA app;\n");
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    let mut pipeline = fx::build_pipeline_with(
        fx::BuildPipelineArgs {
            tmp: &tmp,
            source: &source,
            shadow: &shadow,
            shadow_filter_dir: &shadow_filter_dir,
            shadow_stream_state,
            ch_database: "walshadow_test",
            ch_tcp_port: slot.ch_tcp,
            mappings: vec![],
            app_name: "walshadow-config-glob-scope",
            ddl: Some(overlay_ddl_args()),
        },
        |cfg| cfg.replicate_all = false,
    )
    .await;

    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, match, replicate) \
             VALUES ('app', 'events_*', 'glob', true), ('app', '*_audit', 'glob', false)"
                .into(),
            "CREATE TABLE app.events_2026 (id bigint PRIMARY KEY, body text)".into(),
            "CREATE TABLE app.events_audit (id bigint PRIMARY KEY, body text)".into(),
            "CREATE TABLE app.orders (id bigint PRIMARY KEY, body text)".into(),
            "INSERT INTO app.events_2026 (id, body) VALUES (1, 'in-scope')".into(),
            "INSERT INTO app.events_audit (id, body) VALUES (1, 'barred')".into(),
            "INSERT INTO app.orders (id, body) VALUES (1, 'unscoped')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let body = ch
        .query(
            "SELECT argMax(body, _lsn) FROM walshadow_test.app_events_2026 \
             WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch body");
    assert_eq!(body, "in-scope", "the opt-in pattern creates and routes");

    let others = ch
        .query(
            "SELECT count() FROM system.tables WHERE database = 'walshadow_test' \
             AND name IN ('events_audit', 'orders')",
        )
        .expect("ch table existence");
    assert_eq!(
        others, "0",
        "excluded / unmatched relations must not create"
    );
}

/// Drill 10: a `config_table` row carries the sort key of the very table its
/// `replicate = true` creates, so the CREATE cannot fall back to the PK.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opt_in_row_pins_order_by_and_primary_key() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.keyed (id bigint, tenant bigint, body text, \
             PRIMARY KEY (id, tenant));\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    // replicate_all off so the opt-in row is what creates the CH table:
    // auto-create fires on first sight of a relation, before any config row
    // for it can arrive, and walshadow never rekeys a table CH already holds
    let mut pipeline = fx::build_pipeline_with(
        fx::BuildPipelineArgs {
            tmp: &tmp,
            source: &source,
            shadow: &shadow,
            shadow_filter_dir: &shadow_filter_dir,
            shadow_stream_state,
            ch_database: "walshadow_test",
            ch_tcp_port: slot.ch_tcp,
            mappings: vec![],
            app_name: "walshadow-config-order-by",
            ddl: Some(overlay_ddl_args()),
        },
        |cfg| cfg.replicate_all = false,
    )
    .await;

    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_table \
             (namespace, relname, replicate, order_by, primary_key) \
             VALUES ('app', 'keyed', true, ARRAY['tenant', 'id'], ARRAY['tenant'])"
                .into(),
            "INSERT INTO app.keyed (id, tenant, body) VALUES (1, 7, 'keyed')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let ddl = ch
        .query("SHOW CREATE TABLE walshadow_test.app_keyed")
        .expect("show create");
    assert!(ddl.contains("ORDER BY (tenant, id)"), "{ddl}");
    assert!(ddl.contains("PRIMARY KEY (tenant)"), "{ddl}");

    let n = ch
        .query("SELECT count() FROM walshadow_test.app_keyed FINAL WHERE _is_deleted = 0")
        .expect("ch count");
    assert_eq!(n, "1", "post-opt-in insert must reach CH");
}

/// Drill 10: a `match = 'glob'` row shapes tables that do not exist yet.
/// `replicate_all` creates a relation the first time it is seen, so a literal
/// `config_table` row can never beat the CREATE — the pattern row, committed
/// before the source `CREATE TABLE`, is the only way to name the system
/// columns of an auto-created table (docs/destination-tables.md).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pattern_row_shapes_auto_created_tables() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!("{INSTALL_SQL}\nCREATE SCHEMA app;\n");
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    let mut pipeline = fx::build_pipeline(fx::BuildPipelineArgs {
        tmp: &tmp,
        source: &source,
        shadow: &shadow,
        shadow_filter_dir: &shadow_filter_dir,
        shadow_stream_state,
        ch_database: "walshadow_test",
        ch_tcp_port: slot.ch_tcp,
        mappings: vec![],
        app_name: "walshadow-config-glob-shape",
        ddl: Some(overlay_ddl_args()),
    })
    .await;

    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO walshadow.config_table \
             (namespace, relname, match, lsn, is_deleted, order_by) \
             VALUES ('app', 'events_*', 'glob', '_peerdb_version', '', \
                 ARRAY['tenant', 'id'])"
                .into(),
            "CREATE TABLE app.events_2026 (id bigint, tenant bigint, body text, \
                 PRIMARY KEY (id, tenant))"
                .into(),
            "CREATE TABLE app.orders (id bigint PRIMARY KEY, body text)".into(),
            "INSERT INTO app.events_2026 (id, tenant, body) VALUES (1, 7, 'shaped')".into(),
            "INSERT INTO app.orders (id, body) VALUES (1, 'unshaped')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );

    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let ddl = ch
        .query("SHOW CREATE TABLE walshadow_test.app_events_2026")
        .expect("show create");
    assert!(ddl.contains("`_peerdb_version` UInt64"), "{ddl}");
    assert!(!ddl.contains("_is_deleted"), "marker dropped: {ddl}");
    assert!(ddl.contains("ORDER BY (tenant, id)"), "{ddl}");

    // A relation the pattern misses keeps the cluster-wide names
    let other = ch
        .query("SHOW CREATE TABLE walshadow_test.app_orders")
        .expect("show create");
    assert!(other.contains("`_lsn` UInt64"), "{other}");
    assert!(other.contains("_is_deleted"), "{other}");

    let body = ch
        .query(
            "SELECT argMax(body, _peerdb_version) FROM walshadow_test.app_events_2026 WHERE id = 1",
        )
        .expect("ch body");
    assert_eq!(body, "shaped", "rows INSERT under the renamed columns");
}

/// Bootstrap `schema_sql`, run `workload` (opt-in first) off the WAL stream,
/// then poll `probe` on CH until it reads `want` or 20s pass. Returns CH for
/// follow-up queries and the last probe answer
async fn copy_load_converges(
    schema_sql: &str,
    workload: Vec<String>,
    app_name: &str,
    probe: &str,
    want: &str,
) -> (fx::ChServer, String) {
    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters_with_bridge(
        &tmp,
        schema_sql,
        slot.source,
        slot.shadow,
        slot.walsender,
    )
    .await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    // Worker binds only once recovery reaches consistency, so budget the dial
    let socket = shadow.bridge_socket().expect("bridge configured");
    let bridge = walshadow::bridge::connect_with_budget(socket, 1, Duration::from_secs(30))
        .await
        .expect("bridge connect");
    let mut pipeline = fx::build_pipeline_tuned(
        fx::BuildPipelineArgs {
            tmp: &tmp,
            source: &source,
            shadow: &shadow,
            shadow_filter_dir: &shadow_filter_dir,
            shadow_stream_state,
            ch_database: "walshadow_test",
            ch_tcp_port: slot.ch_tcp,
            mappings: vec![],
            app_name,
            ddl: Some(overlay_ddl_args()),
        },
        |_| {},
        Some(std::sync::Arc::new(walshadow::oracle::Oracle::new(
            std::sync::Arc::new(bridge),
        ))),
    )
    .await;

    let driver = fx::spawn_workload(&source, workload);
    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "no segments shipped in 45s");

    let target = pipeline.stream.dispatched_lsn();
    let observed = shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
    pipeline.shutdown().await.expect("pipeline drains clean");

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let mut got = String::new();
    while std::time::Instant::now() < deadline {
        got = ch.query(probe).unwrap_or_default();
        if got == want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    (ch, got)
}

/// COPY loads a row whose large value lives out of line; a later UPDATE of
/// another column carries the unchanged TOAST pointer, which resolves only
/// against a chunk mirror the load seeded
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_load_resolves_unchanged_toast_after_update() {
    if !fx::tools::requirements_available() {
        return;
    }
    // 200 md5 digests: 6400 bytes, stored uncompressed out of line
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.docs (id bigint PRIMARY KEY, tag text, big text);\n\
         ALTER TABLE app.docs ALTER COLUMN big SET STORAGE EXTERNAL;\n\
         INSERT INTO app.docs VALUES\
            (1, 'v1', (SELECT string_agg(md5(i::text), '' ORDER BY i) \
                       FROM generate_series(1, 200) i)),\
            (2, 'v1', 'small');\n"
    );
    let (ch, got) = copy_load_converges(
        &schema_sql,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate, initial_load) \
             VALUES ('app', 'docs', true, 'copy')"
                .into(),
            "UPDATE app.docs SET tag = 'v2' WHERE id = 1".into(),
            "SELECT pg_switch_wal()".into(),
        ],
        "walshadow-copy-toast",
        "SELECT count() FROM walshadow_test.app_docs FINAL WHERE _is_deleted = 0",
        "2",
    )
    .await;
    assert_eq!(got, "2", "both rows reach CH");

    let doc = ch
        .query(
            "SELECT tag, length(big), substring(big, 1, 32), substring(big, 6369, 32) \
             FROM walshadow_test.app_docs FINAL WHERE _is_deleted = 0 AND id = 1",
        )
        .expect("ch updated row");
    assert_eq!(
        doc, "v2\t6400\tc4ca4238a0b923820dcc509a6f75849b\t3644a684f98ea8fe223c713b77189a77",
        "unchanged TOAST value must survive the UPDATE",
    );
}

/// COPY renders out-of-matrix types through source text output; database
/// defaults must not leak into it, so a COPY row and a WAL row holding the
/// same interval read identically
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_load_pins_output_settings() {
    if !fx::tools::requirements_available() {
        return;
    }
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         ALTER DATABASE postgres SET intervalstyle = 'iso_8601';\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.spans (id bigint PRIMARY KEY, span interval);\n\
         INSERT INTO app.spans VALUES (1, '1 day 02:03:04');\n"
    );
    let (_ch, got) = copy_load_converges(
        &schema_sql,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate, initial_load) \
             VALUES ('app', 'spans', true, 'copy')"
                .into(),
            "INSERT INTO app.spans VALUES (2, '1 day 02:03:04')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
        "walshadow-copy-settings",
        "SELECT groupArray(span) FROM \
         (SELECT span FROM walshadow_test.app_spans FINAL WHERE _is_deleted = 0 ORDER BY id)",
        "['1 day 02:03:04','1 day 02:03:04']",
    )
    .await;
    assert_eq!(
        got, "['1 day 02:03:04','1 day 02:03:04']",
        "COPY row renders like the WAL row"
    );
}

/// Boot opt-in for a table the source has not created waits in the reload
/// queue across config republishes, then applies once the shadow catalog
/// resolves its descriptor
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn boot_opt_in_waits_for_its_table() {
    if !fx::tools::requirements_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let schema_sql = format!(
        "{INSTALL_SQL}\nCREATE SCHEMA app;\nCREATE TABLE app.tick (id bigint PRIMARY KEY);\n"
    );
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, &schema_sql, slot.source, slot.shadow, slot.walsender).await;
    let _src_stop = fx::StopOnDrop { sh: &source };
    let _shd_stop = fx::StopOnDrop { sh: &shadow };
    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");
    let mut pipeline = fx::build_pipeline_with(
        fx::BuildPipelineArgs {
            tmp: &tmp,
            source: &source,
            shadow: &shadow,
            shadow_filter_dir: &shadow_filter_dir,
            shadow_stream_state,
            ch_database: "walshadow_test",
            ch_tcp_port: slot.ch_tcp,
            mappings: vec![],
            app_name: "walshadow-boot-opt-in-wait",
            ddl: Some(overlay_ddl_args()),
        },
        |cfg| {
            cfg.table_opt_ins.insert(
                RelName::new("app", "later"),
                walshadow::runtime_config::TableRow {
                    replicate: Some(true),
                    ..Default::default()
                },
            );
        },
    )
    .await;
    let later_exists = || {
        ch.query(
            "SELECT count() FROM system.tables WHERE database = 'walshadow_test' \
             AND name = 'app_later'",
        )
        .expect("ch system.tables")
    };

    // Commits retry the unresolvable opt-in; the config row republishes
    // while it waits
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO app.tick VALUES (1)".into(),
            "INSERT INTO walshadow.config_table (namespace, relname, replicate) \
             VALUES ('app', 'tick', false)"
                .into(),
            "INSERT INTO app.tick VALUES (2)".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );
    let shipped = fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    assert!(shipped >= 1, "phase A: no segments shipped in 45s");
    assert_eq!(
        later_exists(),
        "0",
        "opt-in applied before its table existed"
    );

    // Shadow replays CREATE behind the stream, so tick until opt-in lands
    let mut stmts = vec!["CREATE TABLE app.later (id bigint PRIMARY KEY, body text)".to_string()];
    let mut tick = 3;
    while later_exists() == "0" {
        assert!(tick < 40, "opt-in never applied after CREATE TABLE");
        stmts.push(format!("INSERT INTO app.tick VALUES ({tick})"));
        stmts.push("SELECT pg_switch_wal()".into());
        let driver = fx::spawn_workload(&source, std::mem::take(&mut stmts));
        fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
        let _ = driver.join();
        tick += 1;
    }
    let driver = fx::spawn_workload(
        &source,
        vec![
            "INSERT INTO app.later VALUES (1, 'waited')".into(),
            "SELECT pg_switch_wal()".into(),
        ],
    );
    fx::pump_segments(&mut pipeline, 1, Duration::from_secs(45)).await;
    let _ = driver.join();
    pipeline.shutdown().await.expect("pipeline drains clean");
    let body = ch
        .query("SELECT argMax(body, _lsn) FROM walshadow_test.app_later WHERE _is_deleted = 0")
        .expect("ch body");
    assert_eq!(body, "waited");
}

/// Types only the oracle converts: binary I/O ones travel as `typsend`
/// bytes, aclitem (no `typsend`) and types built on it as text. Each COPY row
/// must read like the WAL row holding the same values
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_load_matches_wal_for_oracle_types() {
    if !fx::tools::requirements_available() {
        return;
    }
    let values = "'{1,NULL,3}', '{a,\"b c\"}', 'happy', '(7,\"x y\")', 42, \
                  'k=>v, n=>NULL', 'fat:2 rat:1', '[3,9)', 'postgres=r/postgres', \
                  '{postgres=r/postgres}', '(x,postgres=r/postgres)'";
    let nulls = "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL";
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE EXTENSION hstore;\n\
         CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy');\n\
         CREATE TYPE pair AS (a int, b text);\n\
         CREATE DOMAIN posint AS int CHECK (VALUE > 0);\n\
         CREATE TYPE grant_of AS (who text, acl aclitem);\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.wide (id bigint PRIMARY KEY, ints int4[], texts text[], m mood, \
            p pair, d posint, h hstore, tv tsvector, r int8range, acl aclitem, \
            acls aclitem[], g grant_of);\n\
         INSERT INTO app.wide VALUES (1, {values}), (3, {nulls});\n"
    );
    let (ch, got) = copy_load_converges(
        &schema_sql,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate, initial_load) \
             VALUES ('app', 'wide', true, 'copy')"
                .into(),
            format!("INSERT INTO app.wide VALUES (2, {values}), (4, {nulls})"),
            "SELECT pg_switch_wal()".into(),
        ],
        "walshadow-copy-binary",
        "SELECT count() FROM walshadow_test.app_wide FINAL WHERE _is_deleted = 0",
        "4",
    )
    .await;
    assert_eq!(got, "4", "COPY and WAL rows reach CH");
    let row = |id: u32| {
        ch.query(&format!(
            "SELECT ints, texts, m, p, d, h, tv, r, acl, acls, g FROM walshadow_test.app_wide FINAL \
             WHERE _is_deleted = 0 AND id = {id}"
        ))
        .expect("ch row")
    };
    let (copy, wal) = (row(1), row(2));
    assert_eq!(copy, wal, "COPY row reads like the WAL row");
    assert_eq!(
        copy,
        "[1,NULL,3]\t['a','b c']\thappy\t(7,\"x y\")\t42\t{'k':'v','n':NULL}\t\
         \\'fat\\':2 \\'rat\\':1\t[3,9)\tpostgres=r/postgres\t['postgres=r/postgres']\t\
         (x,postgres=r/postgres)"
    );
    assert_eq!(row(3), row(4), "NULL COPY row reads like the NULL WAL row");
}

/// PostGIS subtypes with a 2-D CH geo type land there, the rest as WKT; COPY
/// rows must read like WAL rows holding the same values
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_load_matches_wal_for_postgis() {
    if !fx::tools::requirements_available() || !fx::tools::extension("postgis") {
        return;
    }
    let values = "'SRID=4326;POINT(0.1 0.30000000000000004)', 'LINESTRING(0 0,1 1,2 0)', \
        'POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 1))', \
        'MULTILINESTRING((0 0,1 1),(2 2,3 3,4 4))', \
        'MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,9 5,9 9,5 5),(6 6,7 6,7 7,6 6)))', \
        'MULTIPOINT((1 2),(3 4))', \
        'GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))', 'POINT Z (1 2 3)', \
        'SRID=4326;POINT(30.5 50.25)', 'POINT(0.1 0.30000000000000004)'";
    let nulls = "NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL";
    let schema_sql = format!(
        "{INSTALL_SQL}\n\
         CREATE EXTENSION postgis;\n\
         CREATE SCHEMA app;\n\
         CREATE TABLE app.geo (id bigint PRIMARY KEY, pt geometry(Point,4326), \
            ln geometry(LineString), pg geometry(Polygon), mls geometry(MultiLineString), \
            mpg geometry(MultiPolygon), mpt geometry(MultiPoint), anyg geometry, \
            ptz geometry(PointZ), gpt geography(Point,4326), wkt geometry);\n\
         INSERT INTO app.geo VALUES (1, {values}), (3, {nulls});\n"
    );
    let (ch, got) = copy_load_converges(
        &schema_sql,
        vec![
            "INSERT INTO walshadow.config_table (namespace, relname, replicate, initial_load) \
             VALUES ('app', 'geo', true, 'copy')"
                .into(),
            format!("INSERT INTO app.geo VALUES (2, {values}), (4, {nulls})"),
            "SELECT pg_switch_wal()".into(),
        ],
        "walshadow-copy-postgis",
        "SELECT count() FROM walshadow_test.app_geo FINAL WHERE _is_deleted = 0",
        "4",
    )
    .await;
    assert_eq!(got, "4", "COPY and WAL rows reach CH");
    let types = ch
        .query(
            "SELECT groupArray(type) FROM (SELECT type FROM system.columns \
             WHERE database = 'walshadow_test' AND table = 'app_geo' \
             AND name IN ('pt', 'ln', 'pg', 'mls', 'mpg', 'mpt', 'anyg', 'ptz', 'gpt', 'wkt') \
             ORDER BY position)",
        )
        .expect("ch column types");
    assert_eq!(
        types,
        "['Nullable(Point)','LineString','Polygon','MultiLineString','MultiPolygon','MultiPoint',\
         'Nullable(String)','Nullable(String)','Nullable(Point)','Nullable(String)']"
    );
    let row = |id: u32| {
        ch.query(&format!(
            "SELECT pt, ln, pg, mls, mpg, mpt, anyg, ptz, gpt, wkt FROM walshadow_test.app_geo \
             FINAL WHERE _is_deleted = 0 AND id = {id}"
        ))
        .expect("ch row")
    };
    let (copy, wal) = (row(1), row(2));
    assert_eq!(copy, wal, "COPY row reads like the WAL row");
    assert_eq!(
        copy,
        "(0.1,0.30000000000000004)\t[(0,0),(1,1),(2,0)]\t\
         [[(0,0),(4,0),(4,4),(0,4),(0,0)],[(1,1),(2,1),(2,2),(1,1)]]\t\
         [[(0,0),(1,1)],[(2,2),(3,3),(4,4)]]\t\
         [[[(0,0),(1,0),(1,1),(0,0)]],[[(5,5),(9,5),(9,9),(5,5)],[(6,6),(7,6),(7,7),(6,6)]]]\t\
         [(1,2),(3,4)]\t\
         GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))\tPOINT Z (1 2 3)\t(30.5,50.25)\t\
         POINT(0.1 0.3)"
    );
    let (copy, wal) = (row(3), row(4));
    assert_eq!(copy, wal, "NULL COPY row reads like the NULL WAL row");
    assert_eq!(copy, "\\N\t[]\t[]\t[]\t[]\t[]\t\\N\t\\N\t\\N\t\\N");
}

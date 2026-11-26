//! Dirty-admission end-to-end against real WAL: catalog touch inside a
//! transaction tree defers that tree's later rows (raw spill → decode at
//! commit resolution) without leaking onto interleaved clean
//! transactions; subxact touch defers top and child records; top-level
//! abort with DDL appends no descriptor metadata and emits nothing.
//!
//! Deferred rows decode against the commit-time descriptor and deliver —
//! the `BEGIN; DDL; DML; COMMIT` row-loss class raw decode exists to
//! kill.

#![cfg(target_os = "linux")]

#[path = "common/inproc_harness.rs"]
mod fx;

use fx::spawn_txn;
use std::sync::atomic::Ordering;
use std::time::Duration;

use walshadow::mapping::NamespaceMapping;

struct Drill {
    source: fx::ClusterGuard,
    shadow: fx::ClusterGuard,
    ch: fx::ChServer,
    pipeline: fx::Pipeline,
    _tmp: tempfile::TempDir,
}

/// Bootstrap clusters + CH + auto-create pipeline for one namespace.
async fn build_drill(slot: fx::Ports, schema_sql: &str, namespace: &str, app_name: &str) -> Drill {
    build_drill_with(slot, schema_sql, namespace, app_name, |_| {}).await
}

async fn build_drill_with(
    slot: fx::Ports,
    schema_sql: &str,
    namespace: &str,
    app_name: &str,
    tune: impl FnOnce(&mut walshadow::emitter_config::EmitterConfig),
) -> Drill {
    let tmp = tempfile::tempdir().unwrap();
    let (
        fx::BootstrappedClusters {
            source,
            shadow,
            shadow_filter_dir,
        },
        shadow_stream_state,
    ) = fx::bootstrap_clusters(&tmp, schema_sql, slot.source, slot.shadow, slot.walsender).await;

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");

    let mut ddl_args = fx::DdlPipelineArgs::default();
    ddl_args.namespaces.insert(
        namespace.into(),
        NamespaceMapping {
            target_database: Some("walshadow_test".into()),
            auto_create: true,
            auto_create_name: Some(walshadow::mapping::NameTemplate::parse("$table$").unwrap()),
            drop_table_strategy: None,
            detach_strategy: None,
            initial_load: None,
        },
    );

    let pipeline = fx::build_pipeline_with(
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
            ddl: Some(ddl_args),
        },
        tune,
    )
    .await;

    Drill {
        source,
        shadow,
        ch,
        pipeline,
        _tmp: tmp,
    }
}

/// Pump one switched segment, wait shadow replay, drain pipeline.
async fn pump_and_drain(drill: &mut Drill) {
    let shipped = fx::pump_segments(&mut drill.pipeline, 1, Duration::from_secs(45)).await;
    assert!(shipped >= 1, "expected ≥1 shipped segment, got {shipped}");
    let target = drill.pipeline.stream.dispatched_lsn();
    let observed = drill
        .shadow
        .wait_for_replay(target, Duration::from_secs(30))
        .expect("shadow replay");
    assert!(observed >= target);
}

/// Clean transaction commits BETWEEN a prepared dirty xact's catalog touch
/// and its COMMIT PREPARED — single connection, so WAL interleave is
/// deterministic. Dirty state must fence only the prepared tree: clean
/// rows deliver, dirty post-touch row fences.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interleaved_clean_xact_unaffected_by_dirty_tree() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA dai;\n\
         CREATE TABLE dai.dirty_t (id bigint PRIMARY KEY, v text);\n\
         CREATE TABLE dai.clean_t (id bigint PRIMARY KEY, v text);\n",
        "dai",
        "walshadow-dirty-interleave",
    )
    .await;

    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         ALTER TABLE dai.dirty_t ADD COLUMN extra text;\n\
         INSERT INTO dai.dirty_t (id, v, extra) VALUES (1, 'd1', 'e1');\n\
         PREPARE TRANSACTION 'dirty_interleave';\n\
         INSERT INTO dai.clean_t (id, v) VALUES (1, 'c1'), (2, 'c2');\n\
         COMMIT PREPARED 'dirty_interleave';\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();

    let decoder_stats = drill.pipeline.sinks.decoder.stats_handle();
    let emitter_stats = drill.pipeline.stats.clone();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let ch = &drill.ch;

    fx::wait_query(
        ch,
        "SELECT count() FROM walshadow_test.clean_t WHERE _is_deleted = 0",
        "2",
        "clean xact rows deliver despite concurrent dirty tree",
    )
    .await;
    fx::wait_query(
        ch,
        "SELECT count() FROM system.columns \
         WHERE database = 'walshadow_test' AND table = 'dirty_t' AND name = 'extra'",
        "1",
        "prepared ALTER applies at COMMIT PREPARED",
    )
    .await;
    fx::wait_query(
        ch,
        "SELECT concat(v, '/', extra) FROM walshadow_test.dirty_t \
         WHERE id = 1 AND _is_deleted = 0",
        "d1/e1",
        "dirty post-touch row decodes raw and delivers with the added column",
    )
    .await;
    assert!(
        decoder_stats.raw_stash_deferred.load(Ordering::Relaxed) >= 1,
        "dirty row enters raw spill",
    );
    assert!(
        emitter_stats.raw_decode_rows_ops.load().iter().sum::<u64>() >= 1,
        "deferred row decodes at commit resolution",
    );
    assert!(
        emitter_stats.plan_rows.load(Ordering::Relaxed) >= 3,
        "clean and raw-decoded rows sealed into plans",
    );
    assert!(
        emitter_stats.plan_bytes_mem.load(Ordering::Relaxed) > 0,
        "small plans stay memory-resident",
    );
}

/// Catalog touch inside a subxact dirties the whole known tree: child row
/// after the touch AND top-level row after RELEASE both defer; top row
/// written BEFORE the touch decodes with the predecessor descriptor and
/// delivers. Subxact's DDL observation survives RELEASE into the top
/// commit's capture boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subxact_catalog_touch_defers_top_and_child_rows() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA das;\n\
         CREATE TABLE das.t (id bigint PRIMARY KEY, v text);\n",
        "das",
        "walshadow-dirty-subxact",
    )
    .await;

    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         INSERT INTO das.t (id, v) VALUES (1, 'pre');\n\
         SAVEPOINT sp;\n\
         ALTER TABLE das.t ADD COLUMN extra text;\n\
         INSERT INTO das.t (id, v, extra) VALUES (2, 'child', 'e2');\n\
         RELEASE SAVEPOINT sp;\n\
         INSERT INTO das.t (id, v) VALUES (3, 'top-post');\n\
         COMMIT;\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();

    let decoder_stats = drill.pipeline.sinks.decoder.stats_handle();
    let emitter_stats = drill.pipeline.stats.clone();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let ch = &drill.ch;

    fx::wait_query(
        ch,
        "SELECT count() FROM system.columns \
         WHERE database = 'walshadow_test' AND table = 't' AND name = 'extra'",
        "1",
        "subxact ALTER survives RELEASE into top commit boundary",
    )
    .await;
    fx::wait_query(
        ch,
        "SELECT arrayStringConcat(groupArray(c), ',') FROM (\
            SELECT concat(toString(id), '=', argMax(v, _lsn)) AS c \
            FROM walshadow_test.t WHERE _is_deleted = 0 \
            GROUP BY id ORDER BY id)",
        "1=pre,2=child,3=top-post",
        "pre-touch row decodes inline; child + post-RELEASE rows decode raw",
    )
    .await;
    assert!(
        decoder_stats.raw_stash_deferred.load(Ordering::Relaxed) >= 2,
        "child row and post-RELEASE top row both enter raw spill",
    );
    assert!(
        emitter_stats.raw_decode_rows_ops.load().iter().sum::<u64>() >= 2,
        "both deferred rows decode at commit resolution",
    );
}

/// EVERY post-touch ordinary record enters raw spill and decodes at
/// commit — exact record accounting across single INSERT (1 record),
/// multi-VALUES INSERT (per-row heap_insert, 2), COPY (one Heap2
/// MULTI_INSERT), UPDATE (1), DELETE (1) = 6 records fanning out 8 rows.
/// Pre-touch row decodes inline via predecessor; the merged end state
/// reflects all of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn phase_gate_every_post_touch_record_defers_and_fences() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA dag;\n\
         CREATE TABLE dag.t (id bigint PRIMARY KEY, v text);\n\
         ALTER TABLE dag.t REPLICA IDENTITY FULL;\n",
        "dag",
        "walshadow-dirty-gate",
    )
    .await;

    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         INSERT INTO dag.t (id, v) VALUES (1, 'pre');\n\
         ALTER TABLE dag.t ADD COLUMN extra text;\n\
         INSERT INTO dag.t (id, v, extra) VALUES (2, 'i2', 'e2');\n\
         INSERT INTO dag.t (id, v, extra) VALUES (3, 'i3', 'e3'), (4, 'i4', 'e4');\n\
         COPY dag.t (id, v, extra) FROM stdin;\n\
         5\tc5\te5\n\
         6\tc6\te6\n\
         7\tc7\te7\n\
         \\.\n\
         UPDATE dag.t SET v = 'u2' WHERE id = 2;\n\
         DELETE FROM dag.t WHERE id = 3;\n\
         COMMIT;\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();

    let decoder_stats = drill.pipeline.sinks.decoder.stats_handle();
    let emitter_stats = drill.pipeline.stats.clone();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let ch = &drill.ch;

    fx::wait_query(
        ch,
        "SELECT arrayStringConcat(groupArray(c), ',') FROM (\
            SELECT concat(toString(id), '=', argMax(v, _lsn)) AS c \
            FROM walshadow_test.t \
            GROUP BY id HAVING argMax(_is_deleted, _lsn) = 0 ORDER BY id)",
        "1=pre,2=u2,4=i4,5=c5,6=c6,7=c7",
        "raw-decoded inserts, update, and delete all reflect in the end state",
    )
    .await;
    fx::wait_query(
        ch,
        "SELECT count() FROM system.columns \
         WHERE database = 'walshadow_test' AND table = 't' AND name = 'extra'",
        "1",
        "ALTER applies at commit boundary",
    )
    .await;
    assert_eq!(
        decoder_stats.raw_stash_deferred.load(Ordering::Relaxed),
        6,
        "every post-touch ordinary record enters raw spill",
    );
    assert_eq!(
        emitter_stats
            .raw_decode_ordinary_ops
            .load()
            .iter()
            .sum::<u64>(),
        6,
        "commit decodes each deferred record",
    );
    assert_eq!(
        emitter_stats.raw_decode_rows_ops.load().iter().sum::<u64>(),
        8,
        "MULTI_INSERT fans out per row",
    );
    assert_eq!(
        decoder_stats.toast_stash_buffered.load(Ordering::Relaxed),
        0,
        "no marker-path admissions; defer branch owns dirty records",
    );
}

/// Primary regression target: rows COPYed into a table created in the
/// SAME transaction deliver to an auto-created CH table. Every record
/// after the CREATE stashes raw; commit resolution describes them with
/// the commit-time descriptor, auto-create Added applies before the
/// route snapshot, and the plan routes the fanned-out rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_table_and_copy_same_xact_delivers() {
    if !fx::tools::requirements_available() {
        return;
    }
    let drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA dac;\n",
        "dac",
        "walshadow-dirty-create-copy",
    )
    .await;
    create_and_copy_same_xact_delivers(drill, "dac").await;
}

/// Same shape with scope from `replicate_all` alone: plan-time route
/// prediction must map the table like the executor's create does
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_table_and_copy_same_xact_delivers_under_replicate_all() {
    if !fx::tools::requirements_available() {
        return;
    }
    let drill = build_drill_with(
        fx::Ports::alloc(),
        "CREATE SCHEMA dar;\n",
        "dar",
        "walshadow-dirty-create-copy-replicate-all",
        |cfg| {
            cfg.replicate_all = true;
            cfg.namespaces
                .get_mut("dar")
                .expect("drill namespace")
                .auto_create = false;
        },
    )
    .await;
    create_and_copy_same_xact_delivers(drill, "dar").await;
}

async fn create_and_copy_same_xact_delivers(mut drill: Drill, ns: &str) {
    let driver = spawn_txn(
        &drill.source,
        &format!(
            "BEGIN;\n\
             CREATE TABLE {ns}.fresh (id bigint PRIMARY KEY, v text);\n\
             COPY {ns}.fresh (id, v) FROM stdin;\n\
             1\ta\n\
             2\tb\n\
             3\tc\n\
             \\.\n\
             COMMIT;\n\
             SELECT pg_switch_wal();\n"
        ),
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();

    let decoder_stats = drill.pipeline.sinks.decoder.stats_handle();
    let emitter_stats = drill.pipeline.stats.clone();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let ch = &drill.ch;

    fx::wait_query(
        ch,
        "SELECT arrayStringConcat(groupArray(c), ',') FROM (\
            SELECT concat(toString(id), '=', v) AS c \
            FROM walshadow_test.fresh WHERE _is_deleted = 0 ORDER BY id)",
        "1=a,2=b,3=c",
        "same-xact CREATE + COPY rows deliver via raw decode",
    )
    .await;
    assert!(
        decoder_stats.raw_stash_deferred.load(Ordering::Relaxed) >= 1,
        "COPY records enter raw spill",
    );
    assert_eq!(
        emitter_stats.raw_decode_rows_ops.load().iter().sum::<u64>(),
        3,
        "COPY fans out three rows at commit resolution",
    );
}

/// Read-identical in-place drift (typmod, attstorage) publishes no fence,
/// so post-ALTER rows in the same transaction still deliver. This is the
/// shape the benign/physical compat split protects: fencing it would make
/// `BEGIN; ALTER COLUMN TYPE varchar(n); INSERT; COMMIT;` permanently fatal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn benign_in_place_alter_then_dml_delivers() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA dab;\n\
         CREATE TABLE dab.t (id bigint PRIMARY KEY, v varchar(10));\n",
        "dab",
        "walshadow-dirty-benign",
    )
    .await;
    let (_, capture_stats) = drill
        .pipeline
        .sinks
        .capture
        .stats_handles()
        .next()
        .expect("one capture");

    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         ALTER TABLE dab.t ALTER COLUMN v TYPE varchar(40);\n\
         ALTER TABLE dab.t ALTER COLUMN v SET STORAGE EXTERNAL;\n\
         INSERT INTO dab.t (id, v) VALUES (1, 'post');\n\
         COMMIT;\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();

    let decoder_stats = drill.pipeline.sinks.decoder.stats_handle();
    let log_stats = drill.pipeline.desc_log.stats_handle();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let ch = &drill.ch;

    fx::wait_query(
        ch,
        "SELECT argMax(v, _lsn) FROM walshadow_test.t WHERE id = 1",
        "post",
        "post-ALTER row decodes under the commit-time descriptor",
    )
    .await;
    assert!(
        decoder_stats.raw_stash_deferred.load(Ordering::Relaxed) >= 1,
        "post-touch row still defers",
    );
    assert_eq!(
        capture_stats.ambiguities_published.load(Ordering::Relaxed),
        0,
        "typmod + storage drift publishes no fence",
    );
    assert_eq!(
        log_stats.lookups_ambiguous.load(Ordering::Relaxed),
        0,
        "and no lookup lands in one",
    );
}

/// A physically unproven in-place change (varchar -> text is binary
/// coercible, so PG rewrites atttypid without rotating the filenode) fences
/// the records stashed inside its interval. Neither decoding under the
/// post-commit descriptor nor discarding is sound, so the stream stops.
///
/// Every command read fails, so the ambiguity interval spans from the first
/// catalog change to commit.
/// `pending_capture_e2e::pending_timeline_decodes_the_post_ddl_row` is the
/// same shape with the timeline on, where the fence shrinks to the run before
/// the first boundary and the row lands
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn physical_in_place_alter_fences_deferred_rows() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA daf;\n\
         CREATE TABLE daf.t (id bigint PRIMARY KEY, v varchar(10));\n",
        "daf",
        "walshadow-dirty-fence",
    )
    .await;
    drill.pipeline.sinks.capture.fail_command_read_after(0);

    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         ALTER TABLE daf.t ALTER COLUMN v TYPE text;\n\
         INSERT INTO daf.t (id, v) VALUES (1, 'fenced');\n\
         COMMIT;\n\
         SELECT pg_switch_wal();\n",
    );
    let err = fx::pump_segments_res(&mut drill.pipeline, 1, Duration::from_secs(45))
        .await
        .expect_err("fenced record must stop the stream");
    let _ = driver.join();
    // Close the replication connection before stopping the clusters: pg_ctl
    // waits out its whole timeout on a live walsender
    let _ = drill.pipeline.shutdown().await;
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    assert!(
        err.contains("inside ambiguity"),
        "expected the fence to name its interval, got {err}",
    );
}

/// PostgreSQL allows `ADD COLUMN ... NOT NULL` without a default after
/// deleting every row. Fail command reads so replay uses the final schema
/// for the earlier insert and delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn not_null_append_on_empty_table_delivers() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA dan;\n\
         CREATE TABLE dan.t (id bigint PRIMARY KEY, v text);\n",
        "dan",
        "walshadow-dirty-notnull",
    )
    .await;
    drill.pipeline.sinks.capture.fail_command_read_after(0);
    let (_, capture_stats) = drill
        .pipeline
        .sinks
        .capture
        .stats_handles()
        .next()
        .expect("one capture");

    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         ALTER TABLE dan.t SET (fillfactor = 90);\n\
         INSERT INTO dan.t (id, v) VALUES (1, 'dead');\n\
         DELETE FROM dan.t WHERE id = 1;\n\
         ALTER TABLE dan.t ADD COLUMN w int NOT NULL;\n\
         INSERT INTO dan.t (id, v, w) VALUES (2, 'live', 7);\n\
         COMMIT;\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();

    fx::wait_query(
        &drill.ch,
        "SELECT arrayStringConcat(groupArray(c), ',') FROM (\
            SELECT concat(toString(id), '=', argMax(v, _lsn), '/', toString(argMax(w, _lsn))) AS c \
            FROM walshadow_test.t \
            GROUP BY id HAVING argMax(_is_deleted, _lsn) = 0 ORDER BY id)",
        "2=live/7",
        "only the row inserted after ADD COLUMN is visible",
    )
    .await;
    assert_eq!(
        capture_stats.ambiguities_published.load(Ordering::Relaxed),
        0,
        "adding NOT NULL to an empty table should report no schema ambiguity",
    );
}

/// A type change delays when replay can use the final schema. ClickHouse
/// still needs the new column before replay sends rows that use it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn physical_in_place_alter_keeps_added_column_values() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA dap;\n\
         CREATE TABLE dap.t (id int PRIMARY KEY, v varchar(10));\n\
         INSERT INTO dap.t VALUES (1, 'a');\n",
        "dap",
        "walshadow-dirty-physical-add",
    )
    .await;
    let (_, capture_stats) = drill
        .pipeline
        .sinks
        .capture
        .stats_handles()
        .next()
        .expect("one capture");

    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         ALTER TABLE dap.t ALTER COLUMN v TYPE text;\n\
         ALTER TABLE dap.t ADD COLUMN w int;\n\
         INSERT INTO dap.t VALUES (2, 'b', 5);\n\
         UPDATE dap.t SET w = 9 WHERE id = 1;\n\
         COMMIT;\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();

    fx::wait_query(
        &drill.ch,
        "SELECT arrayStringConcat(groupArray(c), ',') FROM (\
            SELECT concat(toString(id), '=', argMax(v, _lsn), '/', toString(argMax(w, _lsn))) AS c \
            FROM walshadow_test.t \
            GROUP BY id HAVING argMax(_is_deleted, _lsn) = 0 ORDER BY id)",
        "1=a/9,2=b/5",
        "insert and update both keep their values for the new column",
    )
    .await;
    assert_eq!(
        capture_stats.ambiguities_published.load(Ordering::Relaxed),
        1,
        "only the interval before the first captured schema should be ambiguous",
    );
}

/// The fence above is deterministic: a restart from the same floor
/// re-reads the same record and fails the same way. It must trip the
/// fail-closed latch, and once persisted the daemon binary must refuse to
/// start with the fail-closed exit status, until the operator clears the
/// marker
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fenced_record_stops_terminally_until_marker_cleared() {
    use std::process::{Command, Stdio};
    use walshadow::fail_closed::{EXIT_FAIL_CLOSED, MARKER_FILE, read_marker, write_marker};

    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA dft;\n\
         CREATE TABLE dft.t (id bigint PRIMARY KEY, v varchar(10));\n",
        "dft",
        "walshadow-dirty-terminal",
    )
    .await;
    drill.pipeline.sinks.capture.fail_command_read_after(0);
    let driver = spawn_txn(
        &drill.source,
        "BEGIN;\n\
         ALTER TABLE dft.t ALTER COLUMN v TYPE text;\n\
         INSERT INTO dft.t (id, v) VALUES (1, 'fenced');\n\
         COMMIT;\n\
         SELECT pg_switch_wal();\n",
    );
    let err = fx::pump_segments_res(&mut drill.pipeline, 1, Duration::from_secs(45))
        .await
        .expect_err("fenced record must stop the stream");
    let _ = driver.join();
    let verdict = drill.pipeline.stats.fail_closed.get();
    let _ = drill.pipeline.shutdown().await;
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let verdict = verdict.unwrap_or_else(|| panic!("fence must trip the latch, got only {err}"));
    assert_eq!(verdict.reason, "stash_ambiguous");
    assert_ne!(verdict.lsn, 0, "verdict names the failing commit");
    assert!(verdict.error.contains("inside ambiguity"), "{verdict}");

    // What the daemon does on session exit
    let spill = tempfile::tempdir().unwrap();
    write_marker(spill.path(), &verdict).await.unwrap();
    assert_eq!(read_marker(spill.path()).unwrap(), Some(verdict.clone()));

    let bin = env!("CARGO_BIN_EXE_walshadow-stream");
    let scratch = tempfile::tempdir().unwrap();
    let daemon = || {
        let mut cmd = Command::new(bin);
        cmd.args(["--out-dir", scratch.path().join("out").to_str().unwrap()])
            .args(["--spill-dir", spill.path().to_str().unwrap()])
            .args([
                "--shadow-socket-dir",
                scratch.path().join("sock").to_str().unwrap(),
            ])
            .args([
                "--bootstrap-shadow-data-dir",
                scratch.path().join("shadow").to_str().unwrap(),
            ])
            // Nothing listens: past the gate the daemon fails on the source
            .args([
                "--host",
                "127.0.0.1",
                "--port",
                "1",
                "--walsender-bind",
                "127.0.0.1:1",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        cmd
    };

    // Restart refuses before reading WAL, with the status systemd's
    // RestartPreventExitStatus= names
    let out = daemon().output().expect("run daemon");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(EXIT_FAIL_CLOSED), "{stderr}");
    assert!(stderr.contains("fail-closed stash_ambiguous"), "{stderr}");
    assert!(stderr.contains("fail-closed clear --spill-dir"), "{stderr}");

    let ctl = |action: &str| {
        Command::new(bin)
            .args([
                "fail-closed",
                action,
                "--spill-dir",
                spill.path().to_str().unwrap(),
            ])
            .output()
            .expect("run fail-closed subcommand")
    };
    let show = ctl("show");
    assert_eq!(show.status.code(), Some(EXIT_FAIL_CLOSED));
    assert!(String::from_utf8_lossy(&show.stdout).contains("reason = stash_ambiguous"));
    assert!(ctl("clear").status.success());
    assert!(!spill.path().join(MARKER_FILE).exists());
    assert_eq!(ctl("show").status.code(), Some(0));

    // Cleared: startup passes the gate and fails, if at all, on the source
    let mut child = daemon().spawn().expect("spawn daemon");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            break None;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let mut stderr = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut stderr).unwrap();
    let _ = child.wait();
    assert_ne!(
        status.and_then(|s| s.code()),
        Some(EXIT_FAIL_CLOSED),
        "cleared marker still refuses: {stderr}"
    );
    assert!(!stderr.contains("refusing to start"), "{stderr}");
}

/// Top-level ROLLBACK of a DDL + row transaction: no descriptor batch
/// appends, no rows emit, no fence counts, and the next transaction on
/// the same connection inherits no dirty state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn top_abort_with_ddl_appends_no_metadata_and_emits_no_rows() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA daa;\n\
         CREATE TABLE daa.t (id bigint PRIMARY KEY, v text);\n",
        "daa",
        "walshadow-dirty-top-abort",
    )
    .await;
    let log_stats = drill.pipeline.desc_log.stats_handle();
    let batches_before = log_stats.batches_appended.load(Ordering::Relaxed);

    let driver = spawn_txn(
        &drill.source,
        "INSERT INTO daa.t (id, v) VALUES (99, 'sentinel');\n\
         BEGIN;\n\
         ALTER TABLE daa.t ADD COLUMN extra text;\n\
         INSERT INTO daa.t (id, v, extra) VALUES (1, 'doomed', 'e1');\n\
         ROLLBACK;\n\
         INSERT INTO daa.t (id, v) VALUES (2, 'after');\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();

    let decoder_stats = drill.pipeline.sinks.decoder.stats_handle();
    let emitter_stats = drill.pipeline.stats.clone();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let ch = &drill.ch;

    fx::wait_query(
        ch,
        "SELECT arrayStringConcat(groupArray(c), ',') FROM (\
            SELECT concat(toString(id), '=', argMax(v, _lsn)) AS c \
            FROM walshadow_test.t WHERE _is_deleted = 0 \
            GROUP BY id ORDER BY id)",
        "2=after,99=sentinel",
        "post-abort insert delivers; aborted xact's row does not",
    )
    .await;
    assert_eq!(
        ch.query(
            "SELECT count() FROM system.columns \
             WHERE database = 'walshadow_test' AND table = 't' AND name = 'extra'",
        )
        .unwrap(),
        "0",
        "rolled-back ALTER must not reach CH",
    );
    assert_eq!(
        log_stats.batches_appended.load(Ordering::Relaxed),
        batches_before,
        "aborted DDL appends no descriptor metadata",
    );
    assert!(
        decoder_stats.raw_stash_deferred.load(Ordering::Relaxed) >= 1,
        "doomed row deferred raw before abort",
    );
    assert_eq!(
        emitter_stats
            .raw_decode_ordinary_ops
            .load()
            .iter()
            .sum::<u64>(),
        0,
        "abort discards raw entries without decoding",
    );
}

/// Distinct lengths so the mirror assertions name which value they mean.
const BODY_PRE_SQL: &str = "repeat('pre-existing-generation!', 512)"; // 12288
const BODY_PRE_LEN: &str = "12288";
const BODY_DIRTY_SQL: &str = "repeat('written-under-ddl!', 512)"; // 9216
const BODY_DIRTY_LEN: &str = "9216";

/// `BEGIN; DDL; INSERT <toasted>; COMMIT` against a TOAST heap that already
/// existed — the everyday migration shape.
///
/// The catalog touch defers *every* later record in the tree, so the chunk
/// records stash even though their filenode resolved fine all along. That
/// filenode carries no `XLOG_SMGR_CREATE` marker: PG never re-created it,
/// because `ADD COLUMN` of a nullable column rewrites nothing. Commit-time
/// resolution must read that as "not a generation" rather than "a generation
/// I failed to observe" — the heap superseded nothing, so the mirror is owed
/// no residual `O - B` sweep.
///
/// The pre-existing value's survival is the load-bearing assertion: a barrier
/// queued here would tombstone every mirror TID below its as-of point, which
/// is silent data loss rather than a stopped stream.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ddl_then_toasted_insert_keeps_existing_toast_generation() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill_with(
        fx::Ports::alloc(),
        "CREATE SCHEMA dtd;\n\
         CREATE TABLE dtd.doc (id bigint PRIMARY KEY, body text);\n\
         ALTER TABLE dtd.doc ALTER COLUMN body SET STORAGE EXTERNAL;\n",
        "dtd",
        "walshadow-dirty-toast",
        |_cfg| {},
    )
    .await;

    // Clean transaction: the TOAST heap fills and mirrors with nothing
    // dirty, so the next transaction meets it as an ordinary, long-lived
    // generation — exactly the state a table reaches before a migration
    let driver = spawn_txn(
        &drill.source,
        &format!(
            "INSERT INTO dtd.doc (id, body) VALUES (1, {BODY_PRE_SQL});\n\
             SELECT pg_switch_wal();\n"
        ),
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();
    fx::wait_query(
        &drill.ch,
        "SELECT length(argMax(body, _lsn)) FROM walshadow_test.doc WHERE id = 1",
        BODY_PRE_LEN,
        "pre-existing toasted value never landed",
    )
    .await;

    let driver = spawn_txn(
        &drill.source,
        &format!(
            "BEGIN;\n\
             ALTER TABLE dtd.doc ADD COLUMN tag text;\n\
             INSERT INTO dtd.doc (id, body, tag) VALUES (2, {BODY_DIRTY_SQL}, 'x');\n\
             COMMIT;\n\
             SELECT pg_switch_wal();\n"
        ),
    );
    let shipped = fx::pump_segments_res(&mut drill.pipeline, 1, Duration::from_secs(45))
        .await
        .expect("toasted write under a catalog touch must not fail closed");
    let _ = driver.join();
    assert!(shipped >= 1, "dirty-toast segment never shipped");

    let decoder_stats = drill.pipeline.sinks.decoder.stats_handle();
    let emitter_stats = drill.pipeline.stats.clone();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();
    let ch = &drill.ch;

    fx::wait_query(
        ch,
        "SELECT length(argMax(body, _lsn)) FROM walshadow_test.doc WHERE id = 2",
        BODY_DIRTY_LEN,
        "chunks stashed under the dirty tree never rehydrated",
    )
    .await;
    // Barrier-free is the point: the pre-existing generation is still whole
    fx::wait_query(
        ch,
        "SELECT length(argMax(body, _lsn)) FROM walshadow_test.doc WHERE id = 1",
        BODY_PRE_LEN,
        "pre-existing toasted value lost after the dirty-tree commit",
    )
    .await;
    assert_eq!(
        emitter_stats.toast_rewrite_barriers.load(Ordering::Relaxed),
        0,
        "no filenode rotated, so the commit owes the mirror no residual sweep",
    );
    assert_eq!(
        emitter_stats.toast_mirror_truncates.load(Ordering::Relaxed),
        0,
        "and never a truncate",
    );
    // Without this the test could pass vacuously if the defer arm stopped
    // stashing toast records
    assert!(
        decoder_stats.raw_stash_deferred.load(Ordering::Relaxed) >= 1,
        "records must actually have taken the defer arm",
    );
    assert!(
        emitter_stats.toast_stash_decoded.load(Ordering::Relaxed) >= 1,
        "and the chunks must decode out of the stash, not be discarded",
    );
}

/// Verify ANALYZE skips descriptor reads and saves an empty batch for replay
/// Restart needs this batch because evidence that only statistics changed is lost
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn analyze_covers_its_commit_without_reading_shadow() {
    if !fx::tools::requirements_available() {
        return;
    }
    let mut drill = build_drill(
        fx::Ports::alloc(),
        "CREATE SCHEMA das;\n\
         CREATE TABLE das.t (id bigint PRIMARY KEY, v text);\n",
        "das",
        "walshadow-analyze-stub",
    )
    .await;
    let log_stats = drill.pipeline.desc_log.stats_handle();
    let (_, capture_stats) = drill
        .pipeline
        .sinks
        .capture
        .stats_handles()
        .next()
        .expect("one capture");
    let desc_log = drill.pipeline.desc_log.clone();
    let batches_before = log_stats.batches_appended.load(Ordering::Relaxed);
    let sql_before = capture_stats.sql_captures.load(Ordering::Relaxed);

    let driver = spawn_txn(
        &drill.source,
        "INSERT INTO das.t (id, v) SELECT g, 'v' FROM generate_series(1, 200) g;\n\
         ANALYZE das.t;\n\
         SELECT pg_switch_wal();\n",
    );
    pump_and_drain(&mut drill).await;
    let _ = driver.join();
    drill.pipeline.shutdown().await.expect("pipeline drains");
    let _ = drill.shadow.stop();
    let _ = drill.source.stop();

    assert_eq!(
        capture_stats.sql_captures.load(Ordering::Relaxed),
        sql_before,
        "statistics commit queried shadow for descriptors",
    );
    assert_eq!(
        log_stats.batches_appended.load(Ordering::Relaxed),
        batches_before + 1,
        "statistics-only commit should append exactly one empty batch",
    );
    let stub = desc_log
        .batch_at(desc_log.head())
        .expect("log head should contain appended batch");
    assert!(
        stub.entries.is_empty() && stub.observations.is_empty(),
        "statistics-only batch should contain no entries or observations: {stub:?}",
    );
}

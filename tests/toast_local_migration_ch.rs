//! `[toast] mode = "shadow"` with `new_mode = "local"`: shadow serves values
//! while the local store fills from WAL and a source copy of each TOAST
//! heap, then the daemon restarts in `mode = "local"` and resolves unchanged
//! pointers from the local store alone. `mode = "clickhouse"` runs alone
//! first, then migrates the same way from a copy of its mirror.
//!
//! Values cover each way a chunk reaches the store: a copy of a heap
//! predating the migration, a birth during it, and a replacement during it.
//! A delete during the migration checks tombstones.

#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use walshadow::bootstrap_marker::MARKER_FILENAME;
use walshadow::shadow::Shadow;

const SCHEMA: &str = "s_local";
const BODY_REPEAT: u32 = 700;

fn write_config(path: &Path, ch_port: u16, toast: &str) -> Result<()> {
    let rocks = fx::toast_rocksdb();
    let body = format!(
        "[ch]\n\
         host = \"127.0.0.1\"\n\
         port = {ch_port}\n\
         database = \"default\"\n\
         \n\
         [stream]\n\
         replicate_all = false\n\
         \n\
         [toast]\n\
         {toast}\n\
         {rocks}\n\
         [table.\"{SCHEMA}\".\"t\"]\n\
         target_database = \"default\"\n\
         target_table = \"t\"\n\
         columns = [\n  \
           {{ attnum = 1, target = \"id\",   type = \"Int32\"  }},\n  \
           {{ attnum = 2, target = \"n\",    type = \"Int32\"  }},\n  \
           {{ attnum = 3, target = \"body\", type = \"String\" }},\n\
         ]\n",
    );
    fs::write(path, body).with_context(|| format!("write ch-config {}", path.display()))
}

fn body(tag: &str) -> String {
    format!("repeat('{tag}---', {BODY_REPEAT})")
}

/// Compare digests of every live source row with ClickHouse
fn same_bodies(source: &Shadow, ch: &fx::ChServer, ids: &[i32]) -> Result<()> {
    for id in ids {
        let want = source
            .psql_one(&format!("SELECT md5(body) FROM {SCHEMA}.t WHERE id = {id}"))?
            .trim()
            .to_string();
        let got = ch.query(&format!(
            "SELECT lower(hex(MD5(body))) FROM default.t FINAL WHERE id = {id}"
        ))?;
        ensure!(got == want, "body id={id} differs: ch={got} source={want}");
    }
    Ok(())
}

fn restart(
    guard: &mut fx::ChildGuard,
    daemon: &fx::DaemonRun,
    source: &Shadow,
    config: &Path,
    slot: &fx::Ports,
    toast: &str,
) -> Result<()> {
    // Bootstrap rows reach CH before the marker clears, and a direct
    // bootstrap cut short refuses to resume
    let marker = daemon.shadow_data_dir.join(MARKER_FILENAME);
    let deadline = Instant::now() + Duration::from_secs(30);
    while marker.exists() {
        ensure!(Instant::now() < deadline, "bootstrap marker never cleared");
        std::thread::sleep(Duration::from_millis(100));
    }
    if let Some(mut first) = guard.child.take() {
        fx::tools::stop_gracefully(&mut first);
    }
    write_config(config, slot.ch_tcp, toast)?;
    guard.child = Some(daemon.spawn(source, config, slot.walsender, &[])?);
    fx::wait_for_listen(daemon.metrics_addr, Duration::from_secs(30))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shadow_migrates_to_local_store() {
    migrates_to_local("mode = \"shadow\"", "local TOAST store seeded heap");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clickhouse_migrates_to_local_store() {
    migrates_to_local("mode = \"clickhouse\"", "local TOAST store seeded mirror");
}

fn migrates_to_local(old: &str, seeded: &str) {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _src_stop = fx::StopOnDrop { sh: &source };
    source
        .apply_schema_dump(&format!(
            "CREATE SCHEMA {SCHEMA};\n\
             CREATE TABLE {SCHEMA}.t (id int4 PRIMARY KEY, n int4 NOT NULL, body text NOT NULL) \
               WITH (autovacuum_enabled = false);\n\
             ALTER TABLE {SCHEMA}.t ALTER COLUMN body SET STORAGE EXTERNAL;\n\
             INSERT INTO {SCHEMA}.t SELECT g, 0, repeat('seed-'||g::text||'---', {BODY_REPEAT}) \
               FROM generate_series(1, 4) g;\n\
             CHECKPOINT;\n",
        ))
        .expect("load workload");

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query(
        "CREATE OR REPLACE TABLE default.t (\
            id Int32, n Int32, body String,\
            _lsn UInt64, _xid UInt32,\
            _commit_ts DateTime64(6, 'UTC'), _is_deleted Bool\
         ) ENGINE = ReplacingMergeTree(_lsn, _is_deleted) ORDER BY id",
    )
    .expect("create ch table");

    let config = tmp.path().join("ch-config.toml");
    let migrate = format!("{old}\nnew_mode = \"local\"");
    // A mirror needs no replay, so it can hold chunks before the migration
    let plain_first = !old.contains("shadow");
    let first = if plain_first { old } else { &migrate };
    write_config(&config, slot.ch_tcp, first).expect("write config");
    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).expect("daemon layout");
    let child = daemon
        .spawn(&source, &config, slot.walsender, &[])
        .expect("spawn walshadow-stream");
    let mut guard = fx::ChildGuard::new(child);

    let result = (|| -> Result<()> {
        fx::wait_for_ch_value(
            &ch,
            "SELECT count() FROM default.t FINAL WHERE _is_deleted = 0",
            "4",
            Duration::from_secs(120),
        )?;
        if plain_first {
            restart(&mut guard, &daemon, &source, &config, &slot, &migrate)?;
        }
        // Birth, replacement and delete while the old mode still serves reads
        source.psql_one(&format!(
            "INSERT INTO {SCHEMA}.t VALUES (5, 0, {})",
            body("born")
        ))?;
        source.psql_one(&format!(
            "UPDATE {SCHEMA}.t SET body = {} WHERE id = 3",
            body("replaced")
        ))?;
        source.psql_one(&format!("DELETE FROM {SCHEMA}.t WHERE id = 2"))?;

        // Floor advances a segment at a time, so keep writing and switching
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut filler = 1000;
        while !daemon.stderr().contains("local TOAST store caught up") {
            if Instant::now() >= deadline {
                bail!("local TOAST store never caught up");
            }
            source.psql_one(&format!(
                "INSERT INTO {SCHEMA}.t VALUES ({filler}, 0, 'x'); SELECT pg_switch_wal()"
            ))?;
            filler += 1;
            std::thread::sleep(Duration::from_millis(300));
        }
        ensure!(
            daemon.spill_dir.join("toast").join("toast.0.log").is_file(),
            "local store file missing"
        );
        ensure!(
            daemon.stderr().contains(seeded),
            "nothing copied into the local store"
        );
        restart(
            &mut guard,
            &daemon,
            &source,
            &config,
            &slot,
            "mode = \"local\"",
        )?;

        // Unchanged pointers resolve from the store, not from this WAL
        source.psql_one(&format!(
            "UPDATE {SCHEMA}.t SET n = 1 WHERE id IN (1, 3, 4, 5)"
        ))?;
        fx::wait_for_ch_value(
            &ch,
            "SELECT count() FROM default.t FINAL WHERE _is_deleted = 0 AND n = 1",
            "4",
            Duration::from_secs(60),
        )?;
        same_bodies(&source, &ch, &[1, 3, 4, 5])?;
        let gone =
            ch.query("SELECT count() FROM default.t FINAL WHERE _is_deleted = 0 AND id = 2")?;
        ensure!(gone == "0", "deleted row survived: {gone}");

        let metrics = fx::http_get(daemon.metrics_addr, "/metrics")?;
        let fetched = fx::parse_metric(&metrics, "walshadow_toast_values_fetched_total")
            .context("fetch metric")?;
        ensure!(
            fetched >= 4,
            "values did not come from the store: {fetched}"
        );
        ensure!(
            !daemon.stderr().contains("superseded"),
            "a value was filled instead of read"
        );
        if cfg!(feature = "rocksdb") {
            let log = daemon.stderr();
            ensure!(
                log.contains("toastdb rocks index attached"),
                "rocks index never attached"
            );
            ensure!(
                !log.contains("rocks index disagrees") && !log.contains("rocks index stopped"),
                "rocks index diverged"
            );
        }
        Ok(())
    })();

    fx::finish_daemon(guard, &daemon, result);
}

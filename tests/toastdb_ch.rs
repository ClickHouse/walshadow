//! `[toast] mode = "local"`: bootstrap seeds the log from the source TOAST
//! heap, live WAL adds births, replacements and deaths, a `TRUNCATE` with a
//! later insert in its transaction, and table rewrites. After an abrupt
//! restart unchanged pointers resolve from the reopened store

#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use walshadow::manifest::{MANIFEST_FILENAME, Manifest};
use walshadow::pos::{Floor, Pos};
use walshadow::shadow::Shadow;

const SCHEMA: &str = "s_toastdb";
const SLOT: &str = "toastdb_crash";
const BODY_REPEAT: u32 = 700;
/// Live writes, `TRUNCATE` then insert in one transaction, rewrites
const TABLES: [&str; 3] = ["t", "tr", "rw"];

fn write_config(path: &Path, ch_port: u16, rocks: bool) -> Result<()> {
    let mut body = format!(
        "[ch]\n\
         host = \"127.0.0.1\"\n\
         port = {ch_port}\n\
         database = \"default\"\n\
         \n\
         [stream]\n\
         replicate_all = false\n\
         \n\
         [toast]\n\
         mode = \"local\"\n",
    );
    if rocks {
        body.push_str(fx::toast_rocksdb());
    }
    for table in TABLES {
        body.push_str(&format!(
            "\n\
             [table.\"{SCHEMA}\".\"{table}\"]\n\
             target_database = \"default\"\n\
             target_table = \"{table}\"\n\
             columns = [\n  \
               {{ attnum = 1, target = \"id\",   type = \"Int32\"  }},\n  \
               {{ attnum = 2, target = \"n\",    type = \"Int32\"  }},\n  \
               {{ attnum = 3, target = \"body\", type = \"String\" }},\n\
             ]\n",
        ));
    }
    fs::write(path, body).with_context(|| format!("write ch-config {}", path.display()))
}

fn body(tag: &str) -> String {
    format!("repeat('{tag}---', {BODY_REPEAT})")
}

/// Compare digests of every live source row with ClickHouse
fn same_bodies(source: &Shadow, ch: &fx::ChServer, table: &str, ids: &[i32]) -> Result<()> {
    for id in ids {
        let want = source
            .psql_one(&format!(
                "SELECT md5(body) FROM {SCHEMA}.{table} WHERE id = {id}"
            ))?
            .trim()
            .to_string();
        let got = ch.query(&format!(
            "SELECT lower(hex(MD5(body))) FROM default.{table} FINAL WHERE id = {id}"
        ))?;
        ensure!(
            got == want,
            "{table} body id={id} differs: ch={got} source={want}"
        );
    }
    Ok(())
}

fn live(table: &str, filter: &str) -> String {
    format!("SELECT count() FROM default.{table} FINAL WHERE _is_deleted = 0{filter}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn toastdb_serves_values_across_restart() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _src_stop = fx::StopOnDrop { sh: &source };
    let mut schema = format!("CREATE SCHEMA {SCHEMA};\n");
    for (table, rows) in [("t", 4), ("tr", 3), ("rw", 3)] {
        schema.push_str(&format!(
            "CREATE TABLE {SCHEMA}.{table} (id int4 PRIMARY KEY, n int4 NOT NULL, \
               body text NOT NULL) WITH (autovacuum_enabled = false);\n\
             ALTER TABLE {SCHEMA}.{table} ALTER COLUMN body SET STORAGE EXTERNAL;\n\
             INSERT INTO {SCHEMA}.{table} \
               SELECT g, 0, repeat('seed-{table}-'||g::text||'---', {BODY_REPEAT}) \
               FROM generate_series(1, {rows}) g;\n",
        ));
    }
    schema.push_str("CHECKPOINT;\n");
    source.apply_schema_dump(&schema).expect("load workload");

    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    for table in TABLES {
        ch.query(&format!(
            "CREATE OR REPLACE TABLE default.{table} (\
                id Int32, n Int32, body String,\
                _lsn UInt64, _xid UInt32,\
                _commit_ts DateTime64(6, 'UTC'), _is_deleted Bool\
             ) ENGINE = ReplacingMergeTree(_lsn, _is_deleted) ORDER BY id",
        ))
        .expect("create ch table");
    }

    let config = tmp.path().join("ch-config.toml");
    write_config(&config, slot.ch_tcp, false).expect("write config");
    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).expect("daemon layout");
    let child = daemon
        .spawn(&source, &config, slot.walsender, &["--slot", SLOT])
        .expect("spawn walshadow-stream");
    let mut guard = fx::ChildGuard::new(child);

    let result = async {
        for (table, rows) in [("t", "4"), ("tr", "3"), ("rw", "3")] {
            fx::wait_for_ch_value(&ch, &live(table, ""), rows, Duration::from_secs(120))?;
        }
        source.psql_one(&format!(
            "INSERT INTO {SCHEMA}.t VALUES (5, 0, {})",
            body("born")
        ))?;
        source.psql_one(&format!(
            "UPDATE {SCHEMA}.t SET body = {} WHERE id = 3",
            body("replaced")
        ))?;
        source.psql_one(&format!("DELETE FROM {SCHEMA}.t WHERE id = 2"))?;
        source.psql_one(&format!(
            "BEGIN; TRUNCATE {SCHEMA}.tr; \
             INSERT INTO {SCHEMA}.tr VALUES (4, 0, {}), (5, 0, {}); COMMIT",
            body("truncated-4"),
            body("truncated-5"),
        ))?;
        // Content swap, then rewriting ALTER swapping in a new relation
        source.psql_one(&format!("VACUUM FULL {SCHEMA}.rw"))?;
        source.psql_one(&format!(
            "ALTER TABLE {SCHEMA}.rw ALTER COLUMN n TYPE int4 USING n + 0"
        ))?;
        let writes = Pos::<Floor>::new(
            source
                .psql_one("SELECT pg_current_wal_insert_lsn() - '0/0'::pg_lsn")?
                .trim()
                .parse()?,
        );
        for (table, rows) in [("t", "4"), ("tr", "2"), ("rw", "3")] {
            fx::wait_for_ch_value(&ch, &live(table, ""), rows, Duration::from_secs(60))?;
        }
        // Floor advances a segment at a time, so keep writing and switching
        // until a floor past these commits is published
        let deadline = Instant::now() + Duration::from_secs(60);
        let mut filler = 1000;
        let manifest = daemon.spill_dir.join(MANIFEST_FILENAME);
        let ack_query = format!(
            "SELECT restart_lsn - '0/0'::pg_lsn FROM pg_replication_slots WHERE slot_name = '{SLOT}'",
        );
        loop {
            if let Ok(ack) = source.psql_one(&ack_query)?.trim().parse::<u64>()
                && ack >= writes.get()
            {
                let saved: Manifest = toml::from_str(&fs::read_to_string(&manifest)?)?;
                ensure!(saved.floor.get() >= ack, "ACK outran resume floor");
                break;
            }
            if Instant::now() >= deadline {
                bail!("slot never acknowledged TOAST writes at {writes}");
            }
            source.psql_one(&format!(
                "INSERT INTO {SCHEMA}.t VALUES ({filler}, 0, 'x'); SELECT pg_switch_wal()"
            ))?;
            filler += 1;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let mut first = guard.child.take().context("daemon already stopped")?;
        first
            .kill()
            .context("SIGKILL daemon after floor publication")?;
        first.wait().context("reap daemon")?;
        daemon.stop_shadow();
        write_config(&config, slot.ch_tcp, true)?;
        guard.child = Some(daemon.spawn(&source, &config, slot.walsender, &["--slot", SLOT])?);
        fx::wait_for_listen(daemon.metrics_addr, Duration::from_secs(30))?;

        // Unchanged pointers resolve from the reopened store
        source.psql_one(&format!(
            "UPDATE {SCHEMA}.t SET n = 1 WHERE id IN (1, 3, 4, 5); \
             UPDATE {SCHEMA}.tr SET n = 1; UPDATE {SCHEMA}.rw SET n = 1"
        ))?;
        for (table, ids) in [("t", &[1, 3, 4, 5][..]), ("tr", &[4, 5]), ("rw", &[1, 2, 3])] {
            let rows = ids.len().to_string();
            fx::wait_for_ch_value(&ch, &live(table, " AND n = 1"), &rows, Duration::from_secs(60))?;
            same_bodies(&source, &ch, table, ids)?;
        }
        let gone =
            ch.query("SELECT count() FROM default.t FINAL WHERE _is_deleted = 0 AND id = 2")?;
        ensure!(gone == "0", "deleted row survived: {gone}");

        let metrics = fx::http_get(daemon.metrics_addr, "/metrics")?;
        let fetched = fx::parse_metric(&metrics, "walshadow_toast_values_fetched_total")
            .context("fetch metric")?;
        ensure!(
            fetched >= 9,
            "values did not come from the store: {fetched}"
        );
        ensure!(
            !daemon.stderr().contains("superseded"),
            "a value was filled instead of read"
        );
        if cfg!(feature = "rocksdb") {
            ensure!(
                daemon
                    .stderr()
                    .contains("toastdb rocks index attached rebuilt=true"),
                "rocks index was not built from the existing store"
            );
            let mut second = guard.child.take().context("daemon already stopped")?;
            second.kill().context("SIGKILL daemon with a rocks index")?;
            second.wait().context("reap daemon")?;
            daemon.stop_shadow();
            guard.child =
                Some(daemon.spawn(&source, &config, slot.walsender, &["--slot", SLOT])?);
            fx::wait_for_listen(daemon.metrics_addr, Duration::from_secs(30))?;
            source.psql_one(&format!(
                "UPDATE {SCHEMA}.t SET n = 2 WHERE id IN (1, 3, 4, 5); \
                 UPDATE {SCHEMA}.tr SET n = 2; UPDATE {SCHEMA}.rw SET n = 2"
            ))?;
            for (table, ids) in [("t", &[1, 3, 4, 5][..]), ("tr", &[4, 5]), ("rw", &[1, 2, 3])] {
                let rows = ids.len().to_string();
                fx::wait_for_ch_value(
                    &ch,
                    &live(table, " AND n = 2"),
                    &rows,
                    Duration::from_secs(60),
                )?;
                same_bodies(&source, &ch, table, ids)?;
            }
            let log = daemon.stderr();
            ensure!(
                log.contains("toastdb rocks index attached rebuilt=false"),
                "rocks index did not survive the kill"
            );
            ensure!(
                !log.contains("rocks index disagrees") && !log.contains("rocks index stopped"),
                "rocks index diverged"
            );
        }
        Ok(())
    }
    .await;

    fx::finish_daemon(guard, &daemon, result);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn toastdb_rejects_local_dir_inside_scratch() {
    if !fx::tools::requirements_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _src_stop = fx::StopOnDrop { sh: &source };
    let ch_tmp = tempfile::tempdir().unwrap();
    let _ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).expect("daemon layout");
    let scratch = daemon.spill_dir.join("scratch");
    let local = scratch.join("toast");
    fs::create_dir_all(&local).unwrap();
    let sentinel = local.join("keep");
    fs::write(&sentinel, b"").unwrap();
    let config = tmp.path().join("ch-config.toml");
    fs::write(
        &config,
        format!(
            "[ch]\nhost = \"127.0.0.1\"\nport = {}\ndatabase = \"default\"\n\
             [toast]\nmode = \"local\"\nlocal_dir = {:?}\n{}",
            slot.ch_tcp,
            local.to_str().unwrap(),
            fx::toast_rocksdb()
        ),
    )
    .unwrap();
    let child = daemon
        .spawn(
            &source,
            &config,
            slot.walsender,
            &["--bootstrap-wind-down-secs", "0"],
        )
        .expect("spawn daemon");
    let mut guard = fx::ChildGuard::new(child);

    let result = async {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            ensure!(
                sentinel.is_file(),
                "scratch cleanup deleted local TOAST directory"
            );
            if let Some(status) = guard.child.as_mut().context("daemon child")?.try_wait()? {
                ensure!(!status.success(), "daemon accepted overlapping directories");
                let log = daemon.stderr();
                ensure!(
                    log.contains("local_dir") && log.contains("scratch"),
                    "daemon exited without diagnosing directory overlap"
                );
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "daemon never rejected directory overlap"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(())
    }
    .await;

    fx::finish_daemon(guard, &daemon, result);
}

//! Tables in user tablespaces, bootstrap through streaming to ClickHouse

#![cfg(target_os = "linux")]

#[path = "common/bootstrap_ch_fixture.rs"]
mod fx;

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use anyhow::{Context, Result};

const N_ROWS: i32 = 64;
const PARITY: Duration = Duration::from_secs(60);

/// Map `s.<name> (id int4, name text)` onto `default.<name>` for each name
fn write_ch_config(path: &Path, ch_port: u16, tables: &[&str]) -> Result<()> {
    let mut body = format!(
        "[ch]\nhost = \"127.0.0.1\"\nport = {ch_port}\ndatabase = \"default\"\n\
         compression = \"lz4\"\n"
    );
    for t in tables {
        body.push_str(&format!(
            "\n[table.\"s\".\"{t}\"]\n\
             target_database = \"default\"\n\
             target_table = \"{t}\"\n\
             columns = [\n  \
               {{ attnum = 1, target = \"id\",   type = \"Int32\"  }},\n  \
               {{ attnum = 2, target = \"name\", type = \"String\" }},\n\
             ]\n"
        ));
    }
    std::fs::write(path, body).with_context(|| format!("write {}", path.display()))
}

fn tablespace_dir(tmp: &Path, name: &str) -> String {
    let dir = tmp.join(format!("source-{name}"));
    std::fs::create_dir_all(&dir).unwrap();
    dir.to_str().unwrap().replace('\'', "''")
}

fn check_shadow_tablespaces(
    daemon: &fx::DaemonRun,
    source: &walshadow::shadow::Shadow,
) -> Result<()> {
    let expected = source.psql_one(
        "SELECT oid FROM pg_tablespace WHERE spcname NOT IN ('pg_default', 'pg_global') \
         ORDER BY oid::text",
    )?;
    let mut actual = Vec::new();
    for entry in std::fs::read_dir(daemon.shadow_data_dir.join("pg_tblspc"))? {
        let entry = entry?;
        anyhow::ensure!(
            entry.file_type()?.is_dir(),
            "{} must be an in-place tablespace directory",
            entry.path().display()
        );
        actual.push(entry.file_name());
    }
    actual.sort_unstable();
    anyhow::ensure!(
        actual
            .iter()
            .map(|oid| oid.to_string_lossy())
            .eq(expected.lines()),
        "shadow tablespace directories {actual:?}, expected {expected:?}"
    );
    Ok(())
}

fn converge(ch: &fx::ChServer, source: &walshadow::shadow::Shadow, tables: &[&str]) -> Result<()> {
    for t in tables {
        fx::wait_ch_matches_source(
            ch,
            source,
            &format!("s.{t}"),
            &format!("default.{t}"),
            PARITY,
        )?;
    }
    Ok(())
}

/// Insert, update and delete a slice of `s.<table>`
fn churn(source: &walshadow::shadow::Shadow, table: &str, base: i32) -> Result<()> {
    Ok(source.apply_schema_dump(&format!(
        "INSERT INTO s.{table} SELECT g, '{table}-new-'||g FROM generate_series({lo}, {hi}) g;\n\
         UPDATE s.{table} SET name = name||'-u' WHERE id % 7 = 0;\n\
         DELETE FROM s.{table} WHERE id % 11 = 0;\n",
        lo = base + 1,
        hi = base + 16,
    ))?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tablespaces_bootstrap_stream_move_and_restart() {
    if !fx::tools::requirements_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _src_stop = fx::StopOnDrop { sh: &source };

    let ts1 = tablespace_dir(tmp.path(), "ts1");
    source
        .apply_schema_dump(&format!(
            "CREATE TABLESPACE ts1 LOCATION '{ts1}';\n\
             CREATE SCHEMA s;\n\
             CREATE TABLE s.t (id int4 PRIMARY KEY, name text NOT NULL) TABLESPACE ts1;\n\
             CREATE TABLE s.u (id int4 PRIMARY KEY, name text NOT NULL) TABLESPACE ts1;\n\
             ALTER TABLE s.t REPLICA IDENTITY FULL;\n\
             ALTER TABLE s.u REPLICA IDENTITY FULL;\n\
             INSERT INTO s.t SELECT g, 't-'||g FROM generate_series(1, {N_ROWS}) g;\n\
             INSERT INTO s.u SELECT g, 'u-'||g FROM generate_series(1, {N_ROWS}) g;\n"
        ))
        .unwrap();
    // PG allocates a filenode unique only within destination tablespace
    let filenode = source
        .psql_one("SELECT pg_relation_filenode('s.t')")
        .unwrap();
    source.stop().unwrap();
    let reset = Command::new("pg_resetwal")
        .args(["-o", &filenode, "-D"])
        .arg(&source.config().data_dir)
        .output()
        .expect("run pg_resetwal");
    assert!(
        reset.status.success(),
        "pg_resetwal: {}",
        String::from_utf8_lossy(&reset.stderr)
    );
    source.start().unwrap();
    source
        .apply_schema_dump(
            "ALTER TABLE s.u SET TABLESPACE pg_default;\nCHECKPOINT;\nSELECT pg_switch_wal();\n",
        )
        .unwrap();
    assert_eq!(
        source
            .psql_one("SELECT pg_relation_filenode('s.u')")
            .unwrap(),
        filenode,
        "heaps must share a filenode across tablespaces"
    );

    let ch = fx::ChServer::spawn(tempfile::tempdir().unwrap(), slot.ch_tcp, slot.ch_http)
        .expect("spawn ch");
    let tables = ["t", "u"];
    for t in tables {
        fx::create_ch_dest_table(&ch, "default", t).unwrap();
    }
    let ch_config = tmp.path().join("ch-config.toml");
    write_ch_config(&ch_config, slot.ch_tcp, &tables).unwrap();

    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).unwrap();
    let guard = fx::ChildGuard::new(
        daemon
            .spawn(&source, &ch_config, slot.walsender, &[])
            .expect("spawn walshadow-stream"),
    );
    let first = (|| -> Result<()> {
        converge(&ch, &source, &tables).context("bootstrap rows")?;
        daemon.wait_for_log("starting pump", PARITY)?;
        check_shadow_tablespaces(&daemon, &source)?;
        churn(&source, "t", N_ROWS)?;
        churn(&source, "u", N_ROWS)?;
        converge(&ch, &source, &tables).context("row changes in colliding filenodes")?;

        // A long location uses PG's long main-data header in CREATE TABLESPACE WAL
        let ts2 = tablespace_dir(
            tmp.path(),
            &format!("ts2/{}/{}", "a".repeat(128), "b".repeat(128)),
        );
        // ts3 is in place on source, its record already lands in place
        source.apply_schema_dump(&format!(
            "CREATE TABLESPACE ts2 LOCATION '{ts2}';\n\
             SET allow_in_place_tablespaces = on;\n\
             CREATE TABLESPACE ts3 LOCATION '';\n\
             BEGIN;\n\
             ALTER TABLE s.u SET TABLESPACE ts2;\n\
             UPDATE s.u SET name = 'rolled back';\n\
             ROLLBACK;\n\
             ALTER TABLE s.u SET TABLESPACE ts2;\n\
             ALTER TABLE s.t SET TABLESPACE pg_default;\n\
             DROP TABLESPACE ts3;\n"
        ))?;
        churn(&source, "u", 2 * N_ROWS)?;
        churn(&source, "t", 2 * N_ROWS)?;
        converge(&ch, &source, &tables).context("after moves")
    })();
    fx::finish_daemon(guard, &daemon, first);

    let guard = fx::ChildGuard::new(
        daemon
            .spawn(&source, &ch_config, slot.walsender, &[])
            .expect("respawn walshadow-stream"),
    );
    let second = (|| -> Result<()> {
        daemon.wait_for_log("starting pump", PARITY)?;
        churn(&source, "u", 3 * N_ROWS)?;
        source.apply_schema_dump("ALTER TABLE s.u SET TABLESPACE ts1;\n")?;
        churn(&source, "u", 4 * N_ROWS)?;
        converge(&ch, &source, &tables).context("after restart")?;
        check_shadow_tablespaces(&daemon, &source)
    })();
    fx::finish_daemon(guard, &daemon, second);
}

/// Handle on `source`'s cluster whose psql runs in `dbname`
fn in_database(source: &walshadow::shadow::Shadow, dbname: &str) -> walshadow::shadow::Shadow {
    let mut cfg = source.config().clone();
    cfg.dbname = dbname.into();
    walshadow::shadow::Shadow::new(cfg)
}

/// Followed database moves its default tablespace while streaming. Its
/// relations keep `reltablespace = 0`, so only their physical tablespace
/// changes, with no pg_class write naming them. Shadow TOAST reads values
/// written after each move
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followed_database_moves_tablespace() {
    if !fx::tools::requirements_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _src_stop = fx::StopOnDrop { sh: &source };
    let ts = tablespace_dir(tmp.path(), "tsd");
    source
        .apply_schema_dump(&format!(
            "CREATE TABLESPACE tsd LOCATION '{ts}';\nCREATE DATABASE app;\n"
        ))
        .unwrap();
    let app = in_database(&source, "app");
    app.apply_schema_dump(&format!(
        "CREATE SCHEMA s;\n\
         CREATE TABLE s.t (id int4 PRIMARY KEY, name text NOT NULL);\n\
         ALTER TABLE s.t ALTER COLUMN name SET STORAGE EXTERNAL;\n\
         ALTER TABLE s.t REPLICA IDENTITY FULL;\n\
         INSERT INTO s.t SELECT g, 'row-'||g FROM generate_series(1, {N_ROWS}) g;\n\
         CHECKPOINT;\n\
         SELECT pg_switch_wal();\n"
    ))
    .unwrap();

    let ch = fx::ChServer::spawn(tempfile::tempdir().unwrap(), slot.ch_tcp, slot.ch_http)
        .expect("spawn ch");
    fx::create_ch_dest_table(&ch, "default", "t").unwrap();
    let ch_config = tmp.path().join("ch-config.toml");
    write_ch_config(&ch_config, slot.ch_tcp, &["t"]).unwrap();
    let body = std::fs::read_to_string(&ch_config).unwrap();
    std::fs::write(
        &ch_config,
        format!("[source]\ndbname = \"app\"\n\n{body}\n[toast]\nmode = \"shadow\"\n"),
    )
    .unwrap();

    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).unwrap();
    let guard = fx::ChildGuard::new(
        daemon
            .spawn(&source, &ch_config, slot.walsender, &[])
            .expect("spawn walshadow-stream"),
    );
    // Toast fresh values, then key-only update carries them unchanged
    let reread = |by: i32| {
        app.apply_schema_dump(&format!(
            "UPDATE s.t SET name = repeat(md5(id::text), 400) WHERE id % 5 = 0;\n\
             UPDATE s.t SET id = id + {by};\n"
        ))
    };
    let result = (|| -> Result<()> {
        converge(&ch, &app, &["t"]).context("bootstrap rows")?;
        daemon.wait_for_log("starting pump", PARITY)?;
        churn(&app, "t", N_ROWS)?;
        converge(&ch, &app, &["t"]).context("before move")?;
        source.apply_schema_dump("ALTER DATABASE app SET TABLESPACE tsd;\n")?;
        churn(&app, "t", 2 * N_ROWS)?;
        reread(100_000)?;
        converge(&ch, &app, &["t"]).context("after move")?;
        source.apply_schema_dump("ALTER DATABASE app SET TABLESPACE pg_default;\n")?;
        churn(&app, "t", 3 * N_ROWS)?;
        reread(200_000)?;
        converge(&ch, &app, &["t"]).context("after move back")
    })();
    fx::finish_daemon(guard, &daemon, result);
}

/// Followed database created in a user tablespace, so its catalogs live
/// under `pg_tblspc` too, loaded from an object-store backup
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn object_store_database_in_tablespace() {
    use std::sync::Arc;
    use walrus::pg::replication::conn::PgConfig;
    use walrus::pg::replication::tls::{SslMode, TlsParams};
    use walrus::storage::DynStorage;

    if !fx::tools::requirements_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _src_stop = fx::StopOnDrop { sh: &source };
    let (tsd, tsa) = (
        tablespace_dir(tmp.path(), "tsd"),
        tablespace_dir(tmp.path(), "tsa"),
    );
    source
        .apply_schema_dump(&format!(
            "CREATE TABLESPACE tsd LOCATION '{tsd}';\n\
             CREATE TABLESPACE tsa LOCATION '{tsa}';\n\
             CREATE DATABASE app TABLESPACE tsd;\n"
        ))
        .unwrap();
    let app = in_database(&source, "app");
    let tables = ["t", "u", "v"];
    let mut ddl = String::from("CREATE SCHEMA s;\n");
    for (t, ts) in tables
        .iter()
        .zip(["", " TABLESPACE tsa", " TABLESPACE pg_default"])
    {
        ddl.push_str(&format!(
            "CREATE TABLE s.{t} (id int4 PRIMARY KEY, name text NOT NULL){ts};\n\
             ALTER TABLE s.{t} REPLICA IDENTITY FULL;\n\
             INSERT INTO s.{t} SELECT g, '{t}-'||g FROM generate_series(1, {N_ROWS}) g;\n"
        ));
    }
    ddl.push_str("CHECKPOINT;\n");
    app.apply_schema_dump(&ddl).unwrap();

    let storage_root = tmp.path().join("wal-g");
    std::fs::create_dir_all(&storage_root).unwrap();
    let storage: DynStorage = Arc::new(walrus::storage::fs::FsStorage::new(&storage_root).unwrap());
    let settings = walrus::config::Settings {
        storage: walrus::config::StorageSettings::Fs {
            path: storage_root.to_string_lossy().into_owned(),
        },
        compression: walrus::compression::Method::None,
        compression_level: 0,
        ..Default::default()
    };
    let socket_host = source.config().socket_dir.to_str().unwrap().to_string();
    let pg = PgConfig {
        host: socket_host.clone(),
        port: source.config().port,
        user: "postgres".into(),
        password: None,
        database: "postgres".into(),
        application_name: "walshadow-tablespace-push".into(),
        sslmode: SslMode::Disable,
        tls: TlsParams::default(),
    };
    walrus::pg::backup::push::handle(&settings, storage.clone(), Default::default(), pg)
        .await
        .expect("push backup");
    source.psql_one("SELECT pg_switch_wal()").unwrap();
    for entry in std::fs::read_dir(source.config().data_dir.join("pg_wal")).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_str().unwrap();
        if name.len() == 24 && name.chars().all(|c| c.is_ascii_hexdigit()) {
            walrus::pg::wal::push::handle(&settings, storage.clone(), &path)
                .await
                .unwrap();
        }
    }
    let backup_name = walrus::pg::backup::list::collect(storage)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .name;

    // Make archived source locations unavailable while retaining live CDC
    source.stop().unwrap();
    let links = source.config().data_dir.join("pg_tblspc");
    for entry in std::fs::read_dir(links).unwrap() {
        let link = entry.unwrap().path();
        let old = std::fs::read_link(&link).unwrap();
        let relocated = old.with_extension("relocated");
        std::fs::rename(old, &relocated).unwrap();
        std::fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(relocated, link).unwrap();
    }
    source.start().unwrap();

    let ch = fx::ChServer::spawn(tempfile::tempdir().unwrap(), slot.ch_tcp, slot.ch_http)
        .expect("spawn ch");
    for t in tables {
        fx::create_ch_dest_table(&ch, "default", t).unwrap();
    }
    let ch_config = tmp.path().join("ch-config.toml");
    write_ch_config(&ch_config, slot.ch_tcp, &tables).unwrap();
    let body = std::fs::read_to_string(&ch_config).unwrap();
    std::fs::write(
        &ch_config,
        format!(
            "[source]\ndbname = \"app\"\n\n{body}\n[backup]\narchive = \"file://{}\"\n",
            storage_root.display()
        ),
    )
    .unwrap();

    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).unwrap();
    let guard = fx::ChildGuard::new(
        daemon
            .spawn_mode(
                &source,
                &ch_config,
                slot.walsender,
                "object-store",
                &["--bootstrap-backup-name", &backup_name],
                &[
                    ("PGHOST", socket_host),
                    ("PGPORT", source.config().port.to_string()),
                    ("PGUSER", "postgres".into()),
                    ("PGDATABASE", "postgres".into()),
                ],
            )
            .expect("spawn walshadow-stream"),
    );
    let result = (|| -> Result<()> {
        converge(&ch, &app, &tables).context("bootstrap rows")?;
        daemon.wait_for_log("starting pump", PARITY)?;
        for t in tables {
            churn(&app, t, N_ROWS)?;
        }
        converge(&ch, &app, &tables).context("row changes")?;
        anyhow::ensure!(
            !daemon.shadow_data_dir.join("tablespace_map").exists(),
            "tablespace_map must retire before shadow starts"
        );
        check_shadow_tablespaces(&daemon, &source)
    })();
    fx::finish_daemon(guard, &daemon, result);
}

/// `[toast] mode = "shadow"` reads unchanged external values back out of
/// shadow's own TOAST heap, which lives in the table's tablespace and
/// moves with it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shadow_toast_in_tablespace() {
    if !fx::tools::requirements_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let tmp = tempfile::tempdir().unwrap();
    let source = fx::start_source(&tmp);
    let _src_stop = fx::StopOnDrop { sh: &source };
    let (ts1, ts2) = (
        tablespace_dir(tmp.path(), "ts1"),
        tablespace_dir(tmp.path(), "ts2"),
    );
    source
        .apply_schema_dump(&format!(
            "CREATE TABLESPACE ts1 LOCATION '{ts1}';\n\
             CREATE TABLESPACE ts2 LOCATION '{ts2}';\n\
             CREATE SCHEMA s;\n\
             CREATE TABLE s.t (id int4 PRIMARY KEY, name text NOT NULL) TABLESPACE ts1;\n\
             ALTER TABLE s.t ALTER COLUMN name SET STORAGE EXTERNAL;\n\
             ALTER TABLE s.t REPLICA IDENTITY FULL;\n\
             INSERT INTO s.t SELECT g, repeat(md5(g::text), 400) \
               FROM generate_series(1, {N_ROWS}) g;\n\
             CHECKPOINT;\n\
             SELECT pg_switch_wal();\n"
        ))
        .unwrap();

    let ch = fx::ChServer::spawn(tempfile::tempdir().unwrap(), slot.ch_tcp, slot.ch_http)
        .expect("spawn ch");
    fx::create_ch_dest_table(&ch, "default", "t").unwrap();
    let ch_config = tmp.path().join("ch-config.toml");
    write_ch_config(&ch_config, slot.ch_tcp, &["t"]).unwrap();
    let body = std::fs::read_to_string(&ch_config).unwrap();
    std::fs::write(&ch_config, format!("{body}\n[toast]\nmode = \"shadow\"\n")).unwrap();

    let daemon = fx::DaemonRun::prepare(tmp.path(), slot.metrics).unwrap();
    let guard = fx::ChildGuard::new(
        daemon
            .spawn(&source, &ch_config, slot.walsender, &[])
            .expect("spawn walshadow-stream"),
    );
    // Key-only updates carry every external value unchanged
    let shift = |by: i32| format!("UPDATE s.t SET id = id + {by};\n");
    let result = (|| -> Result<()> {
        converge(&ch, &source, &["t"]).context("bootstrap rows")?;
        daemon.wait_for_log("starting pump", PARITY)?;
        source.apply_schema_dump(&shift(1000))?;
        converge(&ch, &source, &["t"]).context("unchanged values in ts1")?;
        source.apply_schema_dump(&format!(
            "ALTER TABLE s.t SET TABLESPACE ts2;\n{}",
            shift(1000)
        ))?;
        converge(&ch, &source, &["t"]).context("unchanged values after move")
    })();
    fx::finish_daemon(guard, &daemon, result);
}

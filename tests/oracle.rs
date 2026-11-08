//! Sealed-batch Native oracle integration tests
//!
//! Use preloaded worker from `pgext` build tree

#[path = "common/tools.rs"]
mod tools;
use tools::pg_available;

#[path = "common/ports.rs"]
mod ports;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use clickhouse_c::Allocator;
use tokio_postgres::{Client, NoTls};
use walshadow::backfill::bootstrap_oracle::{BootstrapOracle, ORACLE_PORT, ORACLE_USER};
use walshadow::bridge::{Bridge, BridgeError, FRAME_PREFIX_BYTES, request_frame};
use walshadow::mimalloc;
use walshadow::oracle::{Oracle, OracleCell, OracleColumnBuf, OracleRequestColumn};
use walshadow::schema::NUMERICOID;
use walshadow::shadow::{BridgeConf, Shadow, ShadowConfig};
use walshadow::task_scope;

/// int4 array, ie `INT4ARRAYOID`
const INT4ARRAYOID: u32 = 1007;
const JSONBOID: u32 = 3802;

/// Build tree holding `walshadow.so`, fed to PG as `dynamic_library_path`.
/// Module is not optional, so an unbuilt tree fails rather than skips
fn pgext_dir() -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("pgext");
    assert!(
        dir.join("walshadow.so").is_file(),
        "pgext/walshadow.so missing, run `make -C pgext`"
    );
    dir
}

struct StopOnDrop {
    sh: Shadow,
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        let _ = self.sh.stop();
    }
}

/// `None` skips the caller: no PG
fn start_pg(tmp: &tempfile::TempDir, port: u16) -> Option<StopOnDrop> {
    if !pg_available() {
        return None;
    }
    let mut cfg = ShadowConfig::new(tmp.path().join("data"), tmp.path().join("filtered"));
    cfg.port = port;
    cfg.socket_dir = tmp.path().join("sock");
    cfg.ctl_timeout = Duration::from_secs(60);
    let mut bridge = BridgeConf::in_dir(&cfg.socket_dir);
    bridge.library_dir = Some(pgext_dir());
    cfg.bridge = Some(bridge);
    fs::create_dir_all(&cfg.filter_out_dir).unwrap();
    fs::create_dir_all(&cfg.socket_dir).unwrap();

    let sh = Shadow::new(cfg);
    sh.initdb().expect("initdb");
    sh.write_base_conf().expect("write_base_conf");
    sh.start().expect("start");
    Some(StopOnDrop { sh })
}

async fn bridge_on(sh: &Shadow) -> Bridge {
    let path = sh.bridge_socket().expect("bridge configured");
    walshadow::bridge::connect_with_budget(path, 1, Duration::from_secs(20))
        .await
        .unwrap_or_else(|e| panic!("bridge connect on {}: {e}", path.display()))
}

async fn oracle_on(sh: &Shadow) -> Oracle {
    Oracle::new(Arc::new(bridge_on(sh).await))
}

fn alloc() -> Allocator {
    Allocator::global(&mimalloc::MiMalloc)
}

fn buf(oid: u32, cells: Vec<OracleCell>) -> OracleColumnBuf {
    // Every request here names its own target; the buffer's copy only steers
    // local rendering, which these cases ask the worker for regardless
    let mut b = OracleColumnBuf::string(oid, -1);
    for c in cells {
        b.push(c);
    }
    b
}

async fn source_client(source: &Shadow, user: &str, application_name: &str) -> Client {
    let conninfo = format!(
        "{} application_name={application_name}",
        walshadow::pg::socket_conninfo(
            source.config().socket_dir.to_str().unwrap(),
            source.config().port,
            user,
            "postgres",
        )
    );
    let (client, conn) = tokio_postgres::connect(&conninfo, NoTls).await.unwrap();
    task_scope::detach(conn);
    client
}

fn oracle_shadow(base: &Path) -> Shadow {
    let mut cfg = ShadowConfig::new(base.join("pg"), base.to_path_buf());
    cfg.socket_dir = base.join("sock");
    cfg.port = ORACLE_PORT;
    cfg.user = ORACLE_USER.into();
    Shadow::new(cfg)
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_oracle_preserves_types_and_removes_cluster() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(source) = start_pg(&tmp, ports::PG_SOURCE_PORT) else {
        return;
    };
    source
        .sh
        .psql_one(
            "DROP SCHEMA public CASCADE;
             CREATE SCHEMA public;
             CREATE ROLE typeowner;
             CREATE ROLE restricted LOGIN;
             CREATE TYPE mood AS ENUM ('quiet', 'busy');
             ALTER TYPE mood OWNER TO typeowner;
             CREATE EXTENSION hstore;
             CREATE COLLATION fold (provider = libc, locale = 'C');
             CREATE DOMAIN label AS text COLLATE fold;
             CREATE TYPE pair AS (a int, gone int, b label);
             ALTER TYPE pair DROP ATTRIBUTE gone;
             CREATE TYPE span AS RANGE (subtype = float8);
             CREATE TABLE other (a int, gone text, c mood);
             ALTER TABLE other DROP COLUMN gone;
             CREATE TYPE flag AS ENUM ('on');
             CREATE FUNCTION flag_int(flag) RETURNS int LANGUAGE plpgsql AS $$BEGIN RETURN 1; END$$;
             CREATE CAST (flag AS int) WITH FUNCTION flag_int(flag);
             CREATE OPERATOR CLASS text_order FOR TYPE text USING btree
                 AS FUNCTION 1 bttextcmp(text, text);
             CREATE TYPE textspan AS RANGE (subtype = text, subtype_opclass = text_order);
             CREATE TABLE t (m mood, h hstore, p pair, s span, o other, f flag, ts textspan);
             INSERT INTO t (m, h) VALUES ('busy', '\"a\"=>\"one\", \"b\"=>NULL')",
        )
        .unwrap();
    let source_oid = |sql: &str| -> u32 { source.sh.psql_one(sql).unwrap().parse().unwrap() };
    let oid = source_oid("SELECT 'mood'::regtype::oid");
    let enum_oid = source_oid(
        "SELECT oid FROM pg_enum WHERE enumtypid = 'mood'::regtype AND enumlabel = 'busy'",
    );
    let hstore_oid = source_oid("SELECT 'hstore'::regtype::oid");
    let public_oid = source_oid("SELECT 'public'::regnamespace::oid");
    let plpgsql_oid = source_oid("SELECT oid FROM pg_language WHERE lanname = 'plpgsql'");
    let types: Vec<u32> = source
        .sh
        .psql_one(
            "SELECT string_agg(atttypid::text, ',') FROM pg_attribute \
             WHERE attrelid = 't'::regclass AND attnum > 0",
        )
        .unwrap()
        .split(',')
        .map(|t| t.parse().unwrap())
        .collect();

    // Require only catalog access for setup, without table privileges
    let client = source_client(&source.sh, "restricted", "oracle-seed").await;
    let base = tmp.path().join("oracle");
    fs::create_dir_all(&base).unwrap();
    fs::write(base.join("stale"), "stale").unwrap();
    let bootstrap = BootstrapOracle::provision(
        base.clone(),
        &client,
        &types,
        Some(pgext_dir()),
        1,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    assert!(!base.join("stale").exists());
    let shadow = oracle_shadow(&base);
    assert!(shadow.is_running().unwrap());
    for (sql, expected) in [
        ("SELECT 'mood'::regtype::oid", oid.to_string()),
        ("SELECT 'hstore'::regtype::oid", hstore_oid.to_string()),
        ("SELECT 'public'::regnamespace::oid", public_oid.to_string()),
        (
            "SELECT oid FROM pg_language WHERE lanname = 'plpgsql'",
            plpgsql_oid.to_string(),
        ),
        ("SELECT 'on'::flag::int", "1".into()),
        ("SELECT '[a,c)'::textspan", "[a,c)".into()),
        (
            "SELECT typowner::regrole FROM pg_type WHERE oid = 'mood'::regtype",
            "typeowner".into(),
        ),
        (
            "SELECT collname FROM pg_collation \
             WHERE oid = (SELECT typcollation FROM pg_type WHERE oid = 'label'::regtype)",
            "fold".into(),
        ),
        ("SELECT 'busy'::mood", "busy".into()),
        ("SELECT '(1,x)'::pair", "(1,x)".into()),
        ("SELECT '(1,busy)'::other", "(1,busy)".into()),
        ("SELECT '[1.5,2)'::span", "[1.5,2)".into()),
        ("SELECT '{[1,2)}'::span_multirange", "{[1,2)}".into()),
        (
            "SELECT relkind FROM pg_class WHERE oid = 'other'::regclass",
            "c".into(),
        ),
        (
            "SELECT to_regclass('t') IS NULL AND to_regclass('private') IS NULL",
            "t".into(),
        ),
    ] {
        assert_eq!(shadow.psql_one(sql).unwrap(), expected, "{sql}");
    }

    let mood = buf(
        oid,
        vec![OracleCell::DiskRaw(enum_oid.to_le_bytes().to_vec())],
    );
    let hstore = buf(
        hstore_oid,
        vec![OracleCell::TextInput(br#""a"=>"one", "b"=>NULL"#.to_vec())],
    );
    let columns = [
        OracleRequestColumn {
            ordinal: 0,
            name: "m",
            target_type: "String",
            buf: &mood,
        },
        OracleRequestColumn {
            ordinal: 1,
            name: "h",
            target_type: "Map(String, Nullable(String))",
            buf: &hstore,
        },
    ];
    let oracle = bootstrap.oracle();
    assert!(Arc::ptr_eq(&oracle, &bootstrap.oracle()));
    let block = oracle
        .encode_batch(Oracle::ANY_DATABASE, &columns, 1, alloc())
        .await
        .unwrap();
    assert_eq!(
        block.column(0).unwrap().string().unwrap(),
        (&[4][..], &b"busy"[..])
    );
    let map = block.column(1).unwrap();
    assert_eq!(map.array_offsets().unwrap(), [2]);
    let entries = map.array_values().unwrap();
    assert_eq!(
        entries.tuple_child(0).unwrap().string().unwrap(),
        (&[1, 2][..], &b"ab"[..])
    );
    let values = entries.tuple_child(1).unwrap();
    assert_eq!(values.null_map().unwrap(), [0, 1]);
    assert_eq!(
        values.nullable_inner().unwrap().string().unwrap(),
        (&[3, 3][..], &b"one"[..])
    );
    drop(bootstrap);
    assert!(!base.exists());
    assert!(!shadow.is_running().unwrap());
    assert!(
        oracle
            .encode_batch(Oracle::ANY_DATABASE, &columns, 1, alloc())
            .await
            .is_err()
    );
    assert_eq!(source.sh.psql_one("SELECT count(*) FROM t").unwrap(), "1");
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_oracle_stops_cluster_on_source_error() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(source) = start_pg(&tmp, ports::PG_SOURCE_PORT) else {
        return;
    };
    let client = source_client(&source.sh, "postgres", "oracle-seed").await;
    source
        .sh
        .psql_one(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE application_name = 'oracle-seed'",
        )
        .unwrap();
    let base = tmp.path().join("oracle");
    let err = BootstrapOracle::provision(
        base.clone(),
        &client,
        &[],
        Some(pgext_dir()),
        1,
        Duration::from_secs(20),
    )
    .await
    .err()
    .expect("provision fails");
    let msg = format!("{err:#}");
    assert!(msg.contains("seed catalog:"), "{msg}");
    assert!(!oracle_shadow(&base).is_running().unwrap());
    assert!(source.sh.is_running().unwrap());
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_oracle_names_catalog_it_cannot_read() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(source) = start_pg(&tmp, ports::PG_SOURCE_PORT) else {
        return;
    };
    source
        .sh
        .psql_one(
            "CREATE ROLE restricted LOGIN;
             REVOKE SELECT ON pg_catalog.pg_enum FROM PUBLIC",
        )
        .unwrap();
    let client = source_client(&source.sh, "restricted", "oracle-seed").await;
    let base = tmp.path().join("oracle");
    let err = BootstrapOracle::provision(
        base.clone(),
        &client,
        &[],
        Some(pgext_dir()),
        1,
        Duration::from_secs(20),
    )
    .await
    .err()
    .expect("provision fails");
    let msg = format!("{err:#}");
    assert!(
        msg.starts_with("seed catalog: copy pg_enum: ") && msg.contains("permission denied"),
        "{msg}"
    );
    assert!(!oracle_shadow(&base).is_running().unwrap());
}

/// Bridge socket name outgrows `sun_path` where PG's own socket still fits
#[tokio::test(flavor = "current_thread")]
async fn bootstrap_oracle_reports_bridge_sockets_it_cannot_dial() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(source) = start_pg(&tmp, ports::PG_SOURCE_PORT) else {
        return;
    };
    let client = source_client(&source.sh, "postgres", "oracle-seed").await;
    let socket_dir_len = 90;
    let pad = socket_dir_len - tmp.path().as_os_str().len() - "/sock".len() - 1;
    let base = tmp.path().join("o".repeat(pad));
    let err = BootstrapOracle::provision(
        base.clone(),
        &client,
        &[],
        Some(pgext_dir()),
        1,
        Duration::from_millis(300),
    )
    .await
    .err()
    .expect("provision fails");
    let msg = format!("{err:#}");
    let want = format!(
        "bridge connect (0 of 1 worker sockets present under {}/sock; ",
        base.display()
    );
    assert!(msg.starts_with(&want), "{msg}");
    assert!(!oracle_shadow(&base).is_running().unwrap());
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_oracle_keeps_rows_sharing_oids_with_staging_objects() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(source) = start_pg(&tmp, ports::PG_SOURCE_PORT) else {
        return;
    };
    let mut ddl = String::new();
    let mut cols = Vec::new();
    for i in 0..200 {
        ddl.push_str(&format!("CREATE DOMAIN d{i} AS int;"));
        cols.push(format!("c{i} d{i}"));
    }
    ddl.push_str(&format!("CREATE TABLE t ({});", cols.join(", ")));
    source.sh.psql_one(&ddl).unwrap();
    let copied = "SELECT string_agg(t.oid || ' ' || n.nspname || '.' || t.typname, ',' ORDER BY t.oid) \
                  FROM pg_type t LEFT JOIN pg_namespace n ON n.oid = t.typnamespace \
                  WHERE t.oid >= 16384 AND t.typname NOT IN ('t', '_t')";
    let expected = source.sh.psql_one(copied).unwrap();
    assert_eq!(
        source
            .sh
            .psql_one("SELECT min(oid) < 16400 AND max(oid) > 16700 FROM pg_type WHERE typname ~ '^_?d[0-9]+$'")
            .unwrap(),
        "t",
        "domains must cover the OIDs the oracle allocates while copying",
    );
    let types: Vec<u32> = source
        .sh
        .psql_one(
            "SELECT string_agg(atttypid::text, ',') FROM pg_attribute \
             WHERE attrelid = 't'::regclass AND attnum > 0",
        )
        .unwrap()
        .split(',')
        .map(|t| t.parse().unwrap())
        .collect();
    let client = source_client(&source.sh, "postgres", "oracle-seed").await;
    let base = tmp.path().join("oracle");
    let bootstrap = BootstrapOracle::provision(
        base.clone(),
        &client,
        &types,
        Some(pgext_dir()),
        1,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let got = oracle_shadow(&base).psql_one(copied).unwrap();
    let have: foldhash::HashSet<&str> = got.split(',').collect();
    let missing: Vec<&str> = expected.split(',').filter(|t| !have.contains(t)).collect();
    assert!(
        missing.is_empty(),
        "source types missing from oracle: {missing:?}"
    );
    assert_eq!(got, expected);
    drop(bootstrap);
}

#[tokio::test(flavor = "current_thread")]
async fn bootstrap_oracle_survives_namespace_name_clashes() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(source) = start_pg(&tmp, ports::PG_SOURCE_PORT) else {
        return;
    };
    let mut ddl = String::from("SET allow_system_table_mods = on;");
    for i in 0..10 {
        ddl.push_str(&format!(
            "CREATE SCHEMA pg_temp_{i}; CREATE SCHEMA pg_toast_temp_{i};"
        ));
    }
    ddl.push_str("CREATE TYPE mood AS ENUM ('quiet', 'busy'); CREATE TABLE t (m mood)");
    source.sh.psql_one(&ddl).unwrap();
    let namespaces = "SELECT string_agg(oid || ' ' || nspname, ',' ORDER BY nspname) \
                      FROM pg_namespace WHERE oid >= 12000 AND nspname !~ '^pg_(toast_)?temp_'";
    let expected = source.sh.psql_one(namespaces).unwrap();
    let oid: u32 = source
        .sh
        .psql_one("SELECT 'mood'::regtype::oid")
        .unwrap()
        .parse()
        .unwrap();
    let enum_oid: u32 = source
        .sh
        .psql_one("SELECT oid FROM pg_enum WHERE enumlabel = 'busy'")
        .unwrap()
        .parse()
        .unwrap();

    let client = source_client(&source.sh, "postgres", "oracle-seed").await;
    let base = tmp.path().join("oracle");
    let bootstrap = BootstrapOracle::provision(
        base.clone(),
        &client,
        &[oid],
        Some(pgext_dir()),
        1,
        Duration::from_secs(20),
    )
    .await
    .unwrap();
    let shadow = oracle_shadow(&base);
    assert_eq!(shadow.psql_one(namespaces).unwrap(), expected);
    assert_eq!(
        shadow
            .psql_one(&format!(
                "SELECT count(*) FROM pg_namespace WHERE nspname ~ '^pg_(toast_)?temp_' AND oid < {}",
                oid
            ))
            .unwrap(),
        "0",
        "source temp schemas stay out of the oracle",
    );
    shadow
        .psql_one("CREATE TEMP TABLE after_seed (a int); SELECT 1")
        .unwrap();

    let mood = buf(
        oid,
        vec![OracleCell::DiskRaw(enum_oid.to_le_bytes().to_vec())],
    );
    let columns = [OracleRequestColumn {
        ordinal: 0,
        name: "m",
        target_type: "String",
        buf: &mood,
    }];
    let block = bootstrap
        .oracle()
        .encode_batch(Oracle::ANY_DATABASE, &columns, 1, alloc())
        .await
        .unwrap();
    assert_eq!(
        block.column(0).unwrap().string().unwrap(),
        (&[4][..], &b"busy"[..])
    );
    drop(bootstrap);
}

/// `[1, 2, 3]` int4 array on-disk body.
/// Layout (after stripping varlena header):
///   int32 ndim = 1
///   int32 dataoffset = 0
///   uint32 elemtype = 23 (int4)
///   int32 dim[0] = 3
///   int32 lbound[0] = 1
///   <three int32 elements>
fn array_int4_1_2_3_bytes() -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&1i32.to_le_bytes());
    out.extend_from_slice(&0i32.to_le_bytes());
    out.extend_from_slice(&23u32.to_le_bytes());
    out.extend_from_slice(&3i32.to_le_bytes());
    out.extend_from_slice(&1i32.to_le_bytes());
    for v in [1i32, 2, 3] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

/// `{"a": "b"}` as jsonb's on-disk body: an object container header, one
/// JEntry per key and value (a payload length, since neither carries
/// `JENTRY_HAS_OFF`), then the payload. Strings need no alignment padding.
fn jsonb_a_b_bytes() -> Vec<u8> {
    // JB_FOBJECT | 1 pair
    let mut out = 0x2000_0001u32.to_le_bytes().to_vec();
    // JENTRY_ISSTRING (0), length 1, for key "a" and value "b"
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(b"ab");
    out
}

/// A 2-D int4 array. PG arrays carry no declared dimensionality, so this is
/// what a runtime value that outgrows a one-layer `Array(T)` target looks like.
fn array_int4_2d_bytes() -> Vec<u8> {
    let mut out = Vec::new();
    for v in [2i32, 0, 23, 2, 2, 1, 1] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    for v in [1i32, 2, 3, 4] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

#[tokio::test(flavor = "current_thread")]
async fn oracle_encodes_tier3_disk_bytes() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let oracle = oracle_on(&guard.sh).await;

    let arr = buf(
        INT4ARRAYOID,
        vec![OracleCell::DiskRaw(array_int4_1_2_3_bytes())],
    );
    let js = buf(JSONBOID, vec![OracleCell::DiskRaw(jsonb_a_b_bytes())]);
    // Attribute-default text takes typinput path
    let num = buf(NUMERICOID, vec![OracleCell::TextInput(b"42.5".to_vec())]);
    let columns = [
        OracleRequestColumn {
            ordinal: 0,
            name: "tags",
            target_type: "Array(Int32)",
            buf: &arr,
        },
        OracleRequestColumn {
            ordinal: 2,
            name: "doc",
            target_type: "JSON",
            buf: &js,
        },
        OracleRequestColumn {
            ordinal: 5,
            name: "amount",
            target_type: "String",
            buf: &num,
        },
    ];

    let block = oracle
        .encode_batch(Oracle::ANY_DATABASE, &columns, 1, alloc())
        .await
        .expect("oracle answers");

    let tags = block.column(0).expect("tags");
    assert_eq!(tags.array_offsets(), Some(&[3u64][..]));
    let (w, bytes) = tags.array_values().and_then(|c| c.fixed()).expect("int32s");
    assert_eq!(w, 4);
    assert_eq!(
        bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|c| i32::from_le_bytes(*c))
            .collect::<Vec<_>>(),
        vec![1, 2, 3],
    );

    let doc = block.column(2).expect("doc");
    let (_, json) = doc.string().expect("json strings");
    assert_eq!(std::str::from_utf8(json).unwrap(), r#"{"a": "b"}"#);

    let amount = block.column(5).expect("amount");
    let (_, text) = amount.string().expect("strings");
    assert_eq!(std::str::from_utf8(text).unwrap(), "42.5");

    assert_eq!(oracle.stats.blocks.load(Ordering::Relaxed), 1);
    assert_eq!(oracle.stats.cells.load(Ordering::Relaxed), 3);
    assert_eq!(oracle.stats.errors.load(Ordering::Relaxed), 0);
}

/// `array_send` of one-dimensional int4 `values`, big-endian throughout
fn array_int4_send(values: &[i32]) -> Vec<u8> {
    let mut out = Vec::new();
    for v in [1i32, 0, 23, values.len() as i32, 1] {
        out.extend_from_slice(&v.to_be_bytes());
    }
    for v in values {
        out.extend_from_slice(&4i32.to_be_bytes());
        out.extend_from_slice(&v.to_be_bytes());
    }
    out
}

/// COPY `typsend` bytes decode through `typreceive`; NULL takes the
/// column default; leftover or short bytes and types without a receive
/// function fail the request, which the worker survives
#[tokio::test(flavor = "current_thread")]
async fn oracle_receives_binary_cells() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let oracle = oracle_on(&guard.sh).await;
    let encode = async |oid, ty, cells: Vec<OracleCell>| {
        let n = cells.len();
        let b = buf(oid, cells);
        let columns = [OracleRequestColumn {
            ordinal: 0,
            name: "value",
            target_type: ty,
            buf: &b,
        }];
        oracle
            .encode_batch(Oracle::ANY_DATABASE, &columns, n, alloc())
            .await
    };

    let block = encode(
        INT4ARRAYOID,
        "Array(Int32)",
        vec![
            OracleCell::BinaryInput(array_int4_send(&[1, 2, 3])),
            OracleCell::Default,
            OracleCell::BinaryInput(array_int4_send(&[])),
        ],
    )
    .await
    .expect("binary cells decode");
    let tags = block.column(0).unwrap();
    assert_eq!(tags.array_offsets().unwrap(), [3, 3, 3]);
    assert_eq!(
        tags.array_values().unwrap().fixed().unwrap().1,
        [1i32, 2, 3]
            .into_iter()
            .flat_map(i32::to_le_bytes)
            .collect::<Vec<_>>()
    );
    // int4_send is four big-endian bytes, rendered through typoutput
    let block = encode(
        23,
        "Nullable(String)",
        vec![
            OracleCell::BinaryInput((-7i32).to_be_bytes().to_vec()),
            OracleCell::Default,
        ],
    )
    .await
    .expect("scalar binary cell decodes");
    let value = block.column(0).unwrap();
    assert_eq!(value.null_map().unwrap(), [0, 1]);
    assert_eq!(
        value.nullable_inner().unwrap().string().unwrap(),
        (&[2, 2][..], &b"-7"[..])
    );

    let mut trailing = array_int4_send(&[1]);
    trailing.push(0);
    let mut short = array_int4_send(&[1]);
    short.pop();
    let cases = [
        (
            INT4ARRAYOID,
            "Array(Int32)",
            trailing,
            "incorrect binary data format",
        ),
        (
            INT4ARRAYOID,
            "Array(Int32)",
            short,
            "insufficient data left in message",
        ),
        // aclitem has typinput but no typreceive
        (1033, "String", b"x".to_vec(), "no binary input function"),
    ];
    for (oid, ty, bad, expected) in cases {
        let err = encode(oid, ty, vec![OracleCell::BinaryInput(bad)])
            .await
            .expect_err("malformed binary cell fails");
        let msg = err.to_string();
        assert!(msg.contains(expected), "{msg}");
        assert!(!err.retryable());
    }
    encode(
        INT4ARRAYOID,
        "Array(Int32)",
        vec![OracleCell::BinaryInput(array_int4_send(&[4]))],
    )
    .await
    .expect("worker still serves");
}

/// PostGIS values walk WKB into CH geo columns: `POINT EMPTY` keeps its NaN
/// axes, absent cells take the origin or an empty shape, and a subtype the
/// column cannot hold fails the request
#[tokio::test(flavor = "current_thread")]
async fn oracle_maps_postgis_into_geo_types() {
    if !tools::extension("postgis") {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    guard.sh.psql_one("CREATE EXTENSION postgis").unwrap();
    let geometry: u32 = guard
        .sh
        .psql_one("SELECT 'geometry'::regtype::oid")
        .unwrap()
        .parse()
        .unwrap();
    let oracle = oracle_on(&guard.sh).await;
    let wkt = |s: &str| OracleCell::TextInput(s.as_bytes().to_vec());
    let encode = async |ty, cells: Vec<OracleCell>| {
        let n = cells.len();
        let b = buf(geometry, cells);
        let columns = [OracleRequestColumn {
            ordinal: 0,
            name: "geom",
            target_type: ty,
            buf: &b,
        }];
        oracle
            .encode_batch(Oracle::ANY_DATABASE, &columns, n, alloc())
            .await
    };

    let block = encode(
        "Point",
        vec![wkt("POINT EMPTY"), OracleCell::Default, wkt("POINT(1 2)")],
    )
    .await
    .expect("points encode");
    let axis = |i| {
        let (_, bytes) = block
            .column(0)
            .and_then(|c| c.tuple_child(i))
            .and_then(|c| c.fixed())
            .expect("Float64 axis");
        bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|b| f64::from_le_bytes(*b))
            .collect::<Vec<_>>()
    };
    let (x, y) = (axis(0), axis(1));
    assert!(x[0].is_nan() && y[0].is_nan(), "{x:?} {y:?}");
    assert_eq!((&x[1..], &y[1..]), (&[0.0, 1.0][..], &[0.0, 2.0][..]));

    let block = encode(
        "Polygon",
        vec![OracleCell::Default, wkt("POLYGON((0 0,1 0,1 1,0 0))")],
    )
    .await
    .expect("polygons encode");
    let polygon = block.column(0).unwrap();
    assert_eq!(polygon.array_offsets().unwrap(), [0, 1]);
    assert_eq!(
        polygon.array_values().unwrap().array_offsets().unwrap(),
        [4]
    );

    let block = encode("MultiPoint", vec![wkt("MULTIPOINT((1 2),(3 4))")])
        .await
        .expect("multipoints encode");
    assert_eq!(block.column(0).unwrap().array_offsets().unwrap(), [2]);

    let cases = [
        ("Point", "POLYGON((0 0,1 0,1 1,0 0))", "WKB geometry type 3"),
        ("Point", "POINT Z (1 2 3)", "WKB geometry type 1001"),
        ("MultiPolygon", "MULTIPOINT(1 2)", "WKB geometry type 4"),
    ];
    for (ty, value, expected) in cases {
        let err = encode(ty, vec![wkt(value)])
            .await
            .expect_err("subtype mismatch fails");
        let msg = err.to_string();
        assert!(msg.contains(expected), "{msg}");
        assert!(!err.retryable());
    }
}

#[tokio::test(flavor = "current_thread")]
async fn oracle_defaults_fill_absent_cells() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let oracle = oracle_on(&guard.sh).await;
    let cases = [
        (0, "String", OracleCell::Literal(b"literal".to_vec())),
        (0, "Nullable(String)", OracleCell::Literal(b"text".to_vec())),
        (
            1007,
            "Array(Int32)",
            OracleCell::TextInput(b"{7,8}".to_vec()),
        ),
        (0, "Map(String, String)", OracleCell::Default),
        (0, "JSON", OracleCell::Default),
        (
            0,
            "LowCardinality(String)",
            OracleCell::Literal(b"dictionary".to_vec()),
        ),
        (0, "Array(Int32)", OracleCell::Default),
        (0, "Int64", OracleCell::Default),
    ];
    let bufs: Vec<_> = cases
        .iter()
        .map(|(oid, _, value)| {
            buf(
                *oid,
                vec![OracleCell::Default, value.clone(), OracleCell::Default],
            )
        })
        .collect();
    let columns: Vec<_> = cases
        .iter()
        .zip(&bufs)
        .enumerate()
        .map(|(i, ((_, ty, _), buf))| OracleRequestColumn {
            ordinal: i as u32,
            name: ty,
            target_type: ty,
            buf,
        })
        .collect();
    let block = oracle
        .encode_batch(Oracle::ANY_DATABASE, &columns, 3, alloc())
        .await
        .unwrap();
    assert_eq!(
        block.column(0).unwrap().string().unwrap(),
        (&[0, 7, 7][..], &b"literal"[..])
    );
    let nullable = block.column(1).unwrap();
    assert_eq!(nullable.null_map().unwrap(), [1, 0, 1]);
    assert_eq!(
        nullable.nullable_inner().unwrap().string().unwrap(),
        (&[0, 4, 4][..], &b"text"[..])
    );
    let array = block.column(2).unwrap();
    assert_eq!(array.array_offsets().unwrap(), [0, 2, 2]);
    assert_eq!(
        array.array_values().unwrap().fixed().unwrap().1,
        [7, 0, 0, 0, 8, 0, 0, 0]
    );
    assert_eq!(block.column(3).unwrap().array_offsets().unwrap(), [0, 0, 0]);
    assert_eq!(
        block.column(4).unwrap().string().unwrap(),
        (&[2, 4, 6][..], &b"{}{}{}"[..])
    );
    let lc = block.column(5).unwrap().low_cardinality().unwrap();
    let (offsets, data) = lc.dict.string().unwrap();
    let values: Vec<_> = lc
        .keys
        .chunks_exact(lc.key_size)
        .map(|key| {
            let index = key
                .iter()
                .rev()
                .fold(0usize, |n, b| (n << 8) | usize::from(*b));
            let start = if index == 0 {
                0
            } else {
                offsets[index - 1] as usize
            };
            &data[start..offsets[index] as usize]
        })
        .collect();
    assert_eq!(values, [b"".as_slice(), b"dictionary", b""]);
    assert_eq!(block.column(6).unwrap().array_offsets().unwrap(), [0, 0, 0]);
    assert_eq!(block.column(7).unwrap().fixed().unwrap().1, [0; 24]);
}

#[tokio::test(flavor = "current_thread")]
async fn oracle_text_value_routes_by_database() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let bridge = Arc::new(bridge_on(&guard.sh).await);
    let oracle = Oracle::per_database(vec![(5, bridge.clone()), (6, bridge)]);
    let text = oracle
        .text_value(6, NUMERICOID, -1, OracleCell::TextInput(b"042.50".to_vec()))
        .await
        .unwrap();
    assert_eq!(text, "42.50");
    let absent = oracle
        .text_value(7, NUMERICOID, -1, OracleCell::TextInput(b"1".to_vec()))
        .await
        .unwrap_err();
    assert!(
        matches!(&absent, walshadow::oracle::OracleError::Absent(m) if m.contains("database 7")),
        "{absent}"
    );
    let short = buf(NUMERICOID, Vec::new());
    let columns = [OracleRequestColumn {
        ordinal: 0,
        name: "v",
        target_type: "String",
        buf: &short,
    }];
    let err = oracle
        .encode_batch(5, &columns, 1, alloc())
        .await
        .unwrap_err();
    assert!(err.to_string().contains("holds 0 cells"), "{err}");
    assert_eq!(oracle.stats.blocks.load(Ordering::Relaxed), 1);
    assert_eq!(oracle.stats.errors.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn oracle_fails_whole_request_on_bad_cell() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let bridge = Arc::new(bridge_on(&guard.sh).await);
    let oracle = Oracle::new(bridge.clone());
    let ids = buf(
        23,
        vec![
            OracleCell::DiskRaw(1i32.to_le_bytes().to_vec()),
            OracleCell::DiskRaw(2i32.to_le_bytes().to_vec()),
        ],
    );
    let cases = [
        (
            INT4ARRAYOID,
            -1,
            "Array(Int32)",
            OracleCell::DiskRaw(array_int4_1_2_3_bytes()),
            OracleCell::DiskRaw(array_int4_2d_bytes()),
            "cannot encode anyarray into ClickHouse Array(Int32)",
        ),
        (
            1043,
            7,
            "String",
            OracleCell::TextInput(b"123".to_vec()),
            OracleCell::TextInput(b"toolong".to_vec()),
            "value too long",
        ),
        (
            23,
            -1,
            "String",
            OracleCell::TextInput(b"123".to_vec()),
            OracleCell::DiskRaw(vec![1]),
            "shorter than typlen",
        ),
    ];
    for (i, (oid, typmod, ty, good, bad, expected)) in cases.into_iter().enumerate() {
        let request = |value| {
            [
                OracleRequestColumn {
                    ordinal: 0,
                    name: "id",
                    target_type: "String",
                    buf: &ids,
                },
                OracleRequestColumn {
                    ordinal: 1,
                    name: "value",
                    target_type: ty,
                    buf: value,
                },
            ]
        };
        let mut value = buf(oid, vec![good.clone(), bad]);
        value.source_typmod = typmod;
        let err = oracle
            .encode_batch(Oracle::ANY_DATABASE, &request(&value), 2, alloc())
            .await
            .expect_err("bad cell fails whole request");
        let msg = err.to_string();
        assert!(msg.contains("column 1 (\"value\"), row 1"), "{msg}");
        assert!(msg.contains(expected), "{msg}");
        assert!(!err.retryable());
        assert_eq!(oracle.stats.blocks.load(Ordering::Relaxed), i as u64);
        assert_eq!(
            oracle.stats.conversion_errors.load(Ordering::Relaxed),
            i as u64 + 1
        );

        let mut value = buf(oid, vec![good.clone(), good]);
        value.source_typmod = typmod;
        let block = oracle
            .encode_batch(Oracle::ANY_DATABASE, &request(&value), 2, alloc())
            .await
            .expect("worker still serves");
        assert_eq!(
            block.column(0).unwrap().string().unwrap(),
            (&[1, 2][..], &b"12"[..])
        );
        let value = block.column(1).unwrap();
        if oid == INT4ARRAYOID {
            assert_eq!(value.array_offsets().unwrap(), [3, 6]);
            assert_eq!(
                value.array_values().unwrap().fixed().unwrap().1,
                [1i32, 2, 3, 1, 2, 3]
                    .into_iter()
                    .flat_map(i32::to_le_bytes)
                    .collect::<Vec<_>>()
            );
        } else {
            assert_eq!(value.string().unwrap(), (&[3, 6][..], &b"123123"[..]));
        }
    }
    assert_eq!(oracle.stats.rows.load(Ordering::Relaxed), 6);
    assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
}

/// Raw payload past the frame prefix, for shapes `native_request` cannot build
fn framed(payload: &[u8]) -> Vec<u8> {
    let mut out = request_frame(payload.len());
    out.extend_from_slice(payload);
    out
}

fn native_request(oid: u32, name: &str, ty: &str, cells: &[u8], rows: u32) -> Vec<u8> {
    let mut out = request_frame(16 + name.len() + ty.len() + cells.len());
    out.extend_from_slice(&rows.to_be_bytes());
    out.extend_from_slice(&1u32.to_be_bytes());
    out.extend_from_slice(&oid.to_be_bytes());
    out.extend_from_slice(&(-1i32).to_be_bytes());
    for s in [name, ty] {
        out.extend_from_slice(&(s.len() as u32).to_be_bytes());
        out.extend_from_slice(s.as_bytes());
    }
    out.extend_from_slice(cells);
    out
}

#[tokio::test(flavor = "current_thread")]
async fn worker_refuses_malformed_requests() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let bridge = Arc::new(bridge_on(&guard.sh).await);
    let oracle = Oracle::new(bridge.clone());
    let good = buf(23, vec![OracleCell::DiskRaw(42i32.to_le_bytes().to_vec())]);
    let columns = [OracleRequestColumn {
        ordinal: 0,
        name: "c",
        target_type: "String",
        buf: &good,
    }];
    let mut cases = vec![
        (
            native_request(23, "c", "Int32", &[0], 0),
            "0 rows and 1 columns",
        ),
        (framed(&[0, 0, 0, 1, 0, 0, 0, 0]), "1 rows and 0 columns"),
        (framed(&[255; 8]), "bytes remain"),
        (
            native_request(23, "", "Int32", &[0], 1),
            "empty name or type",
        ),
        (native_request(23, "c", "", &[0], 1), "empty name or type"),
        (native_request(23, "c", "NotAType", &[0], 1), "target type:"),
        (
            native_request(23, "c", "Int32", &[255], 1),
            "unknown walshadow cell tag 255",
        ),
        (
            native_request(0, "c", "String", &[1, 0, 0, 0, 0], 1),
            "declares no source type",
        ),
        (
            native_request(0, "c", "String", &[2, 0, 0, 0, 0], 1),
            "declares no source type",
        ),
        (
            native_request(23, "c", "Int32", &[1, 0, 0, 0, 4, 42], 1),
            "cell length 4 past end of request",
        ),
        (
            native_request(23, "c", "String", &[1, 255, 255, 255, 255], 1),
            "cell length 4294967295 past end of request",
        ),
    ];
    let name_len = FRAME_PREFIX_BYTES + 16;
    let mut bad_name = native_request(23, "c", "Int32", &[0], 1);
    bad_name[name_len..name_len + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    cases.push((bad_name, "string length 4294967295 past end of request"));
    let type_len = name_len + 5;
    let mut bad_type = native_request(23, "c", "Int32", &[0], 1);
    bad_type[type_len..type_len + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    cases.push((bad_type, "string length 4294967295 past end of request"));
    let mut trailing = native_request(23, "c", "String", &[1, 0, 0, 0, 4, 42, 0, 0, 0], 1);
    trailing.push(0);
    cases.push((trailing, "invalid message format"));
    for (payload, expected) in cases {
        let err = bridge.encode_native(payload).await.unwrap_err();
        assert!(
            matches!(err, BridgeError::Remote(ref msg) if msg.contains(expected)),
            "{expected}: {err}"
        );
        let block = oracle
            .encode_batch(Oracle::ANY_DATABASE, &columns, 1, alloc())
            .await
            .expect("worker still serves");
        assert_eq!(
            block.column(0).unwrap().string().unwrap(),
            (&[2][..], &b"42"[..])
        );
    }
    assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oracle_recovers_after_cluster_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let oracle = oracle_on(&guard.sh).await;
    let one = buf(
        INT4ARRAYOID,
        vec![OracleCell::DiskRaw(array_int4_1_2_3_bytes())],
    );
    let request = || {
        [OracleRequestColumn {
            ordinal: 0,
            name: "tags",
            target_type: "Array(Int32)",
            buf: &one,
        }]
    };
    oracle
        .encode_batch(Oracle::ANY_DATABASE, &request(), 1, alloc())
        .await
        .expect("first request");

    guard.sh.stop().expect("stop");
    assert!(
        oracle
            .encode_batch(Oracle::ANY_DATABASE, &request(), 1, alloc())
            .await
            .is_err(),
        "no block while the cluster is down",
    );
    assert!(oracle.stats.errors.load(Ordering::Relaxed) >= 1);

    guard.sh.start().expect("restart");
    // Postmaster is up before the worker has re-bound its socket
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if oracle
            .encode_batch(Oracle::ANY_DATABASE, &request(), 1, alloc())
            .await
            .is_ok()
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "oracle never recovered after restart",
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Source column and its type, oid, and alignment
const COPIED: [(&str, &str, u32, u8); 16] = [
    ("i4", "int4[]", 1007, b'i'),
    ("i8", "int8[]", 1016, b'd'),
    ("b", "bool[]", 1000, b'i'),
    ("f8", "float8[]", 1022, b'd'),
    ("u", "uuid[]", 2951, b'i'),
    ("t", "text[]", 1009, b'i'),
    ("bp", "char(3)[]", 1014, b'i'),
    ("n", "name[]", 1003, b'i'),
    ("j", "jsonb[]", 3807, b'i'),
    ("ip", "inet[]", 1041, b'i'),
    ("net", "cidr[]", 651, b'i'),
    ("iv", "interval[]", 1187, b'd'),
    ("tz", "timetz[]", 1270, b'd'),
    ("mac", "macaddr[]", 1040, b'i'),
    ("mac8", "macaddr8[]", 775, b'i'),
    ("ct", "tid[]", 1010, b'i'),
];

/// COPY's `array_send` fields convert to the stored form PostgreSQL reads
/// back as its own `array_recv` does, dimensions and bounds included
#[tokio::test(flavor = "current_thread")]
async fn copied_arrays_store_as_postgres_reads_them() {
    use tokio::sync::mpsc;
    use walrus::pg::walparser::RelFileNode;
    use walshadow::backfill::tuple::BackfillTuple;
    use walshadow::copy_backfill::{BlockRange, copy_rows_into};
    use walshadow::datum::Datum;
    use walshadow::emit::stats::EmitterStats;
    use walshadow::schema::{RelAttr, RelDescriptor, RelName, ReplIdent};

    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let oracle = oracle_on(&guard.sh).await;
    let client = source_client(&guard.sh, "postgres", "copy-arrays").await;
    let cols: Vec<String> = COPIED
        .iter()
        .map(|(c, ty, ..)| format!("{c} {ty}"))
        .collect();
    client
        .batch_execute(&format!(
            "CREATE TABLE arrs (id int, {});\n\
             INSERT INTO arrs VALUES \
                (1, '{{1,NULL,-3}}', '{{9000000000}}', '{{t,NULL}}', '{{1.5,NULL}}', \
                    '{{00112233-4455-6677-8899-aabbccddeeff}}', '{{a,\"b,c\",NULL,\"\"}}', \
                    '{{ab,\"  \",NULL}}', '{{nm,NULL}}', \
                    '{{\"{{\\\"a\\\": [1, null, \\\"x,y\\\"]}}\",NULL,\"\\\"s\\\"\",7}}', \
                    '{{10.0.0.1/24,NULL,::1,fe80::1/64}}', '{{10.0.0.0/8,2001:db8::/32}}', \
                    '{{\"1 year 2 mons 3 days 04:05:06.7\",NULL,-00:00:01}}', \
                    '{{01:02:03+05:30,NULL,23:59:59.5-08}}', '{{08:00:2b:01:02:03,NULL}}', \
                    '{{08:00:2b:01:02:03:04:05}}', '{{\"(1,2)\",NULL,\"(4294967295,65535)\"}}'),\
                (2, '{{}}', '{{}}', '{{}}', '{{}}', '{{}}', '{{}}', '{{}}', '{{}}', \
                    '{{}}', '{{}}', '{{}}', '{{}}', '{{}}', '{{}}', '{{}}', '{{}}'),\
                (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, \
                    NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),\
                (4, '[5:6]={{1,2}}', '{{{{1,2}},{{3,NULL}}}}', '[0:0]={{f}}', NULL, NULL, \
                    '[2:3][1:1]={{{{p}},{{q}}}}', NULL, NULL, '[0:0]={{\"null\"}}', \
                    '{{{{1.2.3.4}},{{5.6.7.8}}}}', NULL, NULL, NULL, NULL, NULL, NULL);\n\
             INSERT INTO arrs (id, i4, t) SELECT 5, \
                ARRAY(SELECT g FROM generate_series(1, 3000) g), \
                ARRAY(SELECT md5(g::text) FROM generate_series(1, 400) g);\n",
            cols.join(", ")
        ))
        .await
        .unwrap();
    let oid: u32 = client
        .query_one("SELECT 'arrs'::regclass::oid", &[])
        .await
        .unwrap()
        .get(0);
    let attr = |attnum: i16, type_oid: u32, align: u8| RelAttr {
        attnum,
        name: format!("c{attnum}"),
        type_oid,
        typmod: -1,
        not_null: false,
        dropped: false,
        type_name: String::new(),
        type_byval: false,
        type_len: -1,
        type_align: align,
        type_storage: b'x',
        missing_default: None,
        domain_elem: None,
    };
    let mut attributes = vec![RelAttr {
        type_byval: true,
        type_len: 4,
        type_storage: b'p',
        ..attr(1, 23, b'i')
    }];
    for (i, (name, _, type_oid, align)) in COPIED.iter().enumerate() {
        attributes.push(RelAttr {
            name: (*name).into(),
            ..attr(i as i16 + 2, *type_oid, *align)
        });
    }
    attributes[0].name = "id".into();
    let desc = RelDescriptor {
        rfn: RelFileNode {
            spc_node: 0,
            db_node: 5,
            rel_node: oid,
        },
        oid,
        toast_oid: 0,
        namespace_oid: 0,
        rel_name: RelName::new("public", "arrs"),
        kind: b'r',
        persistence: b'p',
        ancestors: Vec::new(),
        replident: ReplIdent::Nothing,
        attributes,
    };
    let (tx, mut rx) = mpsc::channel::<Vec<BackfillTuple>>(4);
    let stats = EmitterStats::default();
    let range = BlockRange {
        start: 0,
        end: None,
    };
    copy_rows_into(&client, &desc, 1, &tx, &stats, range)
        .await
        .unwrap();
    drop(tx);
    let mut copied = Vec::new();
    while let Some(slab) = rx.recv().await {
        copied.extend(slab.iter().map(|t| t.cells(&desc).unwrap()));
    }
    assert_eq!(copied.len(), 5);
    let sends: Vec<String> = COPIED
        .iter()
        .map(|(c, ..)| format!("array_send({c})"))
        .collect();
    let rows = client
        .query(
            &format!("SELECT {} FROM arrs ORDER BY id", sends.join(", ")),
            &[],
        )
        .await
        .unwrap();

    let text = async |type_oid: u32, cells: Vec<OracleCell>| {
        let b = buf(type_oid, cells);
        let columns = [OracleRequestColumn {
            ordinal: 0,
            name: "value",
            target_type: "Nullable(String)",
            buf: &b,
        }];
        let block = oracle
            .encode_batch(Oracle::ANY_DATABASE, &columns, 5, alloc())
            .await
            .unwrap();
        let col = block.column(0).unwrap();
        let (offsets, data) = col.nullable_inner().unwrap().string().unwrap();
        (
            col.null_map().unwrap().to_vec(),
            offsets.to_vec(),
            String::from_utf8(data.to_vec()).unwrap(),
        )
    };
    for (i, (name, _, type_oid, _)) in COPIED.iter().enumerate() {
        let elem = walshadow::codecs::array_elem(*type_oid).unwrap();
        // jsonb[] keeps send form, which rebuilds as text[] of jsonb_out text
        let mut held = *type_oid;
        let stored = copied
            .iter()
            .map(|row| match &row[i + 1] {
                Some(Datum::Varlena(b)) => OracleCell::DiskRaw(b.clone()),
                Some(Datum::Send(b)) if *type_oid == 3807 => {
                    let mut body = Vec::new();
                    held = walshadow::codecs::array_from_send(b, elem, &mut body)
                        .unwrap()
                        .array_oid;
                    OracleCell::DiskRaw(body)
                }
                None | Some(Datum::Null) => OracleCell::Default,
                other => panic!("{name}: {other:?}"),
            })
            .collect::<Vec<_>>();
        let received = rows
            .iter()
            .map(|r| {
                r.get::<_, Option<Vec<u8>>>(i)
                    .map_or(OracleCell::Default, OracleCell::BinaryInput)
            })
            .collect();
        let want = text(*type_oid, received).await;
        assert_eq!(text(held, stored).await, want, "{name}");
        assert!(want.2.contains('{'), "{name}: {want:?}");
    }
}

/// Array walks take element storage from a static table, which must agree
/// with the catalog: wrong alignment misreads silently
#[tokio::test(flavor = "current_thread")]
async fn array_element_layouts_match_pg_type() {
    let tmp = tempfile::tempdir().unwrap();
    let Some(guard) = start_pg(&tmp, ports::PG_SHADOW_PORT) else {
        return;
    };
    let client = source_client(&guard.sh, "postgres", "array-layouts").await;
    for e in &walshadow::codecs::ARRAY_ELEMS {
        let row = client
            .query_one(
                "SELECT el.oid, el.typlen, el.typbyval, el.typalign \
                 FROM pg_catalog.pg_type arr JOIN pg_catalog.pg_type el ON el.oid = arr.typelem \
                 WHERE arr.oid = $1",
                &[&e.array_oid],
            )
            .await
            .unwrap();
        let align = match row.get::<_, i8>(3) as u8 {
            b'c' => 1,
            b's' => 2,
            b'i' => 4,
            _ => 8,
        };
        assert_eq!(
            (
                row.get::<_, u32>(0),
                row.get::<_, i16>(1),
                row.get::<_, bool>(2),
                align
            ),
            (e.elem_oid, e.len, e.byval, e.align),
            "array {}",
            e.array_oid
        );
    }
}

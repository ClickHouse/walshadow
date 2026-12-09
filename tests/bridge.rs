//! pgext bridge worker integration tests
//!
//! Require `pgext/walshadow.so` built against `initdb` PG major

#[path = "common/tools.rs"]
mod tools;
use tools::pg_available;

#[path = "common/ports.rs"]
mod ports;

use std::fs;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clickhouse_c::{Allocator, TypeAst};
use tokio_postgres::types::FromSql;
use tokio_postgres::{Client, NoTls};
use walshadow::bridge::{
    AttributeRow, Bridge, BridgeError, Catalog, ClassRow, IndexRow, NamespaceRow,
    PROJECTION_VERSION, PROTO_VERSION,
};
use walshadow::datum::{DatumRef, build};
use walshadow::mimalloc;
use walshadow::oracle::{Oracle, OracleCell, OracleColumnBuf, OracleRequestColumn};
use walshadow::pg::{Xid8, socket_conninfo};
use walshadow::schema::{NUMERICOID, ReplIdent};
use walshadow::shadow::{BridgeConf, Shadow, ShadowConfig};
use walshadow::shadow_catalog::{CatalogError, ParkedAt, ShadowCatalog};
use walshadow::task_scope;

/// Build tree holding `walshadow.so`, fed to shadow as `dynamic_library_path`.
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

fn start_pg(tmp: &tempfile::TempDir, port: u16) -> StopOnDrop {
    start_pg_with_workers(tmp, port, 1)
}

fn start_pg_with_workers(tmp: &tempfile::TempDir, port: u16, workers: usize) -> StopOnDrop {
    let lib_dir = pgext_dir();
    let mut cfg = ShadowConfig::new(tmp.path().join("data"), tmp.path().join("filtered"));
    cfg.port = port;
    cfg.socket_dir = tmp.path().join("sock");
    cfg.ctl_timeout = Duration::from_secs(60);
    let mut bridge = BridgeConf::in_dir(&cfg.socket_dir);
    bridge.library_dir = Some(lib_dir);
    bridge.workers = workers;
    cfg.bridge = Some(bridge);
    fs::create_dir_all(&cfg.filter_out_dir).unwrap();
    fs::create_dir_all(&cfg.socket_dir).unwrap();

    let sh = Shadow::new(cfg);
    sh.initdb().expect("initdb");
    sh.write_base_conf().expect("write_base_conf");
    sh.start().expect("start");
    StopOnDrop { sh }
}

async fn dial(sh: &Shadow) -> Bridge {
    let path = sh.bridge_socket().expect("bridge configured");
    walshadow::bridge::connect_with_budget(path, 1, Duration::from_secs(20))
        .await
        .unwrap_or_else(|e| panic!("bridge connect on {}: {e}", path.display()))
}

async fn connect_sql(sh: &Shadow) -> Client {
    let conninfo = socket_conninfo(
        sh.config().socket_dir.to_str().unwrap(),
        sh.config().port,
        &sh.config().user,
        &sh.config().dbname,
    );
    let (client, connection) = tokio_postgres::connect(&conninfo, NoTls)
        .await
        .expect("sql connect");
    task_scope::detach(connection);
    client
}

async fn open_catalog(sh: &Shadow, bridge: Arc<Bridge>) -> ShadowCatalog {
    let conninfo = socket_conninfo(
        sh.config().socket_dir.to_str().unwrap(),
        sh.config().port,
        &sh.config().user,
        &sh.config().dbname,
    );
    ShadowCatalog::connect(&conninfo, bridge)
        .await
        .expect("catalog connect")
}

/// Catalog behind a worker whose replay position moves under every scan, so
/// every committed read it serves answers off the mirroring statement — what a
/// standby away from a publication hold looks like
async fn open_mirror_catalog(sh: &Shadow, sock: &Path) -> (Arc<Bridge>, ShadowCatalog) {
    spawn_moving_worker(
        tokio::net::UnixListener::bind(sock).expect("bind stand-in"),
        sh.bridge_socket().expect("bridge configured").to_path_buf(),
    );
    let bridge = Arc::new(
        walshadow::bridge::connect_with_budget(sock, 1, Duration::from_secs(5))
            .await
            .expect("stand-in bridge"),
    );
    let cat = open_catalog(sh, bridge.clone()).await;
    (bridge, cat)
}

async fn scalar<T: for<'a> FromSql<'a>>(client: &Client, sql: &str) -> T {
    client.query_one(sql, &[]).await.expect(sql).get(0)
}

async fn oid_of(client: &Client, relname: &str) -> u32 {
    scalar(client, &format!("SELECT '{relname}'::regclass::oid")).await
}

async fn oid_of_type(client: &Client, typname: &str) -> u32 {
    scalar(client, &format!("SELECT '{typname}'::regtype::oid")).await
}

/// `pg_current_xact_id` is xid8; the wire carries the 32-bit `TransactionId`
async fn top_xid(client: &Client) -> u32 {
    scalar::<Xid8>(client, "SELECT pg_current_xact_id()")
        .await
        .0 as u32
}

/// Uncompressed on-disk varlena body, ie header already stripped
fn body(bytes: &[u8]) -> Vec<u8> {
    bytes.to_vec()
}

/// Short-form numeric for `42`: header 0x8000, one base-10000 digit
fn numeric_42() -> Vec<u8> {
    let mut out = 0x8000u16.to_le_bytes().to_vec();
    out.extend_from_slice(&42i16.to_le_bytes());
    out
}

/// `{1,2,3}` int4 array: ndim, dataoffset, elemtype, dim, lbound, elements
fn array_int4_1_2_3() -> Vec<u8> {
    let mut out = Vec::new();
    for v in [1i32, 0, 23, 3, 1] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    for v in [1i32, 2, 3] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out
}

/// Encode each on-disk Datum body as CH `String`
async fn bytes_through_oracle(bridge: Arc<Bridge>, items: &[(u32, &[u8])]) -> Vec<Vec<u8>> {
    let oracle = Oracle::new(bridge);
    let bufs: Vec<OracleColumnBuf> = items
        .iter()
        .map(|(oid, raw)| {
            let mut b = OracleColumnBuf::string(*oid, -1);
            b.push(OracleCell::DiskRaw(raw.to_vec()));
            b
        })
        .collect();
    let names: Vec<String> = (0..items.len()).map(|i| format!("c{i}")).collect();
    let columns: Vec<OracleRequestColumn<'_>> = bufs
        .iter()
        .zip(&names)
        .enumerate()
        .map(|(i, (buf, name))| OracleRequestColumn {
            ordinal: i as u32,
            name,
            target_type: "String",
            buf,
        })
        .collect();
    let block = oracle
        .encode_batch(
            Oracle::ANY_DATABASE,
            &columns,
            1,
            clickhouse_c::Allocator::global(&mimalloc::MiMalloc),
        )
        .await
        .expect("oracle answers");
    (0..items.len())
        .map(|i| {
            let (_, data) = block
                .column(i as u32)
                .and_then(|c| c.string())
                .expect("string column");
            data.to_vec()
        })
        .collect()
}

async fn strings_through_oracle(bridge: Arc<Bridge>, items: &[(u32, &[u8])]) -> Vec<String> {
    bytes_through_oracle(bridge, items)
        .await
        .into_iter()
        .map(|b| String::from_utf8(b).expect("utf8"))
        .collect()
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_hello_and_encode_native() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;

    let info = bridge.info();
    assert_eq!(info.proto, PROTO_VERSION);
    assert_eq!(info.projection, PROJECTION_VERSION);
    assert!(info.pg_version_num >= 160000, "{info:?}");
    // Plain cluster, so no recovery. Shape of the field, not its value
    assert!(!info.in_recovery);
    // Shared memory read, zero outside recovery
    assert_eq!(bridge.replay_lsn().await.expect("replay_lsn"), 0);

    let text = body(b"hi there");
    let numeric = numeric_42();
    let array = array_int4_1_2_3();
    let bridge = Arc::new(bridge);
    let items: [(u32, &[u8]); _] = [
        (23, &[42, 0, 0, 0]), // int4
        (25, &text),          // text
        (1700, &numeric),     // numeric
        (1007, &array),       // int4[]
    ];
    let out = strings_through_oracle(bridge.clone(), &items).await;
    assert_eq!(out, ["42", "hi there", "42", "{1,2,3}"]);

    use std::sync::atomic::Ordering;
    assert!(bridge.stats.native_bytes.load(Ordering::Relaxed) > 0);
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_native_strings_match_typoutput() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;
    let sql = connect_sql(&guard.sh).await;

    let long_text = "a".repeat(1024);
    let uuid = (0u8..16).map(|i| i * 17).collect::<Vec<_>>();
    // (type name, on-disk body, SQL literal PG renders for comparison)
    let cases: [(&str, Vec<u8>, String); _] = [
        // varlena: body reused as the datum, no header rebuild
        ("text", b"hello".to_vec(), "'hello'".into()),
        (
            "text",
            "héllo wörld".as_bytes().to_vec(),
            "'héllo wörld'".into(),
        ),
        ("text", Vec::new(), "''".into()),
        ("varchar", b"abc".to_vec(), "'abc'".into()),
        ("json", br#"{"k":1}"#.to_vec(), r#"'{"k":1}'"#.into()),
        // >126 bytes, so PG stores a 4-byte header on disk
        (
            "text",
            long_text.clone().into_bytes(),
            format!("'{long_text}'"),
        ),
        // fixed pass-by-value, little endian on disk
        ("int2", 42i16.to_le_bytes().to_vec(), "42".into()),
        ("int4", 42i32.to_le_bytes().to_vec(), "42".into()),
        ("int4", (-1i32).to_le_bytes().to_vec(), "-1".into()),
        (
            "int8",
            1_234_567_890i64.to_le_bytes().to_vec(),
            "1234567890".into(),
        ),
        ("oid", 1234u32.to_le_bytes().to_vec(), "1234".into()),
        ("float4", 1.0f32.to_le_bytes().to_vec(), "1.0".into()),
        ("float8", 1.0f64.to_le_bytes().to_vec(), "1.0".into()),
        // Trailing bytes past typlen are ignored, not an error
        (
            "int4",
            vec![42, 0, 0, 0, 0xff, 0xff, 0xff, 0xff],
            "42".into(),
        ),
        // fixed pass-by-reference
        (
            "uuid",
            uuid.clone(),
            "'00112233-4455-6677-8899-aabbccddeeff'".into(),
        ),
    ];

    let mut items: Vec<(u32, &[u8])> = Vec::with_capacity(cases.len());
    for (ty, raw, _) in &cases {
        items.push((oid_of_type(&sql, ty).await, raw.as_slice()));
    }
    let bridge = Arc::new(bridge);
    let out = strings_through_oracle(bridge.clone(), &items).await;
    assert_eq!(out.len(), cases.len());

    for (got, (ty, _, literal)) in out.iter().zip(&cases) {
        let want: String = scalar(&sql, &format!("SELECT format('%s', ({literal})::{ty})")).await;
        assert_eq!(got, &want, "{ty} from {literal} — PG renders {want}");
    }

    let cast_shaped: [(&str, Vec<u8>, &[u8]); 4] = [
        ("bool", vec![1], b"true"),
        ("bool", vec![0], b"false"),
        ("bpchar", body(b"pad "), b"pad"),
        ("bytea", vec![0xde, 0xad], &[0xde, 0xad]),
    ];
    let mut items: Vec<(u32, &[u8])> = Vec::with_capacity(cast_shaped.len());
    for (ty, raw, _) in &cast_shaped {
        items.push((oid_of_type(&sql, ty).await, raw.as_slice()));
    }
    let out = bytes_through_oracle(bridge.clone(), &items).await;
    for (got, (ty, _, want)) in out.iter().zip(&cast_shaped) {
        assert_eq!(got.as_slice(), *want, "{ty}");
    }

    // Invalid fixed widths and unknown OIDs abort whole request
    let oracle = Oracle::new(bridge.clone());
    let empty: &[u8] = &[];
    let short_uuid: &[u8] = &[0x00, 0x11];
    let bad: [(u32, &[u8]); _] = [
        (oid_of_type(&sql, "int4").await, empty),
        (oid_of_type(&sql, "uuid").await, short_uuid),
        (2_147_483_647, &[0x00]),
    ];
    for (oid, raw) in bad {
        let mut b = OracleColumnBuf::string(oid, -1);
        b.push(OracleCell::DiskRaw(raw.to_vec()));
        let columns = [OracleRequestColumn {
            ordinal: 0,
            name: "c",
            target_type: "String",
            buf: &b,
        }];
        assert!(
            oracle
                .encode_batch(
                    Oracle::ANY_DATABASE,
                    &columns,
                    1,
                    clickhouse_c::Allocator::global(&mimalloc::MiMalloc)
                )
                .await
                .is_err(),
            "oid {oid} must fail the request",
        );
    }
    assert!(bridge.is_up());
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_scans_uncommitted_ddl() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;

    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute(
            "CREATE TABLE t (id int PRIMARY KEY, a text);
             CREATE TABLE v (id int);",
        )
        .await
        .expect("committed setup");
    let oid_t = oid_of(&setup, "t").await;
    let oid_v = oid_of(&setup, "v").await;

    // Transaction under test, left open across every scan below
    let ddl = connect_sql(&guard.sh).await;
    ddl.batch_execute(
        "BEGIN;
         ALTER TABLE t ADD COLUMN c int DEFAULT 7;
         CREATE TABLE u (x int);
         CREATE SCHEMA mine;",
    )
    .await
    .expect("open ddl");
    let xid = top_xid(&ddl).await;
    let oid_u = oid_of(&ddl, "u").await;

    // Top xid 0 owns nothing, so the same scan answers the committed view and
    // the open transaction's work is foreign to it
    let committed = bridge
        .scan(Catalog::Attribute, 0, &[oid_t])
        .await
        .expect("committed pg_attribute")
        .parse::<AttributeRow>()
        .expect("attribute rows");
    let cols: Vec<&str> = committed.iter().map(|a| a.attname.as_str()).collect();
    assert_eq!(cols, ["id", "a"], "the added column is not committed");
    // No oid list is the whole catalog, on every catalog and not just the two
    // that never had a list
    let all = bridge
        .scan(Catalog::Class, 0, &[])
        .await
        .expect("whole pg_class")
        .parse::<ClassRow>()
        .expect("class rows");
    assert!(
        all.iter().any(|r| r.relname == "t") && all.iter().any(|r| r.relname == "v"),
        "{} rows and neither committed table in them",
        all.len(),
    );
    assert!(
        !all.iter().any(|r| r.oid == oid_u),
        "a relation created in-transaction is not committed",
    );
    // attnum >= 1 is the projection's shape, not something the oid list
    // happens to buy: system columns would shift every descriptor slot
    let every_attr = bridge
        .scan(Catalog::Attribute, 0, &[])
        .await
        .expect("whole pg_attribute")
        .parse::<AttributeRow>()
        .expect("attribute rows");
    assert!(
        every_attr.iter().all(|a| a.attnum >= 1),
        "system columns in a whole-catalog scan",
    );
    assert!(
        every_attr
            .iter()
            .any(|a| a.attrelid == oid_t && a.attname == "a"),
        "{} rows and none of them t.a",
        every_attr.len(),
    );

    // A relation created inside the open transaction resolves by oid, and the
    // altered one yields one row despite its superseded versions on the page
    let class = bridge
        .scan(Catalog::Class, xid, &[oid_t, oid_u])
        .await
        .expect("scan pg_class")
        .parse::<ClassRow>()
        .expect("class rows");
    let mut names: Vec<&str> = class.iter().map(|r| r.relname.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, ["t", "u"], "{class:#?}");
    assert!(class.iter().all(|r| r.relkind == b'r'));

    let attrs = bridge
        .scan(Catalog::Attribute, xid, &[oid_t])
        .await
        .expect("scan pg_attribute");
    // System columns sit at negative attnums and the projection filters them
    assert!(attrs.rows.iter().len() >= 3);
    let attrs = attrs.parse::<AttributeRow>().expect("attribute rows");
    let cols: Vec<&str> = attrs.iter().map(|a| a.attname.as_str()).collect();
    assert_eq!(cols, ["id", "a", "c"], "{attrs:#?}");
    assert!(attrs.iter().all(|a| a.attnum >= 1));
    let added = attrs.iter().find(|a| a.attname == "c").unwrap();
    let hex = added
        .attmissingval
        .as_deref()
        .expect("fast default present");
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect();
    let c_attr = walshadow::schema::RelAttr {
        attnum: added.attnum,
        name: "c".into(),
        type_oid: 23,
        typmod: -1,
        not_null: false,
        dropped: false,
        type_name: "int4".into(),
        type_byval: true,
        type_len: 4,
        type_align: b'i',
        type_storage: b'p',
        missing_default: Some(walshadow::schema::MissingDefault::Raw(bytes)),
        domain_elem: None,
    };
    assert_eq!(
        walshadow::heap_decoder::resolve(&c_attr, DatumRef::Missing),
        Some(build::int4(7))
    );
    assert_eq!(added.atttypid, 23);
    assert!(attrs[0].attmissingval.is_none());

    let indexes = bridge
        .scan(Catalog::Index, xid, &[oid_t])
        .await
        .expect("scan pg_index")
        .parse::<IndexRow>()
        .expect("index rows");
    let pkey = indexes.iter().find(|i| i.indisprimary).expect("pkey row");
    assert_eq!(pkey.indkey, [1]);
    assert_eq!(pkey.indrelid, oid_t);

    // Whole-catalog scans have no lock argument, and a foreign in-progress
    // writer has no recorded parent, indistinguishable from an unassigned
    // subtransaction of ours: the scan refuses to guess
    let other = connect_sql(&guard.sh).await;
    other
        .batch_execute("BEGIN; CREATE SCHEMA theirs;")
        .await
        .expect("foreign ddl");
    let err = bridge.scan(Catalog::Namespace, xid, &[]).await.unwrap_err();
    assert!(
        matches!(err, BridgeError::Remote(ref m) if m.contains("inconclusive")),
        "{err:?}"
    );
    other.batch_execute("ROLLBACK").await.expect("foreign undo");
    // Aborted, the writer resolves and the scan answers: ours present,
    // the aborted foreign insert skipped
    let namespaces = bridge
        .scan(Catalog::Namespace, xid, &[])
        .await
        .expect("scan pg_namespace")
        .parse::<NamespaceRow>()
        .expect("namespace rows");
    let names: Vec<&str> = namespaces.iter().map(|n| n.nspname.as_str()).collect();
    assert!(names.contains(&"mine"), "{names:?}");
    assert!(!names.contains(&"theirs"), "{names:?}");

    // A reverted savepoint leaves its tuple aborted, and restores the version
    // it superseded, so the column count is unchanged and parentage resolved
    ddl.batch_execute(
        "SAVEPOINT s;
         ALTER TABLE t ADD COLUMN d int;
         ROLLBACK TO SAVEPOINT s;",
    )
    .await
    .expect("savepoint");
    let after = bridge
        .scan(Catalog::Attribute, xid, &[oid_t])
        .await
        .expect("scan after savepoint");
    assert_eq!(after.subtrans_mismatch, 0, "{after:#?}");
    let cols: Vec<String> = after
        .parse::<AttributeRow>()
        .expect("attribute rows")
        .into_iter()
        .map(|a| a.attname)
        .collect();
    assert_eq!(cols, ["id", "a", "c"]);
    let class = bridge
        .scan(Catalog::Class, xid, &[oid_t])
        .await
        .expect("scan pg_class after savepoint");
    assert_eq!(class.rows.len(), 1, "{class:#?}");

    // Nothing the foreign transaction touched leaked into the answer
    let untouched = bridge
        .scan(Catalog::Attribute, xid, &[oid_v])
        .await
        .expect("scan v")
        .parse::<AttributeRow>()
        .expect("attribute rows");
    let cols: Vec<&str> = untouched.iter().map(|a| a.attname.as_str()).collect();
    assert_eq!(cols, ["id"]);

    ddl.batch_execute("ROLLBACK").await.expect("undo");
    let committed = bridge
        .scan(Catalog::Attribute, xid, &[oid_t])
        .await
        .expect("scan after rollback")
        .parse::<AttributeRow>()
        .expect("attribute rows");
    let cols: Vec<&str> = committed.iter().map(|a| a.attname.as_str()).collect();
    assert_eq!(cols, ["id", "a"], "aborted tree still visible");

    // Every handled error above was an answered frame, never a dropped
    // connection: one worker connection served the whole test
    use std::sync::atomic::Ordering;
    assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_scans_null_missing_value() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;
    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute(
            "CREATE TABLE t (id int);
             ALTER TABLE t ADD COLUMN c int DEFAULT 7;",
        )
        .await
        .expect("committed setup");
    let oid_t = oid_of(&setup, "t").await;
    let baseline = bridge
        .scan(Catalog::Attribute, 0, &[oid_t])
        .await
        .expect("scan before fault")
        .parse::<AttributeRow>()
        .expect("attribute rows");
    assert_eq!(baseline.len(), 2);
    let mut expected = baseline.clone();
    let column = expected.iter_mut().find(|a| a.attname == "c").unwrap();
    assert_eq!(column.attrelid, oid_t);
    // Raw bytes, decoded in `bridge_scans_uncommitted_ddl`; here only presence
    // is the premise the fault removes
    assert!(column.attmissingval.is_some());
    column.attmissingval = None;

    // PostgreSQL DDL updates flag and value together, inject catalog inconsistency
    let fault = connect_sql(&guard.sh).await;
    fault
        .batch_execute("BEGIN; LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("lock fault target");
    let changed = fault
        .query(
            "UPDATE pg_attribute SET attmissingval = NULL
             WHERE attrelid = $1 AND attname = 'c' AND atthasmissing
             RETURNING atthasmissing, attmissingval IS NULL",
            &[&oid_t],
        )
        .await
        .expect("inject missing catalog value");
    assert_eq!(changed.len(), 1);
    assert!(changed[0].get::<_, bool>(0));
    assert!(changed[0].get::<_, bool>(1));
    let xid = top_xid(&fault).await;

    for (top, expected) in [(xid, &expected), (0, &baseline)] {
        let attrs = bridge
            .scan(Catalog::Attribute, top, &[oid_t])
            .await
            .expect("scan during fault")
            .parse::<AttributeRow>()
            .expect("attribute rows");
        assert_eq!(&attrs, expected, "top xid {top}");
    }

    fault.batch_execute("ROLLBACK").await.expect("undo fault");
    let restored = bridge
        .scan(Catalog::Attribute, 0, &[oid_t])
        .await
        .expect("scan after rollback")
        .parse::<AttributeRow>()
        .expect("attribute rows");
    assert_eq!(restored, baseline);
    assert_eq!(
        bridge
            .stats
            .reconnects
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_reconnects_after_worker_exit() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;
    assert_eq!(bridge.replay_lsn().await.expect("before"), 0);

    let sql = connect_sql(&guard.sh).await;
    // Contrary database defaults: the restarted worker's fresh connection
    // inherits these unless it pins its decode output environment
    sql.batch_execute(
        "ALTER DATABASE postgres SET timezone TO 'America/New_York';
         ALTER DATABASE postgres SET datestyle TO 'German, DMY';
         ALTER DATABASE postgres SET intervalstyle TO 'sql_standard';
         ALTER DATABASE postgres SET bytea_output TO 'escape';",
    )
    .await
    .expect("contrary defaults");

    let killed: i64 = scalar(
        &sql,
        "SELECT count(pg_terminate_backend(pid)) \
         FROM pg_stat_activity WHERE backend_type = 'walshadow bridge'",
    )
    .await;
    assert_eq!(killed, 1, "bridge worker not running");

    // bgw_restart_time is 5s, so poll rather than assume the next call lands.
    // pg_terminate_backend returns at signal delivery, so a call can still
    // reach the old worker; only an answer after a reconnect is the new one
    use std::sync::atomic::Ordering;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let res = bridge.replay_lsn().await;
        let reconnected = bridge.stats.reconnects.load(Ordering::Relaxed) >= 1;
        match res {
            Ok(_) if reconnected => break,
            Ok(_) | Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            Ok(_) => panic!("worker survived pg_terminate_backend"),
            Err(e) => panic!("bridge never came back: {e}"),
        }
    }
    assert!(bridge.is_up());
    // Postmaster restarted the worker, not the cluster
    assert_eq!(scalar::<String>(&sql, "SELECT 'alive'").await, "alive");

    // The defaults did land on fresh connections...
    let fresh = connect_sql(&guard.sh).await;
    assert_eq!(
        scalar::<String>(&fresh, "SHOW timezone").await,
        "America/New_York"
    );
    // ...and the worker pinned its canonical output over them
    let interval_90s = {
        let mut b = 90_000_000i64.to_le_bytes().to_vec(); // µs
        b.extend_from_slice(&0i32.to_le_bytes()); // days
        b.extend_from_slice(&0i32.to_le_bytes()); // months
        b
    };
    let items: [(u32, &[u8]); _] = [
        (1184, &[0; 8]),       // timestamptz, µs since 2000-01-01 UTC
        (1082, &[0; 4]),       // date, days since 2000-01-01
        (1186, &interval_90s), // interval
        (17, &[0xde, 0xad]),   // bytea
    ];
    let out = bytes_through_oracle(Arc::new(bridge), &items).await;
    assert_eq!(
        out,
        [
            b"2000-01-01 00:00:00+00".to_vec(),
            b"2000-01-01".to_vec(),
            b"00:01:30".to_vec(),
            // bytea keeps its bytes rather than byteaout's `\x` escape
            vec![0xde, 0xad],
        ]
    );
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_drops_bad_frames_per_connection() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;
    let path = guard.sh.bridge_socket().unwrap().to_path_buf();

    // Invalid frame lengths close connection before payload read
    for header in [u32::MAX, 0] {
        let mut raw = UnixStream::connect(&path).expect("raw connect");
        raw.write_all(&header.to_be_bytes()).expect("write header");
        let mut buf = [0u8; 1];
        assert_eq!(
            raw.read(&mut buf).expect("read after bad frame"),
            0,
            "frame header {header} did not close the connection"
        );
    }
    // Abrupt close mid-frame
    {
        let mut raw = UnixStream::connect(&path).expect("raw connect");
        raw.write_all(&64u32.to_be_bytes()).expect("write header");
        raw.write_all(&[0x02]).expect("write op");
    }

    // The healthy connection never noticed
    assert_eq!(bridge.replay_lsn().await.expect("still serving"), 0);
    use std::sync::atomic::Ordering;
    assert_eq!(bridge.stats.reconnects.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_domains_resolve_across_catalog_paths_and_copy() {
    if !pg_available() {
        return;
    }
    use walshadow::datum::{Datum, DatumRef};
    use walshadow::decode::heap_decoder::{missing_defaults_equivalent, resolve};
    use walshadow::schema::{INT4OID, JSONBOID, TEXTOID, TIMESTAMPOID};

    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = Arc::new(dial(&guard.sh).await);
    let mut cat = open_catalog(&guard.sh, bridge).await;
    let (_, mut mirror) = open_mirror_catalog(&guard.sh, &tmp.path().join("moving.sock")).await;
    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute(
            "CREATE SCHEMA app;
         CREATE DOMAIN app.counter AS int;
         CREATE DOMAIN app.money AS numeric(10,2);
         CREATE DOMAIN app.cents AS app.money CHECK (VALUE >= 0);
         CREATE DOMAIN app.moment AS timestamp(3);
         CREATE DOMAIN app._int4 AS text;
         CREATE DOMAIN app.document AS jsonb;
         CREATE DOMAIN app.numbers AS int[];
         CREATE TABLE app.domains (
             id app.counter PRIMARY KEY, amount app.cents, at app.moment,
             label app._int4, doc app.document, nums app.numbers, gone app.counter);
         INSERT INTO app.domains VALUES
             (1, 12.34, '2024-01-02 03:04:05.678', 'hello', '{\"k\": 1}', '{1,NULL,3}', 9);
         ALTER TABLE app.domains DROP COLUMN gone;
         ALTER TABLE app.domains ADD COLUMN counter app.counter DEFAULT 7;
         ALTER TABLE app.domains ADD COLUMN counts app.counter[];
         UPDATE app.domains SET counts = '{4,NULL}';",
        )
        .await
        .unwrap();
    let oid = oid_of(&setup, "app.domains").await;
    let (_, committed) = cat.fetch_descriptors_batch(&[oid]).await.unwrap();
    let (_, stated) = mirror.fetch_descriptors_batch(&[oid]).await.unwrap();
    let pinned = cat
        .fetch_overlay_descriptors(&[oid], 0, &ParkedAt::assume_for_test(0))
        .await
        .unwrap();
    assert_eq!(committed, stated);
    assert_eq!(committed, pinned);
    let desc = &committed[0];
    let expected = [
        (INT4OID, "int4", -1, "Int32"),
        (
            NUMERICOID,
            "numeric",
            (10 << 16) + 2 + 4,
            "Nullable(Decimal(10, 2))",
        ),
        (
            TIMESTAMPOID,
            "timestamp",
            3,
            "Nullable(DateTime64(3, 'UTC'))",
        ),
        (TEXTOID, "text", -1, "Nullable(String)"),
        (JSONBOID, "jsonb", -1, "Nullable(String)"),
        (1007, "_int4", -1, "Array(Nullable(Int32))"),
    ];
    for (attr, (oid, name, typmod, ch_type)) in desc.attributes.iter().zip(expected) {
        assert_eq!(
            (attr.type_oid, attr.type_name.as_str(), attr.typmod),
            (oid, name, typmod)
        );
        assert_eq!(
            walshadow::type_bridge::map(attr, attr.attnum == 1, false).ch_type,
            ch_type
        );
    }
    assert!(desc.attributes[6].dropped);
    let counts = &desc.attributes[8];
    assert_eq!(
        (counts.type_name.as_str(), counts.typmod),
        ("_counter", -1),
        "array of domain keeps its type"
    );
    let counter: u32 = setup
        .query_one("SELECT 'app.counter'::regtype::oid", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        counts.domain_elem,
        Some(walshadow::schema::DomainElem {
            oid: counter,
            base_oid: INT4OID,
            base_typmod: -1,
            base_name: "int4".into(),
        })
    );
    assert_eq!(
        walshadow::type_bridge::map(counts, false, false).ch_type,
        "Array(Nullable(Int32))"
    );
    let int4 = |v: i32| Some(Datum::fixed(&v.to_le_bytes()));
    assert_eq!(resolve(&desc.attributes[7], DatumRef::Missing), int4(7));
    assert_eq!(
        walshadow::type_bridge::map(&desc.attributes[7], false, false)
            .default_sql
            .as_deref(),
        Some("7")
    );

    let types = walshadow::pg::type_rows(&setup.query(walshadow::pg::TYPE_SQL, &[]).await.unwrap());
    let sql_attrs = setup.query(walshadow::pg::ATTR_SQL, &[&oid]).await.unwrap();
    for (row, attr) in sql_attrs.iter().zip(&desc.attributes) {
        let mut sql_attr = walshadow::pg::RawAttr::from_row(row).build(&types).unwrap();
        assert!(missing_defaults_equivalent(&sql_attr, attr));
        sql_attr.missing_default = attr.missing_default.clone();
        assert_eq!(&sql_attr, attr);
    }

    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    assert_eq!(
        walshadow::copy_backfill::copy_rows_into(
            &setup,
            desc,
            42,
            &tx,
            &walshadow::emit::stats::EmitterStats::default(),
            walshadow::copy_backfill::BlockRange {
                start: 0,
                end: None
            },
        )
        .await
        .unwrap(),
        1
    );
    let rows = rx.recv().await.unwrap();
    let values = rows[0].cells(desc).unwrap();
    assert_eq!(values[0], int4(1));
    assert!(matches!(&values[1], Some(Datum::Varlena(_))));
    assert!(matches!(&values[2], Some(Datum::Fixed(_))));
    assert_eq!(values[3], Some(Datum::Varlena(b"hello".to_vec())));
    assert_eq!(values[4], Some(Datum::Text(b"{\"k\": 1}".to_vec())));
    assert!(matches!(&values[5], Some(Datum::Varlena(_))));
    assert_eq!(values[6], Some(Datum::Null));
    assert_eq!(values[7], int4(7));
    assert!(matches!(&values[8], Some(Datum::Send(_))));
}

/// Three row sources — the mirroring statement, `SCAN` at top xid 0, and
/// `SCAN` under a transaction that wrote nothing — must build the same
/// `RelDescriptor`; overlay then tracks open transaction, and the statement
/// stays on the committed shape. Boundary is 0 throughout because this cluster
/// is not a standby.
#[tokio::test(flavor = "current_thread")]
async fn bridge_overlay_descriptors_track_open_ddl() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = Arc::new(dial(&guard.sh).await);
    let mut cat = open_catalog(&guard.sh, bridge).await;
    let (_stand_in, mut mirror) =
        open_mirror_catalog(&guard.sh, &tmp.path().join("moving.sock")).await;

    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute(
            "CREATE SCHEMA app;
             CREATE TABLE app.t (id int PRIMARY KEY, a text);
             -- committed attmissingval and a dropped slot, which both sources
             -- must render the same way
             CREATE TABLE app.m (id int, gone text);
             ALTER TABLE app.m ADD COLUMN v numeric[] DEFAULT '{1.5}';
             ALTER TABLE app.m ADD COLUMN at timestamp DEFAULT '2024-01-02 03:04:05';
             ALTER TABLE app.m ADD COLUMN ok bool DEFAULT 'yes';
             ALTER TABLE app.m DROP COLUMN gone;
             CREATE TABLE app.p (id int, r int) PARTITION BY LIST (r);
             CREATE TABLE app.p1 PARTITION OF app.p FOR VALUES IN (1) PARTITION BY LIST (id);
             CREATE TABLE app.p11 PARTITION OF app.p1 FOR VALUES IN (1);",
        )
        .await
        .expect("committed setup");
    let oid_t = oid_of(&setup, "app.t").await;

    let (_, committed) = cat
        .fetch_descriptors_batch(&[oid_t])
        .await
        .expect("committed batch");
    let (_, stated) = mirror
        .fetch_descriptors_batch(&[oid_t])
        .await
        .expect("mirroring statement");
    assert_eq!(stated, committed, "statement diverged from the worker");
    let oid_leaf = oid_of(&setup, "app.p11").await;
    let (_, leaf) = mirror
        .fetch_descriptors_batch(&[oid_leaf])
        .await
        .expect("mirrored partition");
    assert_eq!(
        leaf,
        cat.fetch_descriptors_batch(&[oid_leaf]).await.unwrap().1
    );
    let chain: Vec<&str> = leaf[0]
        .ancestors
        .iter()
        .map(|a| &*a.rel_name.name)
        .collect();
    assert_eq!(chain, ["p1", "p"]);
    assert_eq!(mirror.stats().mirror_fetches, 2);
    let sorted = |(_, mut descs): (u64, Vec<walshadow::schema::RelDescriptor>)| {
        descs.sort_by_key(|d| d.oid);
        descs
    };
    assert_eq!(
        mirror.fetch_all_descriptors().await.map(sorted).unwrap(),
        cat.fetch_all_descriptors().await.map(sorted).unwrap(),
        "statement and worker disagree on the eligible set",
    );

    // An xid that wrote nothing sees only committed rows
    let idle = connect_sql(&guard.sh).await;
    idle.batch_execute("BEGIN").await.expect("begin idle");
    let idle_xid = top_xid(&idle).await;
    let overlay = cat
        .fetch_overlay_descriptors(&[oid_t], idle_xid, &ParkedAt::assume_for_test(0))
        .await
        .expect("overlay batch");
    assert_eq!(
        overlay, committed,
        "overlay diverged from the committed read"
    );
    idle.batch_execute("ROLLBACK").await.expect("rollback idle");

    // Transaction under test. Its schema and domain are invisible to the
    // committed name reads, so both fall through to a whole-catalog overlay
    let ddl = connect_sql(&guard.sh).await;
    ddl.batch_execute(
        "BEGIN;
         ALTER TABLE app.t ADD COLUMN c int DEFAULT 7;
         CREATE SCHEMA fresh;
         CREATE DOMAIN fresh.money AS numeric(10,2);
         CREATE DOMAIN fresh.cents AS fresh.money;
         CREATE TABLE fresh.u (id int PRIMARY KEY, amount fresh.cents, amounts fresh.cents[]);",
    )
    .await
    .expect("open ddl");
    let xid = top_xid(&ddl).await;
    let oid_u = oid_of(&ddl, "fresh.u").await;

    let mut descs = cat
        .fetch_overlay_descriptors(&[oid_t, oid_u], xid, &ParkedAt::assume_for_test(0))
        .await
        .expect("overlay under open ddl");
    descs.sort_by_key(|d| d.oid);
    let (t, u) = match descs.as_slice() {
        [t, u] if t.oid == oid_t => (t, u),
        other => panic!("{other:#?}"),
    };

    let cols: Vec<&str> = t.attributes.iter().map(|a| a.name.as_str()).collect();
    assert_eq!(cols, ["id", "a", "c"]);
    assert_eq!(
        walshadow::heap_decoder::resolve(&t.attributes[2], DatumRef::Missing),
        Some(build::int4(7))
    );
    assert_eq!(t.attributes[2].type_name, "int4");
    // Unchanged by the ALTER, so still the committed values
    assert_eq!(t.rfn, committed[0].rfn);
    assert_eq!(t.replident, committed[0].replident);
    assert_eq!(t.rel_name.to_string(), "app.t");

    assert_eq!(u.rel_name.to_string(), "fresh.u", "in-xact schema name");
    assert_eq!(
        u.attributes[1].type_name, "numeric",
        "in-xact domain base type: {:#?}",
        u.attributes
    );
    assert_eq!(u.attributes[1].type_oid, NUMERICOID);
    assert_eq!(u.attributes[1].typmod, (10 << 16) + 2 + 4);
    let elem = u.attributes[2].domain_elem.as_ref().unwrap();
    assert_eq!(
        (elem.base_oid, elem.base_typmod),
        (NUMERICOID, (10 << 16) + 2 + 4),
        "in-xact array of in-xact domain"
    );
    assert_eq!(
        u.replident,
        ReplIdent::Default {
            pk_attnums: Some(vec![1]),
        }
    );
    assert_ne!(u.rfn.rel_node, 0, "created in-xact but its storage exists");
    assert_eq!(u.rfn.spc_node, committed[0].rfn.spc_node);
    assert_eq!(u.rfn.db_node, committed[0].rfn.db_node);

    // An MVCC snapshot reaches none of it: the added column, the new relation,
    // and the schema and type the same transaction created
    let (_, stated) = mirror
        .fetch_descriptors_batch(&[oid_t, oid_u])
        .await
        .expect("statement under open ddl");
    assert_eq!(stated, committed, "statement saw uncommitted rows");

    // Replay off the asserted boundary is the caller's whole basis for reading
    // uncommitted rows, so it fails rather than answering
    let err = cat
        .fetch_overlay_descriptors(&[oid_t], xid, &ParkedAt::assume_for_test(0x1000))
        .await
        .unwrap_err();
    assert!(
        matches!(
            &err,
            CatalogError::Bridge(BridgeError::ReplayMismatch { .. })
        ),
        "{err}"
    );

    ddl.batch_execute("ROLLBACK").await.expect("undo");
    let after = cat
        .fetch_overlay_descriptors(&[oid_t, oid_u], xid, &ParkedAt::assume_for_test(0))
        .await
        .expect("overlay after rollback");
    assert_eq!(after, committed, "aborted tree still visible");
}

fn read_frame(sock: &mut UnixStream) -> Vec<u8> {
    let mut hdr = [0u8; 4];
    sock.read_exact(&mut hdr).expect("frame header");
    let mut body = vec![0u8; u32::from_be_bytes(hdr) as usize];
    sock.read_exact(&mut body).expect("frame body");
    body
}

/// Error status, `u32` length, message, nothing else: the whole frame
fn parse_error_frame(body: &[u8]) -> String {
    assert_eq!(body[0], 1, "status byte: {body:?}");
    let mlen = u32::from_be_bytes(body[1..5].try_into().unwrap()) as usize;
    assert_eq!(body.len(), 5 + mlen, "frame not exactly consumed: {body:?}");
    String::from_utf8(body[5..].to_vec()).expect("utf8 message")
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_error_frames_stay_parseable() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;
    let path = guard.sh.bridge_socket().unwrap().to_path_buf();
    let mut raw = UnixStream::connect(&path).expect("raw connect");

    // Unknown opcode: one well-formed error frame, not a status byte
    // overwritten by the frame-length backfill
    raw.write_all(&1u32.to_be_bytes()).expect("write header");
    raw.write_all(&[0xee]).expect("write op");
    let msg = parse_error_frame(&read_frame(&mut raw));
    assert!(msg.contains("opcode"), "{msg}");

    // Trailing request bytes mean the peer framed a different request
    let mut hello = 1u32.to_be_bytes().to_vec();
    hello.push(0x01);
    raw.write_all(&hello).expect("write hello");
    let body = read_frame(&mut raw);
    assert_eq!(body[0], 0, "clean hello answers ok: {body:?}");
    let mut oversized = hello.clone();
    oversized[3] += 2; // frame length now counts the junk
    oversized.extend_from_slice(&[0xba, 0xad]);
    raw.write_all(&oversized).expect("write hello with junk");
    parse_error_frame(&read_frame(&mut raw));

    // Same connection serves the next request
    raw.write_all(&1u32.to_be_bytes()).expect("write header");
    raw.write_all(&[0x04]).expect("write replay_lsn");
    let body = read_frame(&mut raw);
    assert_eq!(body[0], 0, "{body:?}");
    assert_eq!(body.len(), 10);

    assert_eq!(bridge.replay_lsn().await.expect("still serving"), 0);
}

/// `FETCH_TOAST` request validation, reached by hand because the typed client
/// refuses these before the socket sees them
#[tokio::test(flavor = "current_thread")]
async fn bridge_fetch_toast_refuses_malformed_frames() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::reserve_port());
    // Worker creates the socket after postmaster start; dial waits for it
    let _bridge = dial(&guard.sh).await;
    let path = guard.sh.bridge_socket().unwrap().to_path_buf();
    let mut raw = UnixStream::connect(&path).expect("raw connect");

    // `[op][min_replay_lsn:u64][toast_relid:u32][nvalues:u32]`
    // then `[value_id:u32][size:u32][offset:u32][len:u32]` per range
    let frame = |nvalues: u32, values: &[[u32; 4]]| {
        let mut body = vec![0x05u8];
        body.extend_from_slice(&0u64.to_be_bytes());
        body.extend_from_slice(&1u32.to_be_bytes());
        body.extend_from_slice(&nvalues.to_be_bytes());
        for field in values.iter().flatten() {
            body.extend_from_slice(&field.to_be_bytes());
        }
        let mut out = (body.len() as u32).to_be_bytes().to_vec();
        out.extend_from_slice(&body);
        out
    };

    for (nvalues, values, want) in [
        (0u32, &[][..], "want 1.."),
        (
            walshadow::bridge::MAX_FETCH_VALUES as u32 + 1,
            &[][..],
            "want 1..",
        ),
        // Declared sizes over the response cap are refused before any read
        (
            2,
            &[
                [1, u32::MAX / 2, 0, u32::MAX / 2],
                [2, u32::MAX / 2, 0, u32::MAX / 2],
            ][..],
            "over the",
        ),
        (1, &[[1, 8, 4, 5]][..], "bytes 4+5 from a 8 byte value"),
        (1, &[[1, 8, 9, 0]][..], "bytes 9+0"),
        (1, &[[1, 8, 3, 0]][..], "bytes 3+0"),
    ] {
        raw.write_all(&frame(nvalues, values)).expect("write");
        let msg = parse_error_frame(&read_frame(&mut raw));
        assert!(msg.contains(want), "n {nvalues}: {msg}");
    }

    // The connection still serves after each refusal
    raw.write_all(&1u32.to_be_bytes()).expect("write header");
    raw.write_all(&[0x04]).expect("write replay_lsn");
    assert_eq!(read_frame(&mut raw)[0], 0);
}

/// Worker stand-in that relays to `upstream` and reports every scan's replay
/// position as having moved inside it. A scan the caller pinned gets no rows,
/// as its boundary is not one the real worker ever sat at. Real movement wants
/// a live standby mid-stream; the daemon-side branch is the same either way.
fn spawn_moving_worker(listener: tokio::net::UnixListener, upstream: PathBuf) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    task_scope::detach(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let mut up = tokio::net::UnixStream::connect(&upstream)
                .await
                .expect("dial upstream worker");
            loop {
                let mut hdr = [0u8; 4];
                if sock.read_exact(&mut hdr).await.is_err() {
                    break;
                }
                let mut req = vec![0u8; u32::from_be_bytes(hdr) as usize];
                if sock.read_exact(&mut req).await.is_err() {
                    break;
                }
                let scan = req.first() == Some(&0x03);
                let body = if scan && req.get(6..14).is_some_and(|b| b != [0; 8]) {
                    // No rows, and the two positions disagree
                    let mut body = vec![0u8];
                    body.extend_from_slice(&0x1000u64.to_be_bytes());
                    body.extend_from_slice(&0x2000u64.to_be_bytes());
                    for _ in 0..3 {
                        body.extend_from_slice(&0u32.to_be_bytes());
                    }
                    body.extend_from_slice(&(Catalog::Class.ncols() as u16).to_be_bytes());
                    body
                } else {
                    up.write_all(&hdr).await.expect("relay header");
                    up.write_all(&req).await.expect("relay request");
                    up.read_exact(&mut hdr).await.expect("relay answer header");
                    let mut body = vec![0u8; u32::from_be_bytes(hdr) as usize];
                    up.read_exact(&mut body).await.expect("relay answer");
                    if scan && body.first() == Some(&0) {
                        body[1..9].copy_from_slice(&0x1000u64.to_be_bytes());
                        body[9..17].copy_from_slice(&0x2000u64.to_be_bytes());
                    }
                    body
                };
                let mut frame = (body.len() as u32).to_be_bytes().to_vec();
                frame.extend_from_slice(&body);
                if sock.write_all(&frame).await.is_err() {
                    break;
                }
            }
        }
    });
}

/// Mock standby worker for value reads
///
/// `REPLAY_LSN` returns `lsn`, `FETCH_TOAST` returns one assembled value
fn spawn_toast_worker(
    listener: tokio::net::UnixListener,
    lsn: Arc<std::sync::atomic::AtomicU64>,
) -> tokio_util::task::AbortOnDropHandle<()> {
    use std::sync::atomic::Ordering;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    task_scope::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            loop {
                let mut hdr = [0u8; 4];
                if sock.read_exact(&mut hdr).await.is_err() {
                    break;
                }
                let mut req = vec![0u8; u32::from_be_bytes(hdr) as usize];
                if sock.read_exact(&mut req).await.is_err() {
                    break;
                }
                let mut body = vec![0u8];
                match req.first() {
                    Some(&0x01) => {
                        body.extend_from_slice(&PROTO_VERSION.to_be_bytes());
                        body.extend_from_slice(&PROJECTION_VERSION.to_be_bytes());
                        body.extend_from_slice(&170_000u32.to_be_bytes());
                        body.push(1);
                        body.extend_from_slice(&16_384u32.to_be_bytes());
                    }
                    Some(&0x04) => {
                        body.extend_from_slice(&lsn.load(Ordering::Relaxed).to_be_bytes());
                        body.push(0);
                    }
                    // Refuse a floor above replay, as `ws_handle_fetch_toast` does
                    _ if u64::from_be_bytes(req[1..9].try_into().unwrap())
                        > lsn.load(Ordering::Relaxed) =>
                    {
                        body = vec![1];
                        body.extend_from_slice(&5u32.to_be_bytes());
                        body.extend_from_slice(b"below");
                    }
                    _ => {
                        body.extend_from_slice(&1u32.to_be_bytes());
                        body.push(0);
                        // Frozen chunks, so no ceiling ever rejects this value
                        body.extend_from_slice(&0u32.to_be_bytes());
                        body.extend_from_slice(&4u32.to_be_bytes());
                        body.extend_from_slice(b"body");
                    }
                }
                let mut frame = (body.len() as u32).to_be_bytes().to_vec();
                frame.extend_from_slice(&body);
                if sock.write_all(&frame).await.is_err() {
                    break;
                }
            }
        }
    })
}

/// Keep value read pending while supervisor restarts worker
#[tokio::test(flavor = "current_thread")]
async fn shadow_store_read_survives_worker_restart() {
    use std::sync::atomic::{AtomicU64, Ordering};
    use walshadow::toast::ChunkStore;
    use walshadow::toast::fetched::FetchedValue;
    use walshadow::toast::shadow_store::ShadowToastStore;

    let tmp = tempfile::tempdir().unwrap();
    let sock = tmp.path().join("toast.sock");
    let lsn = Arc::new(AtomicU64::new(0x1000));
    let worker = spawn_toast_worker(
        tokio::net::UnixListener::bind(&sock).expect("bind stand-in"),
        lsn.clone(),
    );
    let bridge = Arc::new(
        walshadow::bridge::connect_with_budget(&sock, 1, Duration::from_secs(5))
            .await
            .expect("stand-in bridge")
            .with_restart_wait(Duration::from_secs(1)),
    );
    let store = Arc::new(
        ShadowToastStore::new(bridge.clone()).with_replay_wait_max(Duration::from_secs(5)),
    );
    let read = task_scope::spawn({
        let store = store.clone();
        async move { store.fetch_many(0, 16500, &[(7, 4)], 0x2000).await }
    });

    // Polls see 0x1000, then worker stops accepting connections
    tokio::time::sleep(Duration::from_millis(100)).await;
    worker.abort();
    let _ = worker.await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!read.is_finished(), "read must hold while shadow is down");

    // Restart worker after replay passes required record
    fs::remove_file(&sock).unwrap();
    lsn.store(0x3000, Ordering::Relaxed);
    let worker = spawn_toast_worker(
        tokio::net::UnixListener::bind(&sock).expect("rebind stand-in"),
        lsn.clone(),
    );
    let got = read.await.unwrap().expect("read holds through the restart");
    assert_eq!(got, vec![FetchedValue::Assembled(b"body".to_vec())]);
    assert!(bridge.stats.reconnects.load(Ordering::Relaxed) >= 1);
    worker.abort();

    // A shadow that stays down exhausts the same budget
    worker.await.ok();
    let store = ShadowToastStore::new(bridge).with_replay_wait_max(Duration::from_millis(300));
    let err = store
        .fetch_many(0, 16500, &[(7, 4)], 0x4000)
        .await
        .expect_err("no worker ever answers");
    assert!(err.to_string().contains("unreachable"), "{err}");
}

/// 8. Replay movement sends a committed read to the mirroring statement and
/// fails an overlay read outright.
#[tokio::test(flavor = "current_thread")]
async fn bridge_committed_read_falls_back_when_replay_moves() {
    use std::sync::atomic::Ordering;

    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute("CREATE TABLE t (id int PRIMARY KEY, a text)")
        .await
        .expect("setup");
    let oid_t = oid_of(&setup, "public.t").await;

    let (bridge, mut cat) = open_mirror_catalog(&guard.sh, &tmp.path().join("moving.sock")).await;

    // No sequence of scans answers for one position once replay moves, and
    // the statement's one snapshot always can
    let (_, descs) = cat
        .fetch_descriptors_batch(&[oid_t])
        .await
        .expect("committed read after the pin broke");
    assert_eq!(bridge.stats.scan_replay_moved.load(Ordering::Relaxed), 1);
    assert_eq!(cat.stats().mirror_fetches, 1);
    let (_, scanned) = open_catalog(&guard.sh, Arc::new(dial(&guard.sh).await))
        .await
        .fetch_descriptors_batch(&[oid_t])
        .await
        .expect("worker at a position that holds still");
    assert_eq!(descs, scanned, "fallback built a different descriptor");

    // The caller holds the boundary an overlay read is about, so nothing else
    // can serve that question
    let err = cat
        .fetch_overlay_descriptors(&[oid_t], 700, &ParkedAt::assume_for_test(0x1000))
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            CatalogError::Bridge(BridgeError::ReplayMismatch { .. })
        ),
        "{err:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn bridge_native_hstore_expander_requires_extension_membership() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let sql = connect_sql(&guard.sh).await;
    sql.batch_execute(
        "CREATE EXTENSION hstore;
         CREATE SCHEMA decoy;
         CREATE FUNCTION decoy.hstore_to_matrix(hstore) RETURNS text[]
             LANGUAGE sql AS $$ SELECT ARRAY[['wrong', 'value']] $$;
         CREATE FUNCTION decoy.hstore_to_matrix(int) RETURNS text[]
             LANGUAGE sql AS $$ SELECT ARRAY[['wrong', 'overload']] $$;
         CREATE FUNCTION decoy.hstore_to_matrix(hstore, int) RETURNS text[]
             LANGUAGE sql AS $$ SELECT ARRAY[['wrong', 'arity']] $$;",
    )
    .await
    .unwrap();
    let oid = oid_of_type(&sql, "hstore").await;
    let bridge = Arc::new(dial(&guard.sh).await);
    let oracle = Oracle::new(bridge.clone());
    let mut buf = OracleColumnBuf::new(
        oid,
        -1,
        TypeAst::parse(
            "Map(String, Nullable(String))",
            Allocator::global(&mimalloc::MiMalloc),
        )
        .unwrap()
        .view(),
    );
    buf.push(OracleCell::TextInput(br#""a"=>"one", "b"=>NULL"#.to_vec()));
    buf.push(OracleCell::Default);
    let columns = [OracleRequestColumn {
        ordinal: 0,
        name: "h",
        target_type: "Map(String, Nullable(String))",
        buf: &buf,
    }];
    for attached in [true, false, true] {
        if !attached {
            sql.batch_execute("ALTER EXTENSION hstore DROP FUNCTION hstore_to_matrix(hstore)")
                .await
                .unwrap();
        }
        let result = oracle
            .encode_batch(
                Oracle::ANY_DATABASE,
                &columns,
                2,
                clickhouse_c::Allocator::global(&mimalloc::MiMalloc),
            )
            .await;
        if attached {
            let block = result.unwrap();
            let map = block.column(0).unwrap();
            assert_eq!(map.array_offsets().unwrap(), [2, 2]);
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
        } else {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("cannot encode"), "{err}");
            assert!(!err.retryable());
            sql.batch_execute("ALTER EXTENSION hstore ADD FUNCTION hstore_to_matrix(hstore)")
                .await
                .unwrap();
        }
    }
    assert_eq!(
        bridge
            .stats
            .reconnects
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
}

/// A key-share lock does not conflict with a non-key update, so both end up
/// in one multixact on the superseded `pg_class` row. The overlay has to read
/// the update xid out of it; taking the raw xmax would leave the row visible
/// and answer two `pg_class` rows for one relation
#[tokio::test(flavor = "current_thread")]
async fn bridge_scans_multixact_catalog_rows() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;

    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute("CREATE TABLE t (id int PRIMARY KEY, a text)")
        .await
        .expect("committed setup");
    let oid_t = oid_of(&setup, "t").await;

    let locker = connect_sql(&guard.sh).await;
    locker
        .batch_execute(&format!(
            "BEGIN; SELECT relname FROM pg_class WHERE oid = {oid_t} FOR KEY SHARE"
        ))
        .await
        .expect("key share on the class row");

    let ddl = connect_sql(&guard.sh).await;
    ddl.batch_execute("BEGIN").await.expect("open ddl");
    let xid = top_xid(&ddl).await;

    // A lock is all of xmax so far, and a lock supersedes nothing
    let locked = bridge
        .scan(Catalog::Class, xid, &[oid_t])
        .await
        .expect("scan a locked class row")
        .parse::<ClassRow>()
        .expect("class rows");
    assert_eq!(locked.len(), 1, "{locked:#?}");

    ddl.batch_execute("ALTER TABLE t ADD COLUMN c int")
        .await
        .expect("ddl under the lock");

    let class = bridge
        .scan(Catalog::Class, xid, &[oid_t])
        .await
        .expect("scan pg_class")
        .parse::<ClassRow>()
        .expect("class rows");
    assert_eq!(class.len(), 1, "{class:#?}");
    assert_eq!(class[0].relname, "t");
    assert_eq!(class[0].oid, oid_t);

    // The locker's own transaction never wrote, so nothing it holds is a
    // writer the scan had to resolve
    let attrs = bridge
        .scan(Catalog::Attribute, xid, &[oid_t])
        .await
        .expect("scan pg_attribute")
        .parse::<AttributeRow>()
        .expect("attribute rows");
    let cols: Vec<&str> = attrs.iter().map(|a| a.attname.as_str()).collect();
    assert_eq!(cols, ["id", "a", "c"]);
}

/// An aborted DDL leaves its catalog rows on the page until vacuum. The first
/// read after the abort hint-bits them dead, and the scan has to skip them on
/// that alone, without asking the commit log again
#[tokio::test(flavor = "current_thread")]
async fn bridge_scan_skips_aborted_ddl_debris() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;

    let sql = connect_sql(&guard.sh).await;
    sql.batch_execute("BEGIN; CREATE TABLE gone (id int); ROLLBACK")
        .await
        .expect("aborted ddl");
    // Any ordinary read over the debris is what writes the hint bit
    sql.batch_execute("SELECT count(*) FROM pg_class")
        .await
        .expect("read pg_class");

    // No transaction of ours, so the committed view, and the whole catalog
    let scan = bridge
        .scan(Catalog::Class, 0, &[])
        .await
        .expect("scan pg_class");
    let rows = scan.parse::<ClassRow>().expect("class rows");
    assert!(
        !rows.iter().any(|r| r.relname == "gone"),
        "answered a rolled back relation"
    );
    // Debris the scan read past, so the skip was the predicate's
    assert!(scan.scanned > rows.len() as u32, "{scan:#?}");
}

/// An in-progress writer that resolves to somebody else's top transaction is
/// not in our tree. Its rows are neither ours to answer nor a reason to fail
/// the read: the parentage is known, it just roots elsewhere
#[tokio::test(flavor = "current_thread")]
async fn bridge_scan_skips_another_subtransactions_rows() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;

    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute("CREATE TABLE t (id int)")
        .await
        .expect("committed setup");
    let oid_t = oid_of(&setup, "t").await;

    // A savepoint is what gives the write its own xid under a parent
    let other = connect_sql(&guard.sh).await;
    other
        .batch_execute("BEGIN; SAVEPOINT s; ALTER TABLE t ADD COLUMN c int")
        .await
        .expect("open subtransaction ddl");

    let reader = connect_sql(&guard.sh).await;
    reader.batch_execute("BEGIN").await.expect("open reader");
    let xid = top_xid(&reader).await;

    let scan = bridge
        .scan(Catalog::Attribute, xid, &[oid_t])
        .await
        .expect("scan pg_attribute");
    assert!(scan.subtrans_mismatch > 0, "{scan:#?}");
    let attrs = scan.parse::<AttributeRow>().expect("attribute rows");
    let cols: Vec<&str> = attrs.iter().map(|a| a.attname.as_str()).collect();
    assert_eq!(cols, ["id"], "answered a column of another tree");
}

/// `walshadow.bridge_workers = 4` registers four workers on
/// `socket_path`, `socket_path.1`, `.2`, `.3`. Pooling them is what stops
/// oracle throughput being one backend's conversion rate.
///
/// Asserts routing, not rate: four in-flight `ENCODE_NATIVE`s over four
/// sockets each get their own answer back. The pooled-vs-single throughput
/// ratio is hardware-bound (cores cap it) so it is measured by the perf
/// workload, never asserted here, see
/// [`plans/performance.md`](../plans/performance.md)
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn bridge_worker_pool_serves_concurrent_requests() {
    if !pg_available() {
        return;
    }
    const WORKERS: usize = 4;
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg_with_workers(&tmp, ports::PG_SHADOW_PORT, WORKERS);
    let path = guard.sh.bridge_socket().expect("bridge configured");

    let pooled = Arc::new(
        walshadow::bridge::connect_with_budget(path, WORKERS, Duration::from_secs(30))
            .await
            .expect("pooled bridge connect"),
    );
    // Same shadow, one socket: a budget below the worker count is honoured
    let single = Arc::new(
        walshadow::bridge::connect_with_budget(path, 1, Duration::from_secs(30))
            .await
            .expect("single bridge connect"),
    );
    assert_eq!(pooled.pool_size(), WORKERS, "one socket per worker");
    assert_eq!(single.pool_size(), 1);
    // Every slot dialled its own HELLO; a mismatch would have failed connect
    assert_eq!(pooled.info(), single.info());

    // Wide enough that requests are still overlapping when the last one is
    // dispatched, which is the state a shared slot would have to serialize
    const ROWS: usize = 10_000;
    let cells = Arc::new({
        let mut b = OracleColumnBuf::string(NUMERICOID, -1);
        for _ in 0..ROWS {
            b.push(OracleCell::DiskRaw(numeric_42()));
        }
        b
    });

    /// One `ENCODE_NATIVE` per task, all in flight at once
    async fn race(bridge: &Arc<Bridge>, cells: &Arc<OracleColumnBuf>, tasks: usize) {
        let mut set = Vec::new();
        for _ in 0..tasks {
            let bridge = bridge.clone();
            let cells = cells.clone();
            set.push(task_scope::spawn(async move {
                let columns = [OracleRequestColumn {
                    ordinal: 0,
                    name: "c0",
                    target_type: "String",
                    buf: &cells,
                }];
                Oracle::new(bridge)
                    .encode_batch(
                        Oracle::ANY_DATABASE,
                        &columns,
                        cells.cells().len(),
                        clickhouse_c::Allocator::global(&mimalloc::MiMalloc),
                    )
                    .await
                    .expect("oracle answers")
                    .column(0)
                    .and_then(|c| c.string())
                    .expect("string column")
                    .0
                    .len()
            }));
        }
        for h in set {
            assert_eq!(h.await.unwrap(), ROWS, "one offset per row");
        }
    }

    race(&pooled, &cells, WORKERS).await;
    // One socket carrying the same concurrency answers every caller too
    race(&single, &cells, WORKERS).await;

    // Pool width is operator-visible
    assert_eq!(
        pooled
            .stats
            .pool_size
            .load(std::sync::atomic::Ordering::Relaxed),
        WORKERS as u64,
    );
    // Catalog reads stayed on worker 0 whatever the pool width
    pooled
        .scan(Catalog::Namespace, 0, &[])
        .await
        .expect("scan pinned to slot 0 still answers");
}

/// Reading a catalog without its lock is licensed only while replay sits at
/// the position the caller named. When the worker's own sample says replay is
/// elsewhere, that license is void, and a lock it cannot take is a refusal:
/// waiting on it is what would deadlock against the caller's withheld WAL
#[tokio::test(flavor = "current_thread")]
async fn bridge_scan_refuses_a_locked_catalog_off_the_named_boundary() {
    if !pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_pg(&tmp, ports::PG_SHADOW_PORT);
    let bridge = dial(&guard.sh).await;

    let setup = connect_sql(&guard.sh).await;
    setup
        .batch_execute("CREATE TABLE t (id int)")
        .await
        .expect("committed setup");
    let oid_t = oid_of(&setup, "t").await;

    // Not in recovery, so the worker samples replay at 0 and any boundary the
    // caller names is one replay is not at
    assert_eq!(bridge.replay_lsn().await.expect("replay_lsn"), 0);
    const NAMED: u64 = 0x1000;

    let holder = connect_sql(&guard.sh).await;
    holder
        .batch_execute("BEGIN; LOCK TABLE pg_catalog.pg_attribute IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("hold catalog lock");

    let err = bridge
        .scan_at(Catalog::Attribute, 0, &[oid_t], NAMED)
        .await
        .expect_err("answered a catalog it could neither lock nor read");
    let BridgeError::Remote(msg) = &err else {
        panic!("{err:?}");
    };
    assert!(
        msg.contains("is locked and replay is not at the position"),
        "{msg}"
    );

    // Refusal, not a broken connection: the same catalog reads back over the
    // same socket once the lock is gone
    holder.batch_execute("ROLLBACK").await.expect("release");
    let scan = bridge
        .scan(Catalog::Attribute, 0, &[oid_t])
        .await
        .expect("scan once the lock is free");
    let attrs = scan.parse::<AttributeRow>().expect("attribute rows");
    assert!(attrs.iter().any(|a| a.attname == "id"), "{attrs:#?}");
}

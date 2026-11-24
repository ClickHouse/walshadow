//! Does PostgreSQL still hand back a TOAST value after the row that referred
//! to it is gone?
//!
//! `plans/shadow_toast.md` proposes reading external values out of shadow's
//! physical TOAST heaps instead of the ClickHouse chunk mirror. The design
//! requires `HeapTupleSatisfiesToast` to ignore xmax so values remain readable
//! until physical reclamation. Tests identify which operations reclaim chunks.
//!
//! Opportunistic pruning (`heap_page_prune_opt`) can remove chunks as soon as
//! cleanup horizon passes deleting transaction, without VACUUM. Shadow does
//! not prune locally, so chunks remain until replay applies corresponding
//! `XLOG_HEAP2_PRUNE` record.
//!
//! Requires `pgext/walshadow.so` built against the `initdb` on PATH.

#[path = "common/pgext.rs"]
mod pgext;
#[path = "common/ports.rs"]
mod ports;

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use tokio_postgres::{Client, NoTls};
use walshadow::bridge::{Bridge, BridgeError};
use walshadow::pg::{Xid8, socket_conninfo};
use walshadow::shadow::{BridgeConf, Shadow, ShadowConfig};
use walshadow::toast::fetched::FetchedValue;

/// Autovacuum off throughout, so every reclamation in here is one the test
/// asked for and a Missing names the operation that caused it
fn start_pg(tmp: &tempfile::TempDir, port: u16, archive: &Path) -> pgext::Cluster {
    fs::create_dir_all(archive).unwrap();
    let pg = pgext::stage(tmp.path(), port, Duration::from_secs(30));
    pg.append_conf(&format!(
        "\n# shadow_toast_reads source\n\
         autovacuum = off\n\
         archive_mode = on\n\
         archive_command = 'cp %p {}/%f'\n\
         max_wal_senders = 4\n",
        archive.display()
    ));
    // `Shadow::start` over `Cluster::start`: it pins the walreceiver protocol
    pg.shadow().start().expect("start");
    pg
}

async fn dial(sock: &Path) -> Bridge {
    walshadow::bridge::connect_with_budget(sock, 1, Duration::from_secs(20))
        .await
        .unwrap_or_else(|e| panic!("bridge connect on {}: {e}", sock.display()))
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
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn exec(c: &Client, sql: &str) {
    c.batch_execute(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

async fn scalar(c: &Client, sql: &str) -> String {
    c.query_one(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .get::<_, Option<String>>(0)
        .unwrap_or_default()
}

/// Assign and return a fresh xid to bound later writes
async fn current_xid(c: &Client) -> u32 {
    let row = c.query_one("SELECT pg_current_xact_id()", &[]).await;
    row.expect("assign xid").get::<_, Xid8>(0).0 as u32
}

/// A toast relation is named for its parent's oid, not its own, so the name is
/// read back rather than derived from `reltoastrelid`
async fn toast_table(c: &Client, toast_relid: u32) -> String {
    let name = scalar(
        c,
        &format!("SELECT quote_ident(relname) FROM pg_class WHERE oid = {toast_relid}"),
    )
    .await;
    format!("pg_toast.{name}")
}

/// One toasted value, captured while it is live: everything a fetch needs plus
/// the plaintext to compare against
#[derive(Clone)]
struct Value {
    table: String,
    toast_relid: u32,
    value_id: u32,
    extsize: usize,
    raw: String,
}

/// `external` disables compression, so stored bytes equal the plaintext and a
/// byte comparison means something. Without it PG compresses first and stored
/// bytes are the compressed form the daemon would still have to inflate
async fn seed_value(c: &Client, name: &str, body_sql: &str, external: bool) -> Value {
    exec(c, &format!("DROP TABLE IF EXISTS {name}")).await;
    exec(
        c,
        &format!("CREATE TABLE {name} (id int primary key, body text)"),
    )
    .await;
    if external {
        exec(
            c,
            &format!("ALTER TABLE {name} ALTER body SET STORAGE EXTERNAL"),
        )
        .await;
    }
    exec(c, &format!("INSERT INTO {name} VALUES (1, {body_sql})")).await;

    let toast_relid: u32 = scalar(
        c,
        &format!("SELECT reltoastrelid::text FROM pg_class WHERE oid = '{name}'::regclass"),
    )
    .await
    .parse()
    .expect("toast relid");
    assert_ne!(toast_relid, 0, "{name} has no toast relation");

    let tt = toast_table(c, toast_relid).await;
    let row = c
        .query_one(
            &format!(
                "SELECT chunk_id::text, sum(length(chunk_data))::text, count(*)::text \
                 FROM {tt} GROUP BY chunk_id"
            ),
            &[],
        )
        .await
        .expect("exactly one value in the toast rel");
    let value_id: u32 = row.get::<_, String>(0).parse().unwrap();
    let extsize: usize = row.get::<_, String>(1).parse().unwrap();
    let chunks: usize = row.get::<_, String>(2).parse().unwrap();
    assert!(chunks > 1, "{name} value should span chunks, got {chunks}");

    let raw = scalar(c, &format!("SELECT body FROM {name} WHERE id = 1")).await;
    Value {
        table: name.into(),
        toast_relid,
        value_id,
        extsize,
        raw,
    }
}

async fn fetch(bridge: &Bridge, v: &Value) -> FetchedValue {
    bridge
        .fetch_toast(v.toast_relid, &[(v.value_id, v.extsize)], 0)
        .await
        .unwrap_or_else(|e| panic!("fetch {} value {}: {e}", v.table, v.value_id))
        .pop()
        .expect("one value asked, one answered")
        .value
}

fn describe(f: &FetchedValue, expected: usize) -> String {
    match f {
        FetchedValue::Assembled(b) => format!("Assembled {} of {expected}", b.len()),
        FetchedValue::Missing => "Missing".into(),
        FetchedValue::Mismatch { got } => format!("Mismatch got {got} of {expected}"),
        FetchedValue::Generation => "Generation".into(),
    }
}

/// Keeps the cluster-wide cleanup horizon behind the deleting transaction, so
/// `heap_page_prune_opt` cannot touch the chunks it killed. Standing in for
/// the standby property that nothing prunes locally
struct PinnedHorizon {
    client: Client,
}

impl PinnedHorizon {
    async fn hold(sh: &Shadow) -> Self {
        let client = connect_sql(sh).await;
        exec(&client, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
        exec(&client, "SELECT 1").await;
        Self { client }
    }

    async fn release(self) {
        exec(&self.client, "COMMIT").await;
    }
}

// ---------------------------------------------------------------------------
// Primary: what the visibility rule allows, and what takes it away
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_value_reads_back_byte_exact() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    let v = seed_value(&sql, "t_live", "repeat('ab', 120000)", true).await;
    match fetch(&bridge, &v).await {
        FetchedValue::Assembled(b) => {
            assert_eq!(b.len(), v.extsize, "stored length");
            assert_eq!(b, v.raw.as_bytes(), "stored bytes are the plaintext");
        }
        other => panic!("live value fetched {}", describe(&other, v.extsize)),
    }
}

/// The load-bearing case. With the horizon pinned the chunks stay on the page,
/// and `SnapshotToast` reads them despite a committed xmax
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dead_referrer_still_yields_its_value() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    let deleted = seed_value(&sql, "t_deleted", "repeat('cd', 120000)", true).await;
    let replaced = seed_value(&sql, "t_replaced", "repeat('ef', 120000)", true).await;
    let hold = PinnedHorizon::hold(pg.shadow()).await;

    exec(&sql, "DELETE FROM t_deleted WHERE id = 1").await;
    // An UPDATE externalizes a fresh value under a new id and deletes the old
    // chunks through toast_delete_datum, the same reclamation by another route
    exec(
        &sql,
        "UPDATE t_replaced SET body = repeat('gh', 120000) WHERE id = 1",
    )
    .await;

    for v in [&deleted, &replaced] {
        let got = fetch(&bridge, v).await;
        assert!(
            matches!(&got, FetchedValue::Assembled(b) if b == v.raw.as_bytes()),
            "{} after its referrer died: {}",
            v.table,
            describe(&got, v.extsize)
        );
    }
    hold.release().await;
}

/// Verify opportunistic pruning reclaims chunks without VACUUM
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pruning_reclaims_as_soon_as_the_horizon_passes() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    let pinned = seed_value(&sql, "t_pinned", "repeat('qr', 120000)", true).await;
    let hold = PinnedHorizon::hold(pg.shadow()).await;
    exec(&sql, "DELETE FROM t_pinned WHERE id = 1").await;
    let under_hold = fetch(&bridge, &pinned).await;
    hold.release().await;

    let free = seed_value(&sql, "t_free", "repeat('st', 120000)", true).await;
    exec(&sql, "DELETE FROM t_free WHERE id = 1").await;
    let no_hold = fetch(&bridge, &free).await;

    eprintln!(
        "horizon pinned: {}\nhorizon free:   {}",
        describe(&under_hold, pinned.extsize),
        describe(&no_hold, free.extsize)
    );
    assert!(
        matches!(&under_hold, FetchedValue::Assembled(b) if b == pinned.raw.as_bytes()),
        "pinned: {}",
        describe(&under_hold, pinned.extsize)
    );
    assert_ne!(
        no_hold,
        FetchedValue::Assembled(free.raw.clone().into_bytes()),
        "an unpinned horizon lets pruning take the chunks with no VACUUM asked for"
    );
}

/// A partly reclaimed run is what pruning leaves behind, and it must never
/// pass as the value. Density plus total size is the whole check
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partly_reclaimed_run_refuses() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    let v = seed_value(&sql, "t_torn", "repeat('uv', 120000)", true).await;
    exec(&sql, "DELETE FROM t_torn WHERE id = 1").await;
    let got = fetch(&bridge, &v).await;
    match &got {
        FetchedValue::Mismatch { got } => assert!(
            *got < v.extsize,
            "a torn run reports how far it got: {got} of {}",
            v.extsize
        ),
        FetchedValue::Missing => {}
        other => panic!("a pruned run must not read back as the value: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn vacuum_rewrite_and_truncate_each_remove_the_value() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    let vacuumed = seed_value(&sql, "t_vac", "repeat('wx', 120000)", true).await;
    exec(&sql, "DELETE FROM t_vac WHERE id = 1").await;
    exec(&sql, "VACUUM t_vac").await;
    assert_eq!(
        fetch(&bridge, &vacuumed).await,
        FetchedValue::Missing,
        "VACUUM removes the chunks and their index entries"
    );

    // A rewrite moves the toast rel to a new relfilenode and unlinks the old
    // file, so the old generation is unreachable even by relid
    let rewritten = seed_value(&sql, "t_rewrite", "repeat('ij', 120000)", true).await;
    exec(&sql, "DELETE FROM t_rewrite WHERE id = 1").await;
    exec(&sql, "VACUUM FULL t_rewrite").await;
    assert_eq!(fetch(&bridge, &rewritten).await, FetchedValue::Missing,);

    let truncated = seed_value(&sql, "t_trunc", "repeat('kl', 120000)", true).await;
    exec(&sql, "TRUNCATE t_trunc").await;
    assert_eq!(fetch(&bridge, &truncated).await, FetchedValue::Missing,);

    // DROP takes the relation with it. Shadow replays it at pump pace with no
    // fence, so a read that lost the race answers Missing like TRUNCATE does
    let dropped = seed_value(&sql, "t_drop", "repeat('yz', 120000)", true).await;
    exec(&sql, "DROP TABLE t_drop").await;
    assert_eq!(fetch(&bridge, &dropped).await, FetchedValue::Missing,);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn compressed_value_comes_back_stored_not_inflated() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    // Repeating pattern: compresses hard, still over the toast target, so it
    // lands external *and* compressed
    let v = seed_value(&sql, "t_comp", "repeat('abcdefgh', 200000)", false).await;
    assert!(
        v.extsize < v.raw.len(),
        "value should be stored compressed: {} stored vs {} raw",
        v.extsize,
        v.raw.len()
    );
    match fetch(&bridge, &v).await {
        FetchedValue::Assembled(b) => {
            assert_eq!(b.len(), v.extsize, "stored, not inflated");
            assert_ne!(b, v.raw.as_bytes(), "bytes are the compressed form");
        }
        other => panic!("compressed value fetched {}", describe(&other, v.extsize)),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fetch_refuses_malformed_requests() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;
    let v = seed_value(&sql, "t_bad", "repeat('op', 120000)", true).await;

    // Empty and over-cap lists never reach the socket
    assert!(bridge.fetch_toast(v.toast_relid, &[], 0).await.is_err());
    let too_many: Vec<(u32, usize)> = (0..walshadow::bridge::MAX_FETCH_VALUES as u32 + 1)
        .map(|i| (i, 0))
        .collect();
    assert!(
        bridge
            .fetch_toast(v.toast_relid, &too_many, 0)
            .await
            .is_err()
    );

    // A relation shadow no longer has answers Missing per value, as a
    // replayed TRUNCATE does: a drop racing the emitter must not fail the
    // pipeline while no reclamation fence holds it back
    let gone = bridge
        .fetch_toast(999_999, &[(1, 8), (2, 8)], 0)
        .await
        .expect("absent toast relation is a per-value result");
    let gone: Vec<FetchedValue> = gone.into_iter().map(|c| c.value).collect();
    assert_eq!(gone, vec![FetchedValue::Missing, FetchedValue::Missing]);

    // A replay floor a primary cannot meet is refused rather than answered
    assert!(
        bridge
            .fetch_toast(v.toast_relid, &[(v.value_id, v.extsize)], u64::MAX)
            .await
            .is_err(),
        "min_replay_lsn above the current position must refuse"
    );

    // A value id that was never allocated is Missing, not an error
    assert_eq!(
        bridge
            .fetch_toast(v.toast_relid, &[(v.value_id.wrapping_add(7919), 8)], 0)
            .await
            .expect("absent id is a per-value result")
            .pop()
            .unwrap()
            .value,
        FetchedValue::Missing,
    );

    // Wrong expected size is a mismatch, so a torn run can never pass as whole
    assert!(matches!(
        bridge
            .fetch_toast(v.toast_relid, &[(v.value_id, v.extsize - 1)], 0)
            .await
            .expect("size disagreement is a per-value result")
            .pop()
            .unwrap()
            .value,
        FetchedValue::Mismatch { .. }
    ));
}

/// A value larger than one response crosses in ranges, whose ends need not
/// fall on chunk edges
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ranges_read_any_slice_of_a_value() {
    use walshadow::bridge::ToastRange;
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;
    let v = seed_value(&sql, "t_range", "repeat('0123456789abcdefg', 14000)", true).await;
    let n = v.extsize;

    let ranges: Vec<ToastRange> = [(0, 1000), (5000, 3000), (n - 10, 10), (0, n)]
        .into_iter()
        .map(|(offset, len)| ToastRange {
            value_id: v.value_id,
            size: n,
            offset,
            len,
        })
        .collect();
    let got = bridge
        .fetch_toast_ranges(v.toast_relid, &ranges, 0)
        .await
        .expect("range fetch");
    for (r, c) in ranges.iter().zip(got) {
        let want = &v.raw.as_bytes()[r.offset..r.offset + r.len];
        assert_eq!(c.value, FetchedValue::Assembled(want.to_vec()), "{r:?}");
    }

    let gone = ToastRange {
        value_id: v.value_id.wrapping_add(7919),
        ..ranges[1]
    };
    let got = bridge
        .fetch_toast_ranges(v.toast_relid, &[gone], 0)
        .await
        .expect("absent id is a per-range result");
    assert_eq!(got[0].value, FetchedValue::Missing);
}

/// Toast columns are PLAIN storage, so PostgreSQL only ever writes plain
/// 4-byte chunk headers. The reader still takes the other two shapes the way
/// heap_fetch_toast_slice does: a short header reads, a compressed one is
/// corruption and refuses the request. Neither can come from SQL, so wstest
/// plants them
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn planted_chunk_headers_short_reads_compressed_refuses() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    // Seed before planting: the seed reads chunk lengths through SQL, which
    // would detoast the planted compressed chunk
    let v = seed_value(&sql, "t_plant", "repeat('mn', 120000)", true).await;
    exec(
        &sql,
        &format!(
            "CREATE FUNCTION ws_test_plant_toast_chunk(oid, oid, int, bytea, bool) \
             RETURNS void AS '{}', 'ws_test_plant_toast_chunk' LANGUAGE c",
            pgext::libs::wstest_module().display()
        ),
    )
    .await;
    let plant = |id: u32, seq: u32, payload: &str, compressed: bool| {
        format!(
            "SELECT ws_test_plant_toast_chunk({}, {id}, {seq}, '{payload}'::bytea, {compressed})",
            v.toast_relid
        )
    };

    // Ids the toast relation never allocated
    let short_id = 4_000_000_000;
    exec(&sql, &plant(short_id, 0, "helloworld", false)).await;
    let got = bridge
        .fetch_toast(v.toast_relid, &[(short_id, 10)], 0)
        .await
        .expect("short chunk assembles")
        .pop()
        .unwrap();
    assert_eq!(got.value, FetchedValue::Assembled(b"helloworld".to_vec()));

    // Only a run's last chunk may be shorter than TOAST_MAX_CHUNK_SIZE
    let ragged_id = short_id + 2;
    exec(&sql, &plant(ragged_id, 0, "hello", false)).await;
    exec(&sql, &plant(ragged_id, 1, "world", false)).await;
    let got = bridge
        .fetch_toast(v.toast_relid, &[(ragged_id, 10)], 0)
        .await
        .expect("ragged run is a per-value result")
        .pop()
        .unwrap();
    assert_eq!(got.value, FetchedValue::Mismatch { got: 10 });

    let bad_id = short_id + 1;
    exec(&sql, &plant(bad_id, 0, "xyz", true)).await;
    let err = bridge
        .fetch_toast(v.toast_relid, &[(v.value_id, v.extsize), (bad_id, 3)], 0)
        .await
        .expect_err("a compressed chunk refuses the whole request");
    assert!(
        matches!(&err, BridgeError::Remote(m) if m.contains("compressed or external TOAST chunk")),
        "{err}"
    );

    // Refusal aborted that request's transaction and the worker stays usable
    let after = fetch(&bridge, &v).await;
    assert!(
        matches!(&after, FetchedValue::Assembled(b) if b == v.raw.as_bytes()),
        "{}",
        describe(&after, v.extsize)
    );
}

/// Reject reused value IDs for both complete and partial replacements
/// Size and sequence checks alone cannot detect reuse
/// Plant replacement chunks to avoid waiting for OID counter to wrap,
/// then read with an earlier xid ceiling
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn chunks_younger_than_the_ceiling_read_as_a_later_generation() {
    use std::sync::Arc;
    use walshadow::toast::ChunkStore;
    use walshadow::toast::shadow_store::{ShadowRead, ShadowToastStore, bound};
    use walshadow::toast::xid_ceiling::{XidCeiling, follows};

    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = Arc::new(dial(pg.shadow().bridge_socket().unwrap()).await);
    let sql = connect_sql(pg.shadow()).await;

    let v = seed_value(&sql, "t_gen", "repeat('gh', 120000)", true).await;
    exec(
        &sql,
        &format!(
            "CREATE FUNCTION ws_test_plant_toast_chunk(oid, oid, int, bytea, bool) \
             RETURNS void AS '{}', 'ws_test_plant_toast_chunk' LANGUAGE c",
            pgext::libs::wstest_module().display()
        ),
    )
    .await;

    let before = current_xid(&sql).await;
    let reissued = 4_000_000_000;
    exec(
        &sql,
        &format!(
            "SELECT ws_test_plant_toast_chunk({}, {reissued}, 0, 'helloworld'::bytea, false)",
            v.toast_relid
        ),
    )
    .await;
    let after = current_xid(&sql).await;

    // The extension reports when the chunks were written, nothing more
    let raw = bridge
        .fetch_toast(v.toast_relid, &[(reissued, 10)], 0)
        .await
        .expect("fetch the planted run");
    assert!(
        follows(raw[0].xmin, before) && !follows(raw[0].xmin, after),
        "planted chunks were written between the two ceilings, xmin is {}",
        raw[0].xmin,
    );

    // Every read shares one sample, so the lookup position does not matter
    let store = |ceiling_xid: u32| {
        let ceiling = Arc::new(XidCeiling::default());
        ceiling.observe(0, ceiling_xid);
        ShadowToastStore::late(ShadowRead {
            bridge: bound(bridge.clone()),
            ceiling,
            applied: None,
        })
    };

    let earlier = store(before);
    assert_eq!(
        earlier
            .fetch(0, v.toast_relid, reissued, 0, 10)
            .await
            .expect("fetch under the earlier ceiling"),
        FetchedValue::Generation,
        "chunks written after the referring record are another value",
    );
    assert_eq!(
        earlier
            .fetch(0, v.toast_relid, reissued, 0, 9)
            .await
            .expect("fetch a torn replacement"),
        FetchedValue::Generation,
        "a replacement that does not even assemble is still a replacement",
    );

    let later = store(after);
    assert_eq!(
        later
            .fetch(0, v.toast_relid, reissued, 0, 10)
            .await
            .expect("fetch under the later ceiling"),
        FetchedValue::Assembled(b"helloworld".to_vec()),
        "a ceiling above the chunks accepts them",
    );
    assert!(
        matches!(
            later.fetch(0, v.toast_relid, reissued, 0, 9).await,
            Ok(FetchedValue::Mismatch { got: 10 })
        ),
        "without detected reuse, wrong size remains a mismatch",
    );
    assert_eq!(
        later
            .fetch(0, v.toast_relid, v.value_id, 0, v.extsize)
            .await
            .expect("fetch the original"),
        FetchedValue::Assembled(v.raw.clone().into_bytes()),
        "a value older than the ceiling is untouched by the check",
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn batch_fetch_aligns_with_its_request() {
    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = dial(pg.shadow().bridge_socket().unwrap()).await;
    let sql = connect_sql(pg.shadow()).await;

    exec(&sql, "CREATE TABLE t_many (id int primary key, body text)").await;
    exec(&sql, "ALTER TABLE t_many ALTER body SET STORAGE EXTERNAL").await;
    for i in 1..=8 {
        exec(
            &sql,
            &format!("INSERT INTO t_many VALUES ({i}, repeat('{i}', 90000))"),
        )
        .await;
    }
    let toast_relid: u32 = scalar(
        &sql,
        "SELECT reltoastrelid::text FROM pg_class WHERE oid = 't_many'::regclass",
    )
    .await
    .parse()
    .unwrap();

    let tt = toast_table(&sql, toast_relid).await;
    let rows = sql
        .query(
            &format!(
                "SELECT chunk_id::text, sum(length(chunk_data))::text \
                 FROM {tt} GROUP BY chunk_id ORDER BY chunk_id"
            ),
            &[],
        )
        .await
        .unwrap();
    let want: Vec<(u32, usize)> = rows
        .iter()
        .map(|r| {
            (
                r.get::<_, String>(0).parse().unwrap(),
                r.get::<_, String>(1).parse().unwrap(),
            )
        })
        .collect();
    assert_eq!(want.len(), 8, "one value per row");

    // One round trip, results positional. An absent id in the middle must not
    // shift the ones after it
    let mut asked = want.clone();
    asked.insert(4, (u32::MAX, 16));
    let started = Instant::now();
    let got = bridge
        .fetch_toast(toast_relid, &asked, 0)
        .await
        .expect("batch fetch");
    let elapsed = started.elapsed();
    let got: Vec<FetchedValue> = got.into_iter().map(|c| c.value).collect();
    assert_eq!(got.len(), asked.len());
    assert_eq!(got[4], FetchedValue::Missing);
    let mut bytes = 0usize;
    for (i, (_, expected)) in asked.iter().enumerate() {
        if i == 4 {
            continue;
        }
        match &got[i] {
            FetchedValue::Assembled(b) => {
                assert_eq!(b.len(), *expected, "value {i}");
                bytes += b.len();
            }
            other => panic!("value {i} fetched {}", describe(other, *expected)),
        }
    }
    // The number the plan is spent against: the ClickHouse mirror answered one
    // value per 71.9 ms round trip on the terracotta load
    eprintln!(
        "8 values, {bytes} stored bytes, one round trip: {:?} ({:?}/value)",
        elapsed,
        elapsed / 8
    );
}

// ---------------------------------------------------------------------------
// Standby: the real target. Replayed WAL is the sole writer, so nothing prunes
// locally and the chunks survive until the prune record arrives
// ---------------------------------------------------------------------------

/// Ship every completed segment to the archive the standby restores from
fn ship_wal(source: &Shadow) {
    source
        .psql_one("SELECT pg_switch_wal()")
        .expect("switch wal");
    source
        .psql_one("CHECKPOINT")
        .expect("checkpoint so the segment is archived");
}

async fn wait_replay_past(standby: &Client, lsn: &str, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let at = scalar(
            standby,
            &format!("SELECT (pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn)::text"),
        )
        .await;
        if at == "true" {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "standby never replayed past {lsn} ({what})"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// `pg_basebackup` clone started as a hot standby that replays out of
/// `archive` alone. `max_standby_*_delay = -1` makes recovery wait for a
/// conflicting query rather than cancel it, which is what lets a held snapshot
/// act as a fence instead of producing a cancellation
async fn clone_standby(
    tmp: &tempfile::TempDir,
    source: &Shadow,
    archive: &Path,
) -> (pgext::Cluster, Bridge, Client) {
    let sb_data = tmp.path().join("sb-data");
    let sb_sock = tmp.path().join("sb-sock");
    let sb_port = ports::reserve_port();
    fs::create_dir_all(&sb_sock).unwrap();
    let out = Command::new("pg_basebackup")
        .args([
            "-h",
            source.config().socket_dir.to_str().unwrap(),
            "-p",
            &source.config().port.to_string(),
            "-U",
            "postgres",
            "-D",
            sb_data.to_str().unwrap(),
            "-X",
            "stream",
            "-c",
            "fast",
            "-w",
            "--no-sync",
        ])
        .output()
        .expect("spawn pg_basebackup");
    assert!(
        out.status.success(),
        "pg_basebackup: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let mut sb_cfg = ShadowConfig::new(sb_data.clone(), tmp.path().join("sb-filtered"));
    sb_cfg.port = sb_port;
    sb_cfg.socket_dir = sb_sock.clone();
    sb_cfg.ctl_timeout = Duration::from_secs(60);
    let mut bridge = BridgeConf::in_dir(&sb_sock);
    bridge.library_dir = Some(pgext::pgext_dir());
    fs::create_dir_all(&sb_cfg.filter_out_dir).unwrap();
    let conf = format!(
        "\n# shadow_toast_reads standby\n\
         port = {sb_port}\n\
         unix_socket_directories = '{}'\n\
         listen_addresses = ''\n\
         hot_standby = on\n\
         autovacuum = off\n\
         archive_mode = off\n\
         hot_standby_feedback = off\n\
         max_standby_streaming_delay = -1\n\
         max_standby_archive_delay = -1\n\
         wal_retrieve_retry_interval = '100ms'\n\
         restore_command = 'cp {}/%f %p'\n\
         recovery_target_timeline = 'latest'\n{}",
        sb_sock.display(),
        archive.display(),
        bridge.conf_text(&sb_cfg.dbname),
    );
    fs::write(sb_data.join("standby.signal"), b"").unwrap();
    sb_cfg.bridge = Some(bridge);
    let standby = pgext::adopt(Shadow::new(sb_cfg));
    standby.append_conf(&conf);
    if let Err(e) = standby.shadow().start() {
        panic!("standby start: {e}\n{}", standby.log());
    }
    assert!(
        standby.shadow().is_in_recovery().expect("probe recovery"),
        "must boot into recovery"
    );
    let sb_bridge = dial(standby.shadow().bridge_socket().unwrap()).await;
    let sb_sql = connect_sql(standby.shadow()).await;
    (standby, sb_bridge, sb_sql)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standby_keeps_the_value_until_the_prune_record_replays() {
    if !pgext::tools::pg_available() || !pgext::tools::pg_basebackup_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("archive");
    let source = start_pg(&tmp, ports::reserve_port(), &archive);
    let src_sql = connect_sql(source.shadow()).await;

    // Horizon pinned on the source for the whole run, so the source never
    // prunes and no prune record is ever written. This is what a shadow sees
    // by construction: replayed WAL is its only writer
    let hold = PinnedHorizon::hold(source.shadow()).await;
    let v = seed_value(&src_sql, "t_sb", "repeat('ab', 120000)", true).await;
    exec(&src_sql, "DELETE FROM t_sb WHERE id = 1").await;
    let after_delete = scalar(&src_sql, "SELECT pg_current_wal_lsn()::text").await;

    // Clone after the delete, so the standby starts from a page carrying dead
    // chunks and an intact run
    let (_standby, sb_bridge, sb_sql) = clone_standby(&tmp, source.shadow(), &archive).await;
    ship_wal(source.shadow());
    wait_replay_past(&sb_sql, &after_delete, "the DELETE").await;

    let replay = scalar(&sb_sql, "SELECT pg_last_wal_replay_lsn()::text").await;
    let replay_lsn = walshadow::pg::parse_pg_lsn(&replay).expect("parse replay lsn");
    let got = sb_bridge
        .fetch_toast(v.toast_relid, &[(v.value_id, v.extsize)], replay_lsn)
        .await
        .expect("standby fetch at its own replay position");
    assert!(
        matches!(&got[0].value, FetchedValue::Assembled(b) if b == v.raw.as_bytes()),
        "on a standby the dead referrer's value must still read whole: {}",
        describe(&got[0].value, v.extsize)
    );

    // Now let the source prune and ship the record. Replaying it is what takes
    // the value away, which is exactly what a fence would withhold
    hold.release().await;
    exec(&src_sql, "VACUUM t_sb").await;
    let after_vacuum = scalar(&src_sql, "SELECT pg_current_wal_lsn()::text").await;
    ship_wal(source.shadow());
    wait_replay_past(&sb_sql, &after_vacuum, "the VACUUM").await;

    let after = fetch(&sb_bridge, &v).await;
    assert_ne!(
        after,
        FetchedValue::Assembled(v.raw.clone().into_bytes()),
        "replaying the reclamation must take the value: {}",
        describe(&after, v.extsize)
    );
    eprintln!(
        "standby after replayed reclamation: {}",
        describe(&after, v.extsize)
    );
}

/// The `ChunkStore` face the pipeline would see: reads map onto the mirror's
/// own result vocabulary, and every write refuses instead of quietly passing
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shadow_store_reads_and_refuses_writes() {
    use std::sync::Arc;
    use walshadow::toast::shadow_store::ShadowToastStore;
    use walshadow::toast::{ChunkStore, ChunkStoreError, ToastRow};

    if !pgext::tools::pg_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let pg = start_pg(&tmp, ports::reserve_port(), &tmp.path().join("archive"));
    let bridge = Arc::new(dial(pg.shadow().bridge_socket().unwrap()).await);
    let sql = connect_sql(pg.shadow()).await;
    let v = seed_value(&sql, "t_store", "repeat('ab', 120000)", true).await;

    let store = ShadowToastStore::new(bridge);
    // A primary's replay position stays where crash recovery ended, so the
    // store must read at floor 0 whatever the bound
    assert_eq!(
        store
            .fetch(0, v.toast_relid, v.value_id, u64::MAX, v.extsize)
            .await
            .expect("fetch"),
        FetchedValue::Assembled(v.raw.clone().into_bytes()),
    );
    assert_eq!(
        store
            .fetch(0, v.toast_relid, v.value_id.wrapping_add(7919), 0, 8)
            .await
            .expect("absent id"),
        FetchedValue::Missing,
    );
    assert!(matches!(
        store
            .fetch(0, v.toast_relid, v.value_id, 0, v.extsize - 1)
            .await
            .expect("size disagreement"),
        FetchedValue::Mismatch { .. }
    ));
    assert!(
        store
            .fetch_many(0, v.toast_relid, &[], 0)
            .await
            .unwrap()
            .is_empty()
    );
    // A relation shadow no longer has reads as superseded, the same as its
    // truncated chunks would
    assert_eq!(
        store
            .fetch(0, 999_999, 1, 0, 8)
            .await
            .expect("gone relation"),
        FetchedValue::Missing,
    );

    let row = ToastRow {
        db_oid: 0,
        toast_relid: v.toast_relid,
        blkno: 0,
        offnum: 1,
        chunk_id: v.value_id,
        chunk_seq: 0,
        chunk_data: bytes::Bytes::from_static(b"x"),
        lsn: 1,
    };
    for e in [
        store.put(&[row]).await.unwrap_err(),
        store.truncate_mirror(0, v.toast_relid).await.unwrap_err(),
        store
            .rewrite_barrier(0, v.toast_relid, 1, 2)
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(e, ChunkStoreError::ReadOnly(_)), "{e}");
    }
}

/// Did replay get past `lsn` within `budget`? Unlike [`wait_replay_past`] this
/// reports rather than asserts, because a stall is sometimes the finding
async fn replay_passed_within(standby: &Client, lsn: &str, budget: Duration) -> bool {
    let deadline = Instant::now() + budget;
    loop {
        let at = scalar(
            standby,
            &format!("SELECT (pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn)::text"),
        )
        .await;
        if at == "true" {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Verify PostgreSQL standby conflicts cannot provide reclamation fence.
///
/// PostgreSQL pauses records with `snapshotConflictHorizon` while older visible
/// snapshots exist. `max_standby_archive_delay = -1` waits instead of canceling.
///
/// Conflict handling protects only tuples visible to held snapshot. Snapshot
/// opened after row deletion does not protect old chunks, so walshadow needs
/// its own reclamation fence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pg_standby_conflicts_do_not_fence_reclamation() {
    if !pgext::tools::pg_available() || !pgext::tools::pg_basebackup_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("archive");
    let source = start_pg(&tmp, ports::reserve_port(), &archive);
    let src_sql = connect_sql(source.shadow()).await;

    // Seed and clone while the row is still live, so a standby snapshot can be
    // opened on either side of the DELETE
    let hold = PinnedHorizon::hold(source.shadow()).await;
    let v = seed_value(&src_sql, "t_fence", "repeat('ab', 120000)", true).await;
    let seeded = scalar(&src_sql, "SELECT pg_current_wal_lsn()::text").await;
    let (standby, sb_bridge, sb_sql) = clone_standby(&tmp, source.shadow(), &archive).await;
    ship_wal(source.shadow());
    wait_replay_past(&sb_sql, &seeded, "the INSERT").await;

    // Snapshot opened before delete protects visible row
    let early = connect_sql(standby.shadow()).await;
    exec(&early, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    assert_eq!(
        scalar(&early, "SELECT count(*)::text FROM t_fence").await,
        "1"
    );

    exec(&src_sql, "DELETE FROM t_fence WHERE id = 1").await;
    hold.release().await;
    exec(&src_sql, "VACUUM t_fence").await;
    let reclaimed = scalar(&src_sql, "SELECT pg_current_wal_lsn()::text").await;
    ship_wal(source.shadow());

    let parked_for_early = !replay_passed_within(&sb_sql, &reclaimed, Duration::from_secs(5)).await;
    let under_early = fetch(&sb_bridge, &v).await;
    eprintln!(
        "snapshot predating the DELETE parks replay: {parked_for_early}, value {}",
        describe(&under_early, v.extsize)
    );
    exec(&early, "COMMIT").await;
    assert!(
        replay_passed_within(&sb_sql, &reclaimed, Duration::from_secs(30)).await,
        "replay must reach the reclamation once nothing conflicts"
    );

    // Snapshot opened after reclamation cannot protect old chunks
    let late = connect_sql(standby.shadow()).await;
    exec(&late, "BEGIN ISOLATION LEVEL REPEATABLE READ").await;
    exec(&late, "SELECT 1").await;
    let under_late = fetch(&sb_bridge, &v).await;
    eprintln!(
        "value to a snapshot opened after it: {}",
        describe(&under_late, v.extsize)
    );
    exec(&late, "COMMIT").await;

    assert_ne!(
        under_late,
        FetchedValue::Assembled(v.raw.clone().into_bytes()),
        "PG does not keep a value alive for a snapshot that cannot see its row, \
         so the reclamation fence cannot be delegated to standby conflicts"
    );
}

/// Distinguish ready primary, replaying standby, and unbound PostgreSQL
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn store_readiness_distinguishes_primary_standby_and_unbound() {
    use std::sync::Arc;
    use walshadow::toast::shadow_store::{LateBridge, ShadowToastStore};
    use walshadow::toast::{ChunkStore, ChunkStoreError};

    if !pgext::tools::pg_available() || !pgext::tools::pg_basebackup_available() {
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("archive");
    let source = start_pg(&tmp, ports::reserve_port(), &archive);
    let src_sql = connect_sql(source.shadow()).await;
    let v = seed_value(&src_sql, "t_ready", "repeat('ab', 120000)", true).await;
    let seeded = scalar(&src_sql, "SELECT pg_current_wal_lsn()::text").await;

    // Unbound store waits, then reports missing PostgreSQL
    let unbound = LateBridge::default();
    let parked =
        ShadowToastStore::late(unbound.clone()).with_replay_wait_max(Duration::from_millis(300));
    let started = Instant::now();
    let err = parked
        .fetch(0, v.toast_relid, v.value_id, 0, v.extsize)
        .await
        .expect_err("an unbound store cannot read");
    assert!(
        matches!(&err, ChunkStoreError::Shadow(m) if m.contains("bound")),
        "{err}"
    );
    assert!(started.elapsed() >= Duration::from_millis(250));

    // Binding it makes the same store readable, no restart involved
    assert!(
        unbound
            .set(Arc::new(
                dial(source.shadow().bridge_socket().unwrap()).await
            ))
            .is_ok(),
        "binds once",
    );
    assert!(matches!(
        parked
            .fetch(0, v.toast_relid, v.value_id, 0, v.extsize)
            .await
            .expect("bound store reads"),
        FetchedValue::Assembled(_)
    ));

    // Primary: a replay floor it can never report must not stall the read,
    // because a primary's files are not pending anything
    let started = Instant::now();
    assert!(matches!(
        parked
            .fetch(0, v.toast_relid, v.value_id, u64::MAX, v.extsize)
            .await
            .expect("a primary does not wait for replay"),
        FetchedValue::Assembled(_)
    ));
    assert!(
        started.elapsed() < Duration::from_millis(250),
        "primary read waited {:?}",
        started.elapsed()
    );

    // Standby: the floor is real, so a read above its position waits its
    // budget and then reports both positions
    let (_standby, sb_bridge, sb_sql) = clone_standby(&tmp, source.shadow(), &archive).await;
    ship_wal(source.shadow());
    wait_replay_past(&sb_sql, &seeded, "the INSERT").await;
    let on_standby =
        ShadowToastStore::new(Arc::new(sb_bridge)).with_replay_wait_max(Duration::from_millis(300));
    assert!(matches!(
        on_standby
            .fetch(0, v.toast_relid, v.value_id, 0, v.extsize)
            .await
            .expect("standby reads at its own position"),
        FetchedValue::Assembled(_)
    ));
    let started = Instant::now();
    let err = on_standby
        .fetch(0, v.toast_relid, v.value_id, u64::MAX, v.extsize)
        .await
        .expect_err("a standby must honour a floor it cannot reach");
    assert!(
        matches!(&err, ChunkStoreError::Shadow(m) if m.contains("replay")),
        "{err}"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "standby gave up after {:?}",
        started.elapsed()
    );

    // An empty batch neither binds, waits, nor reads
    let started = Instant::now();
    assert!(
        ShadowToastStore::late(LateBridge::default())
            .fetch_many(0, v.toast_relid, &[], u64::MAX)
            .await
            .expect("empty batch short-circuits everything")
            .is_empty()
    );
    assert!(started.elapsed() < Duration::from_millis(100));
}

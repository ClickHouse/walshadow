//! F4 — native CH type encoding, driven through the insert tail
//! (batcher → inserter) against a real ClickHouse: `numeric(p≤153,s)` →
//! `Decimal(p,s)` (scaled integer, p > 76 where server has `Decimal512`), `time` → `Time64(6)` (microseconds
//! since midnight), `timetz` → `String` (lossless text with zone).
//! Confirms the wire encoding the bridge advertises matches what the
//! server stores. The encoding path (`TableEncoder::append_row` →
//! `build_leaves`/`build_roots`) is shared with the WAL/bootstrap
//! producers, so this pins it through the same tail those use.
//!
//! `Time64` is gated behind `enable_time_time64_type=1`; the harness's
//! `ChServer::spawn` enables it in the default profile.

#![cfg(target_os = "linux")]

#[path = "common/inproc_harness.rs"]
mod fx;

use std::sync::Arc;

use walrus::pg::walparser::RelFileNode;
use walshadow::ch::CompressionChoice;
use walshadow::datum::build;
use walshadow::emit::pipeline::fatal::Fatal;
use walshadow::emit::stats::EmitterStats;
use walshadow::emitter_config::{EmitterConfig, InstanceConfig};
use walshadow::heap_decoder::{CommittedTuple, DecodedHeap, DecodedTuple, HeapOp};
use walshadow::mapping::{ColumnMapping, TableMapping, TableTarget};
use walshadow::pipeline::ack::Publish;
use walshadow::pipeline::batcher::{BatcherMsg, PlacedSegment};
use walshadow::pipeline::tail;
use walshadow::pos::{EmitterAck, Monotone};
use walshadow::schema::{
    INT4OID, NUMERICOID, RelAttr, RelDescriptor, RelName, ReplIdent, TIMEOID, TIMETZOID,
};

const RFN: RelFileNode = RelFileNode {
    spc_node: 1663,
    db_node: 5,
    rel_node: 16385,
};

// 12:34:56 = 45296 s = 45_296_000_000 µs since midnight.
const MICROS: i64 = 45_296_000_000;

/// Source attribute of `type_oid` stored `type_len` wide; encoding follows it
fn attr(attnum: i16, name: &str, type_oid: u32, type_len: i16) -> RelAttr {
    RelAttr {
        attnum,
        name: name.into(),
        type_oid,
        typmod: -1,
        not_null: false,
        dropped: false,
        type_name: String::new(),
        type_byval: type_len > 0 && type_len <= 8,
        type_len,
        type_align: if type_len == 8 || type_len == 12 {
            b'd'
        } else {
            b'i'
        },
        type_storage: if type_len < 0 { b'x' } else { b'p' },
        missing_default: None,
        domain_elem: None,
    }
}

fn rel_descriptor() -> RelDescriptor {
    RelDescriptor {
        rfn: RFN,
        oid: 16385,
        toast_oid: 0,
        namespace_oid: 2200,
        rel_name: RelName::new("public", "things"),
        kind: b'r',
        persistence: b'p',
        ancestors: Vec::new(),
        replident: ReplIdent::Default { pk_attnums: None },
        attributes: vec![
            attr(1, "id", INT4OID, 4),
            attr(2, "n", NUMERICOID, -1),
            attr(3, "nw", NUMERICOID, -1),
            attr(4, "t", TIMEOID, 8),
            attr(5, "tz", TIMETZOID, 12),
            attr(6, "nx", NUMERICOID, -1),
        ],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn native_numeric_time_timetz_round_trip() {
    if !fx::tools::clickhouse_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");
    let families = ch
        .query("SELECT count() FROM system.data_type_families WHERE name = 'Decimal512'")
        .expect("type families");
    let nx_type = if families.trim() == "1" {
        "Decimal(100, 2)"
    } else {
        "String"
    };
    ch.query(&format!(
        "CREATE OR REPLACE TABLE walshadow_test.things (\
            id Int32,\
            n Decimal(10, 2),\
            nw Decimal(50, 2),\
            t Time64(6),\
            tz String,\
            nx {nx_type},\
            _lsn UInt64,\
            _xid UInt32,\
            _commit_ts DateTime64(6, 'UTC'), _is_deleted Bool\
         ) ENGINE = ReplacingMergeTree(_lsn, _is_deleted) ORDER BY id",
    ))
    .expect("create dest table");
    let nx = format!("-{}.25", "9".repeat(98));

    let cfg = EmitterConfig {
        conn: InstanceConfig {
            host: "127.0.0.1".into(),
            port: slot.ch_tcp,
            database: "walshadow_test".into(),
            ..Default::default()
        },
        compression: CompressionChoice::Lz4,
        ..Default::default()
    };

    // Define destination columns here; batcher uses chunk's mapping, not `cfg.tables`
    let rel = Arc::new(rel_descriptor());
    let mapping = Arc::new(TableMapping {
        target: TableTarget::new("walshadow_test", "things"),
        columns: vec![
            ColumnMapping {
                src_attnum: 1,
                target_name: "id".into(),
                target_type: "Int32".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 2,
                target_name: "n".into(),
                target_type: "Decimal(10, 2)".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 3,
                target_name: "nw".into(),
                target_type: "Decimal(50, 2)".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 4,
                target_name: "t".into(),
                target_type: "Time64(6)".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 5,
                target_name: "tz".into(),
                target_type: "String".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 6,
                target_name: "nx".into(),
                target_type: nx_type.into(),
                type_pinned: false,
            },
        ],
        tees: Vec::new(),
    });

    let stats = Arc::new(EmitterStats::default());
    let emitter_ack = Arc::new(Monotone::<EmitterAck>::default());
    let fatal = Fatal::new();
    let (msg_tx, ack, tail_parts) = tail::spawn(
        walshadow::config::DestEmitter::new(std::sync::Arc::new(cfg), None),
        Arc::default(),
        1,
        stats,
        emitter_ack,
        fatal.clone(),
    )
    .await
    .expect("spawn tail");

    let tuple = CommittedTuple {
        decoded: DecodedHeap {
            rfn: RFN,
            xid: 7,
            source_lsn: 0x2000,
            op: HeapOp::Insert,
            new: Some(DecodedTuple {
                columns: vec![
                    Some(build::int4(1)),
                    Some(build::numeric("1.50")),
                    Some(build::numeric(
                        "123456789012345678901234567890123456789012345678.12",
                    )),
                    Some(build::micros(MICROS)),
                    // UTC+2 → PG stores tz_seconds west-positive = -7200.
                    Some(build::timetz(MICROS, -7200)),
                    Some(build::numeric(&nx)),
                ],
                partial: false,
            }),
            old: None,
        },
        commit_ts: 1_000_000,
        commit_lsn: 0xABCD,
    };

    // Drive the single row through the tail: register the seq, route the
    // row, seal with FlushAll, wait for it durable, then drain.
    let mut seqs = ack.seqs(0);
    let seq = seqs.open(tuple.commit_lsn, None, Publish::Commit);
    msg_tx
        .send(BatcherMsg::Segments(vec![
            PlacedSegment::of_rows(
                seq.seq(),
                &rel,
                &walshadow::emit::route::RouteSnapshot::freeze(
                    mapping,
                    Arc::default(),
                    Default::default(),
                ),
                &[tuple],
            )
            .expect("encode row"),
        ]))
        .await
        .expect("route row");
    seqs.place(seq, 1);
    drop(seqs);
    let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
    msg_tx
        .send(BatcherMsg::FlushAll(reply_tx))
        .await
        .expect("send flush");
    reply_rx.await.expect("flush ack");
    ack.wait_through(1).await.expect("ack collector alive");
    tail_parts.close(msg_tx, ack).await;
    assert!(fatal.message().is_none(), "no fatal: {:?}", fatal.message());

    let row = ch
        .query(
            "SELECT toString(n), toString(t), tz \
             FROM walshadow_test.things FINAL WHERE id = 1",
        )
        .expect("ch select");
    let cols: Vec<&str> = row.trim().split('\t').collect();
    // CH's toString(Decimal) trims trailing zeros, so 1.50 → "1.5"
    // (confirms the scaled integer is 150, not 15 or 1500).
    assert_eq!(cols, ["1.5", "12:34:56.000000", "12:34:56+02"]);

    let row = ch
        .query(
            "SELECT toString(nw) \
             FROM walshadow_test.things FINAL WHERE id = 1",
        )
        .expect("ch select");
    assert_eq!(
        row.trim(),
        "123456789012345678901234567890123456789012345678.12"
    );

    let row = ch
        .query("SELECT toString(nx) FROM walshadow_test.things FINAL WHERE id = 1")
        .expect("ch select");
    assert_eq!(row.trim(), nx, "{nx_type}");
}

/// walshadow's DDL enables `Time64` itself, so it works, `CREATE … AS` clones
/// included, for a user whose profile leaves it off
#[tokio::test]
async fn ddl_creates_time64_without_profile_setting() {
    if !fx::tools::clickhouse_available() {
        return;
    }

    let slot = fx::Ports::alloc();
    let ch_tmp = tempfile::tempdir().unwrap();
    let ch = fx::ChServer::spawn(ch_tmp, slot.ch_tcp, slot.ch_http).expect("spawn ch");
    let cfg = EmitterConfig {
        conn: InstanceConfig {
            host: "127.0.0.1".into(),
            port: slot.ch_tcp,
            database: "default".into(),
            user: "no_time64".into(),
            ..Default::default()
        },
        compression: CompressionChoice::None,
        ..Default::default()
    };
    let mut client = walshadow::ch::connect_client(&cfg).await.expect("connect");
    for sql in [
        "CREATE TABLE shifts (id Int32, starts Nullable(Time64(6))) \
         ENGINE = ReplacingMergeTree ORDER BY (id, starts) SETTINGS allow_nullable_key = 1",
        "CREATE TABLE shifts__wsstaging AS shifts",
        "ALTER TABLE shifts ADD COLUMN ends Time64(3)",
    ] {
        walshadow::ch::exec_drain(&mut client, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let engine = ch
        .query("SELECT engine_full FROM system.tables WHERE name = 'shifts__wsstaging'")
        .expect("read staging engine");
    assert!(
        engine.starts_with(
            "ReplacingMergeTree ORDER BY (id, starts) SETTINGS allow_nullable_key = 1"
        ),
        "{engine}"
    );
}

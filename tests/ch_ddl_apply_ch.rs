//! DDL applicator against a real ClickHouse: mapped re-create adds
//! missing columns, a key retype surfaces as a config error naming the
//! remedy, strategy=drop drops the destination and forgets the mapping,
//! and a failing SELECT surfaces the server exception. Wide `numeric`
//! follows the server's `Decimal512` support. Existing destination
//! columns keep their types over mapped and derived ones.

#![cfg(target_os = "linux")]

#[path = "common/inproc_harness.rs"]
mod fx;

use std::sync::Arc;
use std::time::Duration;

use foldhash::HashMap;
use tokio::sync::watch;
use walrus::pg::walparser::RelFileNode;
use walshadow::ch::{CompressionChoice, EmitterError, connect_client, query_strings};
use walshadow::ch_ddl::{DdlApplicator, DdlBoot, DdlConfig, Stamp, ensure_boot_database};
use walshadow::column_rules::ColumnRules;
use walshadow::config::{DestEmitter, ResolvedConfig};
use walshadow::emitter_config::{EmitterConfig, InstanceConfig, RetryConfig};
use walshadow::mapping::{ColumnMapping, DropTableStrategy, TableMapping, TableTarget, Tee};
use walshadow::schema::{
    INT4OID, INT8OID, NUMERICOID, RelAttr, RelDescriptor, RelName, ReplIdent, SchemaDiff,
    SchemaEvent, TEXTOID,
};

const DB: &str = "ddl_apply";

fn attr(attnum: i16, name: &str, type_oid: u32, not_null: bool) -> RelAttr {
    RelAttr {
        attnum,
        name: name.into(),
        type_oid,
        typmod: -1,
        not_null,
        dropped: false,
        type_name: "test".into(),
        type_byval: type_oid != TEXTOID,
        type_len: if type_oid == TEXTOID { -1 } else { 4 },
        type_align: b'i',
        type_storage: if type_oid == TEXTOID { b'x' } else { b'p' },
        missing_default: None,
        domain_elem: None,
    }
}

fn rel(oid: u32, name: &str, attributes: Vec<RelAttr>) -> RelDescriptor {
    RelDescriptor {
        rfn: RelFileNode {
            spc_node: 1663,
            db_node: 5,
            rel_node: oid,
        },
        oid,
        toast_oid: 0,
        namespace_oid: 2200,
        rel_name: RelName::new("public", name),
        kind: b'r',
        persistence: b'p',
        ancestors: Vec::new(),
        replident: ReplIdent::Default {
            pk_attnums: Some(vec![1]),
        },
        attributes,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ddl_applies_and_refuses_against_clickhouse() {
    if !fx::tools::clickhouse_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let ch = fx::ChServer::spawn(tempfile::tempdir().unwrap(), slot.ch_tcp, slot.ch_http)
        .expect("spawn ch");
    ch.query(&format!("CREATE DATABASE {DB}"))
        .expect("create db");
    let emitter = EmitterConfig {
        conn: InstanceConfig {
            host: "127.0.0.1".into(),
            port: slot.ch_tcp,
            database: DB.into(),
            ..Default::default()
        },
        compression: CompressionChoice::None,
        // Refusals retry like any server exception, keep them quick
        retry: RetryConfig {
            max_attempts: 1,
            initial_backoff: Duration::from_millis(1),
            max_backoff: Duration::from_millis(1),
        },
        ..Default::default()
    };
    let resolved = Arc::new(ResolvedConfig::default());
    let boot = DdlBoot {
        target_database: DB.into(),
        source_database: "app".into(),
        soft_delete: false,
        system: Arc::default(),
        replicate_all: true,
        auto_create_name_all: None,
        runtime_config_schema: None,
    };
    let cfg = DdlConfig::from_resolved(&resolved, boot).with_drop_strategy(DropTableStrategy::Drop);
    let pinned = RelName::new("public", "pinned");
    let pinned_mapping = TableMapping {
        target: TableTarget::new(DB, "pinned"),
        columns: vec![
            ColumnMapping {
                src_attnum: 1,
                target_name: "id".into(),
                target_type: "Int32".into(),
                type_pinned: false,
            },
            ColumnMapping {
                src_attnum: 2,
                target_name: "label".into(),
                target_type: "Nullable(String)".into(),
                type_pinned: false,
            },
        ],
        tees: Vec::new(),
    };
    let mapping =
        walshadow::mapping::mapping_handle(HashMap::from_iter([(pinned.clone(), pinned_mapping)]));
    let dest = DestEmitter::new(Arc::new(emitter.clone()), None);
    let mut app = DdlApplicator::new(dest, cfg, mapping.clone(), watch::channel(resolved).1)
        .await
        .expect("applicator connects");
    let at = Stamp::default();

    // Mapped relation: create from the mapping, then add its columns
    let pinned_desc = rel(
        16390,
        "pinned",
        vec![
            attr(1, "id", INT4OID, true),
            attr(2, "title", TEXTOID, false),
        ],
    );
    let added = SchemaEvent::Added {
        desc: Arc::new(pinned_desc.clone()),
    };
    app.apply_at(&added, None, at).await.unwrap();
    assert_eq!(
        (app.stats.creates_applied, app.stats.alters_applied),
        (1, 1)
    );

    // Aliased column drops under its ClickHouse name
    let mut pinned_v2 = pinned_desc.clone();
    pinned_v2.attributes.truncate(1);
    let dropped = SchemaEvent::Changed {
        old: Arc::new(pinned_desc),
        new: Arc::new(pinned_v2),
        diff: SchemaDiff {
            dropped_columns: vec![2],
            ..SchemaDiff::default()
        },
    };
    app.apply_at(&dropped, None, at).await.unwrap();
    assert_eq!(app.stats.alters_applied, 2);
    let names = ch
        .query(&format!(
            "SELECT name FROM system.columns WHERE database = '{DB}' AND table = 'pinned' AND name IN ('title', 'label')"
        ))
        .expect("pinned columns");
    assert_eq!(names.trim(), "");
    assert!(
        mapping
            .snapshot()
            .get(&pinned)
            .unwrap()
            .columns
            .iter()
            .all(|c| c.src_attnum != 2)
    );

    // Zero-column relation: re-learn creates from its mapping with nothing to add
    let bare = SchemaEvent::Added {
        desc: Arc::new(rel(16395, "bare", Vec::new())),
    };
    app.apply_at(&bare, None, at).await.unwrap();
    app.apply_at(&bare, None, at).await.unwrap();
    assert_eq!(
        (app.stats.creates_applied, app.stats.alters_applied),
        (3, 2)
    );

    // Refusal other than a key retype passes through unchanged
    let gone_v1 = rel(
        16396,
        "gone",
        vec![attr(1, "id", INT4OID, true), attr(2, "n", INT4OID, false)],
    );
    app.apply_at(
        &SchemaEvent::Added {
            desc: Arc::new(gone_v1.clone()),
        },
        None,
        at,
    )
    .await
    .unwrap();
    let gone = mapping
        .snapshot()
        .get(&gone_v1.rel_name)
        .map(|m| m.target.clone())
        .expect("derived mapping");
    ch.query(&format!("DROP TABLE {}", gone.sql()))
        .expect("drop behind applicator");
    let mut gone_v2 = gone_v1.clone();
    gone_v2.attributes[1].type_oid = INT8OID;
    gone_v2.attributes[1].type_len = 8;
    let diff = SchemaDiff {
        type_changes: vec![(gone_v1.attributes[1].clone(), gone_v2.attributes[1].clone())],
        ..SchemaDiff::default()
    };
    let retyped = SchemaEvent::Changed {
        old: Arc::new(gone_v1),
        new: Arc::new(gone_v2),
        diff,
    };
    let e = app.apply_at(&retyped, None, at).await.unwrap_err();
    assert!(
        matches!(&e, EmitterError::ServerException { code: 60, .. }),
        "{e}"
    );

    // Replicate-all derives the destination for a fresh relation
    let v1 = rel(
        16400,
        "t",
        vec![
            attr(1, "id", INT4OID, true),
            attr(2, "name", TEXTOID, false),
        ],
    );
    let added = SchemaEvent::Added {
        desc: Arc::new(v1.clone()),
    };
    app.apply_at(&added, None, at).await.unwrap();
    let target = mapping
        .snapshot()
        .get(&v1.rel_name)
        .map(|m| m.target.clone())
        .expect("derived mapping");

    // Sorting-key retype: ClickHouse refuses, error names the remedy
    let mut v2 = v1.clone();
    v2.attributes[0].type_oid = INT8OID;
    v2.attributes[0].type_len = 8;
    let diff = SchemaDiff {
        type_changes: vec![(v1.attributes[0].clone(), v2.attributes[0].clone())],
        ..SchemaDiff::default()
    };
    let retyped = SchemaEvent::Changed {
        old: Arc::new(v1.clone()),
        new: Arc::new(v2),
        diff,
    };
    let e = app.apply_at(&retyped, None, at).await.unwrap_err();
    assert!(
        matches!(&e, EmitterError::Config(m) if m.contains("rebuild destination manually")),
        "{e}"
    );

    // strategy=drop removes the destination and forgets the mapping
    let dropped = SchemaEvent::Dropped {
        oid: v1.oid,
        rel_name: v1.rel_name.clone(),
        partition: None,
    };
    app.apply_at(&dropped, None, at).await.unwrap();
    assert_eq!(app.stats.drops_applied, 1);
    assert!(mapping.snapshot().get(&v1.rel_name).is_none());
    let exists = ch
        .query(&format!("EXISTS TABLE {}", target.sql()))
        .expect("exists query");
    assert_eq!(exists.trim(), "0");

    let mut client = connect_client(&emitter).await.expect("connect");
    let e = query_strings(&mut client, "SELECT nope FROM nowhere")
        .await
        .unwrap_err();
    assert!(matches!(e, EmitterError::ServerException { .. }), "{e}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wide_numeric_follows_decimal512_probe() {
    const WIDE: &str = "ddl_wide";
    if !fx::tools::clickhouse_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let ch = fx::ChServer::spawn(tempfile::tempdir().unwrap(), slot.ch_tcp, slot.ch_http)
        .expect("spawn ch");
    let emitter = EmitterConfig {
        conn: InstanceConfig {
            host: "127.0.0.1".into(),
            port: slot.ch_tcp,
            database: WIDE.into(),
            ..Default::default()
        },
        compression: CompressionChoice::None,
        ..Default::default()
    };
    let probe = ensure_boot_database(&emitter).await.expect("probe");
    assert!(probe.created);
    let families = ch
        .query("SELECT count() FROM system.data_type_families WHERE name = 'Decimal512'")
        .expect("type families");
    assert_eq!(probe.server_version.decimal512(), families.trim() == "1");
    if probe.server_version.decimal512() {
        // Destination made before ClickHouse upgrade
        ch.query(&format!(
            "CREATE TABLE {WIDE}.public_kept (id Int32, amount Nullable(String)) \
             ENGINE = MergeTree ORDER BY id"
        ))
        .expect("pre-upgrade table");
    }
    let resolved = Arc::new(ResolvedConfig {
        column_rules: Arc::new(ColumnRules::default().with_server_version(probe.server_version)),
        ..ResolvedConfig::default()
    });
    let boot = DdlBoot {
        target_database: WIDE.into(),
        source_database: "app".into(),
        soft_delete: false,
        system: Arc::default(),
        replicate_all: true,
        auto_create_name_all: None,
        runtime_config_schema: None,
    };
    let cfg = DdlConfig::from_resolved(&resolved, boot);
    let mapping = walshadow::mapping::mapping_handle(HashMap::default());
    let dest = DestEmitter::new(Arc::new(emitter), None);
    let mut app = DdlApplicator::new(dest, cfg, mapping.clone(), watch::channel(resolved).1)
        .await
        .expect("applicator connects");
    let mut amount = attr(2, "amount", NUMERICOID, false);
    amount.typmod = ((100 << 16) | 2) + 4;
    let fresh = if probe.server_version.decimal512() {
        "Nullable(Decimal(100, 2))"
    } else {
        "Nullable(String)"
    };
    for (oid, name, want) in [(16410, "kept", "Nullable(String)"), (16411, "fresh", fresh)] {
        let desc = rel(
            oid,
            name,
            vec![attr(1, "id", INT4OID, true), amount.clone()],
        );
        let added = SchemaEvent::Added {
            desc: Arc::new(desc.clone()),
        };
        let predicted = app
            .predict_route_mapping(&added, &mapping.snapshot(), None)
            .await
            .expect("predict");
        app.apply_at(&added, None, Stamp::default()).await.unwrap();
        let snapshot = mapping.snapshot();
        let applied = snapshot.get(&desc.rel_name).expect("derived mapping");
        assert_eq!(
            predicted,
            Some((desc.rel_name, Some(applied.as_ref().clone())))
        );
        assert_eq!(applied.columns[1].target_type, want, "{name}");
        let stored = ch
            .query(&format!(
                "SELECT type FROM system.columns \
                 WHERE database = '{WIDE}' AND table = 'public_{name}' AND name = 'amount'"
            ))
            .expect("destination type");
        assert_eq!(stored.trim(), want, "{name}");
    }
}

/// Mapped and added columns take types an existing destination holds, in
/// prediction and apply alike
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn existing_destination_types_win() {
    const ADOPT: &str = "ddl_adopt";
    if !fx::tools::clickhouse_available() {
        return;
    }
    let slot = fx::Ports::alloc();
    let ch = fx::ChServer::spawn(tempfile::tempdir().unwrap(), slot.ch_tcp, slot.ch_http)
        .expect("spawn ch");
    ch.query(&format!("CREATE DATABASE {ADOPT}"))
        .expect("create db");
    ch.query(&format!(
        "CREATE TABLE {ADOPT}.pinned (id Int32, n Int64, extra Int64) \
         ENGINE = MergeTree ORDER BY id"
    ))
    .expect("operator table");
    let emitter = EmitterConfig {
        conn: InstanceConfig {
            host: "127.0.0.1".into(),
            port: slot.ch_tcp,
            database: ADOPT.into(),
            ..Default::default()
        },
        compression: CompressionChoice::None,
        ..Default::default()
    };
    let resolved = Arc::new(ResolvedConfig::default());
    let boot = DdlBoot {
        target_database: ADOPT.into(),
        source_database: "app".into(),
        soft_delete: false,
        system: Arc::default(),
        replicate_all: false,
        auto_create_name_all: None,
        runtime_config_schema: None,
    };
    let column = |src_attnum, name: &str, ty: &str| ColumnMapping {
        src_attnum,
        target_name: name.into(),
        target_type: ty.into(),
        type_pinned: true,
    };
    let rel_name = RelName::new("public", "pinned");
    let mapping = walshadow::mapping::mapping_handle(HashMap::from_iter([(
        rel_name.clone(),
        TableMapping {
            target: TableTarget::new(ADOPT, "pinned"),
            columns: vec![column(1, "id", "Int32"), column(2, "n", "Int32")],
            tees: vec![Tee {
                table: "pinned_tee".into(),
                ..Tee::default()
            }],
        },
    )]));
    let cfg = DdlConfig::from_resolved(&resolved, boot);
    let dest = DestEmitter::new(Arc::new(emitter), None);
    let mut app = DdlApplicator::new(dest, cfg, mapping.clone(), watch::channel(resolved).1)
        .await
        .expect("applicator connects");
    let before = rel(
        16420,
        "pinned",
        vec![attr(1, "id", INT4OID, true), attr(2, "n", INT4OID, false)],
    );
    let mut after = before.clone();
    // Tee lacks `extra`, so ADD COLUMN must drop a default rendered for text
    after.attributes.push(RelAttr {
        missing_default: Some("abc".into()),
        ..attr(3, "extra", TEXTOID, false)
    });
    let events = [
        SchemaEvent::Added {
            desc: Arc::new(before.clone()),
        },
        SchemaEvent::Changed {
            old: Arc::new(before),
            new: Arc::new(after.clone()),
            diff: SchemaDiff {
                added_columns: vec![after.attributes[2].clone()],
                ..SchemaDiff::default()
            },
        },
    ];
    for event in &events {
        let predicted = app
            .predict_route_mapping(event, &mapping.snapshot(), None)
            .await
            .expect("predict");
        app.apply_at(event, None, Stamp::default()).await.unwrap();
        let applied = mapping.snapshot().get(&rel_name).expect("mapping").clone();
        assert_eq!(
            predicted,
            Some((rel_name.clone(), Some(applied.as_ref().clone())))
        );
    }
    let types: Vec<_> = mapping.snapshot()[&rel_name]
        .columns
        .iter()
        .map(|c| c.target_type.clone())
        .collect();
    assert_eq!(types, ["Int32", "Int64", "Int64"]);
    for table in ["pinned", "pinned_tee"] {
        let stored = ch
            .query(&format!(
                "SELECT groupArray(type) FROM system.columns \
                 WHERE database = '{ADOPT}' AND table = '{table}' \
                 AND name IN ('id', 'n', 'extra')"
            ))
            .expect("destination types");
        assert_eq!(stored.trim(), "['Int32','Int64','Int64']", "{table}");
    }
}

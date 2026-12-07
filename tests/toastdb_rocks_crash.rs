#![cfg(feature = "rocksdb")]

use std::fs::OpenOptions;
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use foldhash::HashSet;
use walshadow::emitter_config::RocksSettings;
use walshadow::manifest::SourceIdentity;
use walshadow::pos::Pos;
use walshadow::toast::fetched::FetchedValue;
use walshadow::toast::{ChunkStore, ToastRow};
use walshadow::toastdb::ToastDb;
use walshadow::xact::spill::ToastDelete;

const DB: u32 = 5;
const REL: u32 = 16_390;
const CHUNKS: u32 = 4;
const CHUNK: usize = 64;
const DIR: &str = "TOASTDB_ROCKS_CRASH_DIR";
const SHADOW: &str = "TOASTDB_ROCKS_CRASH_SHADOW";
const STOP: &str = "stop";
const IDS: &str = "ids";
const DEAD: &str = "dead";
const KILLS: u64 = 6;
const DEATHS: usize = 32;
const LATEST: u64 = u64::MAX >> 1;

fn open(dir: &Path, shadow: Option<bool>) -> ToastDb {
    let store = dir.join("store");
    let Some(shadow) = shadow else {
        return ToastDb::open(&store).unwrap();
    };
    let rocks = RocksSettings {
        cache_bytes: NonZeroUsize::new(32 << 20),
        write_buffer_bytes: NonZeroUsize::new(256 << 10),
        shadow,
        ..RocksSettings::default()
    };
    ToastDb::open_indexed(&store, &rocks).unwrap()
}

fn ids(dir: &Path, name: &str) -> Vec<u32> {
    std::fs::read(dir.join(name))
        .unwrap_or_default()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| u32::from_le_bytes(*b))
        .collect()
}

fn body(id: u32, seq: u32) -> Vec<u8> {
    vec![(id as u8) ^ (seq as u8); CHUNK]
}

fn value(id: u32, lsn: u64) -> Vec<ToastRow> {
    (0..CHUNKS)
        .map(|seq| ToastRow {
            db_oid: DB,
            toast_relid: REL,
            blkno: id,
            offnum: seq as u16 + 1,
            chunk_id: id,
            chunk_seq: seq,
            chunk_data: Bytes::from(body(id, seq)),
            lsn,
        })
        .collect()
}

fn dead(id: u32, lsn: u64) -> Vec<ToastRow> {
    (0..CHUNKS)
        .map(|seq| {
            ToastRow::tombstone(&ToastDelete {
                db_oid: DB,
                toast_relid: REL,
                blkno: id,
                offnum: seq as u16 + 1,
                source_lsn: lsn,
            })
        })
        .collect()
}

async fn fetch(db: &ToastDb, ids: &[u32], max_lsn: u64) -> Vec<bool> {
    let values: Vec<_> = ids
        .iter()
        .map(|&id| (id, CHUNKS as usize * CHUNK))
        .collect();
    let got = db.fetch_many(DB, REL, &values, max_lsn).await.unwrap();
    ids.iter()
        .zip(got)
        .map(|(&id, v)| match v {
            FetchedValue::Assembled(bytes) => {
                let want: Vec<u8> = (0..CHUNKS).flat_map(|seq| body(id, seq)).collect();
                assert_eq!(bytes, want, "value {id} has other bytes");
                true
            }
            FetchedValue::Missing => false,
            other => panic!("value {id} is {other:?}"),
        })
        .collect()
}

async fn write(dir: &Path, shadow: bool) {
    let db = open(dir, Some(shadow));
    let source = SourceIdentity {
        system_id: 1,
        timeline: 1,
        timeline_begin: Pos::ZERO,
    };
    let mut known = ids(dir, IDS);
    let mut next = known.last().map_or(1, |id| id + 10_000);
    let mut lsn = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64;
    let append = |name| {
        OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(name))
            .unwrap()
    };
    let (mut born_log, mut dead_log) = (append(IDS), append(DEAD));
    let mut round = 0u64;
    while !dir.join(STOP).exists() {
        let mut rows = Vec::new();
        let born: Vec<u32> = (next..next + 64).collect();
        next += 64;
        for &id in &born {
            lsn += 1;
            rows.extend(value(id, lsn));
        }
        let killed: Vec<u32> = known
            .iter()
            .rev()
            .skip(256)
            .step_by(3)
            .take(DEATHS)
            .copied()
            .collect();
        for &id in &killed {
            lsn += 1;
            rows.extend(dead(id, lsn));
        }
        db.put(&rows).await.unwrap();
        db.cover(&source, Pos::new(lsn)).await.unwrap();
        for id in &born {
            born_log.write_all(&id.to_le_bytes()).unwrap();
        }
        for id in &killed {
            dead_log.write_all(&id.to_le_bytes()).unwrap();
        }
        known.extend(&born);
        let recent: Vec<u32> = known.iter().rev().step_by(7).take(32).copied().collect();
        fetch(&db, &recent, lsn).await;
        fetch(&db, &recent, lsn - 300).await;
        round += 1;
        if round.is_multiple_of(4) {
            db.reclaim(Pos::new(lsn - 2_000)).await.unwrap();
        }
        if round.is_multiple_of(16) {
            db.checkpoint().await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "child of the kill tests"]
async fn writer_child() {
    let Some(dir) = std::env::var_os(DIR) else {
        return;
    };
    write(Path::new(&dir), std::env::var_os(SHADOW).is_some()).await;
}

fn child(dir: &Path, shadow: bool) -> std::process::Child {
    let mut writer = Command::new(std::env::current_exe().unwrap());
    writer
        .args(["--ignored", "--exact", "writer_child", "--nocapture"])
        .env(DIR, dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    if shadow {
        writer.env(SHADOW, "1");
    }
    writer.spawn().unwrap()
}

async fn verify(dir: &Path, shadow: bool, kills: usize, what: &str) -> bool {
    let db = open(dir, Some(shadow));
    let known = ids(dir, IDS);
    let gone: HashSet<u32> = ids(dir, DEAD).into_iter().collect();
    let (mut alive, mut calls, mut unexplained) = (0, 0, 0);
    for batch in known.chunks(32) {
        calls += 1;
        for (id, found) in batch.iter().zip(fetch(&db, batch, LATEST).await) {
            alive += usize::from(found);
            assert!(
                !(found && gone.contains(id)),
                "{what}: dead value {id} reads back"
            );
            unexplained += usize::from(!found && !gone.contains(id));
        }
    }
    assert!(alive > 0, "{what}: nothing to read");
    assert!(
        unexplained <= DEATHS * kills,
        "{what}: {unexplained} live values are missing"
    );
    let stats = db.shadow_stats().unwrap();
    assert!(!stats.broken, "{what}: rocks index stopped");
    assert_eq!(stats.mismatches, 0, "{what}: plans differ");
    if shadow {
        assert_eq!(stats.plans, calls, "{what}: lookups compared");
    }
    eprintln!(
        "{what}: {} values, {alive} alive, rebuilt {}, imported {}",
        known.len(),
        stats.rebuilt,
        stats.imported
    );
    stats.rebuilt
}

async fn survives_kills(shadow: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::create_dir(dir.join("store")).unwrap();
    for cycle in 0..KILLS {
        let before = ids(dir, IDS).len();
        let mut writer = child(dir, shadow);
        let deadline = Instant::now() + Duration::from_secs(60);
        while ids(dir, IDS).len() < before + 256 {
            assert!(
                Instant::now() < deadline,
                "kill {cycle}: writer made no progress"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        std::thread::sleep(Duration::from_millis(cycle * 211 % 600));
        writer.kill().unwrap();
        writer.wait().unwrap();
        let rebuilt = verify(dir, shadow, cycle as usize + 1, &format!("kill {cycle}")).await;
        assert!(
            shadow || !rebuilt,
            "kill {cycle}: primary index was rebuilt"
        );
    }
    let mut writer = child(dir, shadow);
    std::thread::sleep(Duration::from_secs(1));
    std::fs::write(dir.join(STOP), []).unwrap();
    assert!(writer.wait().unwrap().success(), "writer exits cleanly");
    let rebuilt = verify(dir, shadow, KILLS as usize, "clean stop").await;
    assert!(!rebuilt, "a clean stop keeps the rocks index");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rocks_index_survives_kills() {
    survives_kills(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rocks_shadow_survives_kills() {
    survives_kills(true).await;
}

async fn fill(db: &ToastDb, all: &[u32]) {
    let mut lsn = 100;
    for batch in all.chunks(100) {
        let mut rows = Vec::new();
        for &id in batch {
            lsn += 1;
            rows.extend(value(id, lsn));
        }
        db.put(&rows).await.unwrap();
        if batch[0] % 1_000 == 1 {
            db.checkpoint().await.unwrap();
        }
    }
    let mut rows = Vec::new();
    for &id in all.iter().step_by(5) {
        lsn += 1;
        rows.extend(dead(id, lsn));
    }
    db.put(&rows).await.unwrap();
    db.sync().await.unwrap();
}

async fn alive(db: &ToastDb, all: &[u32], max_lsn: u64) -> usize {
    let mut alive = 0;
    for batch in all.chunks(32) {
        alive += fetch(db, batch, max_lsn)
            .await
            .into_iter()
            .filter(|f| *f)
            .count();
    }
    alive
}

async fn takes_over_an_existing_store(shadow: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::create_dir(dir.join("store")).unwrap();
    let all: Vec<u32> = (1..=3_000).collect();
    fill(&open(dir, None), &all).await;
    {
        let db = open(dir, Some(shadow));
        let stats = db.shadow_stats().unwrap();
        assert!(stats.rebuilt && stats.imported > 0, "built from the store");
        assert_eq!(alive(&db, &all, LATEST).await, 2_400);
        assert_eq!(alive(&db, &all, 1_000).await, 900);
    }
    if !shadow {
        let plain = ToastDb::open(&dir.join("store"))
            .err()
            .expect("open refused");
        assert!(plain.to_string().contains("keeps its index in RocksDB"));
    }
    let db = open(dir, Some(shadow));
    assert!(!db.shadow_stats().unwrap().rebuilt, "kept across reopen");
    assert_eq!(alive(&db, &all, LATEST).await, 2_400);
    db.reset().unwrap();
    db.put(&value(7, 10)).await.unwrap();
    assert_eq!(fetch(&db, &[7, 8, 9], 20).await, [true, false, false]);
    let stats = db.shadow_stats().unwrap();
    assert!(!stats.broken);
    assert_eq!(stats.mismatches, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rocks_index_takes_over_an_existing_store() {
    takes_over_an_existing_store(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rocks_shadow_attaches_to_an_existing_store() {
    takes_over_an_existing_store(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rocks_index_takes_over_from_a_shadow() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::create_dir(dir.join("store")).unwrap();
    let all: Vec<u32> = (1..=3_000).collect();
    fill(&open(dir, Some(true)), &all).await;
    let db = open(dir, Some(false));
    assert_eq!(alive(&db, &all, LATEST).await, 2_400);
    drop(db);
    assert_eq!(alive(&open(dir, Some(false)), &all, LATEST).await, 2_400);
}

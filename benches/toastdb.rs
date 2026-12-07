//! ToastDb load, fetch, churn and reopen against an on-disk store.
//! `cargo bench --bench toastdb -- --dir <ext4 dir>`

use std::fs::File;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::Parser;
use foldhash::HashSet;
use walshadow::manifest::SourceIdentity;
use walshadow::pos::Pos;
use walshadow::toast::fetched::FetchedValue;
use walshadow::toast::{ChunkStore, ToastRow};
use walshadow::toastdb::ToastDb;

#[global_allocator]
static GLOBAL: walshadow::mimalloc::MiMalloc = walshadow::mimalloc::MiMalloc;

/// PG `TOAST_TUPLES_PER_PAGE`
const PER_PAGE: u64 = 4;
const DB: u32 = 5;
const REL: u32 = 16_390;

#[derive(Debug, Parser)]
struct Args {
    /// Store directory, keep off tmpfs
    #[arg(long, default_value = "target/toastdb-bench")]
    dir: PathBuf,
    #[arg(long, default_value_t = 200_000)]
    values: u64,
    #[arg(long, default_value_t = 4)]
    chunks_per_value: u64,
    /// Rows per put, one durable commit each
    #[arg(long, default_value_t = 4096)]
    batch: usize,
    #[arg(long, default_value_t = 200_000)]
    updates: u64,
    /// Concurrent fetchers during churn
    #[arg(long, default_value_t = 2)]
    readers: usize,
    #[arg(long, default_value_t = 32)]
    fetch_batch: usize,
    #[arg(long, default_value_t = 2000)]
    fetches: usize,
    /// Puts the release floor trails head by
    #[arg(long, default_value_t = 4)]
    floor_lag: usize,
    /// Bodies from a small word list, so lz4 has something to find
    #[arg(long)]
    text: bool,
    /// Chunk body bytes, PG `TOAST_MAX_CHUNK_SIZE` at 8 KiB pages by default
    #[arg(long, default_value_t = 1996)]
    chunk_bytes: usize,
    /// Shadow the index with RocksDB, unset tuning flags take `[toast.rocksdb]` defaults
    #[cfg(feature = "rocksdb")]
    #[arg(long)]
    rocks: bool,
    #[cfg(feature = "rocksdb")]
    #[arg(long, default_value_t = 0)]
    rocks_cache_mib: usize,
    #[cfg(feature = "rocksdb")]
    #[arg(long, default_value_t = 0)]
    rocks_block_kib: usize,
    #[cfg(feature = "rocksdb")]
    #[arg(long, default_value_t = 0)]
    rocks_buffer_mib: usize,
    #[cfg(feature = "rocksdb")]
    #[arg(long, default_value_t = 0)]
    rocks_width: u32,
    #[cfg(feature = "rocksdb")]
    #[arg(long)]
    rocks_lz4: bool,
    /// Keep the built-in index serving reads and compare RocksDB against it
    #[cfg(feature = "rocksdb")]
    #[arg(long)]
    rocks_shadow: bool,
}

fn open(dir: &Path, args: &Args) -> ToastDb {
    #[cfg(feature = "rocksdb")]
    if args.rocks {
        use std::num::{NonZeroU32, NonZeroUsize};
        use walshadow::emitter_config::{RocksCompression, RocksSettings};
        let rocks = RocksSettings {
            cache_bytes: NonZeroUsize::new(args.rocks_cache_mib << 20),
            block_bytes: NonZeroUsize::new(args.rocks_block_kib << 10),
            write_buffer_bytes: NonZeroUsize::new(args.rocks_buffer_mib << 20),
            merge_width: NonZeroU32::new(args.rocks_width),
            shadow: args.rocks_shadow,
            compression: if args.rocks_lz4 {
                RocksCompression::Lz4
            } else {
                RocksCompression::Zstd
            },
        };
        return ToastDb::open_indexed(dir, &rocks).unwrap();
    }
    #[cfg(not(feature = "rocksdb"))]
    let _ = args;
    ToastDb::open(dir).unwrap()
}

fn runs_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".run"))
        .filter_map(|e| e.metadata().ok())
        .map(|m| m.len())
        .sum()
}

fn index_report(store: &ToastDb, dir: &Path, what: &str, births: u64, base: &mut Base) {
    let written = store.index_written();
    println!(
        "  {what} index lsm: wrote {:.1} MiB, {:.1} B/chunk, disk {:.1} MiB",
        mib(written - base.lsm),
        (written - base.lsm) as f64 / births.max(1) as f64,
        mib(runs_bytes(dir)),
    );
    base.lsm = written;
    #[cfg(feature = "rocksdb")]
    if let Some(r) = store.shadow_stats() {
        let wrote = r.flush_bytes + r.compaction_bytes;
        println!(
            "  {what} index rocks: wrote {:.1} MiB (flush {:.1}, compaction {:.1}), {:.1} B/chunk, disk {:.1} MiB, cache {:.1} MiB, released {}, unlinked {}, freed {:.0} MiB",
            mib(wrote - base.rocks),
            mib(r.flush_bytes - base.flush),
            mib(r.compaction_bytes - base.compaction),
            (wrote - base.rocks) as f64 / births.max(1) as f64,
            mib(r.disk_bytes),
            mib(r.cache_bytes),
            r.released,
            r.unlinked,
            mib(r.freed_bytes),
        );
        println!(
            "  {what} plans {} mismatched {} relocated {}, candidates {} rejected {}, plan time lsm {:.2?} rocks {:.2?}",
            r.plans - base.plans,
            r.mismatches,
            r.moved,
            r.candidates,
            r.rejected,
            r.lsm_plan - base.lsm_plan,
            r.rocks_plan - base.rocks_plan,
        );
        base.rocks = wrote;
        base.flush = r.flush_bytes;
        base.compaction = r.compaction_bytes;
        println!(
            "  {what} rocks cache: data hits {} misses {}",
            r.data_hits, r.data_misses,
        );
        base.plans = r.plans;
        base.lsm_plan = r.lsm_plan;
        base.rocks_plan = r.rocks_plan;
    }
}

#[derive(Default)]
struct Base {
    lsm: u64,
    #[cfg(feature = "rocksdb")]
    rocks: u64,
    #[cfg(feature = "rocksdb")]
    flush: u64,
    #[cfg(feature = "rocksdb")]
    compaction: u64,
    #[cfg(feature = "rocksdb")]
    plans: u64,
    #[cfg(feature = "rocksdb")]
    lsm_plan: Duration,
    #[cfg(feature = "rocksdb")]
    rocks_plan: Duration,
}

async fn put_durable(db: &ToastDb, rows: &[ToastRow]) {
    let Some(last) = rows.last() else {
        return;
    };
    db.put(rows).await.unwrap();
    let source = SourceIdentity {
        system_id: 1,
        timeline: 1,
        timeline_begin: Pos::ZERO,
    };
    db.cover(&source, Pos::new(last.lsn)).await.unwrap();
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    fn body(&mut self, len: usize) -> Bytes {
        let mut v = Vec::with_capacity(len + 8);
        while v.len() < len {
            v.extend_from_slice(&self.next().to_le_bytes());
        }
        v.truncate(len);
        v.into()
    }

    /// Words drawn from 64 random ones
    fn text(&mut self, len: usize) -> Bytes {
        let mut v = Vec::with_capacity(len + 16);
        while v.len() < len {
            let mut w = Rng(0x2545_F491_4F6C_DD1D ^ (self.below(64) + 1));
            for _ in 0..3 + w.below(6) {
                v.push(b'a' + w.below(26) as u8);
            }
            v.push(b' ');
        }
        v.truncate(len);
        v.into()
    }
}

fn tid_at(n: u64) -> (u32, u16) {
    ((n / PER_PAGE) as u32, (n % PER_PAGE) as u16 + 1)
}

fn birth(tid: (u32, u16), id: u32, seq: u32, lsn: u64, data: Bytes) -> ToastRow {
    ToastRow {
        db_oid: DB,
        toast_relid: REL,
        blkno: tid.0,
        offnum: tid.1,
        chunk_id: id,
        chunk_seq: seq,
        chunk_data: data,
        lsn,
    }
}

fn death(tid: (u32, u16), lsn: u64) -> ToastRow {
    birth(tid, 0, 0, lsn, Bytes::new())
}

#[derive(Default)]
struct Lat(Vec<Duration>);

impl Lat {
    fn time<T>(&mut self, started: Instant, v: T) -> T {
        self.0.push(started.elapsed());
        v
    }

    fn report(&mut self, what: &str, bytes: u64) {
        self.0.sort_unstable();
        let total: Duration = self.0.iter().sum();
        let pct = |p: f64| {
            let i = ((self.0.len() as f64 * p) as usize).min(self.0.len().saturating_sub(1));
            self.0.get(i).copied().unwrap_or_default()
        };
        println!(
            "  {what:<14} n={:<7} p50={:>9.1?} p99={:>9.1?} max={:>9.1?} sum={:>8.2?} {:>8.1} MiB/s",
            self.0.len(),
            pct(0.5),
            pct(0.99),
            pct(1.0),
            total,
            bytes as f64 / (1 << 20) as f64 / total.as_secs_f64().max(1e-9),
        );
    }
}

fn proc_field(file: &str, key: &str) -> u64 {
    let text = std::fs::read_to_string(file).unwrap_or_default();
    text.lines()
        .find_map(|l| l.strip_prefix(key))
        .and_then(|v| v.split_whitespace().next()?.parse().ok())
        .unwrap_or(0)
}

fn written() -> u64 {
    proc_field("/proc/self/io", "write_bytes:")
}

fn rss_mib() -> (u64, u64) {
    let f = "/proc/self/status";
    (proc_field(f, "VmRSS:") >> 10, proc_field(f, "VmHWM:") >> 10)
}

fn dir_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok()?.metadata().ok())
        .map(|m| std::os::unix::fs::MetadataExt::blocks(&m) * 512)
        .sum()
}

/// Evict store files from page cache
fn evict(dir: &Path) {
    for e in std::fs::read_dir(dir).unwrap().flatten() {
        let f = File::open(e.path()).unwrap();
        // SAFETY: fd is open for the call
        unsafe { libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
    }
}

fn mib(b: u64) -> f64 {
    b as f64 / (1 << 20) as f64
}

struct Workload {
    rng: Rng,
    lsn: u64,
    next_id: u32,
    next_slot: u64,
    /// Live value id and its TIDs
    live: Vec<(u32, Vec<(u32, u16)>)>,
    /// Slots a death freed, reusable once vacuum would have pruned them
    free: std::collections::VecDeque<(u64, (u32, u16))>,
    chunks: u64,
    chunk: usize,
    births: u64,
    text: bool,
}

impl Workload {
    fn value(&mut self, tids: Vec<(u32, u16)>, out: &mut Vec<ToastRow>) {
        let id = self.next_id;
        self.next_id += 1;
        for (seq, &tid) in tids.iter().enumerate() {
            self.lsn += 64;
            let data = if self.text {
                self.rng.text(self.chunk)
            } else {
                self.rng.body(self.chunk)
            };
            self.births += 1;
            out.push(birth(tid, id, seq as u32, self.lsn, data));
        }
        self.live.push((id, tids));
    }

    fn fresh(&mut self) -> Vec<(u32, u16)> {
        let tids = (self.next_slot..self.next_slot + self.chunks)
            .map(tid_at)
            .collect();
        self.next_slot += self.chunks;
        tids
    }

    /// Replace a random live value, reusing slots freed `lag` updates ago
    fn update(&mut self, step: u64, lag: u64, out: &mut Vec<ToastRow>) {
        let j = self.rng.below(self.live.len() as u64) as usize;
        let (_, old) = self.live.swap_remove(j);
        for &tid in &old {
            self.lsn += 64;
            out.push(death(tid, self.lsn));
            self.free.push_back((step, tid));
        }
        let mut tids = Vec::with_capacity(self.chunks as usize);
        while tids.len() < self.chunks as usize
            && self.free.front().is_some_and(|(at, _)| at + lag <= step)
        {
            tids.push(self.free.pop_front().unwrap().1);
        }
        if tids.is_empty() {
            tids = self.fresh();
        } else {
            while tids.len() < self.chunks as usize {
                let n = self.next_slot;
                self.next_slot += 1;
                tids.push(tid_at(n));
            }
        }
        self.value(tids, out);
    }
}

async fn put(store: &ToastDb, rows: &mut Vec<ToastRow>, lat: &mut Lat) {
    if rows.is_empty() {
        return;
    }
    let started = Instant::now();
    put_durable(store, rows).await;
    lat.time(started, ());
    rows.clear();
}

async fn fetch_round(store: &ToastDb, ids: &[u32], size: usize, max_lsn: u64) -> usize {
    let values: Vec<_> = ids.iter().map(|&id| (id, size)).collect();
    let got = store.fetch_many(DB, REL, &values, max_lsn).await.unwrap();
    got.iter()
        .filter(|v| matches!(v, FetchedValue::Assembled(_)))
        .count()
}

async fn fetch_phase(store: &ToastDb, w: &mut Workload, args: &Args, what: &str) {
    let size = (args.chunks_per_value as usize) * args.chunk_bytes;
    let mut lat = Lat::default();
    let mut assembled = 0;
    for _ in 0..args.fetches {
        let ids: Vec<u32> = (0..args.fetch_batch)
            .map(|_| w.live[w.rng.below(w.live.len() as u64) as usize].0)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let started = Instant::now();
        assembled += lat.time(started, fetch_round(store, &ids, size, w.lsn).await);
    }
    lat.report(what, (assembled * size) as u64);
}

async fn bench(args: &Args) {
    let dir = &args.dir.join("toastdb");
    let _ = std::fs::remove_dir_all(dir);
    let mut store = open(dir, args);
    let mut base = Base::default();
    let mut w = Workload {
        rng: Rng(0x9E37_79B9_7F4A_7C15),
        lsn: 0,
        next_id: 1,
        next_slot: 0,
        live: Vec::new(),
        free: Default::default(),
        chunks: args.chunks_per_value,
        chunk: args.chunk_bytes,
        births: 0,
        text: args.text,
    };
    let chunk_bytes = |rows: u64| rows * args.chunk_bytes as u64;
    println!(
        "{} values x {} chunks ({:.0} MiB), batch {} rows",
        args.values,
        args.chunks_per_value,
        mib(chunk_bytes(args.values * args.chunks_per_value)),
        args.batch
    );

    let io0 = written();
    let started = Instant::now();
    let mut lat = Lat::default();
    let mut rows = Vec::with_capacity(args.batch + 64);
    for _ in 0..args.values {
        let tids = w.fresh();
        w.value(tids, &mut rows);
        if rows.len() >= args.batch {
            put(&store, &mut rows, &mut lat).await;
        }
    }
    put(&store, &mut rows, &mut lat).await;
    let load = chunk_bytes(args.values * args.chunks_per_value);
    lat.report("load put", load);
    let (rss, _) = rss_mib();
    let elapsed = started.elapsed();
    println!(
        "  load {elapsed:.2?}, {:.1} MiB/s, written {:.2}x input, disk {:.0} MiB, rss {rss} MiB",
        mib(load) / elapsed.as_secs_f64(),
        (written() - io0) as f64 / load as f64,
        mib(dir_bytes(dir)),
    );
    store.checkpoint().await.unwrap();
    index_report(&store, dir, "load", w.births, &mut base);

    if args.fetches != 0 {
        fetch_phase(&store, &mut w, args, "fetch warm").await;
        drop(store);
        store = open(dir, args);
        base = Base::default();
        evict(dir);
        fetch_phase(&store, &mut w, args, "fetch cold").await;
    }

    // Churn with concurrent fetchers at head
    let stop = Arc::new(AtomicBool::new(false));
    let head = Arc::new(AtomicU64::new(w.lsn));
    let live_ids = Arc::new(Mutex::new(w.live.iter().map(|v| v.0).collect::<Vec<_>>()));
    let readers: Vec<_> = (0..args.readers)
        .map(|r| {
            let (store, stop, head, ids) =
                (store.clone(), stop.clone(), head.clone(), live_ids.clone());
            let (size, batch) = (
                args.chunks_per_value as usize * args.chunk_bytes,
                args.fetch_batch,
            );
            tokio::spawn(async move {
                let mut rng = Rng(0xD1B5_4A32_D192_ED03 ^ (r as u64 + 1));
                let mut lat = Lat::default();
                let mut got = 0;
                while !stop.load(Ordering::Relaxed) {
                    let pick: Vec<u32> = {
                        let ids = ids.lock().unwrap();
                        (0..batch)
                            .map(|_| ids[rng.below(ids.len() as u64) as usize])
                            .collect::<HashSet<_>>()
                            .into_iter()
                            .collect()
                    };
                    let started = Instant::now();
                    let max = head.load(Ordering::Acquire);
                    got += lat.time(started, fetch_round(&store, &pick, size, max).await);
                }
                (lat, got * size)
            })
        })
        .collect();
    let io0 = written();
    let births0 = w.births;
    let started = Instant::now();
    let mut lat = Lat::default();
    let mut release = Lat::default();
    let mut floors = std::collections::VecDeque::new();
    let mut lag_bytes = 0;
    let mut peak = dir_bytes(dir);
    let mut puts = 0u64;
    for step in 0..args.updates {
        w.update(step, 64, &mut rows);
        if rows.len() >= args.batch {
            lag_bytes += rows.iter().map(|r| r.chunk_data.len() as u64).sum::<u64>();
            put(&store, &mut rows, &mut lat).await;
            puts += 1;
            if puts.is_multiple_of(16) {
                peak = peak.max(dir_bytes(dir));
            }
            if args.readers != 0 {
                head.store(w.lsn, Ordering::Release);
                *live_ids.lock().unwrap() = w.live.iter().map(|v| v.0).collect();
            }
            floors.push_back(w.lsn);
            if floors.len() > args.floor_lag {
                let floor = floors.pop_front().unwrap();
                let started = Instant::now();
                let done = store.reclaim(Pos::new(floor)).await;
                release.time(started, done).unwrap();
            }
        }
    }
    lag_bytes += rows.iter().map(|r| r.chunk_data.len() as u64).sum::<u64>();
    put(&store, &mut rows, &mut lat).await;
    stop.store(true, Ordering::Relaxed);
    let elapsed = started.elapsed();
    lat.report("churn put", lag_bytes);
    release.report("release", 0);
    for r in readers {
        let (mut l, bytes) = r.await.unwrap();
        l.report("churn fetch", bytes as u64);
    }
    let (rss, hwm) = rss_mib();
    let dropped = store.released();
    let (ram, memtable, runs) = store.index_ram();
    println!(
        "  index ram {:.1} MiB in {runs} runs, {memtable} memtable entries",
        mib(ram as u64)
    );
    println!(
        "  churn {elapsed:.2?}, {:.0} updates/s, {:.1} MiB/s, dropped {dropped}, written {:.2}x input, disk {:.0} MiB, rss {rss} MiB, peak {hwm} MiB",
        args.updates as f64 / elapsed.as_secs_f64(),
        mib(lag_bytes) / elapsed.as_secs_f64(),
        (written() - io0) as f64 / lag_bytes.max(1) as f64,
        mib(dir_bytes(dir)),
    );
    store.checkpoint().await.unwrap();
    index_report(&store, dir, "churn", w.births - births0, &mut base);
    println!(
        "  churn peak disk {:.0} MiB, live bodies {:.0} MiB",
        mib(peak),
        mib(w.live.len() as u64 * args.chunks_per_value * args.chunk_bytes as u64),
    );

    drop(store);
    let started = Instant::now();
    store = open(dir, args);
    println!("  reopen {:.2?}", started.elapsed());
    if args.fetches != 0 {
        fetch_phase(&store, &mut w, args, "fetch reopen").await;
    }
    let (_, hwm) = rss_mib();
    println!("  peak rss {hwm} MiB");
}

fn main() {
    if std::env::args().any(|a| a == "--list") {
        println!("toastdb: benchmark");
        return;
    }
    let args = Args::parse_from(std::env::args().filter(|a| a != "--bench"));
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(bench(&args));
}

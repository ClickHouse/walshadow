//! Oracle batch cost against a real shadow Postgres and a real `ENCODE_NATIVE`.
//! Reports what one batch costs end to end, alone and with the bridge pool
//! saturated
//!
//! ```text
//! cargo bench --bench oracle_batch -- --rows 100000 --workers 4
//! ```
//!
//! Needs `initdb` on PATH and `pgext/walshadow.so` built against that major,
//! says so and skips otherwise.
//!
//! `harness = false`, so nextest lists it by answering `--list`.

// Matches `walshadow-stream`, whose allocator is not glibc's. Request
// buffers here are allocated and freed at 32 MiB, which is exactly where
// allocators differ most
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clickhouse_c::Allocator;
use walshadow::mimalloc;
use walshadow::oracle::{Oracle, OracleCell, OracleColumnBuf, OracleRequestColumn};
use walshadow::schema::NUMERICOID;
use walshadow::shadow::{BridgeConf, Shadow, ShadowConfig};
use walshadow::task_scope;

/// Port outside the integration suites' allocation
const PG_PORT: u16 = 55450;
/// Short-form numeric for 42: header 0x8000, one base-10000 digit
fn numeric_42() -> Vec<u8> {
    let mut out = 0x8000u16.to_le_bytes().to_vec();
    out.extend_from_slice(&42i16.to_le_bytes());
    out
}

struct Args {
    rows: usize,
    workers: usize,
    iters: usize,
}

impl Default for Args {
    fn default() -> Self {
        Self {
            rows: 100_000,
            workers: 4,
            iters: 8,
        }
    }
}

fn usage() -> ! {
    eprintln!("usage: [--rows N] [--workers N] [--iters N]");
    std::process::exit(2);
}

fn pg_available() -> bool {
    Command::new("initdb")
        .arg("--version")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn pgext_dir() -> Option<PathBuf> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("pgext");
    dir.join("walshadow.so").is_file().then_some(dir)
}

struct StopOnDrop {
    sh: Shadow,
}

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        let _ = self.sh.stop();
    }
}

fn start_shadow(tmp: &tempfile::TempDir, lib_dir: PathBuf, workers: usize) -> StopOnDrop {
    let mut cfg = ShadowConfig::new(tmp.path().join("data"), tmp.path().join("filtered"));
    cfg.port = PG_PORT;
    cfg.socket_dir = tmp.path().join("sock");
    cfg.ctl_timeout = Duration::from_secs(60);
    let mut bridge = BridgeConf::in_dir(&cfg.socket_dir);
    bridge.library_dir = Some(lib_dir);
    bridge.workers = workers;
    cfg.bridge = Some(bridge);
    std::fs::create_dir_all(&cfg.filter_out_dir).unwrap();
    std::fs::create_dir_all(&cfg.socket_dir).unwrap();
    let sh = Shadow::new(cfg);
    sh.initdb().expect("initdb");
    sh.write_base_conf().expect("write_base_conf");
    sh.start().expect("start");
    StopOnDrop { sh }
}

fn cells(oid: u32, body: &[u8], rows: usize) -> OracleColumnBuf {
    let mut buf = OracleColumnBuf::string(oid, -1);
    for _ in 0..rows {
        buf.push(OracleCell::DiskRaw(body.to_vec()));
    }
    buf
}

async fn one_batch(oracle: &Oracle, buf: &OracleColumnBuf, rows: usize) -> Duration {
    let columns = [OracleRequestColumn {
        ordinal: 0,
        name: "c0",
        target_type: "String",
        buf,
    }];
    let started = Instant::now();
    let block = oracle
        .encode_batch(
            Oracle::ANY_DATABASE,
            &columns,
            rows,
            Allocator::global(&mimalloc::MiMalloc),
        )
        .await
        .expect("oracle answers");
    let elapsed = started.elapsed();
    assert_eq!(
        block
            .column(0)
            .and_then(|c| c.string())
            .expect("string")
            .0
            .len(),
        rows,
    );
    elapsed
}

/// Mean batch latency, `iters` batches in flight `concurrency` at a time
async fn batches(
    oracle: Arc<Oracle>,
    buf: Arc<OracleColumnBuf>,
    rows: usize,
    iters: usize,
    concurrency: usize,
) -> (Duration, Duration) {
    let started = Instant::now();
    let mut sum = Duration::ZERO;
    let mut left = iters;
    while left > 0 {
        let wave = concurrency.min(left);
        let mut set = Vec::new();
        for _ in 0..wave {
            let oracle = oracle.clone();
            let buf = buf.clone();
            set.push(task_scope::spawn(async move {
                one_batch(&oracle, &buf, rows).await
            }));
        }
        for h in set {
            sum += h.await.unwrap();
        }
        left -= wave;
    }
    (sum / iters as u32, started.elapsed() / iters as u32)
}

async fn bench_roundtrip(args: &Args) {
    let Some(lib_dir) = pgext_dir() else {
        println!("skip, pgext/walshadow.so missing (make -C pgext)");
        return;
    };
    if !pg_available() {
        println!("skip, no initdb on PATH");
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let guard = start_shadow(&tmp, lib_dir, args.workers);
    let socket = guard.sh.bridge_socket().expect("bridge configured");

    let disk = Arc::new(cells(NUMERICOID, &numeric_42(), args.rows));
    let req_bytes = |b: &OracleColumnBuf| b.approx_size();

    for workers in [1, args.workers] {
        let bridge = Arc::new(
            walshadow::bridge::connect_with_budget(socket, workers, Duration::from_secs(30))
                .await
                .expect("bridge connect"),
        );
        let oracle = Arc::new(Oracle::new(bridge.clone()));
        let serial = batches(oracle.clone(), disk.clone(), args.rows, args.iters, 1).await;
        let parallel = batches(
            oracle.clone(),
            disk.clone(),
            args.rows,
            args.iters,
            workers.max(1),
        )
        .await;
        println!(
            "{} DiskRaw numeric cells ({:.1} MiB request), {} sockets",
            args.rows,
            req_bytes(&disk) as f64 / (1 << 20) as f64,
            bridge.pool_size(),
        );
        println!(
            "  one batch at a time   {:>8.2} ms/batch",
            serial.1.as_secs_f64() * 1e3,
        );
        println!(
            "  {:>2} in flight          {:>8.2} ms/batch wall, {:.2} ms latency",
            workers,
            parallel.1.as_secs_f64() * 1e3,
            parallel.0.as_secs_f64() * 1e3,
        );
    }
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    // nextest --all-targets lists benches by running them with --list
    if argv.iter().any(|a| a == "--list") {
        println!("oracle_batch: benchmark");
        return;
    }
    let mut args = Args::default();
    let mut i = 0;
    while i < argv.len() {
        let val = |s: &Option<&String>| -> usize {
            s.and_then(|v| v.parse().ok()).unwrap_or_else(|| usage())
        };
        let next = argv.get(i + 1);
        match argv[i].as_str() {
            "--rows" => args.rows = val(&next).max(1),
            "--workers" => args.workers = val(&next).clamp(1, 8),
            "--iters" => args.iters = val(&next).max(1),
            // cargo bench passes --bench through
            "--bench" => {
                i += 1;
                continue;
            }
            _ => usage(),
        }
        i += 2;
    }

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(bench_roundtrip(&args));
}

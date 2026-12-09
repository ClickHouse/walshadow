//! walshadow CH-Native insert tail over TLS, end to end against a locally
//! spawned `clickhouse server` listening on a secure native port with a
//! self-signed cert.
//!
//! Exercises the production `InstanceConfig { secure: true, .. }` path
//! through the inserter pool: `tail::spawn` → `inserter::spawn_pool` →
//! `connect_client` → `AsyncClient::connect_tls`. The
//! self-signed CA is pinned into the rustls root store via
//! `EmitterConfig::tls_config`, so chain + SNI hostname (`localhost`)
//! verification runs for real rather than being disabled — `default_config`
//! (public webpki roots) would reject the local cert.
//!
//! The server also opens a plaintext native port used only for the
//! readiness probe and the verifying `clickhouse client` query; the
//! emitter only ever touches the secure port.
//!
//! Skips when `clickhouse` or `openssl` is not on PATH.

#![cfg(target_os = "linux")]

#[path = "common/tools.rs"]
mod tools;
use tools::on_path;

#[path = "common/ports.rs"]
mod ports;

use std::io;
use std::net::TcpStream;
use std::os::unix::process::CommandExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clickhouse_c::tls::{self, rustls};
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
use walshadow::schema::{INT4OID, RelAttr, RelDescriptor, RelName, ReplIdent, TEXTOID};

const RFN: RelFileNode = RelFileNode {
    spc_node: 1663,
    db_node: 5,
    rel_node: 16385,
};

fn skip() -> bool {
    !on_path("clickhouse", "--version") || !on_path("openssl", "version")
}

fn openssl(args: &[&std::ffi::OsStr]) {
    let status = Command::new("openssl")
        .args(args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("spawn openssl");
    assert!(status.success(), "openssl {:?} failed", args[0]);
}

/// CA + a leaf server cert it signs. Returns (leaf cert PEM, leaf key
/// PEM, CA cert DER). Leaf is a proper end-entity cert (`CA:FALSE`,
/// `serverAuth` EKU, SAN `localhost`/`127.0.0.1`) so rustls accepts it;
/// pinning the CA DER as the sole root exercises real chain + hostname
/// verification rather than disabling it.
fn make_cert(dir: &Path) -> (PathBuf, PathBuf, Vec<u8>) {
    let p = |n: &str| dir.join(n);
    let oss = |path: &Path| path.as_os_str().to_owned();

    let ext = p("leaf.ext");
    std::fs::write(
        &ext,
        "basicConstraints=critical,CA:FALSE\n\
         keyUsage=critical,digitalSignature,keyEncipherment\n\
         extendedKeyUsage=serverAuth\n\
         subjectAltName=DNS:localhost,IP:127.0.0.1\n",
    )
    .unwrap();

    // Self-signed CA.
    openssl(&[
        "req".as_ref(),
        "-x509".as_ref(),
        "-newkey".as_ref(),
        "rsa:2048".as_ref(),
        "-nodes".as_ref(),
        "-days".as_ref(),
        "1".as_ref(),
        "-subj".as_ref(),
        "/CN=walshadow test CA".as_ref(),
        "-keyout".as_ref(),
        &oss(&p("ca.key")),
        "-out".as_ref(),
        &oss(&p("ca.pem")),
    ]);

    // Leaf key + CSR.
    openssl(&[
        "req".as_ref(),
        "-newkey".as_ref(),
        "rsa:2048".as_ref(),
        "-nodes".as_ref(),
        "-subj".as_ref(),
        "/CN=localhost".as_ref(),
        "-keyout".as_ref(),
        &oss(&p("key.pem")),
        "-out".as_ref(),
        &oss(&p("leaf.csr")),
    ]);

    // CA signs the leaf with the EE extensions.
    openssl(&[
        "x509".as_ref(),
        "-req".as_ref(),
        "-in".as_ref(),
        &oss(&p("leaf.csr")),
        "-CA".as_ref(),
        &oss(&p("ca.pem")),
        "-CAkey".as_ref(),
        &oss(&p("ca.key")),
        "-CAcreateserial".as_ref(),
        "-days".as_ref(),
        "1".as_ref(),
        "-extfile".as_ref(),
        &oss(&ext),
        "-out".as_ref(),
        &oss(&p("cert.pem")),
    ]);

    // CA DER for the client root store.
    openssl(&[
        "x509".as_ref(),
        "-in".as_ref(),
        &oss(&p("ca.pem")),
        "-outform".as_ref(),
        "DER".as_ref(),
        "-out".as_ref(),
        &oss(&p("ca.der")),
    ]);

    let der = std::fs::read(p("ca.der")).unwrap();
    (p("cert.pem"), p("key.pem"), der)
}

/// Spawned `clickhouse server` with a plaintext native port (readiness +
/// verifying queries) and a TLS native port (the emitter's path).
struct TlsChServer {
    child: Child,
    plain_port: u16,
    secure_port: u16,
    ca_der: Vec<u8>,
    _tmp: tempfile::TempDir,
}

impl TlsChServer {
    fn spawn() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("ch");
        let log_dir = tmp.path().join("ch-logs");
        std::fs::create_dir_all(&data_dir).unwrap();
        std::fs::create_dir_all(&log_dir).unwrap();

        let (cert_pem, key_pem, ca_der) = make_cert(tmp.path());
        let plain_port = ports::reserve_port();
        let secure_port = ports::reserve_port();
        let http_port = ports::reserve_port();
        let interserver_port = ports::reserve_port();

        let child = Command::new("clickhouse")
            .args([
                "server",
                "--",
                &format!("--tcp_port={plain_port}"),
                &format!("--tcp_port_secure={secure_port}"),
                &format!("--http_port={http_port}"),
                &format!("--interserver_http_port={interserver_port}"),
                "--mysql_port=",
                "--postgresql_port=",
                "--grpc_port=",
                "--listen_host=127.0.0.1",
                &format!("--path={}/", data_dir.display()),
                &format!("--logger.log={}/server.log", log_dir.display()),
                &format!("--logger.errorlog={}/error.log", log_dir.display()),
                "--logger.level=warning",
                &format!("--openSSL.server.certificateFile={}", cert_pem.display()),
                &format!("--openSSL.server.privateKeyFile={}", key_pem.display()),
                "--openSSL.server.verificationMode=none",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()
            .expect("spawn clickhouse server");

        let server = Self {
            child,
            plain_port,
            secure_port,
            ca_der,
            _tmp: tmp,
        };
        server.wait_for_ready();
        server
    }

    fn wait_for_ready(&self) {
        let start = Instant::now();
        let addr = format!("127.0.0.1:{}", self.plain_port);
        while start.elapsed() < Duration::from_secs(60) {
            if TcpStream::connect_timeout(&addr.parse().unwrap(), Duration::from_millis(200))
                .is_ok()
                && self.query("SELECT 1").is_ok()
            {
                return;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        panic!("clickhouse server did not become ready");
    }

    /// Plaintext-port query via `clickhouse client` — readiness + result
    /// verification. The emitter never uses this port.
    fn query(&self, sql: &str) -> io::Result<String> {
        let out = Command::new("clickhouse")
            .args([
                "client",
                "--host",
                "127.0.0.1",
                "--port",
                &self.plain_port.to_string(),
                "--query",
                sql,
            ])
            .output()?;
        if !out.status.success() {
            return Err(io::Error::other(format!(
                "clickhouse query failed: {sql}, stderr={}",
                String::from_utf8_lossy(&out.stderr)
            )));
        }
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    }

    /// rustls config pinning the test CA as the sole root.
    fn pinned_config(&self) -> Arc<rustls::ClientConfig> {
        let mut roots = rustls::RootCertStore::empty();
        roots
            .add(rustls::pki_types::CertificateDer::from(self.ca_der.clone()))
            .unwrap();
        tls::config_with_roots(roots)
    }
}

impl Drop for TlsChServer {
    fn drop(&mut self) {
        // Single foreground process under its own group; SIGKILL the PID
        // and reap. Mirrors the clickhouse-c-rs TLS harness.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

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
        attributes: vec![attr(1, "id", INT4OID, 4), attr(2, "name", TEXTOID, -1)],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn emitter_tls_round_trip() {
    if skip() {
        return;
    }

    let ch = TlsChServer::spawn();
    ch.query("CREATE DATABASE IF NOT EXISTS walshadow_test")
        .expect("create db");
    ch.query(
        "CREATE OR REPLACE TABLE walshadow_test.things (\
            id Int32,\
            name Nullable(String),\
            _lsn UInt64,\
            _xid UInt32,\
            _commit_ts DateTime64(6, 'UTC'), _is_deleted Bool\
         ) ENGINE = ReplacingMergeTree(_lsn, _is_deleted) ORDER BY id",
    )
    .expect("create dest table");

    // Production secure path: host drives both TCP connect (localhost →
    // 127.0.0.1) and SNI/cert verification (cert SAN includes localhost).
    // tls_config pins the self-signed CA; default_config (public roots)
    // would reject it.
    let cfg = EmitterConfig {
        conn: InstanceConfig {
            host: "localhost".into(),
            port: ch.secure_port,
            database: "walshadow_test".into(),
            secure: true,
            ..Default::default()
        },
        compression: CompressionChoice::Lz4,
        tls_config: Some(ch.pinned_config()),
        ..Default::default()
    };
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
                target_name: "name".into(),
                target_type: "Nullable(String)".into(),
                type_pinned: false,
            },
        ],
        tees: Vec::new(),
    });

    // Every inserter in the pool connects via `connect_client` →
    // `AsyncClient::connect_tls`, so spawning the tail exercises the secure
    // path the same way the WAL/bootstrap producers do.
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
    .expect("spawn tail over TLS");

    let tuple = CommittedTuple {
        decoded: DecodedHeap {
            rfn: RFN,
            xid: 7,
            source_lsn: 0x2000,
            op: HeapOp::Insert,
            new: Some(DecodedTuple {
                columns: vec![Some(build::int4(1)), Some(build::text("over-tls"))],
                partial: false,
            }),
            old: None,
        },
        commit_ts: 1_000_000,
        commit_lsn: 0xABCD,
    };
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
        .query("SELECT id, name FROM walshadow_test.things FINAL WHERE id = 1")
        .expect("ch select");
    assert_eq!(row, "1\tover-tls");
}

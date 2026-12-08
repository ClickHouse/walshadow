//! Direct base-backup source. Wraps wal-rus's
//! `pg::replication::base_backup::run_base_backup` to drive walshadow's
//! [`BackupSource`] trait. `TABLESPACE_MAP` keeps tablespace symlinks out of
//! the data-dir archive; each tablespace archive lands under
//! `pg_tblspc/<oid>/`, matching the object-store layout.
//!
//! Single-pass: seed the page-walk
//! [`CatalogMap`](crate::backfill::backup_page_walk::CatalogMap) from source PG
//! before this runs so all routing decisions are known when bytes land.
//! See [architecture/bootstrap.md](../../architecture/bootstrap.md).

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::sync::mpsc;
use walrus::pg::backup::tarball;
use walrus::pg::replication::base_backup::{
    BackupEvent, BaseBackupOpts, ChannelReader, run_base_backup,
};
use walrus::pg::replication::conn::{PgConfig, ReplicationConn};

use crate::backfill::backup_source::{
    BackupSink, BackupSource, EndInfo, PumpStats, PumpTarget, StartInfo, pump_tar_to_sink,
};
use crate::task_scope;

/// Replication-protocol BASE_BACKUP issuer
pub struct DirectSource {
    pub source: PgConfig,
    pub opts: BaseBackupOpts,
}

impl DirectSource {
    pub fn new(source: PgConfig, opts: BaseBackupOpts) -> Self {
        Self { source, opts }
    }
}

#[async_trait]
impl BackupSource for DirectSource {
    async fn run(
        self: Box<Self>,
        data_dir: PathBuf,
        sink: Arc<dyn BackupSink>,
        stats: Arc<PumpStats>,
    ) -> Result<(StartInfo, EndInfo)> {
        let DirectSource { source, opts } = *self;

        let conn = ReplicationConn::connect(&source)
            .await
            .context("DirectSource: connect to source PG for BASE_BACKUP")?;

        // depth=8 matches wal-rus internal sizing; producer back-pressures
        // on slow archive drain. Abort on drop, as wal-rus reads to CopyDone
        // once its consumers are gone
        let (tx, mut rx) = mpsc::channel::<Result<BackupEvent>>(8);
        let pump = task_scope::spawn(async move {
            run_base_backup(conn, opts, tx).await;
        });

        let mut start: Option<StartInfo> = None;
        let mut end: Option<EndInfo> = None;
        let target = PumpTarget::new(data_dir, sink.clone(), stats);

        while let Some(ev) = rx.recv().await {
            let ev = ev.context("DirectSource: BASE_BACKUP event channel")?;
            match ev {
                BackupEvent::Start(s) => {
                    let s = StartInfo {
                        start_lsn: s.start_lsn,
                        timeline: s.timeline,
                        tablespaces: s.tablespaces,
                    };
                    sink.start(&s).await?;
                    start = Some(s);
                }
                BackupEvent::Archive { meta, body } => {
                    tracing::debug!(
                        target = "walshadow::backup_source_direct",
                        name = %meta.name,
                        oid = meta.oid,
                        "archive open",
                    );
                    if meta.is_data_dir() {
                        drive_archive(body, &target).await?;
                    } else {
                        drive_archive(body, &target.for_tablespace(meta.oid)).await?;
                    }
                }
                BackupEvent::Finish(e) => {
                    let e = EndInfo {
                        end_lsn: e.end_lsn,
                        timeline: e.timeline,
                    };
                    sink.finish(&e).await?;
                    end = Some(e);
                }
            }
        }

        if let Err(e) = pump.await {
            bail!("DirectSource: BASE_BACKUP pump task panicked: {e:#}");
        }

        let start = start.context("DirectSource: no StartInfo emitted")?;
        let end = end.context("DirectSource: no EndInfo emitted")?;
        Ok((start, end))
    }
}

/// Drain one archive body through `pump_tar_to_sink`. wal-rus's
/// `ChannelReader` is `AsyncRead`, so the tar reader takes it directly, no
/// SyncIoBridge / spawn_blocking.
async fn drive_archive(
    body: mpsc::Receiver<std::io::Result<bytes::Bytes>>,
    target: &PumpTarget,
) -> Result<()> {
    let reader = ChannelReader::new(body);
    let mut archive = tarball::Reader::new(reader);
    pump_tar_to_sink(&mut archive, target)
        .await
        .context("DirectSource: tar unpack")?;
    Ok(())
}

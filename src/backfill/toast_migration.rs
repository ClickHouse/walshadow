//! Fill the local TOAST store while the ClickHouse mirror serves reads
//!
//! Every commit past boot floor `from` writes its chunks through the
//! migrating store. Every mirror row is then copied with its own version. A
//! floor publishes only after its puts, so mirror rows cover `from` and the
//! store does once the copy syncs. Each page holds the seed gate, so a
//! truncate or rewrite the migrating store applies never precedes rows read
//! before it

use anyhow::Result;
use futures::FutureExt;

use crate::manifest::SourceIdentity;
use crate::pos::{Floor, Gate, Pos};
use crate::toast::{ChunkStore, ClickHouseChunkStore};
use crate::toastdb::ToastDb;
use crate::toastdb::migration::LocalState;

const RETRY: std::time::Duration = std::time::Duration::from_secs(30);

/// Mirror rows per seed page, about 32 MiB of full chunks
const SEED_PAGE_ROWS: usize = if cfg!(feature = "test-support") {
    2
} else {
    16_384
};

pub struct Migration {
    pub store: ToastDb,
    /// Mirror holding chunks predating the migration
    pub mirror: ClickHouseChunkStore,
    pub floor: Gate<Floor>,
    /// Branch and resolved floor this process resumed from
    pub source: SourceIdentity,
    pub from: Pos<Floor>,
}

impl Migration {
    /// [`Self::run`] until it succeeds, then idle: old mode keeps serving reads
    /// meanwhile, so a failed seed retries instead of stopping replication
    pub fn run_retrying(self) -> impl Future<Output = ()> {
        async move {
            while let Err(e) = self.run().await {
                tracing::error!(target: "walshadow::toast", error = %e, "toast migration failed, retrying");
                tokio::time::sleep(RETRY).await;
            }
        }
        .then(|()| std::future::pending())
    }

    /// Start on an empty store. Call before any put reaches it, since
    /// starting empties the store
    pub async fn begin(&self) -> Result<()> {
        if self.store.state()? == LocalState::Empty {
            self.store.begin_migration(&self.source, self.from).await?;
        }
        Ok(())
    }

    /// Seed once, then mark the store ready when the floor covers the seed
    pub async fn run(&self) -> Result<()> {
        let through = match self.store.state()? {
            LocalState::Ready => {
                log_ready(&self.store);
                return Ok(());
            }
            LocalState::Seeded { through, .. } => through,
            _ => self.seed().await?,
        };
        tracing::info!(
            target: "walshadow::toast",
            through = %Pos::<Floor>::new(through),
            floor = %self.floor.current(),
            "local TOAST store seeded, waiting for resolved floor",
        );
        self.floor.wait(Pos::new(through)).await?;
        self.store.mark_ready().await?;
        log_ready(&self.store);
        Ok(())
    }

    async fn seed(&self) -> Result<u64> {
        let through = self.copy_mirrors().await?;
        self.store.mark_seeded(through).await?;
        Ok(through)
    }

    async fn copy_mirrors(&self) -> Result<u64> {
        let mirror = &self.mirror;
        let seed = self.store.seeding();
        for (db, rel) in mirror.mirrors().await? {
            self.store.register(db, rel).await?;
            let mut after = None;
            let mut rows = 0;
            // Mirror TRUNCATE is a full wipe, so a truncate between pages
            // would drop versions below its LSN the seed has yet to copy
            let _seeding = self.store.seed_gate(db, rel).await;
            loop {
                let page = mirror.scan(db, rel, after, SEED_PAGE_ROWS).await?;
                seed.put(&page).await?;
                rows += page.len();
                after = page.last().map(|r| (r.blkno, r.offnum, r.lsn));
                if page.len() < SEED_PAGE_ROWS {
                    break;
                }
            }
            tracing::info!(
                target: "walshadow::toast",
                db,
                toast_relid = rel,
                rows,
                "local TOAST store seeded mirror",
            );
        }
        self.store.sync().await?;
        Ok(self.from.get())
    }
}

fn log_ready(store: &ToastDb) {
    tracing::info!(
        target: "walshadow::toast",
        dir = %store.dir().display(),
        "local TOAST store caught up, set [toast] mode = \"local\" and remove new_mode",
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DestEmitter;
    use crate::emitter_config::EmitterConfig;
    use crate::pos::{Durable, Monotone};
    use crate::task_scope;
    use crate::toast::ToastRow;
    use std::sync::Arc;

    fn source() -> SourceIdentity {
        SourceIdentity {
            system_id: 5,
            timeline: 1,
            timeline_begin: Pos::ZERO,
        }
    }

    /// Mirror on a port nothing listens on
    fn migration(store: &ToastDb, floor: &Monotone<Floor>) -> Migration {
        let mut cfg = EmitterConfig::default();
        cfg.conn.host = "127.0.0.1".into();
        cfg.conn.port = 1;
        Migration {
            store: store.clone(),
            mirror: ClickHouseChunkStore::new(DestEmitter::new(Arc::new(cfg), None)),
            floor: floor.watch(),
            source: source(),
            from: Pos::new(100),
        }
    }

    /// Seeded store waits for the floor to cover the seed, then stays ready
    #[tokio::test]
    async fn seeded_store_waits_for_floor() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToastDb::open(dir.path()).unwrap();
        let floor = Monotone::<Floor>::new(Pos::new(50));
        let m = migration(&store, &floor);
        m.begin().await.unwrap();
        // A put after begin survives, and begin again keeps it
        let chunk = ToastRow {
            db_oid: 1,
            toast_relid: 2,
            blkno: 0,
            offnum: 1,
            chunk_id: 7,
            chunk_seq: 0,
            chunk_data: bytes::Bytes::from_static(&[7; 4]),
            lsn: 120,
        };
        store.put(&[chunk]).await.unwrap();
        m.begin().await.unwrap();
        store.mark_seeded(100).await.unwrap();
        let task = task_scope::spawn(m.run_retrying());
        floor.publish(Durable::new(Pos::new(100)));
        while store.state().unwrap() != LocalState::Ready {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            store.fetch(1, 2, 7, 120, 4).await.unwrap(),
            crate::toast::fetched::FetchedValue::Assembled(vec![7; 4])
        );
        assert!(!task.is_finished(), "a finished migration idles");
        task.abort();
        migration(&store, &floor).run().await.unwrap();
        assert_eq!(store.state().unwrap(), LocalState::Ready);
    }

    /// Mirror unreachable: retries without stopping, from the seeding state
    #[tokio::test(start_paused = true)]
    async fn failed_seed_retries() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToastDb::open(dir.path()).unwrap();
        store.begin_migration(&source(), 100.into()).await.unwrap();
        let floor = Monotone::<Floor>::new(Pos::new(50));
        let task = task_scope::spawn(migration(&store, &floor).run_retrying());
        tokio::time::sleep(RETRY * 3).await;
        assert!(!task.is_finished());
        task.abort();
        assert_eq!(store.state().unwrap(), LocalState::Migrating { from: 100 });
    }
}

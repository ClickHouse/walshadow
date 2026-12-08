//! Fill the local TOAST store while the old mode serves reads
//!
//! Every commit past boot floor `from` writes its chunks through the
//! migrating store. From shadow, each source TOAST heap shadow holds is then
//! copied from a snapshot past `from`, since the floor trails WAL this source
//! sent, and stamped `from`. A transaction open at `from` has
//! every record past it, so a delete the snapshot missed still outranks the
//! copy. Once the resolved floor passes the position after the last copy,
//! no read a restart can issue precedes the copies. Each heap copy holds its
//! seed gate: a drop, truncate or rewrite waits on COPY's lock, yet can
//! commit and replay before buffered rows land, wiping ahead of them
//!
//! From ClickHouse, every mirror row is copied with its own version. A floor
//! publishes only after its puts, so mirror rows cover `from` and the store
//! does once the copy syncs. Each page holds the seed gate, so a truncate or
//! rewrite the migrating store applies never precedes rows read before it

use std::sync::Arc;

use anyhow::{Context, Result};
use foldhash::HashSet;
use futures::FutureExt;
use tokio_postgres::Client;
use tokio_postgres::types::PgLsn;
use walrus::pg::replication::conn::PgConfig;

use crate::backfill::copy_backfill::{ToastHeap, copy_toast_heap};
use crate::emit::stats::EmitterStats;
use crate::filter::shadow_relations::ShadowHeld;
use crate::manifest::SourceIdentity;
use crate::pos::{Floor, Gate, Pos};
use crate::source::source_feed::open_sql_client;
use crate::toast::{ChunkStore, ClickHouseChunkStore, ToastResolver};
use crate::toastdb::ToastDb;
use crate::toastdb::migration::LocalState;

/// Source position whose snapshot a following statement reads at or after
const POSITION_SQL: &str = "SELECT CASE WHEN pg_is_in_recovery() \
     THEN pg_last_wal_replay_lsn() ELSE pg_current_wal_lsn() END";

const RETRY: std::time::Duration = std::time::Duration::from_secs(30);

/// Mirror rows per seed page, about 32 MiB of full chunks
const SEED_PAGE_ROWS: usize = if cfg!(feature = "test-support") {
    2
} else {
    16_384
};

const HEAPS_SQL: &str = "SELECT t.oid, n.nspname::text, t.relname::text, \
     pg_relation_filenode(t.oid) FROM pg_class t \
     JOIN pg_namespace n ON n.oid = t.relnamespace WHERE t.relkind = 't'";

/// Source database to seed, as its oid and connection
pub struct SeedDatabase {
    pub oid: u32,
    pub source: PgConfig,
}

/// Where chunks predating the migration come from
pub enum Seed {
    Shadow {
        databases: Vec<SeedDatabase>,
        /// Relation files shadow replays, so the TOAST heaps reads can reach
        held: ShadowHeld,
    },
    Clickhouse(ClickHouseChunkStore),
}

pub struct Migration {
    pub store: ToastDb,
    pub stats: Arc<EmitterStats>,
    pub seed: Seed,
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
        let through = match &self.seed {
            Seed::Shadow { databases, held } => self.copy_heaps(databases, held).await?,
            Seed::Clickhouse(mirror) => self.copy_mirrors(mirror).await?,
        };
        self.store.mark_seeded(through).await?;
        Ok(through)
    }

    async fn copy_mirrors(&self, mirror: &ClickHouseChunkStore) -> Result<u64> {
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

    async fn copy_heaps(&self, databases: &[SeedDatabase], held: &ShadowHeld) -> Result<u64> {
        let resolver =
            ToastResolver::with_store(Arc::new(self.store.seeding()), self.stats.clone());
        let held: HashSet<(u32, u32)> = held
            .nodes()
            .into_iter()
            .map(|r| (r.db_node, r.rel_node))
            .collect();
        let mut through = self.from.get();
        for db in databases {
            let client = open_sql_client(&db.source)
                .await
                .context("toast migration: source sql connect")?;
            for row in client
                .query(HEAPS_SQL, &[])
                .await
                .context("toast migration: list TOAST heaps")?
            {
                let filenode: Option<u32> = row.get(3);
                if !filenode.is_some_and(|f| held.contains(&(db.oid, f))) {
                    continue;
                }
                let heap = ToastHeap {
                    db_oid: db.oid,
                    toast_relid: row.get(0),
                    nsp: row.get(1),
                    rel: row.get(2),
                };
                self.store.register(heap.db_oid, heap.toast_relid).await?;
                let name = format!("{}.{}", heap.nsp, heap.rel);
                let _seeding = self.store.seed_gate(heap.db_oid, heap.toast_relid).await;
                let chunks =
                    copy_toast_heap(&client, &resolver, &heap, &name, self.from.get()).await?;
                tracing::info!(
                    target: "walshadow::toast",
                    db = db.oid,
                    heap = %name,
                    chunks,
                    "local TOAST store seeded heap",
                );
            }
            through = through.max(position(&client).await?);
        }
        Ok(through)
    }
}

fn log_ready(store: &ToastDb) {
    tracing::info!(
        target: "walshadow::toast",
        dir = %store.dir().display(),
        "local TOAST store caught up, set [toast] mode = \"local\" and remove new_mode",
    );
}

async fn position(client: &Client) -> Result<u64> {
    let row = client
        .query_one(POSITION_SQL, &[])
        .await
        .context("toast migration: source position")?;
    let lsn: PgLsn = row.get(0);
    Ok(lsn.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emitter_config::EmitterConfig;
    use crate::pos::{Durable, Monotone};
    use crate::task_scope;
    use crate::toast::{ChunkStore, ToastRow};

    fn source() -> SourceIdentity {
        SourceIdentity {
            system_id: 5,
            timeline: 1,
            timeline_begin: Pos::ZERO,
        }
    }

    fn migration(
        store: &ToastDb,
        floor: &Monotone<Floor>,
        databases: Vec<SeedDatabase>,
    ) -> Migration {
        Migration {
            store: store.clone(),
            stats: Arc::default(),
            seed: Seed::Shadow {
                databases,
                held: ShadowHeld::default(),
            },
            floor: floor.watch(),
            source: source(),
            from: Pos::new(100),
        }
    }

    /// Nothing to copy: seeded at the resumed floor, ready once it is covered
    #[tokio::test]
    async fn empty_store_seeds_then_waits_for_floor() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToastDb::open(dir.path()).unwrap();
        let floor = Monotone::<Floor>::new(Pos::new(50));
        let err = migration(&store, &floor, Vec::new())
            .run()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("not migrating"), "{err}");
        let m = migration(&store, &floor, Vec::new());
        m.begin().await.unwrap();
        // A put after begin survives the seed, and begin again keeps it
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
        let task = task_scope::spawn(m.run_retrying());
        while !matches!(
            store.state().unwrap(),
            LocalState::Seeded {
                from: 100,
                through: 100,
                ..
            }
        ) {
            tokio::task::yield_now().await;
        }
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
        // Ready store and seeded store resume where they left off
        migration(&store, &floor, Vec::new()).run().await.unwrap();
        store.begin_migration(&source(), 100.into()).await.unwrap();
        store.mark_seeded(100).await.unwrap();
        migration(&store, &floor, Vec::new()).run().await.unwrap();
        assert_eq!(store.state().unwrap(), LocalState::Ready);
    }

    /// Source unreachable: retries without stopping, from the seeding state
    #[tokio::test(start_paused = true)]
    async fn failed_seed_retries() {
        let dir = tempfile::tempdir().unwrap();
        let store = ToastDb::open(dir.path()).unwrap();
        store.begin_migration(&source(), 100.into()).await.unwrap();
        let floor = Monotone::<Floor>::new(Pos::new(50));
        let mut source = EmitterConfig::default().source.to_pg_config();
        source.host = "127.0.0.1".into();
        source.port = 1;
        let seed = SeedDatabase { oid: 5, source };
        let task = task_scope::spawn(migration(&store, &floor, vec![seed]).run_retrying());
        tokio::time::sleep(RETRY * 3).await;
        assert!(!task.is_finished());
        task.abort();
        assert_eq!(store.state().unwrap(), LocalState::Migrating { from: 100 });
    }
}

//! Migration steps, and the store a migration writes through while the old
//! mode serves reads

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;

use super::state;
pub use super::state::LocalState;
use super::{Inner, ToastDb, open_configured};
use crate::emitter_config::ToastSettings;
use crate::manifest::SourceIdentity;
use crate::pos::{Floor, Pos};
use crate::toast::fetched::FetchedValue;
use crate::toast::{ChunkStore, ChunkStoreError, ToastRow};

impl Inner {
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl ToastDb {
    /// Empty store a migration fills from floor `from`. WAL below `from`
    /// is the seed's to fill, so the empty log covers it
    pub async fn begin_migration(
        &self,
        source: &SourceIdentity,
        from: Pos<Floor>,
    ) -> Result<(), ChunkStoreError> {
        self.blocking(move |s| s.clear_to(LocalState::Migrating { from: from.get() }))
            .await?;
        self.cover(source, from).await
    }

    /// Record the source position covered by the seed and where its rows
    /// end in the log, so recovery can check that all seed rows survived.
    pub async fn mark_seeded(&self, through: u64) -> Result<(), ChunkStoreError> {
        let LocalState::Migrating { from } = self.state()? else {
            return Err(ChunkStoreError::Local(format!(
                "{} is not migrating",
                self.dir.display()
            )));
        };
        let end = self.sync().await?;
        let seeded = LocalState::Seeded { from, through, end };
        self.blocking(move |s| state::write(&s.dir, seeded)).await
    }

    pub async fn mark_ready(&self) -> Result<(), ChunkStoreError> {
        self.blocking(|s| state::write(&s.dir, LocalState::Ready))
            .await
    }

    /// Handle whose puts yield to every other put, so a seed copy leaves
    /// replication the writer
    pub fn seeding(&self) -> Self {
        Self {
            seed: true,
            ..self.clone()
        }
    }

    /// Hold off migrating rewrites of one mirror while a seed copies it
    pub async fn seed_gate(&self, db: u32, rel: u32) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = self
            .seeding
            .lock()
            .expect("toastdb seeding poisoned")
            .entry((db, rel))
            .or_default()
            .clone();
        gate.lock_owned().await
    }

    /// Empty a store that is ready or migrating, returning whether it was
    pub fn discard(dir: &Path) -> Result<bool, ChunkStoreError> {
        if state::read(dir)?.is_none_or(|s| s == LocalState::Empty) {
            return Ok(false);
        }
        ToastDb::open(dir)?.clear()?;
        Ok(true)
    }
}

/// Store a session uses. Other modes discard one, since their WAL no longer
/// reaches it and a later migration must start over
pub fn open_session(toast: &ToastSettings) -> Result<Option<ToastDb>, ChunkStoreError> {
    if !toast.uses_local()
        && let Some(dir) = &toast.local_dir
        && ToastDb::discard(dir)?
    {
        tracing::warn!(
            target: "walshadow::toast",
            dir = %dir.display(),
            "discarded local TOAST store that WAL of another mode left behind",
        );
    }
    open_configured(toast)
}

/// Old store serves reads while every write fills the local store. A
/// ClickHouse mirror takes the writes too, since no replay feeds it
pub struct MigratingStore {
    pub read: Arc<dyn ChunkStore>,
    pub local: ToastDb,
}

impl MigratingStore {
    async fn both<'a, F, Fut>(&'a self, op: F) -> Result<(), ChunkStoreError>
    where
        F: Fn(&'a dyn ChunkStore) -> Fut,
        Fut: Future<Output = Result<(), ChunkStoreError>>,
    {
        if !self.read.accepts_writes() {
            return op(&self.local).await;
        }
        tokio::try_join!(op(self.read.as_ref()), op(&self.local)).map(|_| ())
    }
}

#[async_trait]
impl ChunkStore for MigratingStore {
    fn accepts_writes(&self) -> bool {
        true
    }

    fn reads_own_writes(&self) -> bool {
        self.read.reads_own_writes()
    }

    async fn put(&self, rows: &[ToastRow]) -> Result<(), ChunkStoreError> {
        self.both(|s| s.put(rows)).await
    }

    async fn sync(&self) -> Result<(), ChunkStoreError> {
        self.both(|s| s.sync()).await
    }

    async fn fetch_many(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        self.read
            .fetch_many(db_oid, toast_relid, values, max_lsn)
            .await
    }

    fn mixed_bounds(&self) -> bool {
        self.read.mixed_bounds()
    }

    async fn replayed_through(&self) -> Option<u64> {
        self.read.replayed_through().await
    }

    async fn fetch_bounded(
        &self,
        db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize, u64)],
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        self.read.fetch_bounded(db_oid, toast_relid, values).await
    }

    async fn truncate_mirror(&self, db_oid: u32, toast_relid: u32) -> Result<(), ChunkStoreError> {
        let _seeding = self.local.seed_gate(db_oid, toast_relid).await;
        self.both(|s| s.truncate_mirror(db_oid, toast_relid)).await
    }

    async fn truncate_mirror_at(
        &self,
        db_oid: u32,
        toast_relid: u32,
        lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        let _seeding = self.local.seed_gate(db_oid, toast_relid).await;
        self.both(|s| s.truncate_mirror_at(db_oid, toast_relid, lsn))
            .await
    }

    async fn rewrite_barrier(
        &self,
        db_oid: u32,
        toast_relid: u32,
        marker_lsn: u64,
        commit_lsn: u64,
    ) -> Result<(), ChunkStoreError> {
        let _seeding = self.local.seed_gate(db_oid, toast_relid).await;
        self.both(|s| s.rewrite_barrier(db_oid, toast_relid, marker_lsn, commit_lsn))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emitter_config::EmitterConfig;
    use crate::task_scope;
    use crate::toast::MemChunkStore;
    use crate::toastdb::tests::source;
    use bytes::Bytes;

    fn birth(blkno: u32, chunk_id: u32, lsn: u64) -> ToastRow {
        ToastRow {
            db_oid: 1,
            toast_relid: 2,
            blkno,
            offnum: 1,
            chunk_id,
            chunk_seq: 0,
            chunk_data: Bytes::from(vec![chunk_id as u8, 0, lsn as u8, 0]),
            lsn,
        }
    }

    async fn fetch(store: &dyn ChunkStore, id: u32, max_lsn: u64) -> FetchedValue {
        store.fetch(1, 2, id, max_lsn, 4).await.unwrap()
    }

    /// Serves reads without taking writes and judges each value at its own
    /// bound, as shadow does
    struct ReadOnly(MemChunkStore);

    #[async_trait]
    impl ChunkStore for ReadOnly {
        async fn fetch_many(
            &self,
            db_oid: u32,
            toast_relid: u32,
            values: &[(u32, usize)],
            max_lsn: u64,
        ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
            self.0
                .fetch_many(db_oid, toast_relid, values, max_lsn)
                .await
        }

        fn mixed_bounds(&self) -> bool {
            true
        }

        async fn replayed_through(&self) -> Option<u64> {
            Some(u64::MAX)
        }

        async fn fetch_bounded(
            &self,
            db_oid: u32,
            toast_relid: u32,
            values: &[(u32, usize, u64)],
        ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
            let mut out = Vec::with_capacity(values.len());
            for &(id, size, lsn) in values {
                out.push(self.0.fetch(db_oid, toast_relid, id, lsn, size).await?);
            }
            Ok(out)
        }
    }

    #[tokio::test]
    async fn state_follows_bootstrap_and_migration() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(db.dir(), std::fs::canonicalize(dir.path()).unwrap());
        assert_eq!(db.state().unwrap(), LocalState::Empty);
        assert!(db.mark_seeded(9).await.is_err(), "not migrating");
        db.put(&[birth(0, 1, 10)]).await.unwrap();
        db.begin_migration(&source(), 5.into()).await.unwrap();
        let migrating = LocalState::Migrating { from: 5 };
        assert_eq!(db.state().unwrap(), migrating);
        assert!(db.fetch(1, 2, 1, 100, 4).await.is_err(), "wiped");
        db.mark_seeded(9).await.unwrap();
        assert!(matches!(
            db.state().unwrap(),
            LocalState::Seeded {
                from: 5,
                through: 9,
                ..
            }
        ));
        db.mark_ready().await.unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Ready);
        db.reset().unwrap();
        assert_eq!(db.state().unwrap(), LocalState::Ready);
        db.begin_migration(&source(), 5.into()).await.unwrap();
        assert_eq!(db.state().unwrap(), migrating, "clear drops ready");

        let path = dir.path().join(state::STATE);
        for bad in [&[0; 12][..], &[9; 8]] {
            std::fs::write(&path, bad).unwrap();
            let err = db.state().unwrap_err().to_string();
            assert!(err.contains("corrupt"), "{err}");
        }
        std::fs::remove_file(&path).unwrap();
        std::fs::create_dir(&path).unwrap();
        assert!(db.state().is_err());
    }

    fn settings(toml: &str, dir: Option<&Path>) -> ToastSettings {
        let mut toast = EmitterConfig::from_toml_str(toml).unwrap().toast;
        toast.local_dir = dir.map(Path::to_path_buf);
        toast
    }

    #[tokio::test]
    async fn session_store_follows_configured_mode() {
        let dir = tempfile::tempdir().unwrap();
        let local = settings("[toast]\nmode = \"local\"\n", Some(dir.path()));
        let migrate = settings(
            "[toast]\nmode = \"shadow\"\nnew_mode = \"local\"\n",
            Some(dir.path()),
        );
        let shadow = settings("[toast]\nmode = \"shadow\"\n", Some(dir.path()));
        assert!(
            open_session(&settings("", Some(dir.path())))
                .unwrap()
                .is_none()
        );
        let err = open_session(&settings("[toast]\nmode = \"local\"\n", None))
            .err()
            .unwrap();
        assert!(err.to_string().contains("local_dir"), "{err}");

        let db = open_session(&local).unwrap().expect("local store");
        db.reset().unwrap();
        drop(db);
        let db = open_session(&migrate).unwrap().expect("migration store");
        assert_eq!(db.state().unwrap(), LocalState::Ready);
        drop(db);
        assert!(open_session(&shadow).unwrap().is_none());
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(
            db.state().unwrap(),
            LocalState::Empty,
            "plain shadow empties it"
        );
        drop(db);
        assert!(!ToastDb::discard(dir.path()).unwrap());
        assert!(
            open_session(&settings("[toast]\nmode = \"shadow\"\n", None))
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn migrating_store_reads_shadow_and_fills_local() {
        let dir = tempfile::tempdir().unwrap();
        let local = ToastDb::open(dir.path()).unwrap();
        let read = Arc::new(ReadOnly(MemChunkStore::new()));
        read.0.put(&[birth(0, 1, 10)]).await.unwrap();
        let store = MigratingStore {
            read: read.clone(),
            local: local.clone(),
        };
        assert!(store.accepts_writes() && !store.reads_own_writes());
        store.put(&[birth(1, 2, 20)]).await.unwrap();
        store.sync().await.unwrap();
        assert_eq!(
            fetch(&store, 1, 20).await,
            FetchedValue::Assembled(vec![1, 0, 10, 0])
        );
        assert_eq!(fetch(&store, 2, 20).await, FetchedValue::Missing);
        assert_eq!(
            fetch(&local, 2, 20).await,
            FetchedValue::Assembled(vec![2, 0, 20, 0])
        );
        store.rewrite_barrier(1, 2, 25, 30).await.unwrap();
        assert_eq!(fetch(&local, 2, 30).await, FetchedValue::Missing);
        store.put(&[birth(2, 3, 40)]).await.unwrap();
        store.truncate_mirror_at(1, 2, 45).await.unwrap();
        assert_eq!(
            fetch(&local, 3, 44).await,
            FetchedValue::Assembled(vec![3, 0, 40, 0])
        );
        assert_eq!(fetch(&local, 3, 45).await, FetchedValue::Missing);
        store.put(&[birth(3, 4, 50)]).await.unwrap();
        store.truncate_mirror(1, 2).await.unwrap();
        assert_eq!(fetch(&local, 4, 50).await, FetchedValue::Missing);

        // Read-ahead batches only when the read store judges mixed bounds
        assert!(store.mixed_bounds());
        assert_eq!(store.replayed_through().await, Some(u64::MAX));
        let death = ToastRow::tombstone(&crate::xact::spill::ToastDelete {
            db_oid: 1,
            toast_relid: 2,
            blkno: 0,
            offnum: 1,
            source_lsn: 60,
        });
        read.0.put(&[death, birth(5, 9, 60)]).await.unwrap();
        assert_eq!(
            store
                .fetch_bounded(1, 2, &[(1, 4, 59), (9, 4, 60)])
                .await
                .unwrap(),
            [
                FetchedValue::Assembled(vec![1, 0, 10, 0]),
                FetchedValue::Assembled(vec![9, 0, 60, 0]),
            ]
        );
    }

    #[tokio::test]
    async fn seed_puts_yield_to_other_puts_and_flusher_backlog() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.urgent_puts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let seed = db.seeding();
        let put = task_scope::spawn(async move { seed.put(&[birth(0, 1, 10)]).await });
        db.put(&[birth(1, 2, 20)]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(
            fetch(&db, 1, 20).await,
            FetchedValue::Missing,
            "a put waits"
        );

        let notify = |frozen| {
            let mut pending = db.pending.lock().unwrap();
            *pending = frozen;
            db.urgent_puts
                .store(0, std::sync::atomic::Ordering::Relaxed);
            db.flushed.notify_all();
        };
        notify(super::super::MAX_FROZEN);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert_eq!(
            fetch(&db, 1, 20).await,
            FetchedValue::Missing,
            "flusher full"
        );
        notify(0);
        put.await.unwrap().unwrap();
        assert_eq!(
            fetch(&db, 1, 20).await,
            FetchedValue::Assembled(vec![1, 0, 10, 0])
        );
    }

    /// No replay feeds a ClickHouse mirror, so it takes every write too
    #[tokio::test]
    async fn migrating_store_tees_a_writable_mirror() {
        let dir = tempfile::tempdir().unwrap();
        let local = ToastDb::open(dir.path()).unwrap();
        let read = Arc::new(MemChunkStore::new());
        let store = MigratingStore {
            read: read.clone(),
            local: local.clone(),
        };
        assert!(store.reads_own_writes());
        store.put(&[birth(1, 2, 20)]).await.unwrap();
        store.sync().await.unwrap();
        let both = [&*read as &dyn ChunkStore, &local];
        for s in both {
            assert_eq!(
                fetch(s, 2, 20).await,
                FetchedValue::Assembled(vec![2, 0, 20, 0])
            );
        }
        store.rewrite_barrier(1, 2, 25, 30).await.unwrap();
        store.put(&[birth(2, 3, 40)]).await.unwrap();
        store.truncate_mirror_at(1, 2, 45).await.unwrap();
        for s in both {
            assert_eq!(fetch(s, 2, 30).await, FetchedValue::Missing);
            assert_eq!(fetch(s, 3, 45).await, FetchedValue::Missing);
        }

        // A seed in flight holds rewrites back
        store.put(&[birth(3, 4, 50)]).await.unwrap();
        let seeding = local.seed_gate(1, 2).await;
        store.truncate_mirror(1, 3).await.unwrap();
        let truncate = store.truncate_mirror(1, 2);
        tokio::pin!(truncate);
        assert!(futures::poll!(&mut truncate).is_pending());
        assert_eq!(
            fetch(&local, 4, 50).await,
            FetchedValue::Assembled(vec![4, 0, 50, 0])
        );
        drop(seeding);
        truncate.await.unwrap();
        for s in both {
            assert_eq!(fetch(s, 4, 50).await, FetchedValue::Missing);
        }
    }
}

//! Migration steps, and the store a migration writes through while the old
//! mode serves reads

use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

pub use super::state::LocalState;
use super::state::{self, SEED_PROGRESS};
use super::{Inner, ToastDb, open_configured};
use crate::config::DestEmitter;
use crate::emit::stats::EmitterStats;
use crate::emitter_config::{ToastMode, ToastSettings};
use crate::manifest::SourceIdentity;
use crate::pos::{Floor, Pos};
use crate::toast::fetched::FetchedValue;
use crate::toast::{
    ChunkStore, ChunkStoreError, ClickHouseChunkStore, ScanKey, ToastResolver, ToastRow,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) enum SeedCursor {
    Block(u32),
    After(ScanKey),
    Done,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub(crate) struct MirrorSeed {
    pub cursor: SeedCursor,
    pub rows: u64,
}

#[derive(Deserialize, Serialize)]
pub(crate) struct SeedProgress {
    store_id: u64,
    end: u64,
    pub mirrors: BTreeMap<String, MirrorSeed>,
}

impl Inner {
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl ToastDb {
    pub(crate) async fn seed_progress(&self) -> Result<SeedProgress, ChunkStoreError> {
        let store_id = self
            .id()?
            .ok_or_else(|| io::Error::other("toastdb migration needs a store identity"))?;
        match tokio::fs::read(self.dir.join(SEED_PROGRESS)).await {
            Ok(bytes) => {
                if let Ok(progress) = serde_json::from_slice::<SeedProgress>(&bytes)
                    && progress.store_id == store_id
                    && progress.end <= self.writer().len
                {
                    return Ok(progress);
                }
                tracing::warn!(target: "walshadow::toast", "unusable TOAST seed cursor, restarting copy");
                tokio::fs::remove_file(self.dir.join(SEED_PROGRESS)).await?;
                crate::fs::fsync_dir(&self.dir).await?;
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        Ok(SeedProgress {
            store_id,
            end: 0,
            mirrors: BTreeMap::new(),
        })
    }

    pub(crate) async fn save_seed_progress(
        &self,
        progress: &mut SeedProgress,
    ) -> Result<(), ChunkStoreError> {
        progress.end = self.sync().await?;
        let bytes = serde_json::to_vec(progress).map_err(io::Error::from)?;
        crate::fs::write_atomic(&self.dir, SEED_PROGRESS, &bytes).await?;
        Ok(())
    }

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
        self.blocking(move |s| {
            state::write(&s.dir, seeded)?;
            super::remove_present(&s.dir.join(SEED_PROGRESS))
        })
        .await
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

/// ClickHouse mirror serves reads while every write fills both it and the
/// local store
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
        tokio::try_join!(op(self.read.as_ref()), op(&self.local)).map(|_| ())
    }
}

#[async_trait]
impl ChunkStore for MigratingStore {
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

impl ToastResolver {
    /// Build resolver for configured mode. `local` is the store
    /// [`open_configured`] opens for this config
    pub fn for_mode(
        dest: Arc<DestEmitter>,
        stats: Arc<EmitterStats>,
        local: Option<ToastDb>,
    ) -> Self {
        let emitter = dest.current();
        let toast = &emitter.toast;
        let store: Option<Arc<dyn ChunkStore>> = if toast.mode == ToastMode::Disabled {
            None
        } else if !toast.uses_local() {
            Some(Arc::new(ClickHouseChunkStore::new(dest)))
        } else {
            let local = local.expect("local TOAST mode opens its store");
            if toast.migrates_to_local() {
                Some(Arc::new(MigratingStore {
                    read: Arc::new(ClickHouseChunkStore::new(dest)),
                    local,
                }))
            } else {
                Some(Arc::new(local))
            }
        };
        Self::with_limits(store, &emitter, stats)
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

    #[tokio::test]
    async fn seed_cursor_requires_intact_log_prefix() {
        let dir = tempfile::tempdir().unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        assert!(db.seed_progress().await.is_err());
        db.begin_migration(&source(), 100.into()).await.unwrap();
        let prefix = db.sync().await.unwrap();
        db.seeding().put(&[birth(0, 1, 10)]).await.unwrap();
        let mut progress = db.seed_progress().await.unwrap();
        let saved = MirrorSeed {
            cursor: SeedCursor::After((0, 1, 10)),
            rows: 1,
        };
        let name = "pg_toast_1_2";
        progress.mirrors.insert(name.into(), saved);
        db.save_seed_progress(&mut progress).await.unwrap();
        assert!(progress.end > prefix);
        drop(db);

        let db = ToastDb::open(dir.path()).unwrap();
        db.recover_migration(&source(), 100.into()).await.unwrap();
        assert_eq!(db.seed_progress().await.unwrap().mirrors[name], saved);
        assert_eq!(
            fetch(&db, 1, 100).await,
            FetchedValue::Assembled(vec![1, 0, 10, 0])
        );
        drop(db);

        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join("toast.0.log"))
            .unwrap()
            .set_len(prefix)
            .unwrap();
        let db = ToastDb::open(dir.path()).unwrap();
        db.recover_migration(&source(), 100.into()).await.unwrap();
        assert!(!dir.path().join(SEED_PROGRESS).exists());
        db.put(&[birth(0, 2, 101)]).await.unwrap();
        assert!(db.sync().await.unwrap() >= progress.end);
        assert!(db.seed_progress().await.unwrap().mirrors.is_empty());

        let checkpoint = dir.path().join(SEED_PROGRESS);
        std::fs::write(&checkpoint, b"{").unwrap();
        assert!(db.seed_progress().await.unwrap().mirrors.is_empty());
        std::fs::create_dir(&checkpoint).unwrap();
        assert!(db.seed_progress().await.is_err());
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
        let migrate = settings("[toast]\nnew_mode = \"local\"\n", Some(dir.path()));
        let mirror = settings("[toast]\nmode = \"clickhouse\"\n", Some(dir.path()));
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
        assert!(open_session(&mirror).unwrap().is_none());
        let db = ToastDb::open(dir.path()).unwrap();
        assert_eq!(
            db.state().unwrap(),
            LocalState::Empty,
            "plain mirror empties it"
        );
        drop(db);
        assert!(!ToastDb::discard(dir.path()).unwrap());
        assert!(
            open_session(&settings("[toast]\nmode = \"clickhouse\"\n", None))
                .unwrap()
                .is_none()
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
        store.put(&[birth(1, 2, 20)]).await.unwrap();
        store.sync().await.unwrap();
        let both = [&*read as &dyn ChunkStore, &local];
        for s in both.into_iter().chain([&store as &dyn ChunkStore]) {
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

    fn fixed(cfg: EmitterConfig) -> Arc<DestEmitter> {
        DestEmitter::new(Arc::new(cfg), None)
    }

    /// Disabled mode keeps no store, an unknown mode is refused
    #[test]
    fn for_mode_honours_the_setting() {
        let stats = || Arc::new(EmitterStats::default());
        let ch = EmitterConfig::from_toml_str("[toast]\nmode = \"clickhouse\"\n").unwrap();
        let r = ToastResolver::for_mode(fixed(ch), stats(), None);
        assert!(r.stores_chunks());
        let default = EmitterConfig::from_toml_str("").unwrap();
        assert_eq!(default.toast.mode, ToastMode::Clickhouse);

        let disabled = EmitterConfig::from_toml_str(
            "[memory]\ninline_value_max = 4096\n[toast]\nmode = \"disabled\"\n",
        )
        .unwrap();
        assert_eq!(disabled.toast.mode, ToastMode::Disabled);
        let r = ToastResolver::for_mode(fixed(disabled), stats(), None);
        assert!(!r.stores_chunks());
        assert_eq!(
            r.inline_value_max(),
            4096,
            "values in current transaction keep size limit"
        );
        assert!(
            EmitterConfig::from_toml_str("[toast]\nmode = \"shadow\"\n").is_err(),
            "an unknown mode must not fall back to the mirror",
        );
    }

    /// Local mode reads its own store, a migration reads the mirror and
    /// fills it
    #[test]
    fn local_modes_open_the_local_store() {
        let dir = tempfile::tempdir().unwrap();
        let mut held = None;
        for toml in [
            "[toast]\nmode = \"local\"\n",
            "[toast]\nnew_mode = \"local\"\n",
        ] {
            let mut cfg = EmitterConfig::from_toml_str(toml).unwrap();
            cfg.toast.local_dir = Some(dir.path().into());
            // Drop the previous store first, a second open of one directory is refused
            held.take();
            held = open_configured(&cfg.toast).unwrap();
            assert!(held.is_some());
            let r = ToastResolver::for_mode(fixed(cfg), Arc::default(), held.clone());
            assert!(r.stores_chunks());
        }
        drop(held);
        let file = dir.path().join("plain-file");
        std::fs::write(&file, b"").unwrap();
        let err = open_configured(&settings("[toast]\nmode = \"local\"\n", Some(&file)))
            .err()
            .expect("a file is no directory")
            .to_string();
        assert!(err.contains("toast store"), "{err}");
    }
}

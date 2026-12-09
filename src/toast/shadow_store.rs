//! TOAST values read out of shadow PostgreSQL instead of a ClickHouse mirror.
//!
//! Shadow stores physical TOAST heaps and indexes while replaying source WAL,
//! so external values can use local index lookups without ClickHouse chunk
//! mirror. See `architecture/shadow-toast.md` for deprecated `shadow` mode.
//!
//! Store is read-only. Shadow receives data through WAL replay, so write methods
//! reject decoded `ToastRow` values.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::config::DestEmitter;
use crate::emit::stats::EmitterStats;
use crate::ops::bridge::{Bridge, BridgeError, FetchedChunks, MAX_FETCH_VALUES, ToastRange};
use crate::pos::{AppliedWake, Gate, Pos};
use crate::toast::fetched::{FETCH_REQUEST_BYTES, FetchedValue};
use crate::toast::xid_ceiling::{XidCeiling, follows};
use crate::toast::{ChunkStore, ChunkStoreError, ClickHouseChunkStore, ToastResolver};
use crate::toastdb::ToastDb;
use crate::toastdb::migration::MigratingStore;

/// Poll cadence while waiting for shadow replay to cover a read. Reads ahead
/// usually trail replay by a few records, so start short and back off
const REPLAY_POLL_MIN: Duration = Duration::from_millis(1);
const REPLAY_POLL: Duration = Duration::from_millis(20);
/// Maximum poll interval while worker socket cannot accept connections
const UNREACHABLE_POLL_MAX: Duration = Duration::from_secs(1);
/// Maximum time without replay progress or a worker connection
const REPLAY_WAIT_MAX: Duration = Duration::from_secs(900);
/// Replay waits per read, second covers a restart that rewinds replay
/// between wait and read
const REPLAY_WAITS: u32 = 2;

/// Bridge populated after bootstrap starts PostgreSQL
pub type LateBridge = Arc<tokio::sync::OnceCell<Arc<Bridge>>>;

/// Already-dialled bridge as a [`LateBridge`], so callers holding either
/// reach the same constructors
pub fn bound(bridge: Arc<Bridge>) -> LateBridge {
    let cell = LateBridge::default();
    cell.set(bridge).ok();
    cell
}

/// Bridge and xid samples for shadow reads
/// Detect reused value IDs using pump's samples, returning
/// [`FetchedValue::Generation`]. Default ceiling skips generation checks
#[derive(Clone, Default)]
pub struct ShadowRead {
    pub bridge: LateBridge,
    pub ceiling: Arc<XidCeiling>,
    pub applied: Option<Gate<AppliedWake>>,
}

/// Create a read without generation checks
impl From<LateBridge> for ShadowRead {
    fn from(bridge: LateBridge) -> Self {
        Self {
            bridge,
            ceiling: Arc::default(),
            applied: None,
        }
    }
}

impl From<&crate::ops::oracle::Oracle> for ShadowRead {
    fn from(oracle: &crate::ops::oracle::Oracle) -> Self {
        Self {
            bridge: bound(oracle.toast_bridge()),
            ceiling: oracle.xid_ceiling(),
            applied: oracle.replay_wake(),
        }
    }
}

pub struct ShadowToastStore {
    read: ShadowRead,
    replay_wait_max: Duration,
    replay_poll: Duration,
}

impl ShadowToastStore {
    pub fn new(bridge: Arc<Bridge>) -> Self {
        Self::late(bound(bridge))
    }

    /// Create store that waits for bridge to become available
    pub fn late(read: impl Into<ShadowRead>) -> Self {
        Self {
            read: read.into(),
            replay_wait_max: REPLAY_WAIT_MAX,
            replay_poll: REPLAY_POLL,
        }
    }

    #[cfg(test)]
    fn with_replay_poll(mut self, poll: Duration) -> Self {
        self.replay_poll = poll;
        self
    }

    async fn pause(&self, seen: Option<Pos<AppliedWake>>, poll: Duration) {
        if let (Some(gate), Some(seen)) = (&self.read.applied, seen)
            && !matches!(
                tokio::time::timeout(poll, gate.advance(seen)).await,
                Ok(Err(_))
            )
        {
            return;
        }
        tokio::time::sleep(poll).await;
    }

    pub fn with_replay_wait_max(mut self, max: Duration) -> Self {
        self.replay_wait_max = max;
        self
    }

    /// Return bound bridge or wait until readiness deadline
    async fn bridge(&self) -> Result<&Arc<Bridge>, ChunkStoreError> {
        let deadline = Instant::now() + self.replay_wait_max;
        loop {
            if let Some(b) = self.read.bridge.get() {
                return Ok(b);
            }
            if Instant::now() >= deadline {
                return Err(ChunkStoreError::Shadow(format!(
                    "no PostgreSQL bound to read values from after {:?}",
                    self.replay_wait_max
                )));
            }
            tokio::time::sleep(REPLAY_POLL).await;
        }
    }

    /// Wait until shadow has applied through `through`.
    ///
    /// `WalStream` dispatches record bytes before awaiting record sink. WAL
    /// needed to reach `through` is already on its way to shadow, so this wait
    /// does not require more pump progress.
    ///
    /// Poll here instead of blocking worker, which must remain available for
    /// catalog reads.
    ///
    /// Supervisor restarts postmaster after a GUC floor change stops it
    /// Worker socket cannot accept connections during restart. Treat that like
    /// stalled replay and restart timeout whenever replay position changes
    async fn await_replay(&self, bridge: &Bridge, through: u64) -> Result<(), ChunkStoreError> {
        let mut since = Instant::now();
        let mut last: Option<u64> = None;
        let mut unreachable = false;
        let mut poll = if self.read.applied.is_some() {
            self.replay_poll
        } else {
            REPLAY_POLL_MIN.min(self.replay_poll)
        };
        loop {
            let seen = self.read.applied.as_ref().map(Gate::current);
            match bridge.replay_lsn().await {
                Ok(at) if at >= through => return Ok(()),
                Ok(at) => {
                    if unreachable || last != Some(at) {
                        since = Instant::now();
                    }
                    if unreachable {
                        tracing::info!(
                            target: "walshadow::toast",
                            replay_lsn = format_args!("{at:X}"),
                            "shadow is reachable again, waiting for replay",
                        );
                    }
                    unreachable = false;
                    last = Some(at);
                    poll = poll.min(self.replay_poll);
                }
                Err(BridgeError::Io(e) | BridgeError::Lost(e)) => {
                    if !unreachable {
                        since = Instant::now();
                        tracing::warn!(
                            target: "walshadow::toast",
                            error = %e,
                            "shadow is unreachable, waiting for it to restart",
                        );
                    }
                    unreachable = true;
                    poll = (poll * 2).min(UNREACHABLE_POLL_MAX);
                }
                Err(e) => {
                    return Err(ChunkStoreError::Shadow(format!("replay position: {e}")));
                }
            }
            if since.elapsed() >= self.replay_wait_max {
                return Err(ChunkStoreError::Shadow(if unreachable {
                    format!(
                        "shadow unreachable for {:?}, value needs replay past {through:X}",
                        self.replay_wait_max
                    )
                } else {
                    format!(
                        "shadow replay stuck at {:X}, value needs {through:X} after {:?}",
                        last.unwrap_or(0),
                        self.replay_wait_max
                    )
                }));
            }
            self.pause(seen, poll).await;
            if !unreachable {
                poll = (poll * 2).min(self.replay_poll);
            }
        }
    }
}

#[async_trait]
impl ChunkStore for ShadowToastStore {
    /// Treat `max_lsn` as minimum replay position. Chunks precede referring
    /// record, so reaching this position makes value available
    async fn fetch_many(
        &self,
        _db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        let ceiling = self.read.ceiling.at(max_lsn);
        let got = self
            .read_at(toast_relid, values, max_lsn, REPLAY_WAITS)
            .await?;
        Ok(got.into_iter().map(|c| judge(c, ceiling)).collect())
    }

    fn mixed_bounds(&self) -> bool {
        true
    }

    async fn replayed_through(&self) -> Option<u64> {
        let bridge = self.read.bridge.get()?;
        if !bridge.info().in_recovery {
            return Some(u64::MAX);
        }
        bridge.replay_lsn().await.ok()
    }

    async fn fetch_bounded(
        &self,
        _db_oid: u32,
        toast_relid: u32,
        values: &[(u32, usize, u64)],
    ) -> Result<Vec<FetchedValue>, ChunkStoreError> {
        // Sample before reading, a sample evicted meanwhile raises ceiling
        let ceilings: Vec<u32> = values.iter().map(|v| self.read.ceiling.at(v.2)).collect();
        let newest = values.iter().map(|v| v.2).max().unwrap_or(0);
        let oldest = values.iter().map(|v| v.2).min().unwrap_or(0);
        let ids: Vec<(u32, usize)> = values.iter().map(|v| (v.0, v.1)).collect();
        // Older members must not wait for newer ones, refused mixed batch
        // fails so each member reads alone at its own bound
        let waits = if oldest == newest { REPLAY_WAITS } else { 0 };
        let got = self.read_at(toast_relid, &ids, newest, waits).await?;
        Ok(got
            .into_iter()
            .zip(ceilings)
            .map(|(c, x)| judge(c, x))
            .collect())
    }
}

impl ShadowToastStore {
    async fn read_at(
        &self,
        toast_relid: u32,
        values: &[(u32, usize)],
        max_lsn: u64,
        max_waits: u32,
    ) -> Result<Vec<FetchedChunks>, ChunkStoreError> {
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let bridge = self.bridge().await?;
        // Primary files are complete before service, and a primary's replay
        // position stays where crash recovery ended
        let floor = if bridge.info().in_recovery {
            max_lsn
        } else {
            0
        };
        // Worker refuses a floor above its replay position, so read first and
        // wait for replay only once refused or unreachable
        let mut waits = 0;
        loop {
            match read_values(bridge, toast_relid, values, floor).await {
                Err(BridgeError::Remote(_) | BridgeError::Io(_) | BridgeError::Lost(_))
                    if floor != 0 && waits < max_waits =>
                {
                    waits += 1;
                }
                got => return got.map_err(|e| ChunkStoreError::Shadow(e.to_string())),
            }
            self.await_replay(bridge, floor).await?;
        }
    }
}

/// Split resolver batch to satisfy wire limits
async fn read_values(
    bridge: &Bridge,
    toast_relid: u32,
    values: &[(u32, usize)],
    floor: u64,
) -> Result<Vec<FetchedChunks>, BridgeError> {
    let mut out = Vec::with_capacity(values.len());
    for ranges in request_ranges(values, FETCH_REQUEST_BYTES) {
        let got = bridge
            .fetch_toast_ranges(toast_relid, &ranges, floor)
            .await?;
        for (range, part) in ranges.into_iter().zip(got) {
            join(&mut out, range, part);
        }
    }
    Ok(out)
}

/// Detect reused IDs from chunks newer than referring record
/// PostgreSQL reuses an ID only after all original chunks are gone
/// Skip check if ceiling or normal xmin is unavailable
fn judge(c: FetchedChunks, ceiling: u32) -> FetchedValue {
    if ceiling != 0 && c.xmin != 0 && follows(c.xmin, ceiling) {
        FetchedValue::Generation
    } else {
        c.value
    }
}

/// Fill each request to `cap` bytes, splitting a value at request boundary
fn request_ranges(values: &[(u32, usize)], cap: usize) -> Vec<Vec<ToastRange>> {
    let mut requests = Vec::new();
    let mut cur = Vec::new();
    let mut room = cap;
    for &(value_id, size) in values {
        let mut offset = 0;
        loop {
            if room == 0 || cur.len() == MAX_FETCH_VALUES {
                requests.push(std::mem::take(&mut cur));
                room = cap;
            }
            let len = (size - offset).min(room);
            cur.push(ToastRange {
                value_id,
                size,
                offset,
                len,
            });
            offset += len;
            room -= len;
            if offset == size {
                break;
            }
        }
    }
    if !cur.is_empty() {
        requests.push(cur);
    }
    requests
}

/// Append a range that starts a value, or extend value it continues.
/// A value's chunks share one inserting xid, so differing nonzero xmins mean
/// ID reuse between requests
fn join(out: &mut Vec<FetchedChunks>, range: ToastRange, mut part: FetchedChunks) {
    let Some(head) = out.last_mut().filter(|_| range.offset > 0) else {
        if let FetchedValue::Assembled(bytes) = &mut part.value {
            bytes.reserve_exact(range.size - bytes.len());
        }
        out.push(part);
        return;
    };
    let FetchedValue::Assembled(bytes) = &mut head.value else {
        return;
    };
    let reused = head.xmin != 0 && part.xmin != 0 && head.xmin != part.xmin;
    if part.xmin != 0 && (head.xmin == 0 || follows(part.xmin, head.xmin)) {
        head.xmin = part.xmin;
    }
    let got = match part.value {
        FetchedValue::Assembled(more) if !reused => {
            bytes.extend_from_slice(&more);
            return;
        }
        FetchedValue::Mismatch { got } => got,
        _ => range.offset,
    };
    head.value = FetchedValue::Mismatch { got };
}

impl ToastResolver {
    /// Build resolver for configured mode. Shadow requires `read`
    /// Bootstrap binds its bridge after starting PostgreSQL
    /// `local` is the store [`crate::toastdb::open_configured`] opens for this config
    pub fn for_mode(
        dest: Arc<DestEmitter>,
        stats: Arc<EmitterStats>,
        read: Option<ShadowRead>,
        local: Option<ToastDb>,
    ) -> Result<Self, String> {
        let emitter = dest.current();
        if !emitter.toast.mode.is_shadow() {
            let Some(db) = local else {
                return Ok(Self::from_config(dest, stats));
            };
            let store: Arc<dyn ChunkStore> = if emitter.toast.migrates_to_local() {
                Arc::new(MigratingStore {
                    read: Arc::new(ClickHouseChunkStore::new(dest)),
                    local: db,
                })
            } else {
                Arc::new(db)
            };
            return Ok(Self::with_limits(Some(store), &emitter, stats));
        }
        let read = read.ok_or_else(|| {
            "[toast] mode = \"shadow\" needs the pgext bridge; \
             pass --bridge-lib-dir and let walshadow manage shadow"
                .to_string()
        })?;
        let shadow: Arc<dyn ChunkStore> = Arc::new(ShadowToastStore::late(read));
        let store: Arc<dyn ChunkStore> = if let Some(local) = local {
            Arc::new(MigratingStore {
                read: shadow,
                local,
            })
        } else {
            shadow
        };
        Ok(Self::with_limits(Some(store), &emitter, stats))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emitter_config::{EmitterConfig, ToastMode};
    use crate::task_scope;
    use crate::toast::xid_ceiling::SAMPLE_CAP;
    use crate::toastdb::open_configured;

    fn fixed(cfg: EmitterConfig) -> Arc<DestEmitter> {
        DestEmitter::new(Arc::new(cfg), None)
    }

    /// Shadow mode requires bridge, disabled mode keeps no store
    #[test]
    fn for_mode_honours_the_setting() {
        let stats = || Arc::new(EmitterStats::default());
        let ch = EmitterConfig::from_toml_str("[toast]\nmode = \"clickhouse\"\n").unwrap();
        assert!(!ch.toast.mode.is_shadow());
        let r = ToastResolver::for_mode(fixed(ch), stats(), None, None)
            .expect("clickhouse needs no bridge");
        assert!(r.stores_chunks(), "the mirror takes writes");

        let default = EmitterConfig::from_toml_str("").unwrap();
        assert_eq!(default.toast.mode, ToastMode::Clickhouse);

        let shadow = EmitterConfig::from_toml_str("[toast]\nmode = \"shadow\"\n").unwrap();
        assert!(shadow.toast.mode.is_shadow());
        let err = ToastResolver::for_mode(fixed(shadow), stats(), None, None)
            .err()
            .expect("shadow without a bridge must be a config error");
        assert!(err.contains("bridge"), "{err}");

        let disabled = EmitterConfig::from_toml_str(
            "[memory]\ninline_value_max = 4096\n[toast]\nmode = \"disabled\"\n",
        )
        .unwrap();
        assert_eq!(disabled.toast.mode, ToastMode::Disabled);
        for r in [
            ToastResolver::for_mode(fixed(disabled.clone()), stats(), None, None)
                .expect("disabled needs no bridge"),
            ToastResolver::from_config(fixed(disabled), stats()),
        ] {
            assert!(!r.stores_chunks() && r.fill_on_miss());
            assert_eq!(
                r.inline_value_max(),
                4096,
                "values in current transaction keep size limit"
            );
        }

        assert!(
            EmitterConfig::from_toml_str("[toast]\nmode = \"elsewhere\"\n").is_err(),
            "an unknown mode must not fall back to the mirror",
        );
    }

    /// Local mode reads its own store, a migration reads the old store and
    /// fills it
    #[test]
    fn local_modes_open_the_local_store() {
        let stats = || Arc::new(EmitterStats::default());
        let dir = tempfile::tempdir().unwrap();
        let at = |toml: &str, dir: Option<&std::path::Path>| {
            let mut cfg = EmitterConfig::from_toml_str(toml).unwrap();
            cfg.toast.local_dir = dir.map(Into::into);
            cfg
        };
        let for_mode =
            |cfg: EmitterConfig, read: Option<ShadowRead>, held: &mut Option<ToastDb>| {
                // Drop the previous store first, a second open of one directory is refused
                held.take();
                *held = open_configured(&cfg.toast).unwrap();
                ToastResolver::for_mode(fixed(cfg), stats(), read, held.clone()).unwrap()
            };
        let mut held = None;
        let local = "[toast]\nmode = \"local\"\n";
        let r = for_mode(at(local, Some(dir.path())), None, &mut held);
        assert!(r.stores_chunks() && r.reads_own_chunks());
        drop(r);

        let migrate = "[toast]\nmode = \"shadow\"\nnew_mode = \"local\"\n";
        let read = || Some(LateBridge::default().into());
        let r = for_mode(at(migrate, Some(dir.path())), read(), &mut held);
        assert!(r.stores_chunks() && !r.reads_own_chunks());
        drop(r);
        let shadow = at("[toast]\nmode = \"shadow\"\n", Some(dir.path()));
        let r = for_mode(shadow, read(), &mut held);
        assert!(!r.stores_chunks() && !r.reads_own_chunks());
        let from_ch = at("[toast]\nnew_mode = \"local\"\n", Some(dir.path()));
        let r = for_mode(from_ch, None, &mut held);
        assert!(
            r.stores_chunks() && r.reads_own_chunks(),
            "the mirror still serves"
        );
        drop((r, held));

        let err = open_configured(&at(local, None).toast)
            .err()
            .expect("no directory")
            .to_string();
        assert!(err.contains("local_dir"), "{err}");
        let file = dir.path().join("plain-file");
        std::fs::write(&file, b"").unwrap();
        let err = open_configured(&at(migrate, Some(&file)).toast)
            .err()
            .expect("a file is no directory")
            .to_string();
        assert!(err.contains("toast store"), "{err}");
    }

    #[test]
    fn a_run_younger_than_the_ceiling_reads_as_a_later_generation() {
        let torn = |xmin| FetchedChunks {
            value: FetchedValue::Mismatch { got: 3 },
            xmin,
        };
        let whole = |xmin| FetchedChunks {
            value: FetchedValue::Assembled(b"abc".to_vec()),
            xmin,
        };

        assert_eq!(judge(whole(200), 100), FetchedValue::Generation);
        assert_eq!(
            judge(torn(200), 100),
            FetchedValue::Generation,
            "a partly reclaimed replacement is still a replacement",
        );
        assert_eq!(
            judge(torn(50), 100),
            FetchedValue::Mismatch { got: 3 },
            "partially reclaimed original remains a size mismatch",
        );
        assert_eq!(
            judge(whole(100), 100),
            whole(100).value,
            "equal is not newer"
        );
        assert_eq!(judge(whole(200), 0), whole(200).value, "unsampled ceiling");
        assert_eq!(judge(whole(0), 100), whole(0).value, "frozen chunks");
        assert_eq!(
            judge(
                FetchedChunks {
                    value: FetchedValue::Missing,
                    xmin: 0,
                },
                100,
            ),
            FetchedValue::Missing,
        );
        assert_eq!(
            judge(whole(4), u32::MAX - 6),
            FetchedValue::Generation,
            "xid order wraps",
        );
    }

    /// Standby refuses reads above its replay position. A read polls replay
    /// only after a refusal, then retries, once more for a restart between
    /// the poll and the read, and then returns the refusal
    #[tokio::test(flavor = "current_thread")]
    async fn refused_read_waits_for_replay_and_retries() {
        use crate::ops::bridge::tests::{
            fetch_body, hello_body, lsn_body, remote_body, spawn_worker,
        };
        use crate::ops::bridge::{Op, PROJECTION_VERSION, PROTO_VERSION};
        use std::sync::atomic::Ordering;
        for refusals in 0..4u64 {
            let mut script = vec![Some(hello_body(PROTO_VERSION, PROJECTION_VERSION))];
            for i in 0..refusals {
                script.push(Some(remote_body("replay below the requested floor")));
                if i < 2 {
                    script.push(Some(lsn_body(0x2000)));
                }
            }
            script.push(Some(fetch_body(&[b"v"])));
            let (_tmp, path) = spawn_worker(script);
            let bridge = Arc::new(Bridge::connect(&path).await.unwrap());
            let store = ShadowToastStore::new(bridge.clone()).with_replay_wait_max(REPLAY_POLL);
            let got = store.fetch(0, 1, 7, 0x2000, 1).await;
            if refusals < 3 {
                assert_eq!(got.unwrap(), FetchedValue::Assembled(b"v".to_vec()));
            } else {
                let err = got.unwrap_err().to_string();
                assert!(err.contains("below the requested"), "{err}");
            }
            let sent = |op: Op| bridge.stats.requests[op.slot()].load(Ordering::Relaxed);
            assert_eq!(sent(Op::ReplayLsn), refusals.min(2), "{refusals} refusals");
            assert_eq!(sent(Op::FetchToast), refusals.min(2) + 1);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn mixed_bounds_judge_each_value_against_its_own_referrer() {
        use crate::ops::bridge::tests::{hello_body, spawn_worker};
        use crate::ops::bridge::{PROJECTION_VERSION, PROTO_VERSION};
        let mut body = vec![0u8];
        body.extend_from_slice(&2u32.to_be_bytes());
        for value in [b"a", b"b"] {
            body.push(0);
            body.extend_from_slice(&200u32.to_be_bytes());
            body.extend_from_slice(&1u32.to_be_bytes());
            body.extend_from_slice(value);
        }
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(body),
        ]);
        let ceiling = Arc::new(XidCeiling::default());
        ceiling.observe(0, 100);
        ceiling.observe(1 << 20, 300);
        let store = ShadowToastStore::late(ShadowRead {
            bridge: bound(Arc::new(Bridge::connect(&path).await.unwrap())),
            ceiling: ceiling.clone(),
            applied: None,
        });
        assert!(store.mixed_bounds());
        let mut got = std::pin::pin!(store.fetch_bounded(0, 1, &[(7, 1, 0), (8, 1, 1 << 20)]));
        assert!(futures::poll!(got.as_mut()).is_pending());
        for k in 2..=SAMPLE_CAP as u64 + 1 {
            ceiling.observe(k << 20, 400);
        }
        assert_eq!(ceiling.at(0), 400);
        assert_eq!(
            got.await.unwrap(),
            vec![
                FetchedValue::Generation,
                FetchedValue::Assembled(b"b".to_vec())
            ]
        );
    }

    /// Cached replay position can outlive a shadow restart, so a mixed batch
    /// may reach a worker still below its newest member
    #[tokio::test(flavor = "current_thread")]
    async fn refused_mixed_batch_fails_without_waiting_for_newest_member() {
        use crate::ops::bridge::tests::{fetch_body, hello_body, remote_body, spawn_worker};
        use crate::ops::bridge::{PROJECTION_VERSION, PROTO_VERSION};
        let refused = "replay below the requested floor";
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(remote_body(refused)),
            Some(fetch_body(&[b"v"])),
        ]);
        let store = ShadowToastStore::new(Arc::new(Bridge::connect(&path).await.unwrap()));
        let got = tokio::time::timeout(
            Duration::from_secs(30),
            async {
                let got = store
                    .fetch_bounded(0, 1, &[(7, 1, 0x1000), (8, 1, 0x2000)])
                    .await;
                assert!(matches!(got, Err(ChunkStoreError::Shadow(m)) if m == format!("bridge worker: {refused}")));
                store.fetch(0, 1, 7, 0x1000, 1).await
            },
        )
        .await
        .expect("batch refusal and individual fetch finish without waiting for replay");
        assert_eq!(got.unwrap(), FetchedValue::Assembled(b"v".to_vec()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replay_position_follows_recovery_state() {
        use crate::ops::bridge::tests::{hello_body, lsn_body, spawn_worker};
        use crate::ops::bridge::{PROJECTION_VERSION, PROTO_VERSION};
        let unbound = ShadowToastStore::late(LateBridge::default());
        assert_eq!(unbound.replayed_through().await, None);
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(lsn_body(0x3000)),
        ]);
        let standby = ShadowToastStore::new(Arc::new(Bridge::connect(&path).await.unwrap()));
        assert_eq!(standby.replayed_through().await, Some(0x3000));
        let mut hello = hello_body(PROTO_VERSION, PROJECTION_VERSION);
        hello[13] = 0;
        let (_tmp, path) = spawn_worker(vec![Some(hello)]);
        let primary = ShadowToastStore::new(Arc::new(Bridge::connect(&path).await.unwrap()));
        assert_eq!(primary.replayed_through().await, Some(u64::MAX));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn replay_wait_wakes_on_reported_apply_progress() {
        use crate::ops::bridge::tests::{
            fetch_body, hello_body, lsn_body, remote_body, spawn_worker,
        };
        use crate::ops::bridge::{PROJECTION_VERSION, PROTO_VERSION};
        use crate::pos::Monotone;
        let (_tmp, path) = spawn_worker(vec![
            Some(hello_body(PROTO_VERSION, PROJECTION_VERSION)),
            Some(remote_body("replay below the requested floor")),
            Some(lsn_body(0x1000)),
            Some(lsn_body(0x2000)),
            Some(fetch_body(&[b"v"])),
        ]);
        let applied: Arc<Monotone<AppliedWake>> = Arc::default();
        let read = ShadowRead {
            bridge: bound(Arc::new(Bridge::connect(&path).await.unwrap())),
            ceiling: Arc::default(),
            applied: Some(applied.watch()),
        };
        let store = ShadowToastStore::late(read).with_replay_poll(Duration::from_secs(600));
        let waker = task_scope::spawn({
            let applied = applied.clone();
            async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    applied.bump();
                }
            }
        });
        let got = tokio::time::timeout(Duration::from_secs(30), store.fetch(0, 1, 7, 0x2000, 1))
            .await
            .expect("woken by apply progress, not the poll");
        waker.abort();
        assert_eq!(got.unwrap(), FetchedValue::Assembled(b"v".to_vec()));
    }

    /// Replay wait rides out a worker restart, and fails on any other
    /// replay-position error
    #[tokio::test(flavor = "current_thread")]
    async fn replay_wait_survives_restart_and_fails_on_remote_error() {
        use crate::ops::bridge::tests::{
            fetch_body, hello_body, lsn_body, remote_body, spawn_worker,
        };
        use crate::ops::bridge::{PROJECTION_VERSION, PROTO_VERSION};
        let hello = || Some(hello_body(PROTO_VERSION, PROJECTION_VERSION));
        let refusal = || Some(remote_body("replay below the requested floor"));
        let (_tmp, path) = spawn_worker(vec![
            hello(),
            refusal(),
            None,
            hello(),
            None,
            hello(),
            Some(lsn_body(0x1000)),
            Some(lsn_body(0x2000)),
            Some(fetch_body(&[b"v"])),
        ]);
        let bridge = Arc::new(Bridge::connect(&path).await.unwrap());
        let store = ShadowToastStore::new(bridge).with_replay_wait_max(Duration::from_secs(5));
        let got = store.fetch(0, 1, 7, 0x2000, 1).await.unwrap();
        assert_eq!(got, FetchedValue::Assembled(b"v".to_vec()));

        let (_tmp, path) = spawn_worker(vec![hello(), refusal(), Some(remote_body("boom"))]);
        let bridge = Arc::new(Bridge::connect(&path).await.unwrap());
        let err = ShadowToastStore::new(bridge)
            .fetch(0, 1, 7, 0x2000, 1)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("replay position: "), "{err}");
    }

    #[test]
    fn ranges_fill_each_request_and_cover_every_byte() {
        let many: Vec<(u32, usize)> = (0..MAX_FETCH_VALUES as u32 * 2 + 7)
            .map(|i| (i, 1))
            .collect();
        let requests = request_ranges(&many, usize::MAX);
        let lens: Vec<usize> = requests.iter().map(Vec::len).collect();
        assert_eq!(lens, [MAX_FETCH_VALUES, MAX_FETCH_VALUES, 7]);

        let r = |value_id, size, offset, len| ToastRange {
            value_id,
            size,
            offset,
            len,
        };
        assert_eq!(
            request_ranges(&[(1, 3), (2, 10), (3, 2), (4, 0)], 4),
            vec![
                vec![r(1, 3, 0, 3), r(2, 10, 0, 1)],
                vec![r(2, 10, 1, 4)],
                vec![r(2, 10, 5, 4)],
                vec![r(2, 10, 9, 1), r(3, 2, 0, 2), r(4, 0, 0, 0)],
            ],
        );
        assert!(request_ranges(&[], 4).is_empty());
    }

    #[test]
    fn ranges_join_back_into_values() {
        let r = |offset, len| ToastRange {
            value_id: 1,
            size: 6,
            offset,
            len,
        };
        let part = |value, xmin| FetchedChunks { value, xmin };
        let bytes = |b: &[u8]| FetchedValue::Assembled(b.to_vec());
        let joined = |parts: Vec<(ToastRange, FetchedChunks)>| {
            let mut out = Vec::new();
            for (range, part) in parts {
                join(&mut out, range, part);
            }
            out
        };

        let whole = joined(vec![
            (r(0, 2), part(bytes(b"ab"), 0)),
            (r(2, 2), part(bytes(b"cd"), 7)),
            (r(4, 2), part(bytes(b"ef"), 0)),
        ]);
        assert_eq!(whole, vec![part(bytes(b"abcdef"), 7)], "frozen pages agree");
        assert!(
            matches!(&whole[0].value, FetchedValue::Assembled(b) if b.capacity() == 6),
            "first range reserves whole value",
        );

        assert_eq!(
            joined(vec![
                (r(0, 3), part(bytes(b"abc"), 7)),
                (r(3, 3), part(bytes(b"def"), 8))
            ]),
            vec![part(FetchedValue::Mismatch { got: 3 }, 8)],
            "reused id between requests",
        );
        assert_eq!(
            joined(vec![
                (r(0, 3), part(bytes(b"abc"), 7)),
                (r(3, 3), part(FetchedValue::Missing, 0))
            ]),
            vec![part(FetchedValue::Mismatch { got: 3 }, 7)],
            "tail reclaimed between requests",
        );
        assert_eq!(
            joined(vec![
                (r(0, 2), part(bytes(b"ab"), 7)),
                (r(2, 2), part(FetchedValue::Mismatch { got: 5 }, 7)),
                (r(4, 2), part(bytes(b"ef"), 7)),
            ]),
            vec![part(FetchedValue::Mismatch { got: 5 }, 7)],
            "later ranges of a broken value are dropped",
        );
        assert_eq!(
            joined(vec![
                (r(0, 3), part(FetchedValue::Missing, 0)),
                (r(3, 3), part(bytes(b"def"), 7)),
                (r(0, 6), part(bytes(b"uvwxyz"), 0)),
            ]),
            vec![part(FetchedValue::Missing, 0), part(bytes(b"uvwxyz"), 0)],
        );
    }
}

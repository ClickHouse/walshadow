//! TOAST values read out of shadow PostgreSQL instead of a ClickHouse mirror.
//!
//! Shadow stores physical TOAST heaps and indexes while replaying source WAL,
//! so external values can use local index lookups without ClickHouse chunk
//! mirror. Select with `[toast] mode = "shadow"`; see
//! `plans/shadow_toast.md`. Greenfield bootstrap and live CDC both use this
//! store.
//!
//! Store is read-only. Shadow receives data through WAL replay, so write methods
//! reject decoded `ToastRow` values.

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;

use crate::config::DestEmitter;
use crate::emit::stats::EmitterStats;
use crate::ops::bridge::{Bridge, BridgeError, FetchedChunks, MAX_FETCH_VALUES, ToastRange};
use crate::toast::fetched::FetchedValue;
use crate::toast::xid_ceiling::{XidCeiling, follows};
use crate::toast::{ChunkStore, ChunkStoreError, ToastResolver};

/// Round-trip payload cap, a larger value spans requests
const FETCH_REQUEST_BYTES: usize = 64 << 20;

/// Poll cadence while waiting for shadow replay to cover a read. Reads ahead
/// usually trail replay by a few records, so start short and back off
const REPLAY_POLL_MIN: Duration = Duration::from_millis(1);
const REPLAY_POLL: Duration = Duration::from_millis(20);
/// Maximum poll interval while worker socket cannot accept connections
const UNREACHABLE_POLL_MAX: Duration = Duration::from_secs(1);
/// Maximum time without replay progress or a worker connection
const REPLAY_WAIT_MAX: Duration = Duration::from_secs(900);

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
}

/// Create a read without generation checks
impl From<LateBridge> for ShadowRead {
    fn from(bridge: LateBridge) -> Self {
        Self {
            bridge,
            ceiling: Arc::default(),
        }
    }
}

impl From<&crate::ops::oracle::Oracle> for ShadowRead {
    fn from(oracle: &crate::ops::oracle::Oracle) -> Self {
        Self {
            bridge: bound(oracle.toast_bridge()),
            ceiling: oracle.xid_ceiling(),
        }
    }
}

pub struct ShadowToastStore {
    read: ShadowRead,
    replay_wait_max: Duration,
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
        }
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
        let mut poll = REPLAY_POLL_MIN;
        loop {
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
                    poll = poll.min(REPLAY_POLL);
                }
                Err(BridgeError::Io(e)) => {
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
            tokio::time::sleep(poll).await;
            if !unreachable {
                poll = (poll * 2).min(REPLAY_POLL);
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
        if values.is_empty() {
            return Ok(Vec::new());
        }
        let bridge = self.bridge().await?;
        // Batch bound is the newest referring record, so its ceiling covers
        // every value here
        let ceiling = self.read.ceiling.at(max_lsn);
        // Primary files are complete before service, and a primary's replay
        // position stays where crash recovery ended
        let floor = if bridge.info().in_recovery {
            max_lsn
        } else {
            0
        };
        // Worker refuses a floor above its replay position, so read first and
        // wait for replay only once refused or unreachable. Wait and read once
        // more for a restart that rewinds replay between the wait and the read
        let mut waits = 0;
        loop {
            match read_values(bridge, toast_relid, values, floor, ceiling).await {
                Err(BridgeError::Remote(_) | BridgeError::Io(_)) if floor != 0 && waits < 2 => {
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
    ceiling: u32,
) -> Result<Vec<FetchedValue>, BridgeError> {
    let mut out = Vec::with_capacity(values.len());
    for ranges in request_ranges(values, FETCH_REQUEST_BYTES) {
        let got = bridge
            .fetch_toast_ranges(toast_relid, &ranges, floor)
            .await?;
        for (range, part) in ranges.into_iter().zip(got) {
            join(&mut out, range, part);
        }
    }
    Ok(out.into_iter().map(|c| judge(c, ceiling)).collect())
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
    pub fn for_mode(
        dest: Arc<DestEmitter>,
        stats: Arc<EmitterStats>,
        read: Option<ShadowRead>,
    ) -> Result<Self, String> {
        let emitter = dest.current();
        if !emitter.toast.mode.is_shadow() {
            return Ok(Self::from_config(dest, stats));
        }
        let read = read.ok_or_else(|| {
            "[toast] mode = \"shadow\" needs the pgext bridge; \
             pass --bridge-lib-dir and let walshadow manage shadow"
                .to_string()
        })?;
        Ok(Self::with_limits(
            Some(Arc::new(ShadowToastStore::late(read))),
            &emitter,
            stats,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::emitter_config::{EmitterConfig, ToastMode};

    fn fixed(cfg: EmitterConfig) -> Arc<DestEmitter> {
        DestEmitter::new(Arc::new(cfg), None)
    }

    /// Shadow mode requires bridge, disabled mode keeps no store
    #[test]
    fn for_mode_honours_the_setting() {
        let stats = || Arc::new(EmitterStats::default());
        let ch = EmitterConfig::from_toml_str("[toast]\nmode = \"clickhouse\"\n").unwrap();
        assert!(!ch.toast.mode.is_shadow());
        let r =
            ToastResolver::for_mode(fixed(ch), stats(), None).expect("clickhouse needs no bridge");
        assert!(r.stores_chunks(), "the mirror takes writes");

        let default = EmitterConfig::from_toml_str("").unwrap();
        assert_eq!(default.toast.mode, ToastMode::Clickhouse);

        let shadow = EmitterConfig::from_toml_str("[toast]\nmode = \"shadow\"\n").unwrap();
        assert!(shadow.toast.mode.is_shadow());
        let err = ToastResolver::for_mode(fixed(shadow), stats(), None)
            .err()
            .expect("shadow without a bridge must be a config error");
        assert!(err.contains("bridge"), "{err}");

        let disabled = EmitterConfig::from_toml_str(
            "[memory]\ninline_value_max = 4096\n[toast]\nmode = \"disabled\"\n",
        )
        .unwrap();
        assert_eq!(disabled.toast.mode, ToastMode::Disabled);
        for r in [
            ToastResolver::for_mode(fixed(disabled.clone()), stats(), None)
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

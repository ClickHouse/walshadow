//! Per-transaction tracing spans

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use foldhash::HashMap;

struct TxnSpans {
    txn: Option<tracing::Span>,
    first_lsn: u64,
    read_at: Instant,
    shipped_at: Option<Instant>,
    decode_parent: Option<tracing::Span>,
    sampled: bool,
}

#[derive(Clone)]
pub struct TxnSpanRegistry {
    inner: Arc<std::sync::Mutex<HashMap<u32, TxnSpans>>>,
    /// Sample one txn in `stride`, none when 0
    stride: u64,
    opened: Arc<AtomicU64>,
}

impl TxnSpanRegistry {
    /// Trace `ratio` of transactions, clamped to `[0.0, 1.0]`
    pub fn new(ratio: f64) -> Self {
        let stride = if ratio > 0.0 {
            ((1.0 / ratio.min(1.0)).round() as u64).max(1)
        } else {
            0
        };
        Self {
            inner: Arc::default(),
            stride,
            opened: Arc::default(),
        }
    }

    /// One head-sampling decision; called once per txn (verdict then cached), so a
    /// 1-in-N stride suffices.
    fn should_sample(&self) -> bool {
        self.stride != 0
            && self
                .opened
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(self.stride)
    }

    pub fn is_sampled(&self, xid: u32) -> bool {
        self.inner
            .lock()
            .expect("txn span registry poisoned")
            .get(&xid)
            .is_some_and(|entry| entry.sampled)
    }

    pub fn open(&self, xid: u32, first_lsn: u64) {
        if xid == 0 {
            return;
        }
        self.inner
            .lock()
            .expect("txn span registry poisoned")
            .entry(xid)
            .or_insert_with(|| TxnSpans {
                txn: None,
                first_lsn,
                read_at: Instant::now(),
                shipped_at: None,
                decode_parent: None,
                sampled: self.should_sample(),
            });
    }

    pub fn note_shipped(&self, xid: u32) {
        if xid == 0 {
            return;
        }
        let mut spans = self.inner.lock().expect("txn span registry poisoned");
        if let Some(entry) = spans.get_mut(&xid)
            && entry.shipped_at.is_none()
        {
            entry.shipped_at = Some(Instant::now());
        }
    }

    pub fn note_popped(&self, xid: u32) -> bool {
        if xid == 0 {
            return false;
        }
        let mut spans = self.inner.lock().expect("txn span registry poisoned");
        let Some(entry) = spans.get_mut(&xid) else {
            return false;
        };
        if !entry.sampled || entry.txn.is_some() {
            return entry.sampled;
        }
        let Some(shipped) = entry.shipped_at else {
            return true;
        };
        let txn = new_txn_span(xid, entry.first_lsn);
        txn.record(
            "fill_ms",
            shipped.duration_since(entry.read_at).as_secs_f64() * 1e3,
        );
        txn.record("queue_ms", shipped.elapsed().as_secs_f64() * 1e3);
        entry.decode_parent = Some(txn.clone());
        entry.txn = Some(txn);
        true
    }

    pub fn txn_span(&self, xid: u32) -> Option<tracing::Span> {
        self.inner
            .lock()
            .expect("txn span registry poisoned")
            .get(&xid)
            .and_then(|entry| entry.txn.clone())
    }

    pub fn adopt(&self, xid: u32) -> Option<tracing::Span> {
        let mut spans = self.inner.lock().expect("txn span registry poisoned");
        let entry = spans.get_mut(&xid)?;
        entry.decode_parent = None;
        entry.txn.clone()
    }

    pub fn decode_parent(&self, xid: u32) -> Option<tracing::Span> {
        self.inner
            .lock()
            .expect("txn span registry poisoned")
            .get(&xid)?
            .decode_parent
            .clone()
    }

    pub fn prune(&self, xids: &[u32]) {
        let mut spans = self.inner.lock().expect("txn span registry poisoned");
        for xid in xids {
            spans.remove(xid);
        }
    }
}

pub(crate) fn new_txn_span(xid: u32, first_lsn: u64) -> tracing::Span {
    tracing::info_span!(
        target: "walshadow::trace",
        parent: None,
        "txn",
        xid,
        first_lsn,
        fill_ms = tracing::field::Empty,
        queue_ms = tracing::field::Empty,
        top_xid = tracing::field::Empty,
        rows = tracing::field::Empty,
        spilled = tracing::field::Empty,
        outcome = tracing::field::Empty,
    )
}

#[derive(Debug, Clone)]
pub struct InflightSnapshotEntry {
    pub xid: u32,
    pub first_lsn: u64,
    pub last_lsn: u64,
    pub heap_count: u64,
    pub chunk_count: u64,
    pub in_mem_bytes: u64,
    pub spilled: bool,
    pub catalog_events: u64,
    pub rels: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ratio_endpoints_and_distribution() {
        let always = TxnSpanRegistry::new(1.0);
        assert!((0..1000).all(|_| always.should_sample()));

        let never = TxnSpanRegistry::new(0.0);
        assert!(!(0..1000).any(|_| never.should_sample()));

        let tenth = TxnSpanRegistry::new(0.1);
        let hits = (0..10_000).filter(|_| tenth.should_sample()).count();
        assert_eq!(hits, 1000);

        let clamped = TxnSpanRegistry::new(5.0);
        assert!((0..1000).all(|_| clamped.should_sample()));
    }
}

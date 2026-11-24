//! PostgreSQL may reuse value IDs after vacuum. Births and schema barriers
//! invalidate speculative reads; earlier rows cannot consume later reads.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use foldhash::{HashMap, HashMapExt};
use tokio::sync::Semaphore;
use tokio_util::task::AbortOnDropHandle;

use crate::budget::{MemoryBudget, MemoryPermit};
use crate::decode::datum::{Datum, ToastPointer};
use crate::decode::heap_decoder::VARLENA_EXTSIZE_MASK;

pub const AHEAD_READS: usize = crate::ops::bridge::MAX_BRIDGE_WORKERS;
pub const AHEAD_QUEUE: usize = 4096;
pub const AHEAD_BATCHED_READS: usize = 1024;
pub const AHEAD_BATCHED_QUEUE: usize = 65536;
pub const AHEAD_BATCH: usize = 256;
// Amortized slot and task bookkeeping
const ENTRY_OVERHEAD: usize = 512;
/// PG `VARHDRSZ`, 4-byte varlena header
pub(crate) const VARHDRSZ: i32 = 4;

/// Bytes stored in toast relation
pub(crate) fn pointer_extsize(p: &ToastPointer) -> usize {
    (p.va_extinfo & VARLENA_EXTSIZE_MASK) as usize
}

/// Return larger of decoded and stored sizes
pub(crate) fn pointer_footprint(p: &ToastPointer) -> usize {
    ((p.va_rawsize - VARHDRSZ).max(0) as usize).max(pointer_extsize(p))
}

type Key = (u32, u32);

pub struct ReadValue {
    pub value: Datum,
    pub permit: MemoryPermit,
}

/// Dropping a read aborts it and releases its permit
pub struct Pending {
    lsn: u64,
    started: Arc<AtomicBool>,
    task: AbortOnDropHandle<Option<ReadValue>>,
}

impl Pending {
    /// Planning does not wait for a read still queued
    pub async fn take(self) -> Option<ReadValue> {
        if !self.started.load(Ordering::Acquire) {
            return None;
        }
        self.task.await.ok().flatten()
    }
}

struct Entry {
    db: u32,
    p: ToastPointer,
    read: Pending,
}

pub struct PendingReads {
    budget: MemoryBudget,
    runtime: tokio::runtime::Handle,
    /// Reads not yet finished, queued or running
    queued: Arc<Semaphore>,
    running: Arc<Semaphore>,
    lazy: bool,
    entries: HashMap<Key, Entry>,
}

/// Fetch and decompress transients; held values top up once their size is known
fn read_cost(p: &ToastPointer) -> usize {
    pointer_extsize(p)
        .saturating_mul(2)
        .saturating_add(pointer_footprint(p))
        .saturating_add(ENTRY_OVERHEAD)
}

/// Bytes a value of `held` raw bytes retains until planning consumes it
pub fn retained_bytes(held: usize, p: &ToastPointer) -> u64 {
    held.max(pointer_footprint(p)).saturating_mul(2) as u64
}

impl PendingReads {
    pub fn new(budget: MemoryBudget) -> Self {
        Self::admitting(budget, AHEAD_READS, AHEAD_QUEUE, false)
    }

    pub fn batched(budget: MemoryBudget) -> Self {
        Self::admitting(budget, AHEAD_BATCHED_READS, AHEAD_BATCHED_QUEUE, true)
    }

    fn admitting(budget: MemoryBudget, running: usize, queue: usize, lazy: bool) -> Self {
        Self {
            lazy,
            budget,
            runtime: tokio::runtime::Handle::current(),
            queued: Arc::new(Semaphore::new(queue + running)),
            running: Arc::new(Semaphore::new(running)),
            entries: HashMap::new(),
        }
    }

    /// Spawn `read` under a speculative permit for its fetch transients
    pub fn reserve<F>(
        &mut self,
        db: u32,
        p: &ToastPointer,
        lsn: u64,
        read: impl FnOnce(MemoryPermit, Arc<AtomicBool>) -> F,
    ) where
        F: Future<Output = Option<ReadValue>> + Send + 'static,
    {
        let key = (p.va_toastrelid, p.va_valueid);
        if self.entries.contains_key(&key) {
            return;
        }
        let Ok(queued) = self.queued.clone().try_acquire_owned() else {
            return;
        };
        // Refuse when full, older slots are planning's next takes. Unconsumed
        // slots leave on births, clears or foreground reclaim
        let Some(permit) = self.budget.try_speculate(read_cost(p)) else {
            return;
        };
        let started = Arc::new(AtomicBool::new(false));
        let read = read(permit, started.clone());
        let running = self.running.clone();
        let lazy = self.lazy;
        let task = self.runtime.spawn({
            let started = started.clone();
            async move {
                let _queued = queued;
                let _running = running.acquire_owned().await.ok()?;
                if !lazy {
                    started.store(true, Ordering::Release);
                }
                read.await
            }
        });
        self.entries.insert(
            key,
            Entry {
                db,
                p: *p,
                read: Pending {
                    lsn,
                    started,
                    task: AbortOnDropHandle::new(task),
                },
            },
        );
    }

    pub fn take(&mut self, db: u32, p: &ToastPointer, lsn: u64) -> Option<Pending> {
        let key = (p.va_toastrelid, p.va_valueid);
        let e = self.entries.get(&key)?;
        if (e.db, e.p) != (db, *p) || e.read.lsn > lsn {
            return None;
        }
        Some(self.entries.remove(&key)?.read)
    }

    pub fn budget(&self) -> &MemoryBudget {
        &self.budget
    }

    /// Drop read of `key` reserved below `before`. A later reservation saw
    /// pointer only after birth, so it reads the new value
    pub fn forget(&mut self, key: Key, before: u64) {
        if self.entries.get(&key).is_some_and(|e| e.read.lsn < before) {
            self.entries.remove(&key);
        }
    }

    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

impl crate::budget::Reclaim for std::sync::Mutex<PendingReads> {
    fn reclaim(&self) {
        self.lock().expect("pending reads").clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::datum::build;

    fn pointer(id: u32, size: u32) -> ToastPointer {
        ToastPointer {
            va_rawsize: size as i32 + 4,
            va_extinfo: size,
            va_valueid: id,
            va_toastrelid: 16700,
        }
    }

    fn ready(
        value: &str,
    ) -> impl FnOnce(MemoryPermit, Arc<AtomicBool>) -> std::future::Ready<Option<ReadValue>> {
        let value = build::text(value);
        |permit, _| std::future::ready(Some(ReadValue { value, permit }))
    }

    async fn settle() {
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn completed_reads_consume_once_and_keep_bytes_until_dropped() {
        let p = pointer(1, 4104);
        let mut pending = PendingReads::new(MemoryBudget::new(128 << 10));
        let budget = pending.budget().clone();
        pending.reserve(1, &p, 100, ready("v"));
        settle().await;
        assert!(pending.take(2, &p, 100).is_none());
        assert!(pending.take(1, &p, 99).is_none());
        let value = pending.take(1, &p, 100).unwrap().take().await.unwrap();
        assert_eq!(value.value, build::text("v"));
        assert!(pending.take(1, &p, 100).is_none());
        assert!(budget.resident_bytes() > 0);
        drop(value);
        assert_eq!(budget.resident_bytes(), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn full_budget_refuses_new_reads_and_forget_releases_bytes() {
        let mut pending = PendingReads::new(MemoryBudget::new(1024));
        let budget = pending.budget().clone();
        let p = pointer(1, 1);
        let hold = |permit, _| async move {
            let _permit = permit;
            std::future::pending().await
        };
        pending.reserve(1, &p, 100, hold);
        settle().await;
        pending.reserve(1, &pointer(2, 1), 100, ready("v"));
        assert!(pending.take(1, &pointer(2, 1), 100).is_none());
        pending.forget((p.va_toastrelid, p.va_valueid), 100);
        assert!(
            pending.take(1, &p, 100).is_some(),
            "reserved at birth bound"
        );
        pending.reserve(1, &p, 100, hold);
        pending.forget((p.va_toastrelid, p.va_valueid), 101);
        settle().await;
        assert_eq!(budget.resident_bytes(), 0);
        pending.reserve(1, &pointer(2, 1), 100, ready("v"));
        assert!(pending.take(1, &pointer(2, 1), 100).is_some());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn planning_does_not_wait_for_queued_reads() {
        let mut pending = PendingReads::new(MemoryBudget::new(4096));
        let p = pointer(1, 1);
        pending.reserve(1, &p, 100, ready("v"));
        let slot = pending.take(1, &p, 100).unwrap();
        assert!(slot.take().await.is_none());
    }
}

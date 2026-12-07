use std::ffi::CStr;

use foldhash::{HashMap, HashMapExt};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use rust_rocksdb::compaction_filter::{CompactionFilter, Decision};
use rust_rocksdb::compaction_filter_factory::{CompactionFilterContext, CompactionFilterFactory};
use rust_rocksdb::statistics::Ticker;
use rust_rocksdb::{
    BlockBasedOptions, Cache, ColumnFamily, ColumnFamilyDescriptor, DB, DBCompactionStyle,
    DBCompressionType, FlushOptions, Options, ReadOptions, SliceTransform, UniversalCompactOptions,
    WriteBatch, WriteBufferManager, WriteOptions,
};

use crate::emitter_config::{RocksCompression, RocksSettings};

use super::index::{
    Meta, Op, Plan, View, file_of, slot_key, slot_of, slot_parts, slot_val, value_key, value_of,
};
use super::run::{BIRTH, DEAD, SK, SLOT_PREFIX, SV, VALUE_PREFIX, VK};

const SLOT: &str = "slot";
const VALUE: &str = "value";
const COVERED: &[u8] = b"covered";
const IMPORT_BATCH: usize = 1 << 16;

#[derive(Clone, Copy, Debug, Default)]
pub struct RocksStats {
    pub flush_bytes: u64,
    pub compaction_bytes: u64,
    pub disk_bytes: u64,
    pub cache_bytes: u64,
    pub released: u64,
    pub freed_bytes: u64,
    pub unlinked: u64,
    pub data_hits: u64,
    pub data_misses: u64,
    pub plans: u64,
    pub mismatches: u64,
    pub moved: u64,
    pub candidates: u64,
    pub rejected: u64,
    pub lsm_plan: Duration,
    pub rocks_plan: Duration,
    pub broken: bool,
    pub rebuilt: bool,
    pub imported: u64,
}

#[derive(Default)]
struct Shared {
    durable: RwLock<Meta>,
    db: OnceLock<Weak<DB>>,
    broken: AtomicBool,
    rebuilt: AtomicBool,
    imported: AtomicU64,
    id: AtomicU64,
    unlinks: AtomicU64,
    released: AtomicU64,
    freed_bytes: AtomicU64,
    freed: Mutex<HashMap<u32, u64>>,
    compactions: AtomicU64,
    plans: AtomicU64,
    mismatches: AtomicU64,
    moved: AtomicU64,
    candidates: AtomicU64,
    rejected: AtomicU64,
    lsm_nanos: AtomicU64,
    rocks_nanos: AtomicU64,
}

struct SlotFilter {
    shared: Arc<Shared>,
    durable: Meta,
    prefix: Option<[u8; SLOT_PREFIX]>,
    kept: bool,
    freed: HashMap<u32, u64>,
}

impl Drop for SlotFilter {
    fn drop(&mut self) {
        let mut freed = self
            .shared
            .freed
            .lock()
            .expect("toastdb rocks freed poisoned");
        for (file, bytes) in self.freed.drain() {
            *freed.entry(file).or_default() += bytes;
        }
    }
}

impl CompactionFilter for SlotFilter {
    fn filter(&mut self, _level: u32, key: &[u8], value: &[u8]) -> Decision {
        let Ok(k) = <&[u8; SK]>::try_from(key) else {
            return Decision::Keep;
        };
        let (t, g, inverted) = slot_of(k);
        let lsn = !inverted;
        let prefix = k.first_chunk().copied();
        if self.prefix != prefix {
            self.prefix = prefix;
            self.kept = false;
        }
        let closed = self.durable.closed(t, g, lsn);
        if !closed {
            if lsn > self.durable.retained {
                return Decision::Keep;
            }
            if !self.kept {
                self.kept = true;
                return Decision::Keep;
            }
        }
        self.shared.released.fetch_add(1, Relaxed);
        if let Ok(v) = <&[u8; SV]>::try_from(value) {
            let (_, _, body) = slot_parts(v);
            self.shared
                .freed_bytes
                .fetch_add(u64::from(body.len), Relaxed);
            *self.freed.entry(file_of(body.at)).or_default() += u64::from(body.len);
        }
        Decision::Remove
    }

    fn name(&self) -> &CStr {
        c"toastdb slot release"
    }
}

struct SlotFactory(Arc<Shared>);

impl CompactionFilterFactory for SlotFactory {
    type Filter = SlotFilter;

    fn create(&mut self, _context: CompactionFilterContext) -> SlotFilter {
        self.0.compactions.fetch_add(1, Relaxed);
        SlotFilter {
            durable: self
                .0
                .durable
                .read()
                .expect("toastdb rocks meta poisoned")
                .clone(),
            shared: self.0.clone(),
            prefix: None,
            kept: false,
            freed: HashMap::new(),
        }
    }

    fn name(&self) -> &CStr {
        c"toastdb slot release factory"
    }
}

struct ValueFilter {
    shared: Arc<Shared>,
    durable: Meta,
    db: Option<Arc<DB>>,
}

impl CompactionFilter for ValueFilter {
    fn filter(&mut self, _level: u32, key: &[u8], _value: &[u8]) -> Decision {
        let Ok(k) = <&[u8; VK]>::try_from(key) else {
            return Decision::Keep;
        };
        let (t, g, _, _, lsn) = value_of(k);
        if self.durable.closed(t, g, lsn) {
            return Decision::Remove;
        }
        if lsn > self.durable.retained {
            return Decision::Keep;
        }
        let Some(db) = &self.db else {
            return Decision::Keep;
        };
        let Some(slots) = db.cf_handle(SLOT) else {
            return Decision::Keep;
        };
        if matches!(db.get_pinned_cf(slots, slot_key(t, g, !lsn)), Ok(None)) {
            self.shared.unlinks.fetch_add(1, Relaxed);
            return Decision::Remove;
        }
        Decision::Keep
    }

    fn name(&self) -> &CStr {
        c"toastdb value release"
    }
}

struct ValueFactory(Arc<Shared>);

impl CompactionFilterFactory for ValueFactory {
    type Filter = ValueFilter;

    fn create(&mut self, _context: CompactionFilterContext) -> ValueFilter {
        ValueFilter {
            durable: self
                .0
                .durable
                .read()
                .expect("toastdb rocks meta poisoned")
                .clone(),
            db: self.0.db.get().and_then(Weak::upgrade),
            shared: self.0.clone(),
        }
    }

    fn name(&self) -> &CStr {
        c"toastdb value release factory"
    }
}

fn failed(e: rust_rocksdb::Error) -> io::Error {
    io::Error::other(format!("toastdb rocks index: {e}"))
}

fn family(prefix: usize, table: &BlockBasedOptions, cfg: &RocksSettings) -> Options {
    // RocksDB flushes a memtable on its own once it reaches write_buffer_size,
    // ahead of the log sync. The store freezes at a quarter of that and blocks
    // writers while two freezes wait, so the memtable never gets there
    let scale = if cfg.shadow { 1 } else { 4 };
    let buffer = cfg.write_buffer_bytes() * scale;
    let width = i32::try_from(cfg.merge_width()).unwrap_or(i32::MAX);
    let mut o = Options::default();
    o.set_prefix_extractor(SliceTransform::create_fixed_prefix(prefix));
    o.set_block_based_table_factory(table);
    o.set_compression_type(match cfg.compression {
        RocksCompression::Zstd => DBCompressionType::Zstd,
        RocksCompression::Lz4 => DBCompressionType::Lz4,
    });
    o.set_memtable_prefix_bloom_ratio(0.1 / scale as f64);
    o.set_write_buffer_size(buffer);
    o.set_max_write_buffer_number(4);
    o.set_compaction_style(DBCompactionStyle::Universal);
    let mut tiers = UniversalCompactOptions::default();
    tiers.set_min_merge_width(width);
    tiers.set_max_size_amplification_percent(i32::MAX);
    o.set_universal_compaction_options(&tiers);
    o.set_level_zero_file_num_compaction_trigger(width);
    o.set_level_zero_slowdown_writes_trigger(64);
    o.set_level_zero_stop_writes_trigger(128);
    o
}

pub(super) struct Rocks {
    db: Arc<DB>,
    opts: Options,
    cache: Cache,
    shared: Arc<Shared>,
    primary: bool,
    buffer: u64,
}

impl Rocks {
    pub(super) fn open(dir: &Path, cfg: &RocksSettings) -> io::Result<Self> {
        let shared = Arc::new(Shared::default());
        let cache = Cache::new_lru_cache(cfg.cache_bytes());
        let mut table = BlockBasedOptions::default();
        table.set_block_cache(&cache);
        table.set_bloom_filter(10.0, false);
        table.set_whole_key_filtering(false);
        table.set_block_size(cfg.block_bytes());
        table.set_cache_index_and_filter_blocks(false);
        let mut slot = family(SLOT_PREFIX, &table, cfg);
        slot.set_compaction_filter_factory(SlotFactory(shared.clone()));
        let mut value = family(VALUE_PREFIX, &table, cfg);
        value.set_compaction_filter_factory(ValueFactory(shared.clone()));
        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.create_missing_column_families(true);
        opts.set_atomic_flush(true);
        opts.enable_statistics();
        opts.set_max_background_jobs(4);
        if cfg.shadow {
            opts.set_write_buffer_manager(
                &WriteBufferManager::new_write_buffer_manager_with_cache(
                    cfg.cache_bytes() / 2,
                    false,
                    cache.clone(),
                ),
            );
        } else {
            opts.set_avoid_flush_during_shutdown(true);
        }
        let families = [
            ColumnFamilyDescriptor::new(SLOT, slot),
            ColumnFamilyDescriptor::new(VALUE, value),
        ];
        let db = Arc::new(DB::open_cf_descriptors(&opts, dir, families).map_err(failed)?);
        drop(shared.db.set(Arc::downgrade(&db)));
        Ok(Self {
            db,
            opts,
            cache,
            shared,
            primary: !cfg.shadow,
            buffer: cfg.write_buffer_bytes() as u64,
        })
    }

    pub(super) fn primary(&self) -> bool {
        self.primary
    }

    pub(super) fn full(&self) -> bool {
        self.db
            .property_int_value_cf(self.family(SLOT), "rocksdb.cur-size-active-mem-table")
            .ok()
            .flatten()
            .is_some_and(|bytes| bytes >= self.buffer)
    }

    pub(super) fn take_freed(&self) -> HashMap<u32, u64> {
        std::mem::take(
            &mut *self
                .shared
                .freed
                .lock()
                .expect("toastdb rocks freed poisoned"),
        )
    }

    pub(super) fn compactions(&self) -> u64 {
        self.shared.compactions.load(Relaxed)
    }

    pub(super) fn compact(&self) {
        for name in [SLOT, VALUE] {
            self.db
                .compact_range_cf(self.family(name), None::<&[u8]>, None::<&[u8]>);
        }
    }

    pub(super) fn released(&self) -> u64 {
        self.shared.released.load(Relaxed)
    }

    pub(super) fn slot(&self, key: &[u8; SK]) -> io::Result<Option<(u8, [u8; SV])>> {
        let (t, g, lsn) = slot_of(key);
        let found = self
            .db
            .get_pinned_cf(self.family(SLOT), slot_key(t, g, !lsn))
            .map_err(failed)?;
        Ok(found.map(|v| <[u8; SV]>::try_from(&*v).map_or((DEAD, [0; SV]), |v| (BIRTH, v))))
    }

    pub(super) fn residuals(
        &self,
        (db, rel): (u32, u32),
        (g, start): (u32, u64),
        marker_lsn: u64,
    ) -> io::Result<Vec<(u32, u16)>> {
        let mut options = ReadOptions::default();
        options.set_total_order_seek(true);
        options.set_iterate_upper_bound(slot_key((db, rel, u32::MAX, u16::MAX), g, u64::MAX));
        let mut slots = self.db.raw_iterator_cf_opt(self.family(SLOT), options);
        slots.seek(slot_key((db, rel, 0, 0), g, 0));
        let mut out = Vec::new();
        let mut last = None;
        while let Some(k) = slots.key().and_then(|k| <&[u8; SK]>::try_from(k).ok()) {
            let (t, _, inverted) = slot_of(k);
            if last != Some(t) {
                last = Some(t);
                let born = slots.value().is_some_and(|v| v.len() == SV);
                if born && (start..=marker_lsn).contains(&!inverted) {
                    out.push((t.2, t.3));
                }
            }
            slots.next();
        }
        slots.status().map_err(failed)?;
        Ok(out)
    }

    fn family(&self, name: &str) -> &ColumnFamily {
        self.db
            .cf_handle(name)
            .expect("toastdb rocks column family")
    }

    pub(super) fn stage(&self, batch: &mut WriteBatch, meta: &Meta, op: &Op) {
        let Op::Chunk {
            tid,
            id,
            seq,
            lsn,
            body,
        } = *op
        else {
            return;
        };
        let g = meta.generation(tid.0, tid.1);
        let key = slot_key(tid, g, !lsn);
        if id == 0 {
            batch.put_cf(self.family(SLOT), key, []);
            return;
        }
        batch.put_cf(self.family(SLOT), key, slot_val(id, seq, body));
        batch.put_cf(self.family(VALUE), value_key(tid, g, id, seq, lsn), []);
    }

    fn fail(&self, what: &str, e: impl std::fmt::Display) {
        if !self.shared.broken.swap(true, Relaxed) {
            tracing::warn!(target: "walshadow::toast", "toastdb rocks index stopped after {what}: {e}");
        }
    }

    fn broken(&self) -> bool {
        self.shared.broken.load(Relaxed)
    }

    fn commit(&self, mut batch: WriteBatch, len: u64) -> Result<(), rust_rocksdb::Error> {
        let mut covered = [0; 16];
        covered[..8].copy_from_slice(&self.shared.id.load(Relaxed).to_le_bytes());
        covered[8..].copy_from_slice(&len.to_le_bytes());
        batch.put(COVERED, covered);
        let mut options = WriteOptions::default();
        options.disable_wal(true);
        options.set_memtable_insert_hint_per_batch(true);
        self.db.write_opt(&batch, &options)
    }

    pub(super) fn write(&self, batch: WriteBatch, len: u64) -> io::Result<()> {
        if self.primary {
            return self.commit(batch, len).map_err(failed);
        }
        if self.broken() {
            return Ok(());
        }
        if let Err(e) = self.commit(batch, len) {
            self.fail("a write", e);
        }
        Ok(())
    }

    pub(super) fn switch(&self) -> io::Result<()> {
        let families = ["default", SLOT, VALUE].map(|name| self.family(name));
        let mut options = FlushOptions::default();
        options.set_wait(false);
        self.db.flush_cfs_opt(&families, &options).map_err(failed)
    }

    pub(super) fn settle(&self) -> io::Result<()> {
        let count = |property: &str| -> u64 {
            ["default", SLOT, VALUE]
                .iter()
                .filter_map(|name| {
                    self.db
                        .property_int_value_cf(self.family(name), property)
                        .ok()
                        .flatten()
                })
                .sum()
        };
        while count("rocksdb.num-immutable-mem-table") > 0 {
            if count("rocksdb.background-errors") > 0 {
                return Err(io::Error::other("toastdb rocks index: flush failed"));
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(())
    }

    fn sync(&self) -> Result<(), rust_rocksdb::Error> {
        let families = ["default", SLOT, VALUE].map(|name| self.family(name));
        self.db.flush_cfs_opt(&families, &FlushOptions::default())
    }

    fn covered(&self) -> io::Result<Option<(u64, u64)>> {
        let found = self.db.get_pinned(COVERED).map_err(failed)?;
        Ok(found
            .as_deref()
            .and_then(|v| <&[u8; 16]>::try_from(v).ok())
            .map(|v| {
                let (id, len) = v.split_at(8);
                (
                    u64::from_le_bytes(id.try_into().unwrap()),
                    u64::from_le_bytes(len.try_into().unwrap()),
                )
            }))
    }

    pub(super) fn attach(
        dir: &Path,
        cfg: &RocksSettings,
        id: u64,
        covered: u64,
        len: u64,
        view: &View,
    ) -> io::Result<Self> {
        let mut rocks = Self::open(dir, cfg)?;
        let found = rocks.covered()?;
        let kept = found.is_some_and(|(i, at)| i == id && (covered..=len).contains(&at));
        if rocks.primary && !kept && view.runs.is_empty() && covered > 0 {
            return Err(io::Error::other(format!(
                "toastdb rocks index at {} does not cover the log: index {found:?}, manifest {covered}, log {len}",
                dir.display()
            )));
        }
        let started = Instant::now();
        if !kept {
            drop(rocks);
            DB::destroy(&Options::default(), dir).map_err(failed)?;
            rocks = Self::open(dir, cfg)?;
        }
        rocks.shared.id.store(id, Relaxed);
        let source = View {
            active: view.active.clone(),
            frozen: view.frozen.clone(),
            runs: if kept && !rocks.primary {
                Vec::new()
            } else {
                view.runs.clone()
            },
        };
        let entries = rocks.import(&source, len)?;
        rocks.shared.rebuilt.store(!kept, Relaxed);
        rocks.shared.imported.store(entries, Relaxed);
        if !kept {
            rocks.sync().map_err(failed)?;
        }
        tracing::info!(
            target: "walshadow::toast",
            rebuilt = !kept,
            entries,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "toastdb rocks index attached",
        );
        Ok(rocks)
    }

    fn import(&self, view: &View, len: u64) -> io::Result<u64> {
        let mut batch = WriteBatch::default();
        let mut failure = None;
        let mut entries = 0;
        let mut spill = |batch: &mut WriteBatch, entries: &mut u64| {
            *entries += 1;
            if batch.len() >= IMPORT_BATCH && failure.is_none() {
                let mut options = WriteOptions::default();
                options.disable_wal(true);
                failure = self.db.write_opt(&*batch, &options).err();
                batch.clear();
            }
        };
        view.slots(&[0; SK], &[0xff; SK], |k, tag, v| {
            let (t, g, lsn) = slot_of(&k);
            let key = slot_key(t, g, !lsn);
            match tag {
                BIRTH => batch.put_cf(self.family(SLOT), key, v),
                DEAD => batch.put_cf(self.family(SLOT), key, []),
                _ => return,
            }
            spill(&mut batch, &mut entries);
        })?;
        view.values(&[0; VK], &[0xff; VK], |k, tag, _| {
            if tag == BIRTH {
                batch.put_cf(self.family(VALUE), k, []);
                spill(&mut batch, &mut entries);
            }
        })?;
        if let Some(e) = failure {
            return Err(failed(e));
        }
        self.commit(batch, len).map_err(failed)?;
        Ok(entries)
    }

    pub(super) fn clear(&self, id: u64) -> io::Result<()> {
        self.shared.id.store(id, Relaxed);
        self.take_freed();
        let mut batch = WriteBatch::default();
        batch.delete_range_cf(self.family(SLOT), [0; SK], [0xff; SK]);
        batch.delete_range_cf(self.family(VALUE), [0; VK], [0xff; VK]);
        self.write(batch, 0)
    }

    pub(super) fn set_durable(&self, meta: &Meta) {
        *self
            .shared
            .durable
            .write()
            .expect("toastdb rocks meta poisoned") = meta.clone();
    }

    pub(super) fn plan(
        &self,
        (db, rel): (u32, u32),
        (g, start): (u32, u64),
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> io::Result<Vec<Plan>> {
        let snapshot = self.db.snapshot();
        let prefixed = || {
            let mut options = ReadOptions::default();
            options.set_prefix_same_as_start(true);
            options
        };
        let mut candidates = snapshot.raw_iterator_cf_opt(self.family(VALUE), prefixed());
        let mut slots = snapshot.raw_iterator_cf_opt(self.family(SLOT), prefixed());
        let mut out = Vec::with_capacity(values.len());
        let (mut seen, mut rejected) = (0, 0);
        for &(id, _) in values {
            let mut plan = Plan::new();
            candidates.seek(value_key((db, rel, 0, 0), g, id, 0, 0));
            while let Some(k) = candidates.key().and_then(|k| <[u8; VK]>::try_from(k).ok()) {
                candidates.next();
                let (t, _, _, seq, lsn) = value_of(&k);
                if !(start..=max_lsn).contains(&lsn) {
                    continue;
                }
                seen += 1;
                slots.seek(slot_key(t, g, !max_lsn));
                let named = slots
                    .key()
                    .and_then(|k| <&[u8; SK]>::try_from(k).ok())
                    .filter(|k| !slot_of(k).2 == lsn)
                    .and(slots.value())
                    .and_then(|v| <&[u8; SV]>::try_from(v).ok())
                    .map(slot_parts)
                    .filter(|&(vid, vseq, _)| (vid, vseq) == (id, seq));
                let Some((_, _, body)) = named else {
                    rejected += 1;
                    continue;
                };
                if let Some((last_seq, last_body)) = plan.last_mut()
                    && *last_seq == seq
                {
                    *last_body = body;
                } else {
                    plan.push((seq, body));
                }
            }
            candidates.status().map_err(failed)?;
            out.push(plan);
        }
        slots.status().map_err(failed)?;
        self.shared.candidates.fetch_add(seen, Relaxed);
        self.shared.rejected.fetch_add(rejected, Relaxed);
        Ok(out)
    }

    pub(super) fn compare(
        &self,
        rel: (u32, u32),
        bounds: (u32, u64),
        values: &[(u32, usize)],
        max_lsn: u64,
        expected: &[Plan],
        lsm: Duration,
    ) {
        if self.broken() {
            return;
        }
        let started = Instant::now();
        let plans = match self.plan(rel, bounds, values, max_lsn) {
            Ok(plans) => plans,
            Err(e) => return self.fail("a lookup", e),
        };
        let rocks = started.elapsed();
        self.shared.plans.fetch_add(1, Relaxed);
        self.shared
            .lsm_nanos
            .fetch_add(lsm.as_nanos() as u64, Relaxed);
        self.shared
            .rocks_nanos
            .fetch_add(rocks.as_nanos() as u64, Relaxed);
        if plans != expected {
            let same = |a: &Plan, b: &Plan| {
                a.len() == b.len()
                    && a.iter()
                        .zip(b)
                        .all(|((s, x), (t, y))| (s, x.len, x.crc) == (t, y.len, y.crc))
            };
            let moved = plans.len() == expected.len()
                && plans.iter().zip(expected).all(|(a, b)| same(a, b));
            if moved {
                self.shared.moved.fetch_add(1, Relaxed);
                return;
            }
            let seen = self.shared.mismatches.fetch_add(1, Relaxed) + 1;
            if seen.is_power_of_two() {
                tracing::warn!(
                    target: "walshadow::toast",
                    db = rel.0,
                    toast_relid = rel.1,
                    max_lsn,
                    seen,
                    builtin = ?expected,
                    rocks = ?plans,
                    "toastdb rocks index disagrees with the built-in index",
                );
            }
        }
    }

    pub(super) fn flush(&self) {
        if self.broken() {
            return;
        }
        if let Err(e) = self.sync() {
            return self.fail("a flush", e);
        }
        let s = self.stats();
        tracing::info!(
            target: "walshadow::toast",
            plans = s.plans,
            mismatches = s.mismatches,
            relocated = s.moved,
            written_bytes = s.flush_bytes + s.compaction_bytes,
            disk_bytes = s.disk_bytes,
            builtin_plan_ms = s.lsm_plan.as_millis() as u64,
            rocks_plan_ms = s.rocks_plan.as_millis() as u64,
            "toastdb rocks index flushed",
        );
    }

    pub(super) fn disk_bytes(&self) -> u64 {
        [SLOT, VALUE]
            .iter()
            .filter_map(|name| {
                self.db
                    .property_int_value_cf(self.family(name), "rocksdb.total-sst-files-size")
                    .ok()
                    .flatten()
            })
            .sum()
    }

    pub(super) fn stats(&self) -> RocksStats {
        let s = &self.shared;
        RocksStats {
            flush_bytes: self.opts.get_ticker_count(Ticker::FlushWriteBytes),
            compaction_bytes: self.opts.get_ticker_count(Ticker::CompactWriteBytes),
            disk_bytes: self.disk_bytes(),
            cache_bytes: self.cache.get_usage() as u64,
            released: s.released.load(Relaxed),
            freed_bytes: s.freed_bytes.load(Relaxed),
            unlinked: s.unlinks.load(Relaxed),
            data_hits: self.opts.get_ticker_count(Ticker::BlockCacheDataHit),
            data_misses: self.opts.get_ticker_count(Ticker::BlockCacheDataMiss),
            plans: s.plans.load(Relaxed),
            mismatches: s.mismatches.load(Relaxed),
            moved: s.moved.load(Relaxed),
            candidates: s.candidates.load(Relaxed),
            rejected: s.rejected.load(Relaxed),
            lsm_plan: Duration::from_nanos(s.lsm_nanos.load(Relaxed)),
            rocks_plan: Duration::from_nanos(s.rocks_nanos.load(Relaxed)),
            broken: self.broken(),
            rebuilt: s.rebuilt.load(Relaxed),
            imported: s.imported.load(Relaxed),
        }
    }
}

impl Drop for Rocks {
    fn drop(&mut self) {
        if !self.primary {
            self.flush();
        }
        self.db.cancel_all_background_work(true);
    }
}

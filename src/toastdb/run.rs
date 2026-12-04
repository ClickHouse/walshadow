//! Immutable sorted runs of the index. A run holds a slot and a value section
//! of fixed-width `key, tag, value` records, bitpacked by column into blocks.
//! RAM keeps one fence per block and a prefix bloom per section

use std::fs::{File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;

use super::bits::{self, Field, Layout};

/// Slot key `(db, rel, generation, blk, off, lsn)`
pub(super) const SK: usize = 26;
/// Slot entry `(value ID, sequence, chunk data address, length, CRC32C)`
pub(super) const SV: usize = 24;
/// Value key `(db, rel, generation, value id, seq, lsn, blk, off)`
pub(super) const VK: usize = 34;
/// Slot key prefix naming one slot
pub(super) const SLOT_PREFIX: usize = 18;
/// Value key prefix naming one value
pub(super) const VALUE_PREFIX: usize = 16;

/// Value entry of a birth a merge dropped
pub(super) const ERASED: u8 = 0;
pub(super) const BIRTH: u8 = 1;
pub(super) const DEAD: u8 = 2;

/// Slot record columns. Tombstones hold no occupant, so only births store one
const SLOT: Layout = Layout {
    rec: SK + 1 + SV,
    cols: &[
        (0, Field::Be32),
        (4, Field::Be32),
        (8, Field::Be32),
        (12, Field::Be32),
        (16, Field::Be16),
        (18, Field::Be64),
        (SK, Field::U8),
    ],
    sparse: (
        SK,
        BIRTH,
        &[
            (SK + 1, Field::Le32),
            (SK + 5, Field::Le32),
            (SK + 9, Field::Le64),
            (SK + 17, Field::Le32),
            (SK + 21, Field::Le32),
        ],
    ),
};

const VALUE: Layout = Layout {
    rec: VK + 1,
    cols: &[
        (0, Field::Be32),
        (4, Field::Be32),
        (8, Field::Be32),
        (12, Field::Be32),
        (16, Field::Be32),
        (20, Field::Be64),
        (28, Field::Be32),
        (32, Field::Be16),
        (VK, Field::U8),
    ],
    sparse: (VK, BIRTH, &[]),
};

/// Record bytes per index block
const BLOCK: usize = if cfg!(test) { 256 } else { 16 << 10 };
const BLOOM_BITS: u64 = 10;
/// Probes per key, bits per key times ln 2
const BLOOM_K: u64 = 7;
const RUN_MAGIC: u32 = 0x7464_6271;
/// meta at, meta len, meta crc, magic
const FOOTER: usize = 24;

/// Cancellation check for sources nothing cancels
pub(super) static NEVER: fn() -> bool = || false;

pub(super) fn corrupt(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

fn le32(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(b[i..i + 4].try_into().unwrap())
}

fn le64(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}

/// Bloom filter for key prefixes. Double hashing uses both halves of
/// CityHash128.
struct Bloom {
    words: Vec<u64>,
}

impl Bloom {
    fn new(keys: u64) -> Self {
        Self {
            words: vec![0; (keys * BLOOM_BITS).max(64).div_ceil(64) as usize],
        }
    }

    fn probes(&self, (h1, h2): (u64, u64)) -> impl Iterator<Item = u64> + use<> {
        let h2 = h2 | 1;
        let m = self.words.len() as u64 * 64;
        (0..BLOOM_K).map(move |i| h1.wrapping_add(i.wrapping_mul(h2)) % m)
    }

    fn insert(&mut self, p: &[u8]) {
        for b in self.probes(clickhouse_c::cityhash128(p)) {
            self.words[(b / 64) as usize] |= 1 << (b % 64);
        }
    }

    fn may_contain(&self, hash: (u64, u64)) -> bool {
        self.probes(hash)
            .all(|b| self.words[(b / 64) as usize] & (1 << (b % 64)) != 0)
    }
}

/// First key, location and CRC32C checksum of each block
struct Fence<const K: usize> {
    key: [u8; K],
    at: u64,
    len: u32,
    crc: u32,
}

/// Lookup prefix hash, if both bounds share the prefix
pub(super) struct Probe(Option<(u64, u64)>);

/// One sorted key space of a run
pub(super) struct Section<const K: usize, const V: usize> {
    fences: Vec<Fence<K>>,
    bloom: Option<Bloom>,
    prefix: usize,
    layout: &'static Layout,
    entries: u64,
    /// Distinct key prefixes, merges sum them to size blooms
    pub(super) prefixes: u64,
}

impl<const K: usize, const V: usize> Section<K, V> {
    fn block(&self, file: &File, i: usize) -> io::Result<Vec<u8>> {
        let f = &self.fences[i];
        let mut data = vec![0; f.len as usize];
        file.read_exact_at(&mut data, f.at)?;
        Some(&data)
            .filter(|d| crc32c::crc32c(d) == f.crc)
            .and_then(|d| bits::decode(d, self.layout, BLOCK))
            .ok_or_else(|| corrupt(format!("toastdb index block at {} is corrupt", f.at)))
    }

    /// Hash a shared prefix once so all runs can reuse it
    pub(super) fn probe(&self, lo: &[u8; K], hi: &[u8; K]) -> Probe {
        let p = self.prefix;
        Probe((lo[..p] == hi[..p]).then(|| clickhouse_c::cityhash128(&lo[..p])))
    }

    /// Check whether the Bloom filter rules out this prefix
    pub(super) fn rejects(&self, probe: &Probe) -> bool {
        probe
            .0
            .zip(self.bloom.as_ref())
            .is_some_and(|(h, b)| !b.may_contain(h))
    }

    fn ram(&self) -> usize {
        self.fences.len() * size_of::<Fence<K>>()
            + self.bloom.as_ref().map_or(0, |b| b.words.len() * 8)
    }
}

pub(super) struct Run {
    pub(super) id: u64,
    pub(super) file: File,
    pub(super) slot: Section<SK, SV>,
    pub(super) value: Section<VK, 0>,
}

impl Run {
    pub(super) fn entries(&self) -> u64 {
        self.slot.entries + self.value.entries
    }

    /// Bytes of fences and blooms
    pub(super) fn ram(&self) -> usize {
        self.slot.ram() + self.value.ram()
    }

    pub(super) fn open(path: &Path, id: u64) -> io::Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        let bad = || corrupt(format!("toastdb run {} is corrupt", path.display()));
        let end = len.checked_sub(FOOTER as u64).ok_or_else(bad)?;
        let mut foot = [0; FOOTER];
        file.read_exact_at(&mut foot, end)?;
        let meta_at = le64(&foot, 0);
        let mut meta = vec![0; end.saturating_sub(meta_at) as usize];
        file.read_exact_at(&mut meta, meta_at)?;
        if le32(&foot, 20) != RUN_MAGIC
            || le64(&foot, 8) != meta.len() as u64
            || crc32c::crc32c(&meta) != le32(&foot, 16)
        {
            return Err(bad());
        }
        let mut at = 0;
        Ok(Self {
            id,
            slot: get_section(&meta, &mut at, SLOT_PREFIX, &SLOT),
            value: get_section(&meta, &mut at, VALUE_PREFIX, &VALUE),
            file,
        })
    }
}

fn put_section<const K: usize, const V: usize>(meta: &mut Vec<u8>, s: &Section<K, V>) {
    meta.extend_from_slice(&s.entries.to_le_bytes());
    meta.extend_from_slice(&s.prefixes.to_le_bytes());
    meta.extend_from_slice(&(s.fences.len() as u64).to_le_bytes());
    for f in &s.fences {
        meta.extend_from_slice(&f.key);
        meta.extend_from_slice(&f.at.to_le_bytes());
        meta.extend_from_slice(&f.len.to_le_bytes());
        meta.extend_from_slice(&f.crc.to_le_bytes());
    }
    let words = s.bloom.as_ref().map_or(&[][..], |b| &b.words[..]);
    meta.extend_from_slice(&(words.len() as u64).to_le_bytes());
    for w in words {
        meta.extend_from_slice(&w.to_le_bytes());
    }
}

/// Section at `*at` of meta a checksum vouches for
fn get_section<const K: usize, const V: usize>(
    meta: &[u8],
    at: &mut usize,
    prefix: usize,
    layout: &'static Layout,
) -> Section<K, V> {
    let mut take = |n: usize| {
        *at += n;
        &meta[*at - n..*at]
    };
    let entries = le64(take(8), 0);
    let prefixes = le64(take(8), 0);
    let fences = (0..le64(take(8), 0))
        .map(|_| {
            let r = take(K + 16);
            Fence {
                key: r[..K].try_into().unwrap(),
                at: le64(r, K),
                len: le32(r, K + 8),
                crc: le32(r, K + 12),
            }
        })
        .collect();
    let words: Vec<u64> = (0..le64(take(8), 0)).map(|_| le64(take(8), 0)).collect();
    Section {
        fences,
        bloom: (!words.is_empty()).then_some(Bloom { words }),
        prefix,
        layout,
        entries,
        prefixes,
    }
}

struct Out {
    w: BufWriter<File>,
    pos: u64,
}

pub(super) struct SectionWriter<const K: usize, const V: usize> {
    buf: Vec<u8>,
    first: Option<[u8; K]>,
    last: Option<[u8; K]>,
    fences: Vec<Fence<K>>,
    bloom: Option<Bloom>,
    prefix: usize,
    layout: &'static Layout,
    entries: u64,
    prefixes: u64,
}

impl<const K: usize, const V: usize> SectionWriter<K, V> {
    /// `bloom_prefixes` bounds distinct prefixes the bloom holds
    fn new(prefix: usize, layout: &'static Layout, bloom_prefixes: Option<u64>) -> Self {
        Self {
            buf: Vec::with_capacity(BLOCK),
            first: None,
            last: None,
            fences: Vec::new(),
            bloom: bloom_prefixes.map(Bloom::new),
            prefix,
            layout,
            entries: 0,
            prefixes: 0,
        }
    }

    fn push(&mut self, out: &mut Out, key: [u8; K], tag: u8, val: &[u8; V]) -> io::Result<()> {
        if self.buf.len() + K + 1 + V > BLOCK {
            self.seal(out)?;
        }
        self.first.get_or_insert(key);
        if self
            .last
            .is_none_or(|l| l[..self.prefix] != key[..self.prefix])
        {
            self.prefixes += 1;
            if let Some(b) = &mut self.bloom {
                b.insert(&key[..self.prefix]);
            }
        }
        self.buf.extend_from_slice(&key);
        self.buf.push(tag);
        self.buf.extend_from_slice(val);
        self.last = Some(key);
        self.entries += 1;
        Ok(())
    }

    fn seal(&mut self, out: &mut Out) -> io::Result<()> {
        let Some(first) = self.first.take() else {
            return Ok(());
        };
        let packed = bits::encode(&self.buf, self.layout);
        out.w.write_all(&packed)?;
        self.fences.push(Fence {
            key: first,
            at: out.pos,
            len: packed.len() as u32,
            crc: crc32c::crc32c(&packed),
        });
        out.pos += packed.len() as u64;
        self.buf.clear();
        Ok(())
    }

    fn finish(mut self, out: &mut Out) -> io::Result<Section<K, V>> {
        self.seal(out)?;
        Ok(Section {
            fences: self.fences,
            bloom: self.bloom,
            prefix: self.prefix,
            layout: self.layout,
            entries: self.entries,
            prefixes: self.prefixes,
        })
    }
}

pub(super) struct RunWriter {
    out: Out,
    slot: SectionWriter<SK, SV>,
    value: SectionWriter<VK, 0>,
}

impl RunWriter {
    /// Slot records go in key order, before any value record
    pub(super) fn slot(&mut self, key: [u8; SK], tag: u8, val: &[u8; SV]) -> io::Result<()> {
        self.slot.push(&mut self.out, key, tag, val)
    }

    pub(super) fn value(&mut self, key: [u8; VK], tag: u8) -> io::Result<()> {
        self.value.push(&mut self.out, key, tag, &[])
    }
}

/// Distinct `prefix`-byte prefixes of sorted `keys`
pub(super) fn distinct<'a, const K: usize>(
    keys: impl Iterator<Item = &'a [u8; K]>,
    prefix: usize,
) -> u64 {
    let mut last = None;
    keys.filter(|k| last.replace(&k[..prefix]) != Some(&k[..prefix]))
        .count() as u64
}

/// Write and sync run `id` that `fill` populates, removing the file on
/// failure. `counts` bound each section's distinct prefixes for its bloom
pub(super) fn write_run(
    path: &Path,
    id: u64,
    bloom: bool,
    counts: [u64; 2],
    fill: impl FnOnce(&mut RunWriter) -> io::Result<()>,
) -> io::Result<Run> {
    let written = (|| {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        let mut w = RunWriter {
            out: Out {
                w: BufWriter::with_capacity(1 << 20, file),
                pos: 0,
            },
            slot: SectionWriter::new(SLOT_PREFIX, &SLOT, bloom.then_some(counts[0])),
            value: SectionWriter::new(VALUE_PREFIX, &VALUE, bloom.then_some(counts[1])),
        };
        fill(&mut w)?;
        let RunWriter {
            mut out,
            slot,
            value,
        } = w;
        let slot = slot.finish(&mut out)?;
        let value = value.finish(&mut out)?;
        let mut meta = Vec::new();
        put_section(&mut meta, &slot);
        put_section(&mut meta, &value);
        out.w.write_all(&meta)?;
        out.w.write_all(&out.pos.to_le_bytes())?;
        out.w.write_all(&(meta.len() as u64).to_le_bytes())?;
        out.w.write_all(&crc32c::crc32c(&meta).to_le_bytes())?;
        out.w.write_all(&RUN_MAGIC.to_le_bytes())?;
        let file = out.w.into_inner().map_err(|e| e.into_error())?;
        file.sync_all()?;
        Ok(Run {
            id,
            file,
            slot,
            value,
        })
    })();
    // Another process never holds the store, so a failed create_new is ours
    written.inspect_err(|_| drop(std::fs::remove_file(path)))
}

/// Records of one source in key order, read block by block from a run
/// section or held as encoded memtable records
pub(super) struct Cursor<'a, const K: usize, const V: usize> {
    run: Option<(&'a File, &'a Section<K, V>)>,
    cancel: &'a dyn Fn() -> bool,
    next: usize,
    data: Vec<u8>,
    pos: usize,
}

impl<'a, const K: usize, const V: usize> Cursor<'a, K, V> {
    const REC: usize = K + 1 + V;

    pub(super) fn mem(data: Vec<u8>) -> Self {
        Self {
            run: None,
            cancel: &NEVER,
            next: 0,
            data,
            pos: 0,
        }
    }

    /// Open a cursor at the first record at or after `lo`. Return `Interrupted`
    /// if canceled while loading a block
    pub(super) fn run(
        file: &'a File,
        sec: &'a Section<K, V>,
        lo: &[u8; K],
        cancel: &'a dyn Fn() -> bool,
    ) -> io::Result<Self> {
        let mut c = Self {
            run: Some((file, sec)),
            cancel,
            next: block_of(sec, lo),
            data: Vec::new(),
            pos: 0,
        };
        c.load()?;
        c.seek(lo)?;
        Ok(c)
    }

    /// Move forward to the first record at or after `key`. Search the block
    /// index only if `key` is past the current block
    pub(super) fn seek(&mut self, key: &[u8; K]) -> io::Result<()> {
        let past = self
            .data
            .len()
            .checked_sub(Self::REC)
            .is_some_and(|last| self.data[last..last + K] < key[..]);
        if past && let Some((_, sec)) = self.run {
            let at = block_of(sec, key);
            if at >= self.next {
                self.next = at;
                self.load()?;
            }
        }
        while self.head().is_some_and(|r| r[..K] < key[..]) {
            self.advance()?;
        }
        Ok(())
    }

    fn load(&mut self) -> io::Result<()> {
        self.pos = 0;
        self.data.clear();
        if let Some((file, sec)) = self.run
            && self.next < sec.fences.len()
        {
            if (self.cancel)() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            self.data = sec.block(file, self.next)?;
            self.next += 1;
        }
        Ok(())
    }

    pub(super) fn head(&self) -> Option<&[u8]> {
        self.data.get(self.pos..self.pos + Self::REC)
    }

    pub(super) fn advance(&mut self) -> io::Result<()> {
        self.pos += Self::REC;
        if self.pos >= self.data.len() {
            self.load()?;
        }
        Ok(())
    }
}

/// Find the first block to check for `key`
fn block_of<const K: usize, const V: usize>(sec: &Section<K, V>, key: &[u8; K]) -> usize {
    sec.fences
        .partition_point(|f| f.key <= *key)
        .saturating_sub(1)
}

/// Visit records of newest-first `cursors` up to `hi` in key order. Among
/// equal keys the newest comes first and later ones are marked superseded
pub(super) fn merge<const K: usize, const V: usize>(
    mut cursors: Vec<Cursor<'_, K, V>>,
    hi: &[u8; K],
    mut sink: impl FnMut([u8; K], u8, [u8; V], bool) -> io::Result<()>,
) -> io::Result<()> {
    loop {
        let Some(key) = cursors
            .iter()
            .filter_map(|c| c.head())
            .map(|r| <[u8; K]>::try_from(&r[..K]).unwrap())
            .min()
            .filter(|k| k <= hi)
        else {
            return Ok(());
        };
        let mut superseded = false;
        for c in &mut cursors {
            let Some(rec) = c.head().filter(|r| r[..K] == key) else {
                continue;
            };
            let (tag, val) = (rec[K], rec[K + 1..].try_into().unwrap());
            c.advance()?;
            sink(key, tag, val, superseded)?;
            superseded = true;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::toastdb::index::value_key;

    fn key(prefix: u8, lsn: u8) -> [u8; SK] {
        let mut k = [prefix; SK];
        k[SK - 1] = lsn;
        k
    }

    /// Lookups find every key their bloom holds and skip absent prefixes
    #[test]
    fn bloom_skips_only_absent_prefixes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run");
        let run = write_run(&path, 1, true, [64, 0], |w| {
            for prefix in (0..64).map(|p| p * 2) {
                for lsn in 0..3 {
                    w.slot(key(prefix, lsn), 1, &[prefix; SV])?;
                }
            }
            Ok(())
        })
        .unwrap();
        let run = Run::open(&path, run.id).unwrap();
        assert!(run.ram() > 0 && run.slot.fences.len() > 1);
        let lookup = |prefix: u8| {
            let (lo, hi) = (key(prefix, 0), key(prefix, 0xff));
            let skipped = run.slot.rejects(&run.slot.probe(&lo, &hi));
            let c = Cursor::run(&run.file, &run.slot, &lo, &NEVER).unwrap();
            let mut n = 0;
            merge(vec![c], &hi, |_, _, _, _| {
                n += 1;
                Ok(())
            })
            .unwrap();
            (n, skipped)
        };
        let mut skipped = 0;
        for prefix in 0..128 {
            let (n, skip) = lookup(prefix);
            let held = prefix % 2 == 0;
            assert_eq!(n, if held { 3 } else { 0 }, "prefix {prefix}");
            assert!(!(held && skip), "bloom dropped prefix {prefix}");
            skipped += usize::from(skip);
        }
        assert!(skipped > 0);
    }

    /// Sequential IDs differ in few bits. Correlated probes can raise the
    /// false positive rate above the expected 0.8% at 10 bits per key.
    #[test]
    fn value_bloom_stays_under_one_percent_false_positives_for_sequential_ids() {
        const KEYS: u32 = 13_107;
        let prefix = |id| value_key((1, 2, 0, 1), 0, id, 0, 0);
        let mut bloom = Bloom::new(u64::from(KEYS));
        for id in 0..KEYS {
            bloom.insert(&prefix(id)[..VALUE_PREFIX]);
        }
        let hits = (KEYS..2 * KEYS)
            .filter(|&id| bloom.may_contain(clickhouse_c::cityhash128(&prefix(id)[..VALUE_PREFIX])))
            .count();
        assert!(hits <= KEYS as usize / 100, "{hits} false positives");
    }

    /// Changing a column minimum can leave a decodable block. Its checksum
    /// catches the change.
    #[test]
    fn corrupt_index_block_fails_its_checksum() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run");
        let run = write_run(&path, 1, false, [1, 0], |w| {
            w.slot(key(2, 1), BIRTH, &[0; SV])
        })
        .unwrap();
        // First column minimum follows record count
        let at = run.slot.fences[0].at + size_of::<u32>() as u64;
        run.file.write_all_at(&[3], at).unwrap();
        drop(run);

        let run = Run::open(&path, 1).unwrap();
        let err = Cursor::run(&run.file, &run.slot, &[0; SK], &NEVER)
            .err()
            .unwrap();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    }

    /// Equal keys come newest first, later sources marked superseded
    #[test]
    fn merge_orders_equal_keys_newest_first() {
        let rec = |k: u8, tag: u8| {
            let mut r = vec![k; 2];
            r.push(tag);
            r
        };
        let newer = Cursor::<2, 0>::mem([rec(1, 1), rec(3, 1)].concat());
        let older = Cursor::<2, 0>::mem([rec(1, 2), rec(2, 2), rec(4, 2)].concat());
        let mut seen = Vec::new();
        merge(vec![newer, older], &[3, 3], |k, tag, _, superseded| {
            seen.push((k[0], tag, superseded));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            seen,
            [(1, 1, false), (1, 2, true), (2, 2, false), (3, 1, false)]
        );
    }

    #[test]
    fn open_refuses_short_or_foreign_runs() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("run");
        for bytes in [vec![0; 3], vec![0; 64]] {
            std::fs::write(&path, bytes).unwrap();
            let err = Run::open(&path, 1).err().unwrap();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
        }
    }
}

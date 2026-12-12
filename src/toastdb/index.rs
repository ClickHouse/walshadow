//! Index entries, memtables and reads over a view of memtables and runs. Keys
//! are big-endian fields, so byte order is tuple order. A slot entry holds
//! the occupant and body address of one slot version, or a tombstone. A value
//! entry names a candidate birth, which a read keeps only when the slot
//! version at its bound is that birth

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, RwLock};

use foldhash::{HashMap, HashSet};

use super::run::{Cursor, NEVER, Run, SK, SV, Section, VK, merge};
use crate::manifest::SourceIdentity;

/// `(db, toast relid, blkno, offnum)`
pub(super) type Tid = (u32, u32, u32, u16);
/// Chunks to read for one value, in sequence order
pub(super) type Plan = Vec<(u32, Body)>;
type Table<const K: usize, const V: usize> = BTreeMap<[u8; K], (u8, [u8; V])>;
/// WAL position, tag and data for one slot version
type Rec = (u64, u8, [u8; SV]);
/// Tag and data of one slot entry
pub(super) type Slot = (u8, [u8; SV]);

pub(super) use super::run::{BIRTH, DEAD, ERASED};

/// Log positions and body addresses hold a file id above an offset
const OFFSET_BITS: u32 = 40;
const OFFSET_MASK: u64 = (1 << OFFSET_BITS) - 1;

pub(super) fn file_of(at: u64) -> u32 {
    (at >> OFFSET_BITS) as u32
}

pub(super) fn offset_of(at: u64) -> u64 {
    at & OFFSET_MASK
}

pub(super) fn address(file: u32, offset: u64) -> u64 {
    u64::from(file) << OFFSET_BITS | offset
}

fn be16(b: &[u8], i: usize) -> u16 {
    u16::from_be_bytes([b[i], b[i + 1]])
}

fn be32(b: &[u8], i: usize) -> u32 {
    u32::from_be_bytes(b[i..i + 4].try_into().unwrap())
}

fn be64(b: &[u8], i: usize) -> u64 {
    u64::from_be_bytes(b[i..i + 8].try_into().unwrap())
}

fn le32(b: &[u8], i: usize) -> u32 {
    u32::from_le_bytes(b[i..i + 4].try_into().unwrap())
}

fn le64(b: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(b[i..i + 8].try_into().unwrap())
}

/// Concatenate fields
fn cat<const N: usize>(fields: &[&[u8]]) -> [u8; N] {
    let mut k = [0; N];
    let mut at = 0;
    for f in fields {
        k[at..at + f.len()].copy_from_slice(f);
        at += f.len();
    }
    debug_assert_eq!(at, N);
    k
}

pub(super) fn slot_key(t: Tid, generation: u32, lsn: u64) -> [u8; SK] {
    cat(&[
        &t.0.to_be_bytes(),
        &t.1.to_be_bytes(),
        &generation.to_be_bytes(),
        &t.2.to_be_bytes(),
        &t.3.to_be_bytes(),
        &lsn.to_be_bytes(),
    ])
}

/// Tid, generation and LSN of a slot key
pub(super) fn slot_of(k: &[u8; SK]) -> (Tid, u32, u64) {
    let tid = (be32(k, 0), be32(k, 4), be32(k, 12), be16(k, 16));
    (tid, be32(k, 8), be64(k, 18))
}

pub(super) fn value_key(t: Tid, generation: u32, id: u32, seq: u32, lsn: u64) -> [u8; VK] {
    cat(&[
        &t.0.to_be_bytes(),
        &t.1.to_be_bytes(),
        &generation.to_be_bytes(),
        &id.to_be_bytes(),
        &seq.to_be_bytes(),
        &lsn.to_be_bytes(),
        &t.2.to_be_bytes(),
        &t.3.to_be_bytes(),
    ])
}

/// Tid, generation, value id, seq and LSN of a value key
pub(super) fn value_of(k: &[u8; VK]) -> (Tid, u32, u32, u32, u64) {
    let tid = (be32(k, 0), be32(k, 4), be32(k, 28), be16(k, 32));
    (tid, be32(k, 8), be32(k, 12), be32(k, 16), be64(k, 20))
}

/// Where a chunk's data is stored, with its length and CRC32C checksum
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Body {
    pub(super) at: u64,
    pub(super) len: u32,
    pub(super) crc: u32,
}

pub(super) fn slot_val(id: u32, seq: u32, b: Body) -> [u8; SV] {
    cat(&[
        &id.to_le_bytes(),
        &seq.to_le_bytes(),
        &b.at.to_le_bytes(),
        &b.len.to_le_bytes(),
        &b.crc.to_le_bytes(),
    ])
}

pub(super) fn slot_parts(v: &[u8; SV]) -> (u32, u32, Body) {
    let body = Body {
        at: le64(v, 8),
        len: le32(v, 16),
        crc: le32(v, 20),
    };
    (le32(v, 0), le32(v, 4), body)
}

/// `(system id, timeline, timeline begin)`
pub(super) type Branch = (u64, u32, u64);

/// Covered-through position per source branch
#[derive(Clone, Default)]
pub(super) struct Coverage(pub(super) BTreeMap<Branch, u64>);

impl Coverage {
    pub(super) fn through(&self, source: &SourceIdentity) -> Option<u64> {
        self.0.get(&branch(source)).copied()
    }

    fn apply(&mut self, branch: Branch, floor: u64) {
        let through = self.0.entry(branch).or_default();
        *through = (*through).max(floor);
    }
}

pub(super) fn branch(source: &SourceIdentity) -> Branch {
    (
        source.system_id,
        source.timeline,
        source.timeline_begin.get(),
    )
}

/// Decoded log entry. A chunk with value ID 0 is a slot death
#[derive(Debug)]
pub(super) enum Op {
    Chunk {
        tid: Tid,
        id: u32,
        seq: u32,
        lsn: u64,
        body: Body,
    },
    Register(u32, u32),
    Truncate(u32, u32),
    TruncateAt(u32, u32, u64),
    Cover(Branch, u64),
    Unlink {
        tid: Tid,
        generation: u32,
        id: u32,
        seq: u32,
        lsn: u64,
    },
    Done(u64),
    Forget(u32),
}

#[derive(Default)]
pub(super) struct Mem {
    pub(super) slot: Table<SK, SV>,
    pub(super) value: Table<VK, 0>,
}

impl Mem {
    pub(super) fn len(&self) -> usize {
        self.slot.len() + self.value.len()
    }
}

/// Store state outside the index, replayed from the log with it
#[derive(Clone, Default)]
pub(super) struct Meta {
    pub(super) mirrors: HashSet<(u32, u32)>,
    /// Generation per mirror, a truncate without LSN starts the next
    pub(super) gens: HashMap<(u32, u32), u32>,
    /// LSN cuts per mirror, a read at or past one skips older versions
    pub(super) truncates: HashMap<(u32, u32), BTreeSet<u64>>,
    /// Release floor
    pub(super) retained: u64,
    pub(super) coverage: Coverage,
    /// Body bytes indexed per log file, merges count what they free
    pub(super) added: HashMap<u32, u64>,
}

impl Meta {
    pub(super) fn generation(&self, db: u32, rel: u32) -> u32 {
        self.gens.get(&(db, rel)).copied().unwrap_or(0)
    }

    pub(super) fn generation_start(&self, db: u32, rel: u32, bound: u64) -> u64 {
        self.truncates
            .get(&(db, rel))
            .and_then(|cuts| cuts.range(..=bound).next_back().copied())
            .unwrap_or(0)
    }

    /// Generation and its starting LSN a read of `rel` at `bound` sees
    pub(super) fn bounds(&self, (db, rel): (u32, u32), bound: u64) -> (u32, u64) {
        (
            self.generation(db, rel),
            self.generation_start(db, rel, bound),
        )
    }

    /// Whether no read at or past the release floor can see a version
    pub(super) fn closed(&self, t: Tid, generation: u32, lsn: u64) -> bool {
        generation < self.generation(t.0, t.1)
            || lsn < self.generation_start(t.0, t.1, self.retained)
    }

    pub(super) fn apply(&mut self, mem: &mut Mem, op: Op) {
        match op {
            Op::Chunk {
                tid,
                id,
                seq,
                lsn,
                body,
            } => self.chunk(mem, tid, id, seq, lsn, body),
            Op::Register(db, rel) => {
                self.mirrors.insert((db, rel));
            }
            Op::Truncate(db, rel) => {
                *self.gens.entry((db, rel)).or_default() += 1;
                self.truncates.remove(&(db, rel));
                self.mirrors.insert((db, rel));
            }
            Op::TruncateAt(db, rel, lsn) => {
                self.mirrors.insert((db, rel));
                self.truncates.entry((db, rel)).or_default().insert(lsn);
            }
            Op::Cover(branch, floor) => self.coverage.apply(branch, floor),
            Op::Unlink {
                tid,
                generation,
                id,
                seq,
                lsn,
            } => {
                mem.value
                    .insert(value_key(tid, generation, id, seq, lsn), (ERASED, []));
            }
            Op::Done(floor) => self.release(floor),
            Op::Forget(file) => {
                self.added.remove(&file);
            }
        }
    }

    /// Index one slot version. Equal versions keep the later insert
    fn chunk(&mut self, mem: &mut Mem, t: Tid, id: u32, seq: u32, lsn: u64, body: Body) {
        self.mirrors.insert((t.0, t.1));
        let g = self.generation(t.0, t.1);
        let entry = if id == 0 {
            (DEAD, [0; SV])
        } else {
            *self.added.entry(file_of(body.at)).or_default() += u64::from(body.len);
            mem.value.insert(value_key(t, g, id, seq, lsn), (BIRTH, []));
            (BIRTH, slot_val(id, seq, body))
        };
        if let Some((BIRTH, old)) = mem.slot.insert(slot_key(t, g, lsn), entry) {
            let (old_id, old_seq, old_body) = slot_parts(&old);
            if let Some(held) = self.added.get_mut(&file_of(old_body.at)) {
                *held = held.saturating_sub(u64::from(old_body.len));
            }
            if (old_id, old_seq) != (id, seq) {
                mem.value
                    .insert(value_key(t, g, old_id, old_seq, lsn), (ERASED, []));
            }
        }
    }

    /// Raise the floor and forget cuts older than the newest at or below it
    fn release(&mut self, floor: u64) {
        self.retained = self.retained.max(floor);
        for cuts in self.truncates.values_mut() {
            if let Some(&latest) = cuts.range(..=floor).next_back() {
                *cuts = cuts.split_off(&latest);
            }
        }
    }
}

/// Memtables and runs a reader or merge sees, newest first
#[derive(Clone, Default)]
pub(super) struct View {
    pub(super) active: Arc<RwLock<Mem>>,
    pub(super) frozen: Vec<Arc<RwLock<Mem>>>,
    pub(super) runs: Vec<Arc<Run>>,
    /// Memtables frozen before this view, flushed oldest first
    pub(super) freezes: u64,
}

impl View {
    /// Newest record per key in `lo..=hi` in key order
    fn range<const K: usize, const V: usize>(
        &self,
        table: impl Fn(&Mem) -> &Table<K, V>,
        section: impl Fn(&Run) -> &Section<K, V>,
        lo: &[u8; K],
        hi: &[u8; K],
        mut sink: impl FnMut([u8; K], u8, [u8; V]),
    ) -> io::Result<()> {
        let mut cursors = Vec::new();
        for m in std::iter::once(&self.active).chain(&self.frozen) {
            let m = m.read().expect("toastdb memtable poisoned");
            let mut data = Vec::new();
            for (k, (t, v)) in table(&m).range::<[u8; K], _>(lo..=hi) {
                data.extend_from_slice(k);
                data.push(*t);
                data.extend_from_slice(v);
            }
            cursors.push(Cursor::mem(data));
        }
        let probe = self.runs.first().map(|r| section(r).probe(lo, hi));
        for r in &self.runs {
            if probe.as_ref().is_some_and(|p| section(r).rejects(p)) {
                continue;
            }
            cursors.push(Cursor::run(&r.file, section(r), lo, &NEVER)?);
        }
        merge(cursors, hi, |k, t, v, superseded| {
            if !superseded {
                sink(k, t, v);
            }
            Ok(())
        })
    }

    /// [`Self::range`] over slot entries
    pub(super) fn slots(
        &self,
        lo: &[u8; SK],
        hi: &[u8; SK],
        sink: impl FnMut([u8; SK], u8, [u8; SV]),
    ) -> io::Result<()> {
        self.range(|m| &m.slot, |r| &r.slot, lo, hi, sink)
    }

    /// Given sorted TIDs, find each slot's latest version at or before `max_lsn`.
    /// Move cursors only forward so nearby lookups can share one block read
    fn slots_at(&self, tids: &[Tid], g: u32, max_lsn: u64) -> io::Result<Vec<Option<Rec>>> {
        let mut cursors: Vec<Option<Cursor<'_, SK, SV>>> = self.runs.iter().map(|_| None).collect();
        let mut out = Vec::with_capacity(tids.len());
        for &t in tids {
            let (lo, hi) = (slot_key(t, g, 0), slot_key(t, g, max_lsn));
            // Visit newest sources first so their records win ties
            let mut last: Option<([u8; SK], u8, [u8; SV])> = None;
            let mut keep = |k: [u8; SK], tag, v| {
                if last.is_none_or(|(l, ..)| k > l) {
                    last = Some((k, tag, v));
                }
            };
            for m in std::iter::once(&self.active).chain(&self.frozen) {
                let m = m.read().expect("toastdb memtable poisoned");
                if let Some((k, (tag, v))) = m.slot.range(lo..=hi).next_back() {
                    keep(*k, *tag, *v);
                }
            }
            let probe = self.runs.first().map(|r| r.slot.probe(&lo, &hi));
            for (r, c) in self.runs.iter().zip(&mut cursors) {
                if probe.as_ref().is_some_and(|p| r.slot.rejects(p)) {
                    continue;
                }
                let c = match c {
                    Some(c) => {
                        c.seek(&lo)?;
                        c
                    }
                    None => c.insert(Cursor::run(&r.file, &r.slot, &lo, &NEVER)?),
                };
                while let Some(rec) = c.head().filter(|rec| rec[..SK] <= hi[..]) {
                    keep(
                        rec[..SK].try_into().unwrap(),
                        rec[SK],
                        rec[SK + 1..].try_into().unwrap(),
                    );
                    c.advance()?;
                }
            }
            out.push(last.map(|(k, tag, v)| (slot_of(&k).2, tag, v)));
        }
        Ok(out)
    }

    /// Exact slot lookups for keys in ascending order
    pub(super) fn exact_slots(&self) -> ExactSlots<'_> {
        ExactSlots {
            view: self,
            cursors: self.runs.iter().map(|_| None).collect(),
        }
    }

    /// Newest live birth per chunk seq at `max_lsn` in generation `g` from
    /// LSN `start`, ties broken by TID as the ClickHouse mirror query does
    pub(super) fn plan(
        &self,
        (db, rel): (u32, u32),
        (g, start): (u32, u64),
        values: &[(u32, usize)],
        max_lsn: u64,
    ) -> io::Result<Vec<Plan>> {
        let mut births = Vec::with_capacity(values.len());
        for &(id, _) in values {
            let lo = value_key((db, rel, 0, 0), g, id, 0, 0);
            let hi = value_key((db, rel, u32::MAX, u16::MAX), g, id, u32::MAX, u64::MAX);
            let mut cands = Vec::new();
            let keep = |k, tag, _| {
                let (t, _, _, seq, lsn) = value_of(&k);
                if tag == BIRTH && (start..=max_lsn).contains(&lsn) {
                    cands.push((t, seq, lsn));
                }
            };
            self.range(|m| &m.value, |r| &r.value, &lo, &hi, keep)?;
            births.push((id, cands));
        }
        let mut tids: Vec<Tid> = births
            .iter()
            .flat_map(|(_, c)| c.iter().map(|c| c.0))
            .collect();
        tids.sort_unstable();
        tids.dedup();
        let slots = self.slots_at(&tids, g, max_lsn)?;
        let mut out = Vec::with_capacity(values.len());
        for (id, cands) in births {
            let mut plan = Plan::new();
            for (t, seq, lsn) in cands {
                let at = tids
                    .binary_search(&t)
                    .expect("TOAST chunk location missing from lookup batch");
                let Some((at_lsn, BIRTH, v)) = slots[at] else {
                    continue;
                };
                let (vid, vseq, body) = slot_parts(&v);
                if (at_lsn, vid, vseq) != (lsn, id, seq) {
                    continue;
                }
                // Candidate key order is (seq, lsn, blk, off).
                if let Some((last_seq, last_body)) = plan.last_mut()
                    && *last_seq == seq
                {
                    *last_body = body;
                } else {
                    plan.push((seq, body));
                }
            }
            out.push(plan);
        }
        Ok(out)
    }

    /// Slots of a mirror generation whose newest version is a birth between
    /// `start` and `marker_lsn`
    pub(super) fn residuals(
        &self,
        (db, rel): (u32, u32),
        (g, start): (u32, u64),
        marker_lsn: u64,
    ) -> io::Result<Vec<(u32, u16)>> {
        let lo = slot_key((db, rel, 0, 0), g, 0);
        let hi = slot_key((db, rel, u32::MAX, u16::MAX), g, u64::MAX);
        let mut out = Vec::new();
        let mut newest: Option<(Tid, u64, u8)> = None;
        let mut settle = |v: Option<(Tid, u64, u8)>| {
            if let Some((t, lsn, BIRTH)) = v
                && (start..=marker_lsn).contains(&lsn)
            {
                out.push((t.2, t.3));
            }
        };
        let visit = |k, tag, _| {
            let (t, _, lsn) = slot_of(&k);
            if newest.is_some_and(|(n, ..)| n != t) {
                settle(newest);
            }
            newest = Some((t, lsn, tag));
        };
        self.slots(&lo, &hi, visit)?;
        settle(newest);
        Ok(out)
    }

    /// Fence and bloom bytes, memtable entries and runs
    pub(super) fn ram(&self) -> (usize, usize, usize) {
        let mem = std::iter::once(&self.active)
            .chain(&self.frozen)
            .map(|m| m.read().expect("toastdb memtable poisoned").len())
            .sum();
        (
            self.runs.iter().map(|r| r.ram()).sum(),
            mem,
            self.runs.len(),
        )
    }
}

/// Run cursors that only move forward, so nearby keys share one block read
pub(super) struct ExactSlots<'a> {
    view: &'a View,
    cursors: Vec<Option<Cursor<'a, SK, SV>>>,
}

impl ExactSlots<'_> {
    /// Entry under `key`, which must not precede the previous key
    pub(super) fn get(&mut self, key: &[u8; SK]) -> io::Result<Option<Slot>> {
        let v = self.view;
        let found = std::iter::once(&v.active).chain(&v.frozen).find_map(|m| {
            m.read()
                .expect("toastdb memtable poisoned")
                .slot
                .get(key)
                .copied()
        });
        if found.is_some() {
            return Ok(found);
        }
        let probe = v.runs.first().map(|r| r.slot.probe(key, key));
        for (r, c) in v.runs.iter().zip(&mut self.cursors) {
            if probe.as_ref().is_some_and(|p| r.slot.rejects(p)) {
                continue;
            }
            let c = match c {
                Some(c) => {
                    c.seek(key)?;
                    c
                }
                None => c.insert(Cursor::run(&r.file, &r.slot, key, &NEVER)?),
            };
            if let Some(rec) = c.head().filter(|rec| rec[..SK] == key[..]) {
                return Ok(Some((rec[SK], rec[SK + 1..].try_into().unwrap())));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::toastdb::run::{SLOT_PREFIX, distinct, write_run};

    /// An overwrite of a body in a forgotten file leaves counts alone, and a
    /// floor below every cut keeps them
    #[test]
    fn meta_tolerates_forgotten_files_and_later_cuts() {
        let (mut meta, mut mem) = (Meta::default(), Mem::default());
        let chunk = |at| Op::Chunk {
            tid: (1, 2, 0, 1),
            id: 7,
            seq: 0,
            lsn: 10,
            body: Body { at, len: 4, crc: 0 },
        };
        meta.apply(&mut mem, chunk(address(3, 0)));
        meta.apply(&mut mem, Op::Forget(3));
        meta.apply(&mut mem, chunk(address(4, 0)));
        assert_eq!(meta.added.get(&3), None);
        assert_eq!(meta.added[&4], 4);
        meta.apply(&mut mem, Op::TruncateAt(1, 2, 50));
        meta.apply(&mut mem, Op::Done(10));
        assert_eq!(meta.truncates[&(1, 2)].len(), 1);
    }

    /// Batched exact lookups match single-key range reads across memtables,
    /// runs, tombstones, absent versions and repeated keys
    #[test]
    fn exact_slots_match_range_reads() {
        let dir = tempfile::tempdir().unwrap();
        let key = |blk, lsn| slot_key((1, 2, blk, 1), 0, lsn);
        let val = |at| slot_val(7, 0, Body { at, len: 4, crc: 0 });
        let run = |id: u64, entries: Vec<([u8; SK], u8)>| {
            let path = dir.path().join(id.to_string());
            let counts = [distinct(entries.iter().map(|e| &e.0), SLOT_PREFIX), 0];
            let run = write_run(&path, id, true, counts, |w| {
                for (k, tag) in &entries {
                    w.slot(*k, *tag, &val(id))?;
                }
                Ok(())
            });
            Arc::new(run.unwrap())
        };
        let old = run(1, (0..2000).map(|blk| (key(blk, 10), BIRTH)).collect());
        let new = run(
            2,
            (0..2000)
                .step_by(7)
                .map(|blk| (key(blk, 10), DEAD))
                .chain((5000..5100).map(|blk| (key(blk, 20), BIRTH)))
                .collect(),
        );
        let mut mem = Mem::default();
        for blk in (0..2000).step_by(11) {
            mem.slot.insert(key(blk, 10), (BIRTH, val(3)));
        }
        let view = View {
            active: Arc::new(RwLock::new(mem)),
            frozen: vec![Arc::default()],
            runs: vec![new, old],
            freezes: 0,
        };
        let mut keys: Vec<_> = (0..2000)
            .flat_map(|blk| [key(blk, 10), key(blk, 11)])
            .chain((5000..5100).map(|blk| key(blk, 20)))
            .chain([key(3, 10), key(9000, 1)])
            .collect();
        keys.sort_unstable();
        let single = |k: &[u8; SK]| {
            let mut found = None;
            view.slots(k, k, |_, tag, v| found = Some((tag, v)))
                .unwrap();
            found
        };
        let mut exact = view.exact_slots();
        let mut dead = 0;
        for k in &keys {
            let found = exact.get(k).unwrap();
            assert_eq!(found, single(k), "{k:?}");
            dead += usize::from(found.is_some_and(|f| f.0 == DEAD));
        }
        assert_eq!(dead, 286 - 26);
    }
}

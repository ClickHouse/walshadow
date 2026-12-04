//! Merges of index runs. A merge keeps the newest record per key, drops slot
//! versions the durable release floor supersedes and entries of closed
//! generations, and unlinks the value entries of other births it drops

use std::io;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use foldhash::HashMap;

use super::index::{BIRTH, ERASED, Meta, Tid, file_of, slot_of, slot_parts, value_of};
use super::run::{Cursor, Run, RunWriter, SK, SLOT_PREFIX, SV, VK, merge, write_run};

/// Memtable entries before it freezes into a run
pub(super) const MEMTABLE: usize = if cfg!(test) { 64 } else { 1 << 20 };
/// Number of runs to merge at once
const FANOUT: usize = 4;
/// Unlinks buffered before logging
const UNLINK_BATCH: usize = if cfg!(test) { 2 } else { 1 << 16 };

/// Value entry `(tid, generation, id, seq, lsn)` of a dropped birth
pub(super) type Unlinked = (Tid, u32, u32, u32, u64);
type Rec = ([u8; SK], u8, [u8; SV]);

#[derive(Default)]
pub(super) struct Merged {
    /// Body bytes of dropped births per log file
    pub(super) freed: HashMap<u32, u64>,
    /// Slot versions dropped
    pub(super) released: u64,
}

impl Merged {
    fn drop_slot(&mut self, tag: u8, v: &[u8; SV]) {
        self.released += 1;
        if tag == BIRTH {
            let (_, _, b) = slot_parts(v);
            *self.freed.entry(file_of(b.at)).or_default() += u64::from(b.len);
        }
    }
}

/// Pick `FANOUT` neighboring runs in the same size tier.
/// If none qualify and runs outnumber the `FANOUT - 1` per tier a healthy
/// layout holds up to the top tier, prefer groups within two neighboring
/// tiers, then pick the group with the fewest entries
pub(super) fn pick(runs: &[Arc<Run>]) -> Option<Range<usize>> {
    let tier = |r: &Arc<Run>| {
        let mut n = r.entries() / MEMTABLE as u64;
        let mut t = 0;
        while n >= FANOUT as u64 {
            n /= FANOUT as u64;
            t += 1;
        }
        t
    };
    let tiers: Vec<u32> = runs.iter().map(tier).collect();
    let full = tiers
        .windows(FANOUT)
        .position(|w| w.iter().all(|&t| t == w[0]));
    let start = full.or_else(|| {
        let healthy = (FANOUT - 1) * (*tiers.iter().max()? as usize + 1);
        let cost = |i: usize| {
            let w = &tiers[i..i + FANOUT];
            let (lo, hi) = w
                .iter()
                .fold((u32::MAX, 0), |(l, h), &t| (l.min(t), h.max(t)));
            let entries: u64 = runs[i..i + FANOUT].iter().map(|r| r.entries()).sum();
            (hi - lo > 1, entries)
        };
        (runs.len() > healthy)
            .then(|| (0..=runs.len() - FANOUT).min_by_key(|&i| cost(i)))
            .flatten()
    })?;
    Some(start..start + FANOUT)
}

/// Write run `id` at `path` merging `inputs`, newest first. `bottom` marks a
/// merge reaching the oldest run, which drops erased value entries and skips
/// blooms. `durable` holds the release floor and generations a restart
/// keeps. `unlink` logs value unlinks in batches
pub(super) fn merge_runs(
    (path, id): (&Path, u64),
    inputs: &[Arc<Run>],
    bottom: bool,
    durable: &Meta,
    cancel: &dyn Fn() -> bool,
    unlink: &mut dyn FnMut(&mut Vec<Unlinked>) -> io::Result<()>,
) -> io::Result<(Run, Merged)> {
    let counts = [
        inputs.iter().map(|r| r.slot.prefixes).sum(),
        inputs.iter().map(|r| r.value.prefixes).sum(),
    ];
    let mut out = Merged::default();
    let run = write_run(path, id, !bottom, counts, |w| {
        let mut slot: Vec<Rec> = Vec::new();
        let mut unlinks = Vec::new();
        let cursors = inputs
            .iter()
            .map(|r| Cursor::run(&r.file, &r.slot, &[0; SK], cancel))
            .collect::<io::Result<_>>()?;
        merge(cursors, &[0xff; SK], |k, tag, v, superseded| {
            if superseded {
                out.drop_slot(tag, &v);
                return Ok(());
            }
            if slot
                .last()
                .is_some_and(|(l, ..)| l[..SLOT_PREFIX] != k[..SLOT_PREFIX])
            {
                release(&mut slot, durable, &mut out, &mut unlinks, w)?;
                if unlinks.len() >= UNLINK_BATCH {
                    unlink(&mut unlinks)?;
                }
            }
            slot.push((k, tag, v));
            Ok(())
        })?;
        release(&mut slot, durable, &mut out, &mut unlinks, w)?;
        if !unlinks.is_empty() {
            unlink(&mut unlinks)?;
        }
        let cursors = inputs
            .iter()
            .map(|r| Cursor::run(&r.file, &r.value, &[0; VK], cancel))
            .collect::<io::Result<_>>()?;
        merge(cursors, &[0xff; VK], |k, tag, _, superseded| {
            let (t, generation, _, _, lsn) = value_of(&k);
            if superseded || (bottom && tag == ERASED) || durable.closed(t, generation, lsn) {
                return Ok(());
            }
            w.value(k, tag)
        })?;
        #[cfg(test)]
        super::full::spend(
            path.parent().expect("run in store"),
            super::full::Site::Merge,
        )?;
        Ok(())
    })?;
    Ok((run, out))
}

/// Write the versions of one slot that a read at or past the floor can
/// need: the newest at or below it and every newer one
fn release(
    slot: &mut Vec<Rec>,
    durable: &Meta,
    out: &mut Merged,
    unlinks: &mut Vec<Unlinked>,
    w: &mut RunWriter,
) -> io::Result<()> {
    let newest = slot
        .iter()
        .rposition(|(k, ..)| slot_of(k).2 <= durable.retained)
        .unwrap_or(0);
    for (i, (k, tag, v)) in slot.drain(..).enumerate() {
        let (t, generation, lsn) = slot_of(&k);
        let closed = durable.closed(t, generation, lsn);
        if i >= newest && !closed {
            w.slot(k, tag, &v)?;
            continue;
        }
        out.drop_slot(tag, &v);
        // Merges drop value entries of closed versions themselves
        if tag == BIRTH && !closed {
            let (id, seq, ..) = slot_parts(&v);
            unlinks.push((t, generation, id, seq, lsn));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::toastdb::index::slot_key;

    #[test]
    fn picks_the_newest_full_tier() {
        let dir = tempfile::tempdir().unwrap();
        let run = |id: u64, entries: usize| {
            let path = dir.path().join(id.to_string());
            let run = write_run(&path, id, false, [0, 0], |w| {
                for lsn in 0..entries as u64 {
                    w.slot(slot_key((0, 0, 0, 0), 0, lsn), BIRTH, &[0; SV])?;
                }
                Ok(())
            });
            Arc::new(run.unwrap())
        };
        let big = FANOUT * MEMTABLE;
        let runs: Vec<_> = [1, 1, big, big, big, big]
            .into_iter()
            .enumerate()
            .map(|(id, entries)| run(id as u64, entries))
            .collect();
        assert_eq!(pick(&runs), Some(2..6));
        assert_eq!(pick(&runs[..5]), None);
    }

    /// Above three runs per tier, prefer two neighboring tiers even if a group
    /// spanning more tiers has fewer entries
    #[test]
    fn interleaved_tiers_merge_across_adjacent_tiers() {
        let dir = tempfile::tempdir().unwrap();
        let run = |id: u64, entries: usize| {
            let path = dir.path().join(id.to_string());
            let run = write_run(&path, id, false, [0, 0], |w| {
                for lsn in 0..entries as u64 {
                    w.slot(slot_key((0, 0, 0, 0), 0, lsn), BIRTH, &[0; SV])?;
                }
                Ok(())
            });
            Arc::new(run.unwrap())
        };
        let (t1, t2) = (FANOUT * MEMTABLE, FANOUT * FANOUT * MEMTABLE);
        let runs: Vec<_> = [1, 1, 1, t2, t1, t2, t1, t2, t1, t2]
            .into_iter()
            .enumerate()
            .map(|(id, entries)| run(id as u64, entries))
            .collect();
        assert_eq!(pick(&runs[..9]), None);
        assert_eq!(pick(&runs), Some(3..7));
    }
}

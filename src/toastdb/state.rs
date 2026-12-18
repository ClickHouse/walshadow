//! Store lifecycle, kept in one file that each step replaces atomically

use std::fs::File;
use std::hash::BuildHasher;
use std::io::{self, Write};
use std::path::Path;
use std::time::SystemTime;

pub(super) const STATE: &str = "toast.state";
pub(super) const SEED_PROGRESS: &str = "toast.seed";
/// Identity each clear renews, so a checkpoint can tell its store apart
/// from one reset or put in its place
const ID: &str = "toast.id";

/// Progress of a store toward serving reads
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalState {
    /// Holds nothing to read. Clear records this before deleting files,
    /// so open deletes them again when it finds it
    Empty,
    /// Migration fills store with WAL from floor `from`
    Migrating {
        from: u64,
    },
    /// Seed covers WAL through `through` and its rows end at log position `end`
    Seeded {
        from: u64,
        through: u64,
        end: u64,
    },
    Ready,
}

/// State a step recorded, if any
pub(super) fn read(dir: &Path) -> io::Result<Option<LocalState>> {
    let path = dir.join(STATE);
    let bytes = match std::fs::read(&path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        read => read?,
    };
    let corrupt = || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is corrupt ({} bytes)", path.display(), bytes.len()),
        )
    };
    let (words, []) = bytes.as_chunks() else {
        return Err(corrupt());
    };
    let words: Vec<u64> = words.iter().map(|w| u64::from_le_bytes(*w)).collect();
    Ok(Some(match *words {
        [0] => LocalState::Empty,
        [1, from] => LocalState::Migrating { from },
        [2, from, through, end] => LocalState::Seeded { from, through, end },
        [3] => LocalState::Ready,
        _ => return Err(corrupt()),
    }))
}

pub(super) fn write(dir: &Path, state: LocalState) -> io::Result<()> {
    let words = match state {
        LocalState::Empty => vec![0],
        LocalState::Migrating { from } => vec![1, from],
        LocalState::Seeded { from, through, end } => vec![2, from, through, end],
        LocalState::Ready => vec![3],
    };
    let bytes: Vec<u8> = words.iter().flat_map(|w: &u64| w.to_le_bytes()).collect();
    replace(dir, STATE, &bytes)
}

pub(super) fn read_id(dir: &Path) -> io::Result<Option<u64>> {
    let path = dir.join(ID);
    let bytes = match std::fs::read(&path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        read => read?,
    };
    let id = bytes.try_into().map_err(|b: Vec<u8>| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is corrupt ({} bytes)", path.display(), b.len()),
        )
    })?;
    Ok(Some(u64::from_le_bytes(id)))
}

/// Random identity under `i64::MAX`, since TOML integers are signed
pub(super) fn renew_id(dir: &Path) -> io::Result<()> {
    let id = std::hash::RandomState::new().hash_one((SystemTime::now(), std::process::id())) >> 1;
    replace(dir, ID, &id.to_le_bytes())
}

fn replace(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    let mut file = File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    std::fs::rename(&tmp, dir.join(name))?;
    File::open(dir)?.sync_all()
}

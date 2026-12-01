//! Full disk for tests: a store directory runs out of room after a number
//! of writes at one site

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Site {
    /// Log batch append
    Log,
    /// Merged run, after its unlinks are logged
    Merge,
}

static ROOM: Mutex<Vec<(PathBuf, Site, usize)>> = Mutex::new(Vec::new());

/// Fail writes at `site` under `dir` once `writes` more succeed
pub(super) fn fill(dir: &Path, site: Site, writes: usize) {
    ROOM.lock().unwrap().push((dir.to_path_buf(), site, writes));
}

pub(super) fn free(dir: &Path) {
    ROOM.lock().unwrap().retain(|(d, ..)| d != dir);
}

pub(super) fn spend(dir: &Path, site: Site) -> io::Result<()> {
    let mut room = ROOM.lock().unwrap();
    let Some((.., left)) = room.iter_mut().find(|(d, s, _)| d == dir && *s == site) else {
        return Ok(());
    };
    *left = left
        .checked_sub(1)
        .ok_or(io::Error::from(io::ErrorKind::StorageFull))?;
    Ok(())
}

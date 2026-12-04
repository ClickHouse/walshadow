use std::io;
use std::path::{Path, PathBuf};

use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

/// Default scratch path under durable `root`. Startup clears contents and
/// rebuilds them from WAL, so files need no fsync
pub fn scratch_dir(root: &Path) -> PathBuf {
    root.join("scratch")
}

/// Empty `dir`, creating it if absent. Preserve directory so it can be a mount point
pub fn reset_dir(dir: &Path) -> io::Result<()> {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return std::fs::create_dir_all(dir),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            std::fs::remove_dir_all(entry.path())?;
        } else {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

/// Persist directory entry updates
pub async fn fsync_dir(dir: &Path) -> io::Result<()> {
    OpenOptions::new()
        .read(true)
        .open(dir)
        .await?
        .sync_all()
        .await
}

/// Check source system identifier a state file recorded against live one.
/// `Ok(true)` asks caller to rewrite a file predating the stamp
pub fn check_source(path: &Path, stored: Option<u64>, live: u64) -> io::Result<bool> {
    let Some(stored) = stored else {
        return Ok(true);
    };
    if stored != live {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "{} belongs to source system {stored}, live source is {live}; \
                 wipe the spill dir for a new source",
                path.display()
            ),
        ));
    }
    Ok(false)
}

/// Flush every dirty file and directory entry on `dir`'s filesystem, for a
/// tree too wide to fsync entry by entry
pub async fn sync_filesystem(dir: &Path) -> io::Result<()> {
    let f = tokio::fs::File::open(dir).await?.into_std().await;
    tokio::task::spawn_blocking(move || syncfs(&f))
        .await
        .map_err(io::Error::other)?
}

#[cfg(target_os = "linux")]
pub fn syncfs(f: &std::fs::File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: `f` owns the fd for the whole call
    (unsafe { libc::syncfs(f.as_raw_fd()) } == 0)
        .then_some(())
        .ok_or_else(io::Error::last_os_error)
}

#[cfg(not(target_os = "linux"))]
pub fn syncfs(_f: &std::fs::File) -> io::Result<()> {
    unreachable!("walshadow is Linux-only")
}

/// Bytes an unprivileged writer can still allocate on `f`'s filesystem
pub fn available_bytes(f: &std::fs::File) -> io::Result<u64> {
    use std::os::fd::AsRawFd;
    let mut st = std::mem::MaybeUninit::<libc::statvfs>::uninit();
    // SAFETY: `f` owns the fd for the whole call, `st` is written on success
    (unsafe { libc::fstatvfs(f.as_raw_fd(), st.as_mut_ptr()) } == 0)
        .then_some(())
        .ok_or_else(io::Error::last_os_error)?;
    // SAFETY: fstatvfs returned 0
    let st = unsafe { st.assume_init() };
    Ok(st.f_bavail * st.f_frsize)
}

/// Raise soft open file limit to hard limit, returning both prior limits.
/// Local TOAST store keeps every log segment open, and systemd defaults
/// soft limit to 1024
pub fn raise_nofile_limit() -> io::Result<(u64, u64)> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` outlives call
    (unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } == 0)
        .then_some(())
        .ok_or_else(io::Error::last_os_error)?;
    let raised = libc::rlimit {
        rlim_cur: limit.rlim_max,
        ..limit
    };
    // SAFETY: `raised` outlives call
    (limit.rlim_cur == limit.rlim_max
        || unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &raised) } == 0)
        .then_some(())
        .ok_or_else(io::Error::last_os_error)?;
    Ok((limit.rlim_cur, limit.rlim_max))
}

/// Crash-safe replace: write+fsync `{name}.tmp`, rename over `{name}`,
/// fsync dir so rename survives power loss. Reader sees old-complete or
/// new-complete file, never a torn write; a crash between write and
/// rename leaves a stale `.tmp` no boot path reads.
pub async fn write_atomic(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp_path = dir.join(format!("{name}.tmp"));
    let mut f = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp_path)
        .await?;
    f.write_all(bytes).await?;
    f.sync_all().await?;
    drop(f);
    tokio::fs::rename(&tmp_path, dir.join(name)).await?;
    fsync_dir(dir).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn raise_nofile_limit_lifts_soft_to_hard() {
        let (_, hard) = raise_nofile_limit().unwrap();
        // Stay near hard limit, other tests share this process
        let lowered = libc::rlimit {
            rlim_cur: hard - 1,
            rlim_max: hard,
        };
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: rlimit structs outlive each call
        unsafe { assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &lowered), 0) };
        assert_eq!(raise_nofile_limit().unwrap(), (hard - 1, hard));
        // SAFETY: as above
        unsafe { assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit), 0) };
        assert_eq!(limit.rlim_cur, hard);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn write_atomic_replaces_and_cleans_tmp() {
        let tmp = tempfile::tempdir().unwrap();
        write_atomic(tmp.path(), "f.toml", b"a = 1\n")
            .await
            .unwrap();
        write_atomic(tmp.path(), "f.toml", b"a = 2\n")
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(tmp.path().join("f.toml")).unwrap(),
            b"a = 2\n"
        );
        assert!(!tmp.path().join("f.toml.tmp").exists());
    }

    #[test]
    fn reset_dir_wipes_nested_contents() {
        use std::os::unix::fs::MetadataExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = scratch_dir(tmp.path());
        std::fs::create_dir_all(dir.join("nested")).unwrap();
        std::fs::write(dir.join("nested/a.bin"), b"x").unwrap();
        std::fs::write(tmp.path().join("durable.toml"), b"x").unwrap();
        let ino = std::fs::metadata(&dir).unwrap().ino();
        reset_dir(&dir).unwrap();
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
        // Preserve inode so mount points stay mounted
        assert_eq!(std::fs::metadata(&dir).unwrap().ino(), ino);
        assert!(tmp.path().join("durable.toml").exists());
        reset_dir(&tmp.path().join("absent")).unwrap();

        // Refuse to replace a non-directory
        let file = tmp.path().join("durable.toml");
        assert!(reset_dir(&file).is_err());
        assert!(file.is_file());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sync_filesystem_flushes_existing_dir_only() {
        let tmp = tempfile::tempdir().unwrap();
        sync_filesystem(tmp.path()).await.unwrap();
        let err = sync_filesystem(&tmp.path().join("absent"))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }
}

//! Barriers that make files and their names survive a power cut.

#[cfg(test)]
use super::plan025_tests::{self as probe, Op};
use std::{
    fs, io,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering::SeqCst},
};

use parking_lot::Mutex;

use super::{Config, DiskPtr, Error, Lsn, Result, RunningConfig};

/// Orders the barriers of the log file, see [`RunningConfig::sync_log`].
#[derive(Debug, Default)]
pub(crate) struct LogSync {
    /// Requests made so far. Each one follows its finished write.
    requested: AtomicU64,
    /// The last request that a successful barrier covers.
    covered: Mutex<u64>,
}

impl RunningConfig {
    /// Persist everything written to the log before this call.
    ///
    /// The system reports a failed barrier once, and the next one may
    /// succeed although the data is gone. So the error is published before
    /// anyone can start another barrier. Calls that wait for the same
    /// barrier share it.
    pub(crate) fn sync_log(&self) -> Result<()> {
        let request = self.log_sync.requested.fetch_add(1, SeqCst) + 1;
        let mut covered = self.log_sync.covered.lock();
        self.global_error()?;
        if *covered >= request {
            return Ok(());
        }
        let covers = self.log_sync.requested.load(SeqCst);
        #[cfg(test)]
        let synced = probe::fail_sync(self).and_then(|_| self.file.sync_all());
        #[cfg(not(test))]
        let synced = self.file.sync_all();
        if let Err(e) = synced {
            let error = Error::from(e);
            self.set_global_error(error.clone());
            return Err(error);
        }
        #[cfg(test)]
        probe::file_sync(self);
        *covered = covers;
        Ok(())
    }
}

/// Persist the names stored in a directory.
///
/// Windows has no portable equivalent. There the names of new files depend
/// on the journal of the file system.
#[cfg(unix)]
pub(crate) fn sync_dir(path: &Path) -> io::Result<()> {
    fs::File::open(path)?.sync_all()
}

#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)]
pub(crate) fn sync_dir(_path: &Path) -> io::Result<()> {
    Ok(())
}

/// Persist the names of the separate value files.
pub(super) fn sync_blob_dir(config: &Config) -> io::Result<()> {
    sync_dir(&config.get_path().join("blobs"))
}

/// Create the directories of a database and persist the path to them.
///
/// A directory may exist after an earlier process died before its barrier.
/// On Linux, one `syncfs` covers unreadable ancestors on the database's
/// device. Unreadable ancestors above its mount only produce a warning, but
/// an unreadable directory there that holds a link prevents opening.
/// On other Unix systems, an unreadable ancestor prevents opening the database.
/// Directories that hold symbolic links on the way are covered as well.
///
/// Returns the directory that the covered links lead to.
pub(crate) fn create_dirs(path: &Path, temporary: bool) -> io::Result<PathBuf> {
    fs::create_dir_all(path.join("blobs"))?;
    if temporary {
        return Ok(path.to_path_buf());
    }
    sync_directory_path(path)
}

/// Every directory whose entries are needed to reach `path`, in the order in
/// which the system looks them up, and whether a symbolic link is among them.
/// The second value is `path` without links.
#[cfg(unix)]
pub(super) fn directories_on_way(
    path: &Path,
) -> io::Result<(Vec<(PathBuf, bool)>, PathBuf)> {
    use std::path::Component;

    // The limit of Linux for one lookup.
    let mut links_left = 40;
    let mut found: Vec<(PathBuf, bool)> = vec![];
    let mut current = PathBuf::new();
    let mut rest = path.to_path_buf();
    loop {
        let mut components = rest.components();
        let name = match components.next() {
            None => return Ok((found, current)),
            Some(Component::Normal(name)) => name,
            Some(Component::ParentDir) => {
                let _ = current.pop();
                rest = components.as_path().to_path_buf();
                continue;
            }
            Some(other) => {
                if other == Component::RootDir {
                    current = PathBuf::from("/");
                }
                rest = components.as_path().to_path_buf();
                continue;
            }
        };
        let next = current.join(name);
        let kind = fs::symlink_metadata(&next)?.file_type();
        let is_link = kind.is_symlink();
        match found.iter_mut().find(|(directory, _)| *directory == current) {
            Some((_, holds_link)) => *holds_link |= is_link,
            None => found.push((current.clone(), is_link)),
        }
        if is_link {
            if links_left == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::Other,
                    "too many symbolic links",
                ));
            }
            links_left -= 1;
            rest = fs::read_link(&next)?.join(components.as_path());
        } else if !kind.is_dir() {
            // Otherwise `file/..` would lead to a directory.
            return Err(io::Error::new(
                io::ErrorKind::Other,
                format!("{:?} is not a directory", next),
            ));
        } else {
            current = next;
            rest = components.as_path().to_path_buf();
        }
    }
}

/// [`sync_dir`] does nothing here, so the links do not matter.
#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)]
fn directories_on_way(
    path: &Path,
) -> io::Result<(Vec<(PathBuf, bool)>, PathBuf)> {
    let found = path.ancestors().skip(1);
    let found = found.map(|dir| (dir.to_path_buf(), false)).collect();
    Ok((found, path.to_path_buf()))
}

#[cfg(not(target_os = "linux"))]
fn sync_directory_path(path: &Path) -> io::Result<PathBuf> {
    let (directories, target) = directories_on_way(path)?;
    sync_dir(&target)?;
    for (directory, _) in &directories {
        #[cfg(test)]
        probe::fail_directory_open(path, directory)?;
        sync_dir(directory)?;
    }
    Ok(target)
}

#[cfg(target_os = "linux")]
fn sync_directory_path(path: &Path) -> io::Result<PathBuf> {
    use std::os::{fd::AsRawFd, unix::fs::MetadataExt};

    let (directories, target) = directories_on_way(path)?;
    let db_dir = fs::File::open(&target)?;
    db_dir.sync_all()?;
    let db_device = db_dir.metadata()?.dev();
    let mut device_synced = false;
    for (directory, holds_link) in &directories {
        if device_synced && fs::metadata(directory)?.dev() == db_device {
            continue;
        }
        #[cfg(test)]
        let opened = probe::fail_directory_open(path, directory)
            .and_then(|_| fs::File::open(directory));
        #[cfg(not(test))]
        let opened = fs::File::open(directory);
        match opened {
            Ok(dir) => dir.sync_all()?,
            Err(error) if error.kind() != io::ErrorKind::PermissionDenied => {
                return Err(error);
            }
            Err(error) => {
                if fs::metadata(directory)?.dev() != db_device {
                    if *holds_link {
                        return Err(io::Error::new(
                            error.kind(),
                            format!(
                                "cannot persist the symbolic link in {:?}, \
                                 open the database by its real path: {}",
                                directory, error
                            ),
                        ));
                    }
                    log::warn!(
                        "cannot sync ancestor {:?} on another device: {}",
                        directory,
                        error
                    );
                } else if !device_synced {
                    #[cfg(test)]
                    probe::fail_syncfs(path)?;
                    // SAFETY: db_dir keeps this descriptor open for the call.
                    if unsafe { libc::syncfs(db_dir.as_raw_fd()) } != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    device_synced = true;
                }
            }
        }
    }
    Ok(target)
}

/// Files of someone else are none of our business.
fn is_blob(entry: &fs::DirEntry) -> bool {
    entry
        .file_name()
        .to_str()
        .map_or(false, |name| name.parse::<Lsn>().is_ok())
}

/// Refuse to start a new log next to the separate values of a lost one.
///
/// The name of the log is durable before the first such value is written.
/// An empty log would make recovery remove them.
pub(crate) fn check_log_exists(config: &Config) -> Result<()> {
    if config.db_path().try_exists()? {
        return Ok(());
    }
    for entry in fs::read_dir(config.get_path().join("blobs"))? {
        if is_blob(&entry?) {
            log::error!("the log of a non-empty database is missing");
            return Err(Error::corruption(None));
        }
    }
    Ok(())
}

/// Persist what an earlier process left behind.
///
/// Older versions acknowledged writes without a full barrier. New records
/// may depend on those files, so they are synced before the first new
/// acknowledgement and before recovery clears anything. Safe to repeat.
pub(crate) fn sync_existing(config: &RunningConfig) -> Result<()> {
    if config.temporary {
        return Ok(());
    }
    let path = config.get_path();
    sync_file(&path.join("conf"))?;
    for file in config.get_snapshot_files()? {
        sync_file(&file)?;
    }
    let blobs = path.join("blobs");
    for entry in fs::read_dir(&blobs)? {
        let entry = entry?;
        if is_blob(&entry) {
            sync_file(&entry.path())?;
        }
    }
    sync_dir(&blobs)?;
    sync_dir(&path)?;
    config.sync_log()?;
    #[cfg(test)]
    probe::record(config, Op::SyncExisting);
    Ok(())
}

#[cfg(unix)]
fn sync_file(path: &Path) -> io::Result<()> {
    fs::File::open(path)?.sync_all()
}

#[cfg(not(unix))]
fn sync_file(path: &Path) -> io::Result<()> {
    // Windows can flush only a handle that is open for writing.
    match fs::OpenOptions::new().write(true).open(path) {
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => {
            log::warn!("cannot sync the read-only file {:?}: {}", path, e);
            Ok(())
        }
        other => other?.sync_all(),
    }
}

/// Whether a failure can be explained by a write that a crash cut short.
///
/// Anything else says nothing about the end of the log, and treating it as
/// the end would erase valid records. That covers I/O errors and damage in
/// a separate file: it was durable before the log pointed to it.
pub(super) fn is_torn_write(error: &Error) -> bool {
    match error {
        Error::Corruption { at: Some(DiskPtr::Blob(..)), .. } => false,
        Error::Corruption { .. } => true,
        Error::Io(e) => e.kind() == io::ErrorKind::UnexpectedEof,
        _ => false,
    }
}

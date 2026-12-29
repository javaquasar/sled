//! Durability checks that need neither a power cut nor a damaged disk.
//!
//! Hooks in the write path report what reached the file and which barrier
//! followed. `Media` keeps the bytes apart from their durability, so a test
//! can build the directory a machine might find after losing power. A real
//! database then opens that directory. `sync_file_range` is not a barrier.
//!
//! A test with `Barriers::Correct` runs the same schedule as if every write
//! had its barrier. It must pass, otherwise the check itself is wrong.
#![allow(dead_code)]

use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
    sync::{mpsc, Mutex, MutexGuard},
    thread,
    time::Duration,
};

use super::{MessageKind, SEG_HEADER_LEN};
use crate::{Config, Db, Lsn};

const LIMIT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone)]
pub(super) enum Op {
    Reserve { kind: MessageKind, lsn: Lsn, offset: u64, len: usize, writers: u64 },
    CreateBlob(Lsn),
    WriteBlob { id: Lsn, len: usize },
    SyncBlob(Lsn),
    SyncBlobDirectory,
    #[cfg(target_os = "linux")]
    SyncFs,
    SyncOldBlob { alone: bool },
    SyncExisting,
    WriteLog { lsn: Lsn, offset: u64, len: usize },
    SyncLog,
    RangeSync { offset: u64, len: usize },
    Wait { thread: String, lsn: Lsn },
    IteratorError { lsn: Lsn, last_stage: bool, error: String },
    RecoveryZero { offset: u64, len: usize },
    RecoveryUnlink(PathBuf),
    SnapshotSelected(PathBuf),
}

#[derive(Clone, Copy, PartialEq)]
enum Barriers {
    AsWritten,
    Correct,
}

struct LogWrite {
    offset: u64,
    data: Vec<u8>,
    durable: bool,
}

#[derive(Default)]
struct Blob {
    data: Vec<u8>,
    durable: bool,
    named: bool,
}

struct Media {
    barriers: Barriers,
    ops: Vec<Op>,
    log: Vec<LogWrite>,
    blobs: BTreeMap<Lsn, Blob>,
    fail_blob_write: bool,
    /// The file with an error of its own.
    fail_old_blob: Option<PathBuf>,
    /// Fail every blob after this many.
    blob_limit: Option<usize>,
    fail_log_write: bool,
    /// Fail one barrier of the log. The next one succeeds.
    fail_sync_once: bool,
    unreadable_dirs: Vec<PathBuf>,
    #[cfg(target_os = "linux")]
    fail_syncfs: bool,
    fail_blob_read: Option<Lsn>,
    /// Fail the read of a separate file after this many successful ones.
    blob_reads_left: Option<usize>,
}

/// What the storage forgets out of the writes that had no barrier.
#[derive(Clone, Copy, PartialEq)]
enum Loss {
    Nothing,
    Log,
    FirstLogWriteOf(usize),
    BlobContent,
    BlobName,
}

static WATCHED: Mutex<BTreeMap<PathBuf, Media>> = Mutex::new(BTreeMap::new());

fn watched() -> MutexGuard<'static, BTreeMap<PathBuf, Media>> {
    WATCHED.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn injected() -> io::Error {
    io::Error::new(io::ErrorKind::Other, "injected storage failure")
}

pub(super) fn record(config: &Config, op: Op) {
    if let Some(media) = watched().get_mut(&config.get_path()) {
        if let Op::CreateBlob(id) = &op {
            let _ = media.blobs.insert(*id, Blob::default());
        }
        media.ops.push(op);
    }
}

pub(super) fn log_write(config: &Config, lsn: Lsn, offset: u64, data: &[u8]) {
    if let Some(media) = watched().get_mut(&config.get_path()) {
        media.ops.push(Op::WriteLog { lsn, offset, len: data.len() });
        let durable = media.barriers == Barriers::Correct;
        media.log.push(LogWrite { offset, data: data.to_vec(), durable });
    }
}

pub(super) fn write_log(
    config: &Config,
    lsn: Lsn,
    offset: u64,
    data: &[u8],
    write: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    write()?;
    log_write(config, lsn, offset, data);
    Ok(())
}

pub(super) fn fail_write(config: &Config) -> io::Result<()> {
    match watched().get(&config.get_path()) {
        Some(media) if media.fail_log_write => Err(injected()),
        _ => Ok(()),
    }
}

pub(super) fn fail_sync(config: &Config) -> io::Result<()> {
    match watched().get_mut(&config.get_path()) {
        Some(media) if media.fail_sync_once => {
            media.fail_sync_once = false;
            Err(injected())
        }
        _ => Ok(()),
    }
}

pub(super) fn fail_directory_open(
    path: &Path,
    directory: &Path,
) -> io::Result<()> {
    match watched().get(path) {
        Some(media)
            if media.unreadable_dirs.iter().any(|dir| dir == directory) =>
        {
            Err(io::Error::from(io::ErrorKind::PermissionDenied))
        }
        _ => Ok(()),
    }
}

#[cfg(target_os = "linux")]
pub(super) fn fail_syncfs(path: &Path) -> io::Result<()> {
    if let Some(media) = watched().get_mut(path) {
        media.ops.push(Op::SyncFs);
        if media.fail_syncfs {
            return Err(injected());
        }
    }
    Ok(())
}

pub(super) fn fail_blob_sync(config: &Config, file: &Path) -> io::Result<()> {
    match watched().get(&config.get_path()) {
        Some(media) if media.fail_old_blob.as_deref() == Some(file) => {
            Err(injected())
        }
        _ => Ok(()),
    }
}

pub(super) fn file_sync(config: &Config) {
    if let Some(media) = watched().get_mut(&config.get_path()) {
        media.ops.push(Op::SyncLog);
        media.log.iter_mut().for_each(|write| write.durable = true);
    }
}

pub(super) fn blob_sync(config: &Config, id: Lsn) {
    if let Some(media) = watched().get_mut(&config.get_path()) {
        media.ops.push(Op::SyncBlob(id));
        if let Some(blob) = media.blobs.get_mut(&id) {
            blob.durable = true;
        }
    }
}

pub(super) fn blob_directory_sync(config: &Config) {
    if let Some(media) = watched().get_mut(&config.get_path()) {
        media.ops.push(Op::SyncBlobDirectory);
        media.blobs.values_mut().for_each(|blob| blob.named = true);
    }
}

pub(super) fn write_blob(
    config: &Config,
    id: Lsn,
    data: &[u8],
    write: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    if watched().get(&config.get_path()).map_or(false, |m| {
        m.fail_blob_write || m.blob_limit.map_or(false, |n| m.blobs.len() > n)
    }) {
        return Err(injected());
    }
    write()?;
    if let Some(media) = watched().get_mut(&config.get_path()) {
        media.ops.push(Op::WriteBlob { id, len: data.len() });
        let correct = media.barriers == Barriers::Correct;
        let blob = media.blobs.entry(id).or_default();
        blob.data.extend_from_slice(data);
        blob.durable = correct;
        blob.named = correct;
    }
    Ok(())
}

pub(super) fn read_blob(
    config: &Config,
    id: Lsn,
    read: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    if let Some(media) = watched().get_mut(&config.get_path()) {
        if media.fail_blob_read == Some(id) {
            media.fail_blob_read = None;
            return Err(injected());
        }
        if let Some(left) = &mut media.blob_reads_left {
            if *left == 0 {
                media.blob_reads_left = None;
                return Err(injected());
            }
            *left -= 1;
        }
    }
    read()
}

/// A directory of its own for every schedule, removed after a pass.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let path = std::env::temp_dir()
            .join(format!("plan025-{}-{}", std::process::id(), name));
        std::fs::create_dir_all(&path).unwrap();
        // An open database knows its path without links.
        #[cfg(unix)]
        let path = std::fs::canonicalize(path).unwrap();
        Dir(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        if !thread::panicking() {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
}

fn config(path: &Path) -> Config {
    Config::new().path(path).temporary(false).flush_every_ms(None)
}

trait OpenUnlocked {
    fn open_unlocked(&self) -> crate::Result<Db>;
}

impl OpenUnlocked for Config {
    /// A background write may keep the lock for a moment after the close.
    fn open_unlocked(&self) -> crate::Result<Db> {
        for _ in 0..200 {
            match self.open() {
                Err(crate::Error::Io(e))
                    if e.to_string().contains("could not acquire lock") =>
                {
                    thread::sleep(Duration::from_millis(10));
                }
                result => return result,
            }
        }
        self.open()
    }
}

fn watch(path: &Path, barriers: Barriers) {
    let media = Media {
        barriers,
        ops: vec![],
        log: vec![],
        blobs: BTreeMap::new(),
        fail_blob_write: false,
        fail_old_blob: None,
        blob_limit: None,
        fail_log_write: false,
        fail_sync_once: false,
        unreadable_dirs: vec![],
        #[cfg(target_os = "linux")]
        fail_syncfs: false,
        fail_blob_read: None,
        blob_reads_left: None,
    };
    let _ = watched().insert(path.to_path_buf(), media);
}

fn open(path: &Path, barriers: Barriers) -> Db {
    watch(path, barriers);
    config(path).open_unlocked().unwrap()
}

fn with<T>(path: &Path, f: impl FnOnce(&mut Media) -> T) -> T {
    f(watched().get_mut(path).expect("the database is watched"))
}

fn trace(path: &Path) -> Vec<Op> {
    with(path, |media| media.ops.clone())
}

fn large(byte: u8) -> Vec<u8> {
    vec![byte; 200_000]
}

/// Build the directory found after a power cut, while the database is open.
/// Only one kind of loss at a time, so a failure names the missing barrier.
fn power_loss(from: &Path, to: &Path, loss: Loss) {
    std::fs::create_dir_all(to.join("blobs")).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let name = name.to_str().unwrap();
        if name == "conf" || name.starts_with("snap.") {
            let _ = std::fs::copy(entry.path(), to.join(name)).unwrap();
        }
    }
    with(from, |media| {
        let mut file = vec![];
        for (index, write) in media.log.iter().enumerate() {
            let lost = match loss {
                Loss::Log => true,
                Loss::FirstLogWriteOf(first) => index == first,
                _ => false,
            };
            if lost && !write.durable {
                continue;
            }
            let start = write.offset as usize;
            let end = start + write.data.len();
            if file.len() < end {
                file.resize(end, 0);
            }
            file[start..end].copy_from_slice(&write.data);
        }
        std::fs::write(to.join("db"), file).unwrap();
        for (id, blob) in &media.blobs {
            if loss == Loss::BlobName && !blob.named {
                continue;
            }
            let kept = loss != Loss::BlobContent || blob.durable;
            let data: &[u8] = if kept { &blob.data } else { &[] };
            std::fs::write(to.join("blobs").join(id.to_string()), data).unwrap();
        }
    });
}

/// Values read after the power cut, or the reason the database did not open.
fn reopen(path: &Path, keys: &[&str]) -> Result<Vec<Option<Vec<u8>>>, String> {
    let db = config(path).open_unlocked().map_err(|e| e.to_string())?;
    keys.iter()
        .map(|key| {
            db.get(key)
                .map(|value| value.map(|v| v.to_vec()))
                .map_err(|e| e.to_string())
        })
        .collect()
}

/// Describe the outcome without printing the large values.
fn describe(outcome: &Result<Vec<Option<Vec<u8>>>, String>) -> String {
    match outcome {
        Err(error) => format!("the database did not open: {}", error),
        Ok(values) => values
            .iter()
            .map(|v| v.as_ref().map_or("lost".into(), |v| format!("{} bytes", v.len())))
            .collect::<Vec<_>>()
            .join(", "),
    }
}

fn inline_flush(name: &str, barriers: Barriers) {
    let dir = Dir::new(name);
    let (path, image) = (dir.join("live"), dir.join("image"));
    let db = open(&path, barriers);
    let _ = db.insert("a", "acknowledged").unwrap();
    let _ = db.flush().unwrap();
    let ops = trace(&path);
    println!("{:#?}", ops);
    assert!(ops.iter().any(|op| matches!(op, Op::WriteLog { .. })));

    // Without a loss the image itself must be readable.
    power_loss(&path, &dir.join("whole"), Loss::Nothing);
    let whole = reopen(&dir.join("whole"), &["a"]);
    assert_eq!(whole, Ok(vec![Some(b"acknowledged".to_vec())]));

    power_loss(&path, &image, Loss::Log);
    let after = reopen(&image, &["a"]);
    assert_eq!(
        after,
        Ok(vec![Some(b"acknowledged".to_vec())]),
        "PLAN-025 log: flush returned success, then a power cut left: {}",
        describe(&after)
    );
}

#[test]
fn plan025_linux_inline_flush_requires_sync() {
    inline_flush("inline", Barriers::AsWritten);
}

#[test]
fn plan025_control_inline_flush() {
    inline_flush("inline-control", Barriers::Correct);
}

/// The later write survives and the earlier one is lost.
fn reordered_flush(name: &str, barriers: Barriers) {
    let dir = Dir::new(name);
    let (path, image) = (dir.join("live"), dir.join("image"));
    let db = open(&path, barriers);
    let first = with(&path, |media| media.log.len());
    let _ = db.insert("a", "first").unwrap();
    let _ = db.flush().unwrap();
    let second = with(&path, |media| media.log.len());
    let _ = db.insert("b", "second").unwrap();
    let _ = db.flush().unwrap();
    assert!(second > first);
    assert!(with(&path, |media| media.log.len()) > second);
    power_loss(&path, &image, Loss::FirstLogWriteOf(second - 1));
    let after = reopen(&image, &["a", "b"]);
    assert_eq!(
        after,
        Ok(vec![Some(b"first".to_vec()), Some(b"second".to_vec())]),
        "PLAN-025 log order: two flushes returned success, then: {}",
        describe(&after)
    );
}

#[test]
fn plan025_linux_reordered_writes_keep_acknowledged_values() {
    reordered_flush("reordered", Barriers::AsWritten);
}

#[test]
fn plan025_control_reordered_writes() {
    reordered_flush("reordered-control", Barriers::Correct);
}

fn blob_flush(name: &str, barriers: Barriers, loss: Loss) {
    let dir = Dir::new(name);
    let (path, image) = (dir.join("live"), dir.join("image"));
    let db = open(&path, barriers);
    let _ = db.insert("a", large(1)).unwrap();
    let _ = db.flush().unwrap();
    let ops = trace(&path);
    println!("{:#?}", ops);
    let blob = ops.iter().position(|op| matches!(op, Op::CreateBlob(_)));
    let blob = blob.expect("the value must be stored in a separate file");
    assert!(
        ops[blob..].iter().any(|op| matches!(op, Op::WriteLog { .. })),
        "the pointer to the separate file must reach the log"
    );

    power_loss(&path, &dir.join("whole"), Loss::Nothing);
    assert!(reopen(&dir.join("whole"), &["a"]) == Ok(vec![Some(large(1))]));

    power_loss(&path, &image, loss);
    let after = reopen(&image, &["a"]);
    assert!(
        after == Ok(vec![Some(large(1))]),
        "PLAN-025 separate file: flush returned success, then: {}",
        describe(&after)
    );
}

#[test]
fn plan025_blob_sync_precedes_pointer() {
    blob_flush("blob-content", Barriers::AsWritten, Loss::BlobContent);
}

#[test]
fn plan025_control_blob_content() {
    blob_flush("blob-content-control", Barriers::Correct, Loss::BlobContent);
}

// Windows has no barrier for the name.
#[cfg(unix)]
#[test]
fn plan025_blob_directory_precedes_pointer() {
    blob_flush("blob-name", Barriers::AsWritten, Loss::BlobName);
}

#[test]
fn plan025_control_blob_name() {
    blob_flush("blob-name-control", Barriers::Correct, Loss::BlobName);
}

#[derive(PartialEq)]
enum Failure {
    LogWrite,
    LogSync,
    BlobWrite,
}

/// Two callers flush after a write failed. Both must return an error.
fn failed_write(name: &str, failure: Failure) {
    let dir = Dir::new(name);
    let path = dir.join("live");
    let db = open(&path, Barriers::AsWritten);
    let _ = db.insert("a", "acknowledged").unwrap();
    let _ = db.flush().unwrap();
    if failure == Failure::BlobWrite {
        with(&path, |media| media.fail_blob_write = true);
        assert!(db.insert("b", large(2)).is_err());
        with(&path, |media| media.fail_blob_write = false);
        let header = db.context.pagecache.log.iobufs.current_iobuf().get_header();
        assert_eq!(super::header::n_writers(header), 0);
    } else {
        with(&path, |media| match failure {
            Failure::LogSync => media.fail_sync_once = true,
            _ => media.fail_log_write = true,
        });
        let _ = db.insert("b", "not acknowledged").unwrap();
    }

    let (done, results) = mpsc::channel();
    for number in 0..2 {
        let (db, done) = (db.clone(), done.clone());
        let _ = thread::Builder::new()
            .name(format!("flush-{}", number))
            .spawn(move || done.send(db.flush().is_err()).unwrap())
            .unwrap();
    }
    let outcomes: Vec<_> =
        (0..2).map(|_| results.recv_timeout(LIMIT)).collect();
    println!("{:#?}", trace(&path));
    assert_eq!(
        outcomes,
        vec![Ok(true), Ok(true)],
        "PLAN-025 failed write: both flushes must end with an error"
    );
    assert!(db.flush().is_err(), "a later flush must not report success");
}

#[test]
fn plan025_sync_error_wakes_all_waiters() {
    failed_write("sync-error", Failure::LogSync);
}

#[test]
fn plan025_write_error_wakes_all_waiters() {
    failed_write("log-error", Failure::LogWrite);
}

#[test]
fn plan025_blob_error_releases_writer() {
    failed_write("blob-error", Failure::BlobWrite);
}

#[test]
fn plan025_retry_first_blob_with_empty_log() {
    let dir = Dir::new("first-blob");
    let path = dir.join("db");
    let db = open(&path, Barriers::AsWritten);
    let value = large(1);
    assert_eq!(std::fs::metadata(path.join("db")).unwrap().len(), 0);

    with(&path, |media| media.fail_blob_write = true);
    assert!(matches!(
        db.insert("a", value.clone()),
        Err(crate::Error::Io(e)) if e.to_string() == injected().to_string()
    ));
    drop(db);

    assert_eq!(std::fs::metadata(path.join("db")).unwrap().len(), 0);
    let files = blob_files(&path);
    assert_eq!(files.len(), 1);
    assert_eq!(std::fs::metadata(&files[0]).unwrap().len(), 0);
    let foreign = path.join("blobs").join("foreign");
    std::fs::write(&foreign, b"keep").unwrap();
    with(&path, |media| media.fail_blob_write = false);

    let db = config(&path).open_unlocked().unwrap();
    assert!(db.insert("a", value.clone()).unwrap().is_none());
    let _ = db.flush().unwrap();
    drop(db);

    let db = config(&path).open_unlocked().unwrap();
    assert!(db.get("a").unwrap().unwrap().as_ref() == value.as_slice());
    assert_eq!(std::fs::read(&foreign).unwrap(), b"keep");
}

/// The first header may be torn, and nothing before it is lost.
#[test]
fn plan025_retry_first_blob_after_torn_header() {
    for len in [1, SEG_HEADER_LEN - 1] {
        let dir = Dir::new(&format!("torn-header-{}", len));
        let path = dir.join("db");
        let db = open(&path, Barriers::AsWritten);
        with(&path, |media| media.fail_blob_write = true);
        assert!(db.insert("a", large(1)).is_err());
        drop(db);
        with(&path, |media| media.fail_blob_write = false);
        assert_eq!(blob_files(&path).len(), 1);
        std::fs::write(path.join("db"), vec![0; len]).unwrap();

        let db = config(&path).open_unlocked().unwrap();
        assert!(db.insert("a", large(1)).unwrap().is_none());
        let _ = db.flush().unwrap();
        drop(db);
        assert!(reopen(&path, &["a"]) == Ok(vec![Some(large(1))]));
    }
}

/// Recovery of an empty log removes such files, so it must not start.
#[test]
fn plan025_lost_log_keeps_separate_values() {
    let dir = Dir::new("lost-log");
    let path = dir.join("db");
    let db = config(&path).open_unlocked().unwrap();
    let _ = db.insert("a", large(1)).unwrap();
    drop(db);
    let files = blob_files(&path);
    assert!(!files.is_empty());
    let snapshots = std::fs::read_dir(&path).unwrap().map(|e| e.unwrap().path());
    for file in snapshots.filter(|p| p.to_string_lossy().contains("snap.")) {
        std::fs::remove_file(file).unwrap();
    }
    std::fs::remove_file(path.join("db")).unwrap();

    for _ in 0..2 {
        assert!(matches!(
            config(&path).open_unlocked().map(drop),
            Err(crate::Error::Corruption { .. })
        ));
        assert_eq!(blob_files(&path), files);
        assert!(!path.join("db").exists());
    }
}

#[test]
fn plan025_snapshot_generating_is_ignored() {
    let dir = Dir::new("generating");
    let path = dir.join("live");
    {
        let db = config(&path).open_unlocked().unwrap();
        let _ = db.insert("a", "acknowledged").unwrap();
        let _ = db.flush().unwrap();
    }
    let _ = reopen(&path, &["a"]).unwrap();
    let complete: Vec<_> = std::fs::read_dir(&path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with("snap."))
        .collect();
    println!("complete snapshots: {:?}", complete);
    assert_eq!(complete.len(), 1, "one complete snapshot is expected");
    // The process died while it was writing the next generation.
    let bytes = std::fs::read(&complete[0]).unwrap();
    let torn = path.join(format!("snap.{:016X}.generating", 0x00FF_FFFF));
    std::fs::write(&torn, &bytes[..bytes.len() / 2]).unwrap();

    watch(&path, Barriers::AsWritten);
    let after = reopen(&path, &["a"]);
    println!("{:#?}", trace(&path));
    assert_eq!(
        after,
        Ok(vec![Some(b"acknowledged".to_vec())]),
        "PLAN-025 snapshot: an unfinished one was used: {}",
        describe(&after)
    );
}

/// One failed read while opening must not cost acknowledged values.
fn recovery_read(name: &str, fail: bool) {
    let dir = Dir::new(name);
    let (path, image) = (dir.join("live"), dir.join("image"));
    let db = open(&path, Barriers::Correct);
    let _ = db.insert("a", large(1)).unwrap();
    let _ = db.flush().unwrap();
    let _ = db.insert("b", large(2)).unwrap();
    let _ = db.flush().unwrap();
    let first = with(&path, |media| *media.blobs.keys().next().unwrap());
    power_loss(&path, &image, Loss::Nothing);

    watch(&image, Barriers::Correct);
    if fail {
        with(&image, |media| media.fail_blob_read = Some(first));
    }
    let opened = config(&image).open_unlocked().map(drop).map_err(|e| e.to_string());
    let ops = trace(&image);
    println!("open: {:?}\n{:#?}", opened, ops);
    assert_eq!(
        fail,
        ops.iter().any(|op| matches!(op, Op::IteratorError { .. })),
        "the failure must reach recovery"
    );

    let after = reopen(&image, &["a", "b"]);
    assert!(
        after == Ok(vec![Some(large(1)), Some(large(2))]),
        "PLAN-025 recovery: after one failed read (open: {:?}) and a clean \
         restart: {}",
        opened,
        describe(&after)
    );
    if fail {
        assert!(opened.is_err(), "a failed read must stop the open");
        assert!(!ops.iter().any(|op| matches!(
            op,
            Op::RecoveryZero { .. } | Op::RecoveryUnlink(_)
        )));
    }
}

#[test]
fn plan025_recovery_read_error_preserves_acknowledged_suffix() {
    recovery_read("read-error", true);
}

#[test]
fn plan025_control_recovery_read() {
    recovery_read("read-control", false);
}

/// A batch that failed halfway must not be kept in part.
#[test]
fn plan025_failed_batch_is_not_kept_in_part() {
    let dir = Dir::new("batch");
    let (path, image) = (dir.join("live"), dir.join("image"));
    let db = open(&path, Barriers::Correct);
    let _ = db.insert("a", "acknowledged").unwrap();
    let _ = db.flush().unwrap();
    with(&path, |media| media.blob_limit = Some(media.blobs.len() + 1));
    let mut batch = crate::Batch::default();
    for key in &["x", "y", "z"] {
        batch.insert(*key, large(3));
    }
    assert!(db.apply_batch(batch).is_err());
    assert!(db.flush().is_err(), "half of a batch must not be flushed");
    assert!(db.insert("later", "refused").is_err());
    power_loss(&path, &image, Loss::Nothing);
    let after = reopen(&image, &["a", "x", "y", "z", "later"]);
    assert!(
        after
            == Ok(vec![
                Some(b"acknowledged".to_vec()),
                None,
                None,
                None,
                None
            ]),
        "PLAN-025 batch: {}",
        describe(&after)
    );
}

/// Files of an older version are synced before recovery changes anything
/// and before the first new record.
#[test]
fn plan025_existing_files_are_synced_first() {
    let dir = Dir::new("existing");
    let (path, image) = (dir.join("live"), dir.join("image"));
    let db = open(&path, Barriers::AsWritten);
    let _ = db.insert("a", large(1)).unwrap();
    let _ = db.flush().unwrap();
    power_loss(&path, &image, Loss::Nothing);

    let db = open(&image, Barriers::AsWritten);
    let _ = db.insert("b", "new").unwrap();
    let _ = db.flush().unwrap();
    let ops = trace(&image);
    println!("{:#?}", ops);
    let synced = ops.iter().position(|op| matches!(op, Op::SyncExisting));
    let changed = ops.iter().position(|op| {
        matches!(
            op,
            Op::RecoveryZero { .. }
                | Op::RecoveryUnlink(_)
                | Op::WriteLog { .. }
        )
    });
    assert!(synced.unwrap() < changed.unwrap());
}

/// Every file of a database with its contents.
fn contents(path: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    for directory in &[path.to_path_buf(), path.join("blobs")] {
        for entry in std::fs::read_dir(directory).unwrap() {
            let file = entry.unwrap().path();
            if file.is_file() {
                let _ = files.insert(file.clone(), std::fs::read(&file).unwrap());
            }
        }
    }
    files
}

fn blob_files(path: &Path) -> Vec<PathBuf> {
    let mut files: Vec<(Lsn, PathBuf)> = std::fs::read_dir(path.join("blobs"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|file| {
            let lsn = file.file_name().unwrap().to_str().unwrap();
            (lsn.parse().unwrap(), file)
        })
        .collect();
    files.sort();
    files.into_iter().map(|(_, file)| file).collect()
}

/// Damage to a file that a live record needs is not the end of the log.
#[test]
fn plan025_damaged_blob_stops_recovery_unchanged() {
    let damage: [(&str, fn(&Path)); 3] = [
        ("changed", |file| {
            let mut data = std::fs::read(file).unwrap();
            let last = data.len() - 1;
            data[last] ^= 1;
            std::fs::write(file, data).unwrap();
        }),
        ("short", |file| std::fs::write(file, [0; 2]).unwrap()),
        ("missing", |file| std::fs::remove_file(file).unwrap()),
    ];
    for (name, damage) in &damage {
        for with_snapshot in &[false, true] {
            let dir = Dir::new(&format!("damage-{}-{}", name, with_snapshot));
            let path = dir.join("db");
            if *with_snapshot {
                let db = config(&path).open_unlocked().unwrap();
                let _ = db.insert("before", large(9)).unwrap();
                drop(db);
                drop(config(&path).open_unlocked().unwrap());
            }
            let known =
                if *with_snapshot { blob_files(&path).len() } else { 0 };
            let db = config(&path).open_unlocked().unwrap();
            let _ = db.insert("a", large(1)).unwrap();
            let _ = db.flush().unwrap();
            let _ = db.insert("b", large(2)).unwrap();
            let _ = db.flush().unwrap();
            drop(db);

            let files = blob_files(&path);
            assert!(files.len() > known + 1);
            damage(&files[known]);
            let before = contents(&path);
            let outcome = reopen(&path, &["a", "b"]);
            assert!(outcome.is_err(), "{}: {}", name, describe(&outcome));
            assert!(before == contents(&path), "{}: files changed", name);
        }
    }
}

#[test]
fn plan025_damaged_blob_from_old_snapshot_fails_read() {
    const SEGMENT_SIZE: usize = 4096;
    let dir = Dir::new("snapshot-blob-damage");
    let path = dir.join("db");
    let config = config(&path).segment_size(SEGMENT_SIZE);
    let db = config.open_unlocked().unwrap();
    let _ = db.insert("a", large(1)).unwrap();
    let _ = db.flush().unwrap();

    // Advance the snapshot beyond the record for the value in the default tree.
    let tail = db.open_tree("tail").unwrap();
    for key in 0..32_u8 {
        let _ = tail.insert([key], vec![key; 500]).unwrap();
    }
    drop(tail);
    let _ = db.flush().unwrap();
    drop(db);

    let db = config.open_unlocked().unwrap();
    assert!(db.get("a").unwrap().unwrap().as_ref() == large(1).as_slice());
    let (record_lsn, id) = {
        let guard = crate::pin();
        let view = db.view_for_key("a", &guard).unwrap();
        let cache_info = view
            .node_view
            .0
            .cache_infos
            .iter()
            .find(|info| info.pointer.is_blob())
            .unwrap();
        (cache_info.lsn, cache_info.pointer.blob().1)
    };
    let snapshots = db.context.pagecache.config.get_snapshot_files().unwrap();
    assert_eq!(snapshots.len(), 1);
    let name = snapshots[0].file_name().unwrap().to_str().unwrap();
    let stable_lsn =
        Lsn::from_str_radix(name.strip_prefix("snap.").unwrap(), 16).unwrap();
    let segment_size = SEGMENT_SIZE as Lsn;
    assert!(record_lsn / segment_size < stable_lsn / segment_size);
    drop(db);

    let blob = config.blob_path(id);
    let damaged = [0; 2];
    std::fs::write(&blob, damaged).unwrap();
    watch(&path, Barriers::AsWritten);
    // The event_log feature walks all trees inside Db::open. Open the tree
    // from the recovered context to exercise its explicit read in every build.
    #[allow(deprecated)]
    let running = config.build();
    let context = crate::Context::start(running).unwrap();
    let tree = crate::meta::open_tree(&context, crate::DEFAULT_TREE_ID, &crate::pin())
        .unwrap();
    assert!(trace(&path).iter().any(|op| {
        matches!(op, Op::SnapshotSelected(selected) if selected == &snapshots[0])
    }));
    let result = tree.get("a");
    drop(tree);
    drop(context);
    assert_eq!(std::fs::read(&blob).unwrap(), damaged);
    match result {
        Err(crate::Error::Corruption {
            at: Some(super::DiskPtr::Blob(_, corrupt_id)),
            ..
        }) => assert_eq!(corrupt_id, id),
        Err(error) => panic!("read of damaged blob {}: {}", id, error),
        Ok(value) => panic!(
            "read of damaged blob {} returned {:?} bytes",
            id,
            value.map(|v| v.len())
        ),
    }
}

/// Files removed because newer values replaced them are no damage.
#[test]
fn plan025_replaced_blobs_do_not_stop_recovery() {
    let dir = Dir::new("replaced");
    let path = dir.join("db");
    let value = |byte: u8| vec![byte; 2_000];
    for round in 0..4_u8 {
        let db = config(&path).segment_size(1024).open_unlocked().unwrap();
        for step in 0..200_u8 {
            let _ = db.insert("a", value(step)).unwrap();
            let _ = db.insert("b", value(step ^ round)).unwrap();
            let _ = db.flush().unwrap();
        }
        let left = blob_files(&path).len();
        let written = 400 * (usize::from(round) + 1);
        println!("{} of {} files are left", left, written);
        assert!(left < written, "old files are removed");
        drop(db);
        let db = config(&path).segment_size(1024).open_unlocked().unwrap();
        assert!(db.get("a").unwrap().unwrap() == value(199));
        assert!(db.get("b").unwrap().unwrap() == value(199 ^ round));
    }
}

/// Fail each read a group of changes makes, one per attempt. After an error
/// a flush, a close and a reopen must leave the previous state.
fn failed_group(
    name: &str,
    change: impl Fn(&Db, &crate::Tree) -> Result<(), String>,
) {
    let keys: Vec<String> = (0..16).map(|n| format!("key-{}", n)).collect();
    let mut partial = 0;
    for reads in 0..400 {
        let dir = Dir::new(&format!("{}-{}", name, reads));
        let path = dir.join("db");
        let db = config(&path).open_unlocked().unwrap();
        let other = db.open_tree("other").unwrap();
        for tree in &[&*db, &other] {
            for key in &keys {
                let _ = tree.insert(key, large(1)).unwrap();
            }
        }
        let _ = db.flush().unwrap();
        drop((db, other));

        // Without a cache the pages are read again when changes are applied.
        watch(&path, Barriers::AsWritten);
        let db = config(&path).cache_capacity(256).open_unlocked().unwrap();
        let other = db.open_tree("other").unwrap();
        let end = || {
            let log = &db.context.pagecache.log;
            log.iobufs.max_reserved_lsn.load(std::sync::atomic::Ordering::SeqCst)
        };
        let _ = db.flush().unwrap();
        let start = end();
        with(&path, |media| media.blob_reads_left = Some(reads));
        let outcome = change(&db, &other);
        let pending = with(&path, |media| media.blob_reads_left.take());
        if outcome.is_ok() {
            assert!(pending.is_some(), "a failed read was not reported");
            assert!(partial > 0, "no error came after the first change");
            return;
        }
        assert!(pending.is_none(), "{:?}", outcome);
        if db.context.global_error().is_err() {
            assert!(end() > start);
            assert!(db.flush().is_err());
            assert!(db.insert("later", "refused").is_err());
            partial += 1;
        } else {
            let _ = db.flush().unwrap();
        }
        drop((db, other));

        let db = config(&path).open_unlocked().unwrap();
        let other = db.open_tree("other").unwrap();
        for tree in &[&*db, &other] {
            for key in &keys {
                assert!(
                    tree.get(key).unwrap().map_or(false, |v| v == large(1)),
                    "PLAN-025 {}: read {} failed, {} was kept in part",
                    name,
                    reads,
                    key
                );
            }
        }
    }
    panic!("the change never succeeded");
}

#[test]
fn plan025_failed_read_leaves_no_part_of_batch() {
    failed_group("read-batch", |db, _| {
        let mut batch = crate::Batch::default();
        for n in 0..16 {
            batch.insert(format!("key-{}", n).as_str(), "new");
        }
        db.apply_batch(batch).map_err(|e| e.to_string())
    });
}

#[test]
fn plan025_failed_read_leaves_no_part_of_transaction() {
    use crate::transaction::{ConflictableTransactionError, Transactional};
    failed_group("read-one-tree", |db, _| {
        db.transaction(|tx| {
            for n in 0..16 {
                let _ = tx.insert(format!("key-{}", n).as_str(), "new")?;
            }
            Ok::<(), ConflictableTransactionError<()>>(())
        })
        .map_err(|e| format!("{:?}", e))
    });
    failed_group("read-two-trees", |db, other| {
        (&**db, other)
            .transaction(|(one, two)| {
                for n in 0..16 {
                    let key = format!("key-{}", n);
                    let _ = one.insert(key.as_str(), "new")?;
                    let _ = two.insert(key.as_str(), "new")?;
                }
                Ok::<(), ConflictableTransactionError<()>>(())
            })
            .map_err(|e| format!("{:?}", e))
    });
}

/// A barrier that succeeds after a failed one proves nothing.
#[test]
fn plan025_failed_barrier_is_final() {
    let dir = Dir::new("barrier");
    let path = dir.join("db");
    let db = open(&path, Barriers::AsWritten);
    with(&path, |media| media.fail_sync_once = true);
    assert!(db.context.sync_log().is_err());
    assert!(db.context.sync_log().is_err());
    let _ = db.insert("a", "refused");
    assert!(db.flush().is_err());
}

/// Settings of an existing log are never replaced by a guess.
#[test]
fn plan025_settings_of_existing_log_are_kept() {
    let dir = Dir::new("settings");
    let path = dir.join("db");
    let build = || config(&path).segment_size(4096);
    let db = build().open_unlocked().unwrap();
    let _ = db.insert("a", "kept").unwrap();
    drop(db);
    let conf = path.join("conf");
    let good = std::fs::read(&conf).unwrap();
    let mut damaged = good.clone();
    damaged[0] ^= 1;
    for bad in &[None, Some(vec![]), Some(damaged)] {
        std::fs::remove_file(&conf).unwrap();
        if let Some(bad) = bad {
            std::fs::write(&conf, bad).unwrap();
        }
        let before = contents(&path);
        assert!(build().open_unlocked().is_err());
        assert!(before == contents(&path));
        std::fs::write(&conf, &good).unwrap();
    }
    let db = build().open_unlocked().unwrap();
    assert_eq!(db.get("a").unwrap().unwrap(), b"kept");

    // A crash before the first record may leave unfinished settings.
    let path = dir.join("new");
    std::fs::create_dir_all(&path).unwrap();
    std::fs::write(path.join("db"), []).unwrap();
    std::fs::write(path.join("conf"), [1]).unwrap();
    drop(config(&path).open_unlocked().unwrap());
}

/// Read-only files and files of someone else do not stop an upgrade.
#[test]
fn plan025_foreign_and_read_only_files_are_accepted() {
    let dir = Dir::new("foreign");
    let path = dir.join("db");
    let db = config(&path).open_unlocked().unwrap();
    let _ = db.insert("a", large(1)).unwrap();
    drop(db);
    let foreign = [
        path.join("snap.notes"),
        path.join("snap.FFFFFFFFFFFFFFFF.copy"),
        path.join("blobs").join("notes"),
    ];
    for file in &blob_files(&path) {
        let mut permissions = std::fs::metadata(file).unwrap().permissions();
        permissions.set_readonly(true);
        std::fs::set_permissions(file, permissions).unwrap();
    }
    for file in &foreign {
        std::fs::write(file, "text").unwrap();
    }
    for _ in 0..2 {
        assert!(reopen(&path, &["a"]) == Ok(vec![Some(large(1))]));
    }
    for file in &foreign {
        assert_eq!(std::fs::read(file).unwrap(), b"text");
    }
    let _ = std::fs::remove_file(&foreign[2]);
    #[allow(clippy::permissions_set_readonly_false)]
    for file in &blob_files(&path) {
        let mut permissions = std::fs::metadata(file).unwrap().permissions();
        permissions.set_readonly(false);
        std::fs::set_permissions(file, permissions).unwrap();
    }
}

/// A name that was added to an unreadable directory has no barrier.
#[test]
fn plan025_new_name_needs_directory_barrier() {
    let dir = Dir::new("parent");
    let grandparent = dir.join("grandparent");
    let parent = grandparent.join("parent");
    std::fs::create_dir_all(&parent).unwrap();
    for precreated in [false, true] {
        #[cfg(target_os = "linux")]
        let failures = [false, true];
        #[cfg(not(target_os = "linux"))]
        let failures = [true];
        for fail in failures {
            let path = parent.join(format!("db-{}-{}", precreated, fail));
            if precreated {
                std::fs::create_dir(&path).unwrap();
            }
            watch(&path, Barriers::AsWritten);
            with(&path, |media| {
                media.unreadable_dirs =
                    vec![parent.clone(), grandparent.clone()];
                #[cfg(target_os = "linux")]
                {
                    media.fail_syncfs = fail;
                }
            });

            let attempt = || {
                #[cfg(target_os = "linux")]
                let before = trace(&path).len();
                let result = config(&path).open_unlocked().map(drop);
                #[cfg(target_os = "linux")]
                assert_eq!(
                    trace(&path)[before..]
                        .iter()
                        .filter(|op| matches!(op, Op::SyncFs))
                        .count(),
                    1,
                    "one syncfs per open (precreated={}, failure={})",
                    precreated, fail
                );
                result
            };
            let first = attempt();
            assert!(path.join("blobs").is_dir());
            let second = attempt();
            let error_kind = if cfg!(target_os = "linux") {
                io::ErrorKind::Other
            } else {
                io::ErrorKind::PermissionDenied
            };
            for (attempt, result) in [first, second].iter().enumerate() {
                let expected = if fail { Some(error_kind) } else { None };
                assert!(
                    match (result, expected) {
                        (Err(crate::Error::Io(e)), Some(kind)) => {
                            e.kind() == kind
                                && (!cfg!(target_os = "linux")
                                    || e.to_string() == injected().to_string())
                        }
                        (Ok(()), None) => true,
                        _ => false,
                    },
                    "attempt {} (precreated={}, failure={}): {:?}",
                    attempt + 1, precreated, fail, result
                );
            }
        }
    }
}

/// The real refusal of the system takes the same way as the injected one.
#[cfg(target_os = "linux")]
#[test]
fn plan025_unreadable_parent_is_covered() {
    use std::os::unix::fs::PermissionsExt;
    let dir = Dir::new("unreadable");
    let parent = dir.join("parent");
    std::fs::create_dir_all(&parent).unwrap();
    let mode = |mode| {
        let mode = std::fs::Permissions::from_mode(mode);
        std::fs::set_permissions(&parent, mode).unwrap();
    };
    let path = parent.join("db");
    watch(&path, Barriers::AsWritten);
    mode(0o300);
    let unreadable = std::fs::read_dir(&parent).is_err();
    let results = [(); 2].map(|_| config(&path).open_unlocked().map(drop));
    mode(0o700);
    assert_eq!(results, [Ok(()), Ok(())]);
    // An administrator can read everything, so nothing needs covering.
    let ops = trace(&path);
    let covered = ops.iter().filter(|op| matches!(op, Op::SyncFs)).count();
    assert_eq!(covered, if unreadable { 2 } else { 0 });
}

/// The parent of the target is not among the parents of the link.
#[cfg(target_os = "linux")]
#[test]
fn plan025_parent_behind_link_is_covered() {
    let dir = Dir::new("link");
    let private = dir.join("private");
    std::fs::create_dir_all(private.join("new")).unwrap();
    let link = dir.join("link");
    std::os::unix::fs::symlink(private.join("new"), &link).unwrap();
    watch(&link, Barriers::AsWritten);
    let private = std::fs::canonicalize(&private).unwrap();
    with(&link, |media| {
        media.unreadable_dirs = vec![private];
        media.fail_syncfs = true;
    });
    for _ in 0..2 {
        assert!(config(&link).open_unlocked().is_err());
    }
    with(&link, |media| media.fail_syncfs = false);
    drop(config(&link).open_unlocked().unwrap());
}

/// Neither end of a chain of links shows the directory between them.
#[cfg(target_os = "linux")]
#[test]
fn plan025_link_between_links_is_covered() {
    let dir = Dir::new("link-chain");
    let private = dir.join("private");
    let target = dir.join("volume/new");
    std::fs::create_dir_all(&private).unwrap();
    std::fs::create_dir_all(&target).unwrap();
    // One link is relative, the other one is not.
    std::os::unix::fs::symlink("../volume/new", private.join("current"))
        .unwrap();
    let link = dir.join("store");
    std::os::unix::fs::symlink(private.join("current"), &link).unwrap();
    watch(&link, Barriers::AsWritten);
    let private = std::fs::canonicalize(&private).unwrap();
    with(&link, |media| {
        media.unreadable_dirs = vec![private];
        media.fail_syncfs = true;
    });
    for _ in 0..2 {
        assert!(config(&link).open_unlocked().is_err());
    }
    with(&link, |media| media.fail_syncfs = false);
    drop(config(&link).open_unlocked().unwrap());
}

#[cfg(target_os = "linux")]
#[test]
fn plan025_old_kernels_sync_every_file() {
    use super::durability::is_release_from_5_8;

    for release in &["5.8.0", "5.15.0-91-generic", "6.6.87.2-WSL2", "10.0"] {
        assert!(is_release_from_5_8(release), "{}", release);
    }
    for release in &["", "x", "5", "5.7.19", "4.18.0-513.el8", "3.10"] {
        assert!(!is_release_from_5_8(release), "{}", release);
    }
}

/// Opens the database once and leaves it watched.
#[cfg(target_os = "linux")]
fn has_common_barrier(path: &Path) -> bool {
    watch(path, Barriers::AsWritten);
    drop(config(path).open_unlocked().unwrap());
    trace(path).iter().any(|op| matches!(op, Op::SyncFs))
}

/// Another process may take the error of the common barrier away.
#[test]
fn plan025_error_of_one_old_file_stops_opening() {
    let dir = Dir::new("old-file");
    let path = dir.join("db");
    let db = config(&path).open_unlocked().unwrap();
    for (key, byte) in &[("a", 1), ("b", 2)] {
        let _ = db.insert(key, large(*byte)).unwrap();
    }
    drop(db);
    let files = blob_files(&path);
    watch(&path, Barriers::AsWritten);
    for file in &files {
        with(&path, |media| media.fail_old_blob = Some(file.clone()));
        assert!(config(&path).open_unlocked().is_err());
        assert_eq!(blob_files(&path), files);
    }
    assert!(!trace(&path).iter().any(|op| matches!(op, Op::SyncExisting)));
    with(&path, |media| media.fail_old_blob = None);
    drop(config(&path).open_unlocked().unwrap());
    let synced = trace(&path);
    assert!(synced.iter().any(|op| matches!(op, Op::SyncExisting)));
}

/// The common barrier covers only one file system.
#[cfg(target_os = "linux")]
#[test]
fn plan025_file_on_another_device_has_its_own_barrier() {
    use std::os::unix::fs::MetadataExt;

    let dir = Dir::new("old-file-device");
    let path = dir.join("db");
    let db = config(&path).open_unlocked().unwrap();
    for (key, byte) in &[("a", 1), ("b", 2)] {
        let _ = db.insert(key, large(*byte)).unwrap();
    }
    drop(db);
    let shared = Path::new("/dev/shm");
    let device = |path: &Path| std::fs::metadata(path).map(|m| m.dev()).ok();
    if device(shared).is_none()
        || device(shared) == device(&path)
        || !has_common_barrier(&path)
    {
        eprintln!("PLAN-025: only one device, not checked");
        return;
    }
    let file = blob_files(&path).remove(0);
    let moved = shared.join(format!("plan025-blob-{}", std::process::id()));
    let _ = std::fs::copy(&file, &moved).unwrap();
    std::fs::remove_file(&file).unwrap();
    std::os::unix::fs::symlink(&moved, &file).unwrap();
    with(&path, |media| media.ops.clear());
    let read = reopen(&path, &["a", "b"]);
    std::fs::remove_file(&moved).unwrap();
    assert!(read == Ok(vec![Some(large(1)), Some(large(2))]));
    let ops = trace(&path);
    let count = |expected| {
        ops.iter()
            .filter(|op| {
                matches!(op, Op::SyncOldBlob { alone } if *alone == expected)
            })
            .count()
    };
    // The `testing` profile recovers the database twice.
    let common = ops.iter().filter(|op| matches!(op, Op::SyncFs)).count();
    assert!(common >= 1);
    assert_eq!(count(true), common);
    assert!(count(false) >= 1);
}

/// Without the common barrier nothing may be confirmed or removed.
#[cfg(target_os = "linux")]
#[test]
fn plan025_failed_common_barrier_stops_opening() {
    let dir = Dir::new("common-barrier");
    let path = dir.join("db");
    let db = config(&path).open_unlocked().unwrap();
    for (key, byte) in &[("a", 1), ("b", 2)] {
        let _ = db.insert(key, large(*byte)).unwrap();
    }
    drop(db);
    let content = || {
        let read = |file: PathBuf| std::fs::read(file).unwrap();
        let mut files: Vec<_> =
            blob_files(&path).into_iter().map(read).collect();
        files.push(std::fs::read(path.join("db")).unwrap());
        files
    };
    if !has_common_barrier(&path) {
        eprintln!("PLAN-025: no common barrier here, not checked");
        return;
    }
    let before = content();
    with(&path, |media| {
        media.fail_syncfs = true;
        media.ops.clear();
    });
    for _ in 0..2 {
        assert!(config(&path).open_unlocked().is_err());
        assert!(content() == before);
        assert!(!trace(&path).iter().any(|op| matches!(op, Op::SyncExisting)));
    }
    with(&path, |media| {
        media.fail_syncfs = false;
        media.ops.clear();
    });
    assert!(
        reopen(&path, &["a", "b"])
            == Ok(vec![Some(large(1)), Some(large(2))])
    );
}

/// The walk finds the same directory as the system does.
#[cfg(unix)]
#[test]
fn plan025_path_walk_matches_the_system() {
    use super::durability::directories_on_way;
    use std::os::unix::fs::symlink;

    let dir = Dir::new("walk");
    std::fs::create_dir_all(dir.join("a/child")).unwrap();
    std::fs::write(dir.join("a/file"), b"").unwrap();
    symlink("a/child", dir.join("relative")).unwrap();
    symlink(dir.join("relative"), dir.join("absolute")).unwrap();
    symlink("a/file", dir.join("to-file")).unwrap();
    symlink("loop", dir.join("loop")).unwrap();
    for name in &["a", "relative", "absolute", "absolute/..", "a/./child/../.."]
    {
        let path = dir.join(name);
        let (_, target) = directories_on_way(&path).unwrap();
        assert_eq!(target, std::fs::canonicalize(&path).unwrap());
    }
    assert_eq!(directories_on_way(Path::new("/..")).unwrap().1, Path::new("/"));
    for name in &["a/file/..", "to-file/..", "to-file", "loop", "missing/.."] {
        assert!(directories_on_way(&dir.join(name)).is_err(), "{}", name);
    }
}

/// The barrier of the database does not cover a link on another device.
#[cfg(target_os = "linux")]
#[test]
fn plan025_unreadable_link_on_another_device_is_refused() {
    use std::os::unix::fs::MetadataExt;

    let dir = Dir::new("link-device");
    let target = dir.join("new");
    std::fs::create_dir_all(&target).unwrap();
    let private = PathBuf::from(format!(
        "/dev/shm/plan025-link-device-{}",
        std::process::id()
    ));
    if std::fs::create_dir(&private).is_err() {
        eprintln!("PLAN-025: /dev/shm is not available, not checked");
        return;
    }
    let link = private.join("current");
    std::os::unix::fs::symlink(&target, &link).unwrap();
    let device = |path: &Path| std::fs::metadata(path).unwrap().dev();
    if device(&private) == device(&target) {
        eprintln!("PLAN-025: only one device, not checked");
    } else {
        watch(&link, Barriers::AsWritten);
        with(&link, |media| media.unreadable_dirs = vec![private.clone()]);
        for _ in 0..2 {
            assert!(config(&link).open_unlocked().is_err());
        }
        with(&link, |media| media.unreadable_dirs.clear());
        drop(config(&link).open_unlocked().unwrap());
    }
    std::fs::remove_dir_all(&private).unwrap();
}

/// The files belong to the database whose lock is held.
#[cfg(target_os = "linux")]
#[test]
fn plan025_switched_link_does_not_change_the_database() {
    let dir = Dir::new("link-switch");
    let (first, second) = (dir.join("a"), dir.join("b"));
    let link = dir.join("current");
    let db = config(&second).open_unlocked().unwrap();
    let _ = db.insert("a", large(1)).unwrap();
    drop(db);
    let files = blob_files(&second);
    assert!(!files.is_empty());

    std::fs::create_dir_all(&first).unwrap();
    std::os::unix::fs::symlink(&first, &link).unwrap();
    let db = config(&link).open_unlocked().unwrap();
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&second, &link).unwrap();
    assert_eq!(db.context.get_path(), std::fs::canonicalize(&first).unwrap());
    let _ = db.insert("b", large(2)).unwrap();
    drop(db);

    assert_eq!(blob_files(&second), files);
    assert!(reopen(&second, &["a"]) == Ok(vec![Some(large(1))]));
    assert!(reopen(&first, &["b"]) == Ok(vec![Some(large(2))]));
}

/// Temporary settings keep a relative path, so they must not remove files
/// they did not create.
#[test]
fn plan025_temporary_open_keeps_foreign_blobs() {
    let dir = Dir::new("temporary");
    let path = dir.join("db");
    std::fs::create_dir_all(path.join("blobs")).unwrap();
    std::fs::write(path.join("db"), b"").unwrap();
    std::fs::write(path.join("blobs/7"), b"foreign").unwrap();
    let db = config(&path).temporary(true).open_unlocked().unwrap();
    assert_eq!(std::fs::read(path.join("blobs/7")).unwrap(), b"foreign");
    drop(db);
}

/// The working directory belongs to the process, so a child changes it.
#[test]
fn plan025_relative_path_is_fixed_at_open() {
    const CHILD: &str = "PLAN025_RELATIVE_PATH";
    let name = "plan025_relative_path_is_fixed_at_open";
    let root = match std::env::var_os(CHILD) {
        Some(root) => PathBuf::from(root),
        None => {
            let dir = Dir::new("relative");
            let status =
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args([name, "--test-threads=1"])
                    .env(CHILD, dir.join("root"))
                    .status()
                    .unwrap();
            assert!(status.success());
            return;
        }
    };
    let (ours, other) = (root.join("a"), root.join("b"));
    std::fs::create_dir_all(&ours).unwrap();
    let db = config(&other.join("data")).open_unlocked().unwrap();
    let _ = db.insert("a", large(1)).unwrap();
    drop(db);
    let files = blob_files(&other.join("data"));
    assert!(!files.is_empty());

    let mut relative = PathBuf::from("data");
    if cfg!(windows) {
        // A drive without a root also depends on the working directory.
        let drive = root.components().next().unwrap();
        let mut name = drive.as_os_str().to_os_string();
        name.push("data");
        relative = PathBuf::from(name);
    }
    std::env::set_current_dir(&ours).unwrap();
    let db = config(&relative).open_unlocked().unwrap();
    std::env::set_current_dir(&other).unwrap();
    let _ = db.insert("b", large(2)).unwrap();
    drop(db);

    // The same settings may open two databases. Their errors are separate.
    let (first, second) = (root.join("c"), root.join("d"));
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();
    let shared = config(Path::new("data"));
    std::env::set_current_dir(&first).unwrap();
    let failed = shared.open_unlocked().unwrap();
    let path = failed.context.get_path();
    watch(&path, Barriers::AsWritten);
    with(&path, |media| media.fail_blob_write = true);
    assert!(failed.insert("a", large(3)).is_err());
    with(&path, |media| media.fail_blob_write = false);
    std::env::set_current_dir(&second).unwrap();
    let healthy = shared.open_unlocked().unwrap();
    let _ = healthy.insert("a", large(4)).unwrap();
    let _ = healthy.flush().unwrap();
    assert!(failed.insert("b", "refused").is_err());
    assert!(failed.flush().is_err());
    drop((failed, healthy, shared));

    std::env::set_current_dir(&root).unwrap();
    assert_eq!(blob_files(&other.join("data")), files);
    assert!(reopen(&other.join("data"), &["a"]) == Ok(vec![Some(large(1))]));
    assert!(reopen(&ours.join("data"), &["b"]) == Ok(vec![Some(large(2))]));
}

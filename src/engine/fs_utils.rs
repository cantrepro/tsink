use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::{Result, TsinkError};

static STAGE_PATH_COUNTER: AtomicU64 = AtomicU64::new(1);

#[cfg(test)]
type DirectorySyncHook = dyn Fn(&Path) -> Result<()> + Send + Sync + 'static;

#[cfg(test)]
pub(crate) struct DirectorySyncHookGuard {
    _lock: std::sync::MutexGuard<'static, ()>,
}

#[cfg(test)]
impl Drop for DirectorySyncHookGuard {
    fn drop(&mut self) {
        *directory_sync_hook_slot()
            .lock()
            .unwrap_or_else(|poison| poison.into_inner()) = None;
    }
}

#[cfg(test)]
fn directory_sync_hook_slot() -> &'static std::sync::Mutex<Option<std::sync::Arc<DirectorySyncHook>>>
{
    static DIRECTORY_SYNC_HOOK: std::sync::OnceLock<
        std::sync::Mutex<Option<std::sync::Arc<DirectorySyncHook>>>,
    > = std::sync::OnceLock::new();
    DIRECTORY_SYNC_HOOK.get_or_init(|| std::sync::Mutex::new(None))
}

#[cfg(test)]
fn directory_sync_test_lock() -> &'static std::sync::Mutex<()> {
    static DIRECTORY_SYNC_TEST_LOCK: std::sync::OnceLock<std::sync::Mutex<()>> =
        std::sync::OnceLock::new();
    DIRECTORY_SYNC_TEST_LOCK.get_or_init(|| std::sync::Mutex::new(()))
}

#[cfg(test)]
fn invoke_directory_sync_hook(path: &Path) -> Result<()> {
    let hook = directory_sync_hook_slot()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone();
    if let Some(hook) = hook {
        hook(path)?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn fail_directory_sync_once(
    path: PathBuf,
    message: impl Into<String>,
) -> DirectorySyncHookGuard {
    fail_directory_sync_matching_once(move |candidate| candidate == path.as_path(), message)
}

#[cfg(test)]
pub(crate) fn fail_directory_sync_matching_once<F>(
    matcher: F,
    message: impl Into<String>,
) -> DirectorySyncHookGuard
where
    F: Fn(&Path) -> bool + Send + Sync + 'static,
{
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let lock = directory_sync_test_lock()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner());
    let failed = Arc::new(AtomicBool::new(false));
    let message = message.into();
    *directory_sync_hook_slot()
        .lock()
        .unwrap_or_else(|poison| poison.into_inner()) = Some(Arc::new(move |candidate| {
        if matcher(candidate) && !failed.swap(true, Ordering::SeqCst) {
            return Err(TsinkError::Other(message.clone()));
        }
        Ok(())
    }));
    DirectorySyncHookGuard { _lock: lock }
}

/// Anchor a database path before checking or locking it. Changes to the host
/// working directory or a link in the parent path must not redirect later I/O.
/// Leave the last component unresolved and strip trailing separators, which
/// would otherwise make even symlink_metadata follow a directory link on Unix.
pub(crate) fn absolute_root(path: &Path) -> Result<PathBuf> {
    if path.as_os_str().is_empty() {
        return Err(TsinkError::InvalidConfiguration(
            "empty database path".into(),
        ));
    }
    let absolute = std::path::absolute(path)?;
    let mut existing = absolute.components().as_path();
    let mut suffix = Vec::new();
    while let Some(name) = existing.file_name() {
        suffix.push(name);
        existing = existing.parent().ok_or_else(|| {
            TsinkError::InvalidConfiguration("database path has no parent".into())
        })?;
        if existing.try_exists()? {
            break;
        }
    }
    let mut root = existing.canonicalize()?;
    root.extend(suffix.into_iter().rev());
    Ok(root)
}

pub(crate) fn path_exists_no_follow(path: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

#[cfg(windows)]
fn is_transient_windows_fs_error(err: &std::io::Error) -> bool {
    matches!(err.raw_os_error(), Some(5 | 32 | 33))
        || err.kind() == std::io::ErrorKind::PermissionDenied
}

#[cfg(windows)]
fn retry_windows_fs_operation<T>(
    mut operation: impl FnMut() -> std::io::Result<T>,
) -> std::io::Result<T> {
    const RETRY_ATTEMPTS: usize = 128;
    const RETRY_DELAY: std::time::Duration = std::time::Duration::from_millis(10);

    for _ in 1..RETRY_ATTEMPTS {
        match operation() {
            Err(err) if is_transient_windows_fs_error(&err) => std::thread::sleep(RETRY_DELAY),
            result => return result,
        }
    }
    operation()
}

#[cfg(windows)]
fn remove_dir_all_with_retry(path: &Path) -> std::io::Result<()> {
    retry_windows_fs_operation(|| std::fs::remove_dir_all(path))
}

#[cfg(not(windows))]
fn remove_dir_all_with_retry(path: &Path) -> std::io::Result<()> {
    std::fs::remove_dir_all(path)
}

#[cfg(windows)]
fn remove_file_with_retry(path: &Path) -> std::io::Result<()> {
    retry_windows_fs_operation(|| std::fs::remove_file(path))
}

#[cfg(not(windows))]
fn remove_file_with_retry(path: &Path) -> std::io::Result<()> {
    std::fs::remove_file(path)
}

pub(crate) fn rename_new_path(source: &Path, destination: &Path) -> std::io::Result<()> {
    #[cfg(windows)]
    {
        windows_move(source, destination, false)
    }
    #[cfg(not(windows))]
    {
        std::fs::rename(source, destination)
    }
}

pub(crate) fn remove_dir_if_exists(path: &Path) -> std::io::Result<bool> {
    match remove_dir_all_with_retry(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

pub(crate) fn remove_file_if_exists(path: &Path) -> std::io::Result<bool> {
    match remove_file_with_retry(path) {
        Ok(()) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

pub(crate) fn remove_path_if_exists(path: &Path) -> Result<()> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    if metadata.is_dir() {
        let _ = remove_dir_if_exists(path)?;
    } else {
        let _ = remove_file_if_exists(path)?;
    }

    Ok(())
}

pub(crate) fn remove_path_if_exists_and_sync_parent(path: &Path) -> Result<()> {
    let existed = path_exists_no_follow(path)?;
    remove_path_if_exists(path)?;
    if existed {
        sync_parent_dir(path)?;
    }
    Ok(())
}

pub(crate) fn create_stage_dir(target: &Path, purpose: &str) -> Result<PathBuf> {
    let Some(parent) = target.parent() else {
        return Err(TsinkError::InvalidConfiguration(format!(
            "{purpose} target has no parent directory: {}",
            target.display()
        )));
    };

    let target_name = target
        .file_name()
        .and_then(|name| name.to_str())
        .filter(|name| !name.is_empty())
        .unwrap_or("snapshot");

    for _ in 0..256 {
        let nonce = STAGE_PATH_COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(".tmp-tsink-{purpose}-{target_name}-{nonce:016x}"));
        match std::fs::create_dir(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(TsinkError::IoWithPath {
                    path: candidate,
                    source,
                })
            }
        }
    }

    Err(TsinkError::Other(format!(
        "failed to allocate unique staging path for {}",
        target.display()
    )))
}

fn copy_file(source: &Path, destination: &Path) -> Result<()> {
    let mut input = std::fs::File::open(source).map_err(|source_err| TsinkError::IoWithPath {
        path: source.into(),
        source: source_err,
    })?;
    let size = input.metadata()?.len();
    let mut output =
        std::fs::File::create_new(destination).map_err(|source| TsinkError::IoWithPath {
            path: destination.into(),
            source,
        })?;
    if std::io::copy(&mut input, &mut output)? != size {
        return Err(TsinkError::DataCorruption(format!(
            "size changed while copying {}",
            source.display()
        )));
    }
    output.sync_all().map_err(|source| TsinkError::IoWithPath {
        path: destination.into(),
        source,
    })
}

fn copy_tree(source: &Path, destination: &Path, depth: usize) -> Result<()> {
    if depth > 8 || !std::fs::symlink_metadata(source)?.is_dir() {
        return Err(TsinkError::InvalidConfiguration(format!(
            "invalid source directory {}",
            source.display()
        )));
    }
    for entry in std::fs::read_dir(source)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if depth == 0 && entry.file_name() == ".tsink.lock" && kind.is_file() {
            // The destination gets its own lock. Reading a locked file is
            // forbidden on systems with mandatory locking.
            continue;
        }
        let out = destination.join(entry.file_name());
        if kind.is_dir() {
            std::fs::create_dir(&out)?;
            copy_tree(&entry.path(), &out, depth + 1)?;
        } else if kind.is_file() {
            copy_file(&entry.path(), &out)?;
        } else {
            return Err(TsinkError::InvalidConfiguration(format!(
                "unsupported file while copying {}",
                entry.path().display()
            )));
        }
    }
    sync_dir(destination)
}

pub(crate) fn copy_dir_if_exists(source: &Path, destination: &Path) -> Result<()> {
    match std::fs::symlink_metadata(source) {
        Ok(metadata) => {
            if !metadata.is_dir() {
                return Err(TsinkError::InvalidConfiguration(format!(
                    "snapshot source is not a directory: {}",
                    source.display()
                )));
            }
            std::fs::create_dir(destination)?;
            copy_tree(source, destination, 1)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

pub(crate) fn copy_dir_contents(source: &Path, destination: &Path) -> Result<()> {
    copy_tree(source, destination, 0)
}

/// Recognize only a temporary file created by `tmp_path_for`. Recovery must
/// never discard an unrelated file just because its name contains ".tmp-".
pub(crate) fn tmp_target(name: &str) -> Option<&str> {
    let (target, suffix) = name.strip_prefix('.')?.rsplit_once(".tmp-")?;
    let (pid, nonce) = suffix.split_once('-')?;
    if pid.parse::<u32>().ok()?.to_string() != pid || target.is_empty() {
        return None;
    }
    canonical_counter(nonce).then_some(target)
}

pub(crate) fn canonical_counter(nonce: &str) -> bool {
    nonce.len() == 16
        && nonce
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

pub(crate) fn tmp_path_for(path: &Path) -> Result<PathBuf> {
    let Some(parent) = path.parent() else {
        return Err(TsinkError::InvalidConfiguration(format!(
            "temporary file target has no parent directory: {}",
            path.display()
        )));
    };

    let file_name = path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_else(|| "file".to_string());
    let pid = std::process::id();

    let nonce = STAGE_PATH_COUNTER.fetch_add(1, Ordering::Relaxed);
    Ok(parent.join(format!(".{file_name}.tmp-{pid}-{nonce:016x}")))
}

pub(crate) fn write_tmp_and_sync(path: &Path, bytes: &[u8]) -> Result<PathBuf> {
    write_tmp_with(path, |out| out.write(bytes))
}

/// All parts of a metadata file share one temporary file and one sync.
pub(in crate::engine) struct MetadataWriter(BufWriter<std::fs::File>);

impl MetadataWriter {
    pub(in crate::engine) fn write(&mut self, bytes: &[u8]) -> Result<()> {
        #[cfg(test)]
        crate::engine::interruption::Fault::MetadataFull.partial(&mut self.0, bytes)?;
        self.0.write_all(bytes)?;
        Ok(())
    }
}

fn write_tmp_with(
    path: &Path,
    write: impl FnOnce(&mut MetadataWriter) -> Result<()>,
) -> Result<PathBuf> {
    let Some(parent) = path.parent() else {
        return Err(TsinkError::InvalidConfiguration(format!(
            "temporary file target has no parent directory: {}",
            path.display()
        )));
    };
    create_dir_all_synced(parent)?;

    for _ in 0..256 {
        let tmp_path = tmp_path_for(path)?;
        let file = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)
        {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(TsinkError::IoWithPath {
                    path: tmp_path,
                    source,
                })
            }
        };
        if let Err(err) = (|| -> Result<()> {
            let mut writer = MetadataWriter(BufWriter::new(file));
            write(&mut writer)?;
            writer.0.flush()?;
            writer.0.get_ref().sync_all()?;
            Ok(())
        })() {
            // Preserve the original write error. Recovery will also
            // recognize this exact path if removing it fails.
            let _ = remove_file_if_exists(&tmp_path);
            return Err(match err {
                TsinkError::Io(source) => TsinkError::IoWithPath {
                    path: tmp_path,
                    source,
                },
                other => other,
            });
        }
        #[cfg(test)]
        crate::engine::interruption::hit("flush.metadata_synced");
        return Ok(tmp_path);
    }

    Err(TsinkError::Other(format!(
        "failed to reserve unique temporary file for {}",
        path.display()
    )))
}

pub(crate) fn rename_tmp(tmp_path: &Path, path: &Path) -> Result<()> {
    let failure = |source| TsinkError::IoWithPath {
        path: path.into(),
        source,
    };
    #[cfg(test)]
    if crate::engine::interruption::Fault::RenameDenied.take() {
        return Err(failure(std::io::ErrorKind::PermissionDenied.into()));
    }
    #[cfg(windows)]
    let result = windows_move(tmp_path, path, true);
    #[cfg(not(windows))]
    let result = std::fs::rename(tmp_path, path);
    result.map_err(failure)
}

#[cfg(windows)]
fn windows_move(tmp_path: &Path, path: &Path, replace: bool) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;

    const MOVEFILE_REPLACE_EXISTING: u32 = 0x1;
    const MOVEFILE_WRITE_THROUGH: u32 = 0x8;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        #[link_name = "MoveFileExW"]
        fn move_file_ex_w(
            existing_file_name: *const u16,
            new_file_name: *const u16,
            flags: u32,
        ) -> i32;
    }

    fn wide_path(path: &Path) -> std::io::Result<Vec<u16>> {
        let mut wide: Vec<u16> = path.as_os_str().encode_wide().collect();
        if wide.contains(&0) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("path contains an interior NUL byte: {}", path.display()),
            ));
        }
        wide.push(0);
        Ok(wide)
    }

    let source = wide_path(tmp_path)?;
    let destination = wide_path(path)?;
    let flags = MOVEFILE_WRITE_THROUGH
        | if replace {
            MOVEFILE_REPLACE_EXISTING
        } else {
            0
        };
    retry_windows_fs_operation(|| {
        // SAFETY: Both pointers address nonempty NUL-terminated UTF-16
        // arrays without interior NULs. The arrays stay alive and immutable
        // during this synchronous call. No pointer escapes the call. The
        // Windows ABI uses a 32-bit DWORD for flags and a 32-bit BOOL result.
        let moved = unsafe { move_file_ex_w(source.as_ptr(), destination.as_ptr(), flags) };
        if moved == 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(())
    })
}

pub(crate) fn rename_and_sync_parents(source: &Path, destination: &Path) -> Result<()> {
    rename_new_path(source, destination)?;

    let source_parent = source.parent();
    let destination_parent = destination.parent();
    match (source_parent, destination_parent) {
        (Some(source_parent), Some(destination_parent)) if source_parent == destination_parent => {
            sync_dir(destination_parent)?
        }
        (Some(source_parent), Some(destination_parent)) => {
            sync_dir(source_parent)?;
            sync_dir(destination_parent)?;
        }
        (None, Some(destination_parent)) => sync_dir(destination_parent)?,
        (Some(source_parent), None) => sync_dir(source_parent)?,
        (None, None) => {}
    }

    Ok(())
}

#[cfg(not(windows))]
pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    let dir = std::fs::File::open(path).map_err(|source| TsinkError::IoWithPath {
        path: path.to_path_buf(),
        source,
    })?;
    #[cfg(test)]
    invoke_directory_sync_hook(path)?;
    dir.sync_all().map_err(|source| TsinkError::IoWithPath {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(windows)]
pub(crate) fn sync_dir(path: &Path) -> Result<()> {
    #[cfg(test)]
    invoke_directory_sync_hook(path)?;
    // Windows does not support flushing directory handles directly.
    let _ = path;
    Ok(())
}

/// Persist each newly created directory entry as well as the leaf's contents.
/// A bare relative path has the current directory as its parent.
pub(crate) fn create_dir_all_synced(path: &Path) -> Result<()> {
    let mut missing = Vec::new();
    for dir in path.ancestors().take_while(|p| !p.as_os_str().is_empty()) {
        if dir.try_exists()? {
            if !dir.is_dir() {
                return Err(TsinkError::IoWithPath {
                    path: dir.to_path_buf(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::NotADirectory,
                        "expected a directory",
                    ),
                });
            }
            break;
        }
        missing.push(dir);
    }
    for dir in missing.into_iter().rev() {
        match std::fs::create_dir(dir) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists && dir.is_dir() => {}
            Err(error) => {
                return Err(TsinkError::IoWithPath {
                    path: dir.to_path_buf(),
                    source: error,
                })
            }
        }
        sync_parent_dir(dir)?;
    }
    Ok(())
}

pub(crate) fn sync_parent_dir(path: &Path) -> Result<()> {
    if let Some(parent) = path.parent() {
        sync_dir(if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        })?;
    }
    Ok(())
}

pub fn write_file_atomically_and_sync_parent(path: &Path, bytes: &[u8]) -> Result<()> {
    write_file_atomically_with(path, |out| out.write(bytes))
}

pub(in crate::engine) fn write_file_atomically_with(
    path: &Path,
    write: impl FnOnce(&mut MetadataWriter) -> Result<()>,
) -> Result<()> {
    let tmp_path = write_tmp_with(path, write)?;
    if let Err(err) = rename_tmp(&tmp_path, path) {
        let _ = remove_file_if_exists(&tmp_path);
        return Err(err);
    }
    // Once the temporary file has been renamed into place, keep the new contents
    // and surface the error if the parent directory cannot be made crash-safe.
    sync_parent_dir(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(unix)]
    use std::os::unix::fs::symlink;
    use std::sync::{Arc, Barrier};
    use std::thread;
    use tempfile::TempDir;

    #[cfg(windows)]
    #[test]
    fn move_rejects_nul_and_respects_replace_flag() -> std::io::Result<()> {
        let dir = TempDir::new()?;
        let src = dir.path().join("source");
        let dst = dir.path().join("target");
        std::fs::write(&src, b"new")?;
        std::fs::write(&dst, b"old")?;
        let nul = dir.path().join("target\0suffix");
        assert_eq!(
            windows_move(&src, &nul, true).unwrap_err().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert!(rename_new_path(&src, &dst).is_err());
        assert_eq!(std::fs::read(&dst)?, b"old");
        windows_move(&src, &dst, true)?;
        assert_eq!(std::fs::read(&dst)?, b"new");
        assert!(!src.try_exists()?);
        Ok(())
    }

    #[test]
    fn write_file_atomically_creates_missing_parent_directories() {
        let temp_dir = TempDir::new().expect("tempdir should build");
        let path = temp_dir.path().join("nested/state/series-index.bin");

        write_file_atomically_and_sync_parent(&path, b"payload").expect("atomic write should work");

        assert_eq!(
            std::fs::read(&path).expect("payload should exist"),
            b"payload"
        );
    }

    #[test]
    fn write_tmp_and_sync_uses_unique_paths_for_same_target() {
        let temp_dir = TempDir::new().expect("tempdir should build");
        let path = temp_dir.path().join("state.bin");

        let first = write_tmp_and_sync(&path, b"first").expect("first temp write should work");
        let second = write_tmp_and_sync(&path, b"second").expect("second temp write should work");

        assert_ne!(first, second);
        assert!(first.exists());
        assert!(second.exists());

        rename_tmp(&first, &path).expect("first rename should work");
        assert_eq!(
            std::fs::read(&path).expect("first payload should exist"),
            b"first"
        );
        rename_tmp(&second, &path).expect("second rename should work");
        assert_eq!(
            std::fs::read(&path).expect("second payload should exist"),
            b"second"
        );
    }

    #[test]
    fn write_file_atomically_handles_parallel_writers_for_same_target() {
        let temp_dir = TempDir::new().expect("tempdir should build");
        let path = Arc::new(temp_dir.path().join("shared-state.bin"));
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();

        for worker in 0..8 {
            let path = Arc::clone(&path);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for iteration in 0..32 {
                    let payload = format!("worker-{worker}-iteration-{iteration}");
                    write_file_atomically_and_sync_parent(&path, payload.as_bytes())
                        .expect("parallel atomic write should succeed");
                }
            }));
        }

        for handle in handles {
            handle.join().expect("writer should not panic");
        }

        let payload = std::fs::read_to_string(path.as_ref()).expect("final payload should exist");
        assert!(payload.starts_with("worker-"));
    }

    #[cfg(unix)]
    #[test]
    fn path_exists_no_follow_detects_dangling_symlinks() {
        let temp_dir = TempDir::new().expect("tempdir should build");
        let link = temp_dir.path().join("dangling");

        symlink(temp_dir.path().join("missing-target"), &link).expect("dangling symlink");

        assert!(!link.exists(), "Path::exists follows the missing target");
        assert!(path_exists_no_follow(&link).expect("symlink metadata should load"));
    }

    #[cfg(unix)]
    #[test]
    fn copy_dir_helpers_reject_symlink_roots() {
        let temp_dir = TempDir::new().expect("tempdir should build");
        let source = temp_dir.path().join("source");
        std::fs::create_dir_all(&source).expect("source should exist");
        std::fs::write(source.join("payload.bin"), b"payload").expect("payload should write");

        let source_link = temp_dir.path().join("source-link");
        symlink(&source, &source_link).expect("directory symlink");

        let snapshot_dest = temp_dir.path().join("snapshot-dest");
        let snapshot_err =
            copy_dir_if_exists(&source_link, &snapshot_dest).expect_err("symlink root must fail");
        assert!(matches!(snapshot_err, TsinkError::InvalidConfiguration(_)));
        assert!(!snapshot_dest.exists());

        let restore_dest = temp_dir.path().join("restore-dest");
        let restore_err =
            copy_dir_contents(&source_link, &restore_dest).expect_err("symlink root must fail");
        assert!(matches!(restore_err, TsinkError::InvalidConfiguration(_)));
        assert!(!restore_dest.exists());
    }
}

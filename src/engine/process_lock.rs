use super::*;
use std::time::{Duration, Instant};

pub(super) const DATA_PATH_LOCK_FILE_NAME: &str = ".tsink.lock";
const LOCK_ACQUIRE_RETRY_TIMEOUT: Duration = Duration::from_secs(1);
const LOCK_ACQUIRE_RETRY_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Debug)]
pub(super) struct DataPathProcessLock {
    lock_path: PathBuf,
    lock_file: std::fs::File,
}

impl DataPathProcessLock {
    pub(super) fn acquire(data_path: &Path) -> Result<Self> {
        crate::engine::fs_utils::create_dir_all_synced(data_path)?;
        let lock_path = data_path.join(DATA_PATH_LOCK_FILE_NAME);
        let lock_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|source| TsinkError::IoWithPath {
                path: lock_path.clone(),
                source,
            })?;

        Self::lock(data_path, lock_path, lock_file)
    }

    /// Snapshots and existing-only opens must never create the root or lock.
    pub(super) fn existing(data_path: &Path) -> Result<Self> {
        let path = data_path.join(DATA_PATH_LOCK_FILE_NAME);
        if !std::fs::symlink_metadata(&path)?.is_file() {
            return Err(TsinkError::UnsupportedFormat(format!(
                "invalid lock file {}",
                path.display()
            )));
        }
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // Allow other openers to contend for the lock, but prevent
            // replacing the file while this descriptor waits or owns it.
            const FILE_SHARE_READ: u32 = 1;
            const FILE_SHARE_WRITE: u32 = 2;
            options.share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
        }
        let file = options
            .open(&path)
            .map_err(|source| TsinkError::IoWithPath {
                path: path.clone(),
                source,
            })?;
        let guard = Self::lock(data_path, path, file)?;
        guard.verify_current(data_path)?;
        Ok(guard)
    }

    fn verify_current(&self, data_path: &Path) -> Result<()> {
        // Acquisition can wait for another process. Reject a replaced root
        // or unlinked lock before allowing recovery to write through the path.
        let current = std::fs::symlink_metadata(&self.lock_path)?;
        let valid = std::fs::symlink_metadata(data_path)?.is_dir() && current.is_file();
        #[cfg(unix)]
        let valid = {
            use std::os::unix::fs::MetadataExt;
            let held = self.lock_file.metadata()?;
            valid && (held.dev(), held.ino()) == (current.dev(), current.ino())
        };
        if !valid {
            return Err(TsinkError::UnsupportedFormat(format!(
                "database lock changed in {}",
                data_path.display()
            )));
        }
        Ok(())
    }

    fn lock(data_path: &Path, lock_path: PathBuf, lock_file: std::fs::File) -> Result<Self> {
        let deadline = Instant::now() + LOCK_ACQUIRE_RETRY_TIMEOUT;
        loop {
            match lock_file.try_lock() {
                Ok(()) => break,
                Err(std::fs::TryLockError::WouldBlock) => {
                    if Instant::now() >= deadline {
                        return Err(TsinkError::DatabaseLocked(data_path.to_path_buf()));
                    }
                    std::thread::sleep(LOCK_ACQUIRE_RETRY_INTERVAL);
                }
                Err(std::fs::TryLockError::Error(source)) => {
                    return Err(TsinkError::IoWithPath {
                        path: lock_path.clone(),
                        source,
                    });
                }
            }
        }

        Ok(Self {
            lock_path,
            lock_file,
        })
    }
}

impl Drop for DataPathProcessLock {
    fn drop(&mut self) {
        let _ = self.lock_file.unlock();
    }
}

#[cfg(all(test, unix))]
#[test]
fn an_unlinked_descriptor_cannot_authorize_recovery() -> Result<()> {
    let root = tempfile::tempdir()?;
    let held = DataPathProcessLock::acquire(root.path())?;
    let path = root.path().join(DATA_PATH_LOCK_FILE_NAME);
    std::fs::remove_file(&path)?;
    std::fs::File::create_new(path)?;
    assert!(held.verify_current(root.path()).is_err());
    Ok(())
}

#[cfg(all(test, windows))]
#[test]
fn an_existing_lock_cannot_be_replaced_while_held() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join(DATA_PATH_LOCK_FILE_NAME);
    std::fs::File::create_new(&path)?;
    let held = DataPathProcessLock::existing(root.path())?;
    assert!(std::fs::remove_file(&path).is_err());
    drop(held);
    std::fs::remove_file(path)?;
    Ok(())
}

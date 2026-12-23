use super::*;
use std::time::{Duration, Instant};

pub(super) const DATA_PATH_LOCK_FILE_NAME: &str = ".tsink.lock";
const LOCK_ACQUIRE_RETRY_TIMEOUT: Duration = Duration::from_secs(1);
const LOCK_ACQUIRE_RETRY_INTERVAL: Duration = Duration::from_millis(10);

#[derive(Debug)]
pub(super) struct DataPathProcessLock {
    _lock_path: PathBuf,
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

    /// Never create a file while reading a snapshot.
    pub(super) fn existing(data_path: &Path) -> Result<Self> {
        let path = data_path.join(DATA_PATH_LOCK_FILE_NAME);
        if !std::fs::symlink_metadata(&path)?.is_file() {
            return Err(TsinkError::UnsupportedFormat(format!(
                "invalid lock file {}",
                path.display()
            )));
        }
        let file = std::fs::File::open(&path).map_err(|source| TsinkError::IoWithPath {
            path: path.clone(),
            source,
        })?;
        Self::lock(data_path, path, file)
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
            _lock_path: lock_path,
            lock_file,
        })
    }
}

impl Drop for DataPathProcessLock {
    fn drop(&mut self) {
        let _ = self.lock_file.unlock();
    }
}

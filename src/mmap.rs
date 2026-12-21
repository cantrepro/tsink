//! Platform-aware memory-mapped file helpers.

#[cfg(not(windows))]
use memmap2::{Mmap, MmapOptions};
use std::fs::File;
use std::io;
#[cfg(windows)]
use std::io::Read;

const MAX_MAP_SIZE: usize = isize::MAX as usize;

pub struct PlatformMmap {
    #[cfg(not(windows))]
    mmap: Mmap,
    // Windows does not allow segment directories to be retired while their
    // chunk files are memory mapped, so keep immutable segment bytes owned.
    #[cfg(windows)]
    bytes: Box<[u8]>,
}

impl PlatformMmap {
    pub fn new(file: File, length: usize) -> io::Result<Self> {
        Self::create_map(file, length)
    }

    #[inline]
    fn create_map(file: File, length: usize) -> io::Result<Self> {
        if length > MAX_MAP_SIZE || file.metadata()?.len() < length as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "map length exceeds file or address space",
            ));
        }
        #[cfg(windows)]
        {
            let mut file = file;
            let mut bytes = Vec::with_capacity(length);
            file.read_to_end(&mut bytes)?;
            if bytes.len() != length {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!(
                        "file length changed while loading segment bytes: expected {length}, read {}",
                        bytes.len()
                    ),
                ));
            }

            return Ok(PlatformMmap {
                bytes: bytes.into_boxed_slice(),
            });
        }

        #[cfg(not(windows))]
        {
            // SAFETY: only immutable published chunk files are mapped. The process
            // lock excludes another writer. Retirement unlinks the file without
            // truncation, and each reader owns the map until decoding completes.
            let mmap = unsafe { MmapOptions::new().len(length).map(&file)? };
            drop(file);

            Ok(PlatformMmap { mmap })
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        #[cfg(not(windows))]
        return &self.mmap[..];
        #[cfg(windows)]
        return &self.bytes[..];
    }

    pub fn len(&self) -> usize {
        #[cfg(not(windows))]
        return self.mmap.len();
        #[cfg(windows)]
        return self.bytes.len();
    }
}

pub fn create_mmap(file: File) -> io::Result<PlatformMmap> {
    let metadata = file.metadata()?;
    let file_len = metadata.len();
    let length = usize::try_from(file_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "file length {} exceeds usize::MAX ({}) on this platform",
                file_len,
                usize::MAX
            ),
        )
    })?;

    PlatformMmap::new(file, length)
}

#[cfg(test)]
fn get_max_mmap_size() -> usize {
    MAX_MAP_SIZE
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use std::fs;
    use std::io::Write;
    #[cfg(target_os = "linux")]
    use std::os::unix::io::AsRawFd;
    use tempfile::NamedTempFile;

    #[test]
    fn test_max_map_size() {
        #[cfg(target_arch = "x86_64")]
        assert_eq!(get_max_mmap_size(), isize::MAX as usize);

        #[cfg(target_arch = "x86")]
        assert_eq!(get_max_mmap_size(), 0x7FFFFFFF);
    }

    #[test]
    fn test_platform_mmap() -> io::Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        let data = b"Hello, memory-mapped world!";
        temp_file.write_all(data)?;
        temp_file.flush()?;

        let file = temp_file.reopen()?;
        let mmap = PlatformMmap::new(file, data.len())?;

        assert_eq!(mmap.len(), data.len());
        assert_eq!(mmap.as_slice(), data);

        Ok(())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn test_platform_mmap_does_not_retain_file_descriptor() -> io::Result<()> {
        let mut temp_file = NamedTempFile::new()?;
        let data = b"fd-leak-regression";
        temp_file.write_all(data)?;
        temp_file.flush()?;

        let file = temp_file.reopen()?;
        let reopened_fd = file.as_raw_fd();
        let reopened_fd_path = format!("/proc/self/fd/{reopened_fd}");
        let reopened_target = fs::read_link(&reopened_fd_path)?;
        let mmap = PlatformMmap::new(file, data.len())?;

        assert_eq!(mmap.as_slice(), data);
        if let Ok(current_target) = fs::read_link(&reopened_fd_path) {
            assert_ne!(
                current_target, reopened_target,
                "memory-mapped segments should not retain an open file descriptor"
            );
        }

        Ok(())
    }

    #[test]
    fn test_size_limit() {
        #[cfg(all(target_arch = "x86", unix))]
        {
            use std::fs::File;
            let result = PlatformMmap::new(File::open("/dev/zero").unwrap(), MAX_MAP_SIZE + 1);
            assert!(result.is_err());
        }
    }
}

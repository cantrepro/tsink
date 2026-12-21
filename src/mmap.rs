//! Read-only storage for a verified immutable segment. The only production
//! caller opens a published chunks.bin under the database directory lock.

#[cfg(not(windows))]
use memmap2::{Mmap, MmapOptions};
use std::fs::File;
use std::io;
#[cfg(any(windows, test))]
use std::io::Read;

const MAX_MAP_SIZE: usize = isize::MAX as usize;

pub(crate) struct PlatformMmap {
    #[cfg(not(windows))]
    storage: Mmap,
    // Windows prevents retiring a directory with live file mappings.
    #[cfg(windows)]
    storage: Vec<u8>,
}

impl PlatformMmap {
    pub(crate) fn new(file: File, length: usize) -> io::Result<Self> {
        let metadata = file.metadata()?;
        if !metadata.is_file()
            || length == 0
            || length > MAX_MAP_SIZE
            || metadata.len() != length as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid immutable segment file or length",
            ));
        }
        #[cfg(windows)]
        let storage = read_owned(file, length)?;

        #[cfg(not(windows))]
        // SAFETY: A segment is fully written before publication. The directory
        // lock excludes other tsink writers. All later updates use new files,
        // and retirement unlinks the original inode without truncating it.
        // Readers retain the map independently of the file and the database
        // handle. External modification of database files is unsupported.
        // This maps exactly the checked, nonempty file as shared bytes, with
        // no typed casts, mutable references or additional alignment needs.
        let storage = unsafe { MmapOptions::new().len(length).map(&file)? };
        Ok(Self { storage })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.storage
    }

    pub(crate) fn len(&self) -> usize {
        self.storage.len()
    }
}

#[cfg(any(windows, test))]
fn read_owned(mut input: impl Read, length: usize) -> io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(length)
        .map_err(|error| io::Error::new(io::ErrorKind::OutOfMemory, error))?;
    bytes.resize(length, 0);
    input.read_exact(&mut bytes)?;
    match input.read_exact(&mut [0]) {
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => Ok(bytes),
        Err(err) => Err(err),
        Ok(()) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "segment grew while loading",
        )),
    }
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
        assert_eq!(MAX_MAP_SIZE, isize::MAX as usize);

        #[cfg(target_arch = "x86")]
        assert_eq!(MAX_MAP_SIZE, 0x7FFFFFFF);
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
    fn test_size_limit() -> io::Result<()> {
        let mut file = NamedTempFile::new()?;
        file.write_all(b"012345")?;
        for len in [0, 5, 7, MAX_MAP_SIZE + 1] {
            let result = PlatformMmap::new(file.reopen()?, len);
            assert!(matches!(result, Err(e) if e.kind() == io::ErrorKind::InvalidInput));
        }
        Ok(())
    }

    #[test]
    fn owned_segments_are_bounded_and_reject_short_or_extended_input() {
        let input = &b"abc"[..];
        assert_eq!(read_owned(input, 3).unwrap(), b"abc");
        assert_eq!(
            read_owned(input, 4).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(
            read_owned(input, 2).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            read_owned(input, MAX_MAP_SIZE + 1).unwrap_err().kind(),
            io::ErrorKind::OutOfMemory
        );
    }

    #[test]
    fn a_live_reader_keeps_the_original_bytes_after_unlink_and_replacement() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("chunks.bin");
        std::fs::write(&path, b"original")?;
        let map = PlatformMmap::new(File::open(&path)?, 8)?;
        std::fs::remove_file(&path)?;
        std::fs::write(&path, b"replacement")?;
        assert_eq!(map.as_slice(), b"original");
        assert_eq!(std::fs::read(path)?, b"replacement");
        Ok(())
    }
}

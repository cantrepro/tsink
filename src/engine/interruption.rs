//! Only an explicitly armed subprocess pauses here. Tests on other threads
//! never see the request. No runtime environment switches in the library.
use std::cell::{Cell, RefCell};
use std::io::{self, Write};
use std::path::PathBuf;

thread_local! {
    static FAILURE: Cell<Option<Fault>> = const { Cell::new(None) };
    static PAUSE: RefCell<Option<(String, PathBuf)>> = const { RefCell::new(None) };
}

pub(super) fn arm(point: String, ready: PathBuf) {
    PAUSE.set(Some((point, ready)));
}

pub(super) fn hit(point: &str) {
    PAUSE.with_borrow(|pause| {
        if let Some((target, path)) = pause {
            if target == point {
                std::fs::File::create_new(path).expect("signal parent");
                // The parent kills this process without running destructors.
                // Bound the wait in case the parent itself stopped.
                std::thread::sleep(std::time::Duration::from_secs(60));
                panic!("parent never killed the child at {point}");
            }
        }
    });
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Fault {
    WalFull,
    WalTruncate,
    SegmentFull,
    MetadataFull,
    RenameDenied,
}

impl Fault {
    pub(super) fn during<T>(self, operation: impl FnOnce() -> T) -> T {
        assert!(FAILURE.replace(Some(self)).is_none());
        let result = operation();
        assert!(FAILURE.take().is_none(), "did not inject {self:?}");
        result
    }

    pub(super) fn take(self) -> bool {
        if FAILURE.get() == Some(self) {
            FAILURE.set(None);
            true
        } else {
            false
        }
    }

    /// Simulate an exhausted volume after actually writing a prefix.
    pub(super) fn partial(self, writer: &mut impl Write, data: &[u8]) -> io::Result<()> {
        if self.take() {
            assert!(data.len() > 1);
            writer.write_all(&data[..data.len() / 2])?;
            writer.flush()?;
            return Err(io::ErrorKind::StorageFull.into());
        }
        Ok(())
    }
}

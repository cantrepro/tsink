//! Only an explicitly armed subprocess pauses here. Tests on other threads
//! never see the request. No runtime environment switches in the library.
use std::cell::RefCell;
use std::path::PathBuf;

thread_local! {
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

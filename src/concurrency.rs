//! Limits simultaneous writers and lets edits, flush, snapshot and close drain them.

use parking_lot::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::{Result, TsinkError};

struct Permits {
    available: usize,
    draining: usize,
}

pub(crate) struct Semaphore {
    permits: Mutex<Permits>,
    capacity: usize,
    changed: Condvar,
}

impl Semaphore {
    pub(crate) fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            permits: Mutex::new(Permits {
                available: capacity,
                draining: 0,
            }),
            capacity,
            changed: Condvar::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn acquire(&self) -> SemaphoreGuard<'_> {
        self.try_acquire_for(Duration::MAX).unwrap()
    }

    #[cfg(test)]
    pub(crate) fn try_acquire(&self) -> Option<SemaphoreGuard<'_>> {
        self.try_acquire_for(Duration::ZERO).ok()
    }

    pub(crate) fn try_acquire_for(&self, timeout: Duration) -> Result<SemaphoreGuard<'_>> {
        self.acquire_permits(timeout, false)
    }

    pub(crate) fn acquire_all(&self, timeout: Duration) -> Result<SemaphoreGuard<'_>> {
        self.acquire_permits(timeout, true)
    }

    fn acquire_permits(&self, timeout: Duration, exclusive: bool) -> Result<SemaphoreGuard<'_>> {
        let start = Instant::now();
        let count = if exclusive { self.capacity } else { 1 };
        let mut permits = self.permits.lock();
        // Once a drain is waiting, new writers must not refill the freed slots.
        if exclusive {
            permits.draining += 1;
        }
        while permits.available < count || (!exclusive && permits.draining != 0) {
            let remaining = timeout.saturating_sub(start.elapsed());
            if remaining.is_zero() {
                if exclusive {
                    permits.draining -= 1;
                    self.changed.notify_all();
                }
                return Err(TsinkError::WriteTimeout {
                    timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                    workers: self.capacity,
                });
            }
            self.changed.wait_for(&mut permits, remaining);
        }
        if exclusive {
            permits.draining -= 1;
        }
        permits.available -= count;
        Ok(SemaphoreGuard {
            semaphore: self,
            count,
        })
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    #[cfg(test)]
    pub(crate) fn available_permits(&self) -> usize {
        self.permits.lock().available
    }
}

pub(crate) struct SemaphoreGuard<'a> {
    semaphore: &'a Semaphore,
    count: usize,
}

impl SemaphoreGuard<'_> {
    // An in-memory sweep can run inside write admission. Only the sole
    // writer may change registry bindings, and it must never wait here:
    // a competing writer may itself be waiting for cleanup to free memory.
    pub(crate) fn try_drain_others(&self) -> Option<SemaphoreGuard<'_>> {
        let mut permits = self.semaphore.permits.lock();
        if permits.available != self.semaphore.capacity - self.count {
            return None;
        }
        Some(SemaphoreGuard {
            semaphore: self.semaphore,
            count: std::mem::take(&mut permits.available),
        })
    }
}

impl Drop for SemaphoreGuard<'_> {
    fn drop(&mut self) {
        let mut permits = self.semaphore.permits.lock();
        permits.available += self.count;
        if self.count > 1 || permits.draining > 0 {
            self.semaphore.changed.notify_all();
        } else {
            self.semaphore.changed.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::{mpsc, Barrier};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_semaphore() {
        let sem = Semaphore::new(2);

        let _guard1 = sem.acquire();
        assert_eq!(sem.available_permits(), 1);

        let _guard2 = sem.acquire();
        assert_eq!(sem.available_permits(), 0);

        assert!(sem.try_acquire().is_none());

        drop(_guard1);
        assert_eq!(sem.available_permits(), 1);
    }

    #[test]
    fn semaphore_with_zero_permits_clamps_to_one() {
        let sem = Semaphore::new(0);
        assert_eq!(sem.capacity(), 1);
        assert_eq!(sem.available_permits(), 1);
    }

    #[test]
    fn try_acquire_for_returns_timeout_when_no_permits_are_available() {
        let sem = Semaphore::new(1);
        let _held = sem.acquire();

        let result = sem.try_acquire_for(Duration::from_millis(10));
        assert!(matches!(
            result,
            Err(TsinkError::WriteTimeout { workers: 1, .. })
        ));
    }

    #[test]
    fn try_acquire_for_zero_timeout_behaves_like_non_blocking_try() {
        let sem = Semaphore::new(1);
        let _held = sem.acquire();

        let result = sem.try_acquire_for(Duration::ZERO);
        assert!(matches!(
            result,
            Err(TsinkError::WriteTimeout {
                timeout_ms: 0,
                workers: 1
            })
        ));
    }

    #[test]
    fn try_acquire_for_succeeds_when_permit_is_released_before_deadline() {
        let sem = Arc::new(Semaphore::new(1));
        let held = sem.acquire();

        let waiter = {
            let sem = Arc::clone(&sem);
            thread::spawn(move || sem.try_acquire_for(Duration::from_millis(200)).is_ok())
        };

        thread::sleep(Duration::from_millis(25));
        drop(held);

        assert!(waiter.join().unwrap());
    }

    #[test]
    fn acquire_all_returns_all_permits_and_releases_on_drop() {
        let sem = Semaphore::new(3);
        let guards = sem.acquire_all(Duration::from_millis(20)).unwrap();

        assert_eq!(guards.count, 3);
        assert_eq!(sem.available_permits(), 0);

        drop(guards);
        assert_eq!(sem.available_permits(), 3);
    }

    #[test]
    fn acquire_blocks_until_permit_is_released() {
        let sem = Arc::new(Semaphore::new(1));
        let held = sem.acquire();

        let (tx, rx) = mpsc::channel();
        let waiter = {
            let sem = Arc::clone(&sem);
            thread::spawn(move || {
                let _guard = sem.acquire();
                tx.send(()).unwrap();
            })
        };

        assert!(rx.recv_timeout(Duration::from_millis(20)).is_err());
        drop(held);
        assert!(rx.recv_timeout(Duration::from_millis(200)).is_ok());
        waiter.join().unwrap();
    }

    #[test]
    fn acquire_all_times_out_if_any_permit_remains_unavailable() {
        let sem = Semaphore::new(2);
        let _held = sem.acquire();

        let result = sem.acquire_all(Duration::from_millis(10));
        assert!(matches!(
            result,
            Err(TsinkError::WriteTimeout { workers: 2, .. })
        ));
    }

    #[test]
    fn concurrent_acquire_all_calls_do_not_split_permits() {
        let sem = Arc::new(Semaphore::new(2));
        let barrier = Arc::new(Barrier::new(3));

        let mut handles = Vec::new();
        for _ in 0..2 {
            let sem = Arc::clone(&sem);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                let guards = sem.acquire_all(Duration::from_millis(500)).unwrap();
                thread::sleep(Duration::from_millis(25));
                drop(guards);
            }));
        }

        barrier.wait();

        for handle in handles {
            handle.join().unwrap();
        }

        assert_eq!(sem.available_permits(), 2);
    }

    #[test]
    fn drain_is_constant_space_and_large_timeouts_do_not_overflow() {
        let sem = Semaphore::new(usize::MAX);
        let guard = sem.acquire_all(Duration::MAX).unwrap();
        assert!(sem.try_acquire().is_none());
        drop(guard);
        assert_eq!(sem.available_permits(), usize::MAX);
    }

    #[test]
    fn waiting_drain_stops_new_writers_until_all_permits_are_free() {
        let sem = Semaphore::new(2);
        let held = sem.acquire();
        thread::scope(|scope| {
            let drain = scope.spawn(|| sem.acquire_all(Duration::from_secs(5)).unwrap());
            let started = Instant::now();
            while sem.permits.lock().draining == 0 {
                assert!(started.elapsed() < Duration::from_secs(3));
                thread::yield_now();
            }
            assert!(sem.try_acquire().is_none());
            drop(held);
            let all = drain.join().unwrap();
            assert_eq!(all.count, 2);
        });
        assert!(sem.try_acquire().is_some());
    }
}

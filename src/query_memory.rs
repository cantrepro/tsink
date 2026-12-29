//! Independent of write admission. A cursor may outlive its database and
//! therefore holds only the accounting counter, never a storage handle.

use crate::{DataPoint, MetricSeries, Result, TsinkError};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

struct Account {
    limit: usize,
    used: AtomicUsize,
}

#[derive(Clone, Default)]
pub(crate) struct QueryBudget(Option<Arc<Account>>);

#[derive(Default)]
pub(crate) struct ReadCharge {
    budget: QueryBudget,
    bytes: usize,
}

impl QueryBudget {
    pub(crate) fn new(limit: usize) -> Self {
        Self((limit != usize::MAX).then(|| {
            Arc::new(Account {
                limit,
                used: AtomicUsize::new(0),
            })
        }))
    }

    pub(crate) fn used(&self) -> usize {
        self.0
            .as_ref()
            .map_or(0, |account| account.used.load(Ordering::Relaxed))
    }

    pub(crate) fn charge(&self) -> ReadCharge {
        ReadCharge {
            budget: self.clone(),
            bytes: 0,
        }
    }
}

impl ReadCharge {
    pub(crate) fn enabled(&self) -> bool {
        self.budget.0.is_some()
    }

    pub(crate) fn separate(&self) -> Self {
        self.budget.charge()
    }

    pub(crate) fn add(&mut self, bytes: usize) -> Result<()> {
        self.resize(self.bytes.saturating_add(bytes))
    }

    pub(crate) fn resize(&mut self, bytes: usize) -> Result<()> {
        let Some(account) = &self.budget.0 else {
            return Ok(());
        };
        if bytes > self.bytes {
            let extra = bytes - self.bytes;
            // try_update is newer than our Rust 1.90 minimum.
            #[allow(deprecated)]
            account
                .used
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                    used.checked_add(extra).filter(|&n| n <= account.limit)
                })
                .map_err(|used| TsinkError::QueryMemoryBudgetExceeded {
                    budget: account.limit,
                    required: used.saturating_add(extra),
                })?;
        } else if bytes < self.bytes {
            account
                .used
                .fetch_sub(self.bytes - bytes, Ordering::Relaxed);
        }
        self.bytes = bytes;
        Ok(())
    }

    pub(crate) fn series(&mut self, key: &MetricSeries) -> Result<()> {
        if self.enabled() {
            let bytes = key.labels().iter().fold(
                size_of::<crate::SeriesPoints>().saturating_add(key.name.len()),
                |bytes, label| {
                    bytes
                        .saturating_add(size_of::<crate::Label>())
                        .saturating_add(label.name.len())
                        .saturating_add(label.value.len())
                },
            );
            self.add(bytes)?;
        }
        Ok(())
    }

    /// Charge output slots in blocks to keep the common numeric read path
    /// free of per-point atomic operations. Caller-owned capacity still counts
    /// when filled, but unused caller-owned slots cost the query nothing.
    pub(crate) fn push(&mut self, out: &mut Vec<DataPoint>, point: DataPoint) -> Result<()> {
        if self.enabled() {
            let len = out.len();
            let slots = if len == 0 {
                4
            } else if len >= 4 && len.is_power_of_two() {
                len
            } else {
                0
            };
            self.add(
                slots
                    .saturating_mul(size_of::<DataPoint>())
                    .saturating_add(point.value.heap_bytes()),
            )?;
        }
        out.push(point);
        Ok(())
    }
}

impl Drop for ReadCharge {
    fn drop(&mut self) {
        if self.bytes != 0 {
            if let Some(account) = &self.budget.0 {
                account.used.fetch_sub(self.bytes, Ordering::Relaxed);
            }
        }
    }
}

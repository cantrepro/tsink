//! Exact duplicates collapse, including across compaction generations. Keep
//! different values at a timestamp in the same order on every read path.

use std::cmp::Ordering;
use std::collections::{binary_heap::PeekMut, BinaryHeap};

use super::encoder::EncodablePoint;

pub(super) fn compare(a: &impl EncodablePoint, b: &impl EncodablePoint) -> Ordering {
    a.ts()
        .cmp(&b.ts())
        .then_with(|| a.value().storage_cmp(b.value()))
}

struct Run<P> {
    head: P,
    rest: std::vec::IntoIter<P>,
}

impl<P: EncodablePoint> Ord for Run<P> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare(&other.head, &self.head)
    }
}
impl<P: EncodablePoint> PartialOrd for Run<P> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<P: EncodablePoint> Eq for Run<P> {}
impl<P: EncodablePoint> PartialEq for Run<P> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

/// The caller must add every run whose lower bound is at most the current
/// head timestamp before popping. This keeps memory proportional to overlap.
pub(super) struct PointMerge<P>(BinaryHeap<Run<P>>);

impl<P: EncodablePoint> PointMerge<P> {
    pub(super) fn new() -> Self {
        Self(BinaryHeap::new())
    }

    pub(super) fn add(&mut self, mut points: Vec<P>) {
        if !points.is_sorted_by(|a, b| !compare(a, b).is_gt()) {
            points.sort_unstable_by(compare);
        }
        let mut rest = points.into_iter();
        if let Some(head) = rest.next() {
            self.0.push(Run { head, rest });
        }
    }

    pub(super) fn peek(&self) -> Option<&P> {
        self.0.peek().map(|run| &run.head)
    }

    pub(super) fn pop(&mut self) -> Option<P> {
        loop {
            let mut run = self.0.peek_mut()?;
            let point = if let Some(next) = run.rest.next() {
                let head = std::mem::replace(&mut run.head, next);
                drop(run);
                head
            } else {
                PeekMut::pop(run).head
            };
            if self
                .peek()
                .is_none_or(|next| !compare(&point, next).is_eq())
            {
                return Some(point);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DataPoint;

    #[test]
    fn interleaved_runs_are_sorted_and_only_bit_identical_repeats_collapse() {
        let a = f64::from_bits(f64::NAN.to_bits() + 1);
        let b = f64::from_bits(f64::NAN.to_bits() + 2);
        let mut merge = PointMerge::new();
        for values in [[b, 0.0, -0.0, a], [a, 1.0, b, 1.0]] {
            merge.add(values.map(|v| DataPoint::new(-1, v)).to_vec());
        }
        let actual: Vec<_> = std::iter::from_fn(|| merge.pop())
            .map(|p| p.value.as_f64().unwrap().to_bits())
            .collect();
        assert_eq!(actual, [-0.0, 0.0, 1.0, a, b].map(f64::to_bits));
    }
}

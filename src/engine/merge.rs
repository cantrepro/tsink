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

pub(super) fn sort_points<P: EncodablePoint>(points: &mut [P]) {
    if !points.is_sorted_by(|a, b| !compare(a, b).is_gt()) {
        points.sort_unstable_by(compare);
    }
}

struct Run<P> {
    _charge: crate::query_memory::ReadCharge,
    // A run in the heap always has at least one point. Its front
    // element is the key, so advancing it need not move a second point.
    points: std::vec::IntoIter<P>,
}

impl<P: EncodablePoint> Ord for Run<P> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare(&other.points.as_slice()[0], &self.points.as_slice()[0])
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

    pub(super) fn add(&mut self, points: Vec<P>) {
        self.add_charged(points, Default::default());
    }

    pub(super) fn add_charged(
        &mut self,
        mut points: Vec<P>,
        charge: crate::query_memory::ReadCharge,
    ) {
        sort_points(&mut points);
        if !points.is_empty() {
            self.0.push(Run {
                points: points.into_iter(),
                _charge: charge,
            });
        }
    }

    pub(super) fn peek(&self) -> Option<&P> {
        self.0.peek()?.points.as_slice().first()
    }

    pub(super) fn pop(&mut self) -> Option<P> {
        loop {
            let mut run = self.0.peek_mut()?;
            // Remove the last element with its run so the heap never
            // compares an empty iterator, even while restoring order.
            let point = if run.points.len() == 1 {
                PeekMut::pop(run).points.next()?
            } else {
                let point = run.points.next()?;
                drop(run);
                point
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
    fn draining_overlapping_runs_discards_empty_and_duplicate_inputs() {
        let mut merge = PointMerge::new();
        merge.add(Vec::new());
        for i in (0..128_i64).rev() {
            let p = DataPoint::new(i, i);
            merge.add(vec![p.clone()]);
            merge.add(vec![DataPoint::new(127, 127_i64), p.clone(), p]);
        }
        for i in 0..128_i64 {
            let p = DataPoint::new(i, i);
            assert_eq!(merge.peek(), Some(&p));
            assert_eq!(merge.pop(), Some(p));
        }
        assert!(merge.peek().is_none());
        assert!(merge.pop().is_none());
    }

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

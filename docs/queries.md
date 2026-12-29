# Working with series

A metric name and a set of labels identify one series. For example,
`temperature` with `room=lab` and `probe=a` is a different series from
`temperature` with just `room=lab`. The order of the labels is irrelevant.
Build a key with `MetricSeries::new(name, labels)` and borrow its sorted
labels with `key.labels()`. Caller-built, deserialized and discovered keys
compare and hash alike. Duplicate label names fail at the database boundary.

Each series stores a single family of values. Choose floating point,
signed integers, unsigned integers, booleans, or binary and text
values. Bytes and strings can coexist and retain their distinct
types. An incompatible write rejects the entire batch.

## Choose a read

| You know | Call | Result |
| --- | --- | --- |
| The name and all labels | `db.query(name).labels(&labels)` | One series. Omitting labels selects only the unlabeled series. |
| The name and a time range | `db.read_metric(name, range)` | All nonempty series for the metric, sorted by label set. |
| A subset of labels or a pattern | `db.series(&selection)` | Matching series identities, optionally restricted to a time range. |
| A predicate and a range to read | `db.read_selection(&selection, range)` | Discover keys and read their points in one captured view, including empty results for qualifying keys. |
| A list of series | `db.read_many(&series, range)` | One row per key in input order, including repeats. Missing keys have empty point vectors. |
| A large result | `db.query(&key.name).labels(key.labels()).iter()?` | A lazy iterator for one series at a time. |

`SeriesSelection` combines the metric, label matchers and time range.
All predicates must match. A missing label compares as an empty string.
Regular expressions match the entire value. Label names are literal,
including `__name__`. Use `with_metric` to restrict the metric name.
Matcher names and exact values follow the [label size limits](configuration.md#write-limits).
Regex source can be longer than a stored label value.

```rust
use tsink::{Database, Label, Result, SeriesMatcher, SeriesSelection};

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    for (room, probe, value) in [("lab", "a", 19.5), ("lab", "b", 20.0), ("hall", "a", 21.0)] {
        let labels = [Label::new("room", room), Label::new("probe", probe)];
        db.insert_labeled("temperature", &labels, 5, value)?;
    }

    let lab = SeriesSelection::new()
        .with_metric("temperature")
        .with_matcher(SeriesMatcher::equal("room", "lab"))
        .with_range(0..10);
    let readings = db.read_selection(&lab, 0..10)?;
    assert_eq!(readings.len(), 2);
    assert_eq!(readings[0].points[0].value_as_f64(), Some(19.5));
    db.close()
}
```

The selection range filters **which keys qualify**. A key must have at
least one visible point there, or anywhere if no range was supplied.
The second range independently controls **which points to return**. For
example, find probes active today and read yesterday's history for each.
A probe first installed today still has a row, with an empty `points`
vector. Results follow `series` order. A filtered selection sorts by metric
and canonical labels. An unrestricted selection follows registration
order, which can change after a full removal and reintroduction.

## Order and visibility

Ranges include the start and exclude the end. An empty or reversed range
returns `InvalidTimeRange`. With a valid range and no matches, `collect`
returns an empty vector and `latest` returns `None`.

Reads order samples by timestamp and then by stored value. Exact retries
collapse into one point. Distinct values at a timestamp survive, including
both signs of zero and distinct NaN payloads. Floats use `f64::total_cmp`.
Public equality treats the two zeros as equal and also treats NaNs as
equal. Compare bits to check exact preservation.

Insert `100` and then `90` at one timestamp. The ordered values are `90`
and `100`. The last collected point, iterator's last item, `latest()` and
`aggregate(Aggregation::Last)` all give `100`. Arrival order is not stored,
so ties cannot recover exchange order. To correct the reading, `upsert`
of `90` leaves only `90`. Disk corrections pause writers, flush pending
writes and rewrite affected segments. Use `upsert_batch` for many corrections.

Use `iter` to capture one series and decode its chunks lazily. Each item
is a `Result<DataPoint>`. Writes and deletions after capture leave that
iterator unchanged. Drop it when finished to release segment references.
Use `collect_into` to reuse an output vector across repeated reads, even
with pagination. A failed read leaves the output vector empty.

Each `read_selection`, `read_many` or `read_metric` call captures its full
set of series at one point in time with a shared retention cutoff. A batch that commits
during decoding cannot appear in just part of the result. Separate calls
capture separate views, including a call to `series` followed by `read_many`.

For large results, keep an iterator across batches to avoid rereading
earlier points. Open one at a time to limit the number of retained
chunks. Each iterator has its own view. A [snapshot](recovery.md)
provides a common view across multiple calls.

```rust
# fn main() -> tsink::Result<()> {
use tsink::{Database, SeriesSelection};

let db = Database::in_memory()?;
db.insert("speed", 1, 15.0)?;
db.insert("speed", 2, 18.0)?;
let mut total = 0;
for key in db.series(&SeriesSelection::new())? {
    let mut points = db.query(&key.name).labels(key.labels()).range(0..10).iter()?;
    loop {
        let batch = points.by_ref().take(1_000).collect::<tsink::Result<Vec<_>>>()?;
        if batch.is_empty() {
            break;
        }
        total += batch.len();
    }
}
assert_eq!(total, 2);
# db.close() }
```

## Aggregation and windows

Use `aggregate` to reduce one range. `downsample` splits the range into
windows, emits one point at each nonempty window's start and skips gaps.
Intervals must be positive and use the database's [timestamp unit](configuration.md).
With no lower bound, including an explicit `i64::MIN`, windows align
to Unix epoch zero. In seconds, a width of 60 puts seconds 51 and 52
in the same minute starting at 0. Second −1 belongs to the minute
starting at −60. A window starting before the first valid timestamp
is labeled `i64::MIN + 1`.

A finite lower bound sets the origin. On `5..30` an interval of 10
produces `5..15`, `15..25` and a partial `25..30`. Offset and limit
apply after reduction.

- `First` and `Last` preserve values, including NaNs. Other reductions
  skip NaNs. An all-NaN selection gives zero for `Count` and no point for
  numeric reductions. A selection with no samples gives no point.
- Positive and negative infinity are accepted, ordered and counted.
  Floating-point arithmetic can return infinity or NaN.
- `Min` and `Max` retain the winning sample. In a series containing both
  bytes and strings, all byte values sort before all strings, as in storage
  order. Within each type the comparison is lexicographic.
- `Sum` and `Range` preserve integer types and report overflow. Float-valued
  reductions require a lossless conversion of integer inputs.
- For finite samples, floating-point `Sum` and `Mean` accumulate the exact
  sum and round once, after division for `Mean`. Large values of opposite
  signs can cancel without erasing a smaller reading in the same window.
  A final sum outside the floating-point range can round to infinity.
- Variance and standard deviation use the population divisor. Both scale
  the samples during accumulation, so standard deviation can remain finite
  even when the variance overflows. Exact median buffers the window.

See [labeled monitoring](../examples/monitoring.rs) and [integer
prices](../examples/market_data.rs) for complete queries.

## Deletion

Choose the operation by what should happen to existing and future samples.

| Call | Effect |
| --- | --- |
| `insert`, `insert_labeled`, `insert_batch` | Keep distinct values, including ties at a timestamp. |
| `upsert`, `upsert_labeled`, `upsert_batch` | Replace every value at each supplied series and timestamp. Insert missing points. The last input row wins on ties. |
| `delete(&selection)` | Remove existing samples in the selection. Later backfills are visible. |
| `replace_range(&selection, &rows)` | Atomically delete matching samples and insert the supplied rows. Distinct replacement values at one timestamp survive. |
| `mask(&selection)` | Permanently exclude the range for series with a visible point in it. A future insert, upsert or replacement in a mask rejects the whole batch with `RangeMasked`. |
| `delete_exact(&key, range)` | Remove points of one complete key. Allow later backfills. |
| `replace_exact_range(&key, range, &points)` | Replace one key atomically. Each `DataPoint` belongs to that key. An empty slice deletes. |
| `mask_exact(&key, range)` | Exclude the whole range for one existing key, including gaps and future intervals. |
| `masked_ranges(&key)` | Inspect the permanent exclusions, even after all visible samples disappear. |

Pass a complete `MetricSeries` to the exact calls. Labels can be in any
order. A key with no `room` label is distinct from one with `room=""`.
A key with an extra label is also distinct. A matcher for `room=""` can
select both absent and empty labels and allows extra labels.

`mask_exact` requires a live point anywhere on the key or a permanent
mask. An unknown key or one with only expired, unmasked data returns
`SeriesNotFound` without reserving a slot. Success matches one key and
reports `tombstones_applied` of one when coverage grows or zero when
already covered.

`delete_exact` returns zero matches on a missing key. A nonempty
`replace_exact_range` can create it. A point outside the range returns
`ReplacementOutsideSelection` with its zero-based index. One invalid or
masked point rejects the whole change. See the [working example](../examples/safe_edit.rs).

To edit only the unlabeled `temperature` series, pass an empty label set.
A selection by metric name alone would also include every labeled sensor.

```rust
# fn main() -> tsink::Result<()> {
use tsink::{DataPoint, Database, MetricSeries, TsinkError};
let db = Database::in_memory()?;
let metric = "temperature";
let key = MetricSeries::new(metric, vec![]);
db.insert(metric, 10, 99.0)?;
assert_eq!(db.delete_exact(&key, 10..20)?.matched_series, 1);
db.insert(metric, 10, 21.0)?; // Deletion allows a backfill.
db.upsert(metric, 10, 20.5)?;
assert_eq!(db.query(metric).collect()?, [DataPoint::new(10, 20.5)]);

db.mask_exact(&key, 11..20)?; // This interval is empty.
assert_eq!(db.masked_ranges(&key)?, vec![11..20]);
assert!(matches!(db.insert(metric, 15, 22.0),
    Err(TsinkError::RangeMasked { timestamp: 15 })));
db.insert(metric, 20, 21.5)?; // The end is excluded.
# db.close() }
```

A selection matches series with a visible point in its half-open range.
An unrestricted selection covers every visible series and all timestamps.
An empty match creates no mask. A permanent mask follows the exact series
identity, including its labels. It leaves other series alone, even future
series that would satisfy the same matcher. There is no unmask operation.
Masks saved by older versions keep these rules.

`masked_ranges` returns sorted, disjoint half-open intervals, merging
overlap and adjacency. Unknown and unmasked keys yield an empty vector.
Ordinary deletion and expiry never appear. Inspection reads metadata
without registering the key or reserving point-query memory. The caller
owns the returned vector.

Preview with `db.series(&selection)` or use `read_selection` to see
the values too. If matches or values must stay fixed until the edit,
coordinate writers between the two calls.

`replace_range` removes points from every matching series in the range,
even those with no replacement rows. An empty batch acts like `delete`.
Use an explicit range unless you intend to replace the full history of
the selected series. Replacement rows can create new series, but each
row must match the metric, label predicates and range.
`ReplacementOutsideSelection` gives the first mismatched row's zero-based
index.

All rows must pass type and retention checks. Removing the final stored
point releases the series identity and its cardinality slot unless a
permanent mask needs it. A later insert can then start a new value family.
An atomic replacement checks types against existing series before removal.
The return value counts pre-edit matches. The historical field
`tombstones_applied` counts series changed by removal or masking.

Edits pause writers. Disk edits flush buffered writes and rewrite affected
segments, so use a batch for a group of corrections. Allow space for old
and new segments to coexist. A reader that already captured a view can
still read the original data. Keep an independent [backup](recovery.md)
and see [failure handling](durability.md#interpreting-failures).

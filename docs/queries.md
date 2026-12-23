# Working with series

A metric name and a set of labels identify one series. For example,
`temperature` with `room=lab` and `probe=a` is a different series from
`temperature` with just `room=lab`. The order of the labels is irrelevant.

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
| A list of series | `db.read_many(&series, range)` | One result per input series, in order. A missing series has an empty vector. |
| A large result | `db.query(&key.name).labels(&key.labels).iter()?` | A lazy iterator for one series at a time. |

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
    let probes = db.series(&lab)?;
    assert_eq!(probes.len(), 2);
    let readings = db.read_many(&probes, 0..10)?;
    assert_eq!(readings[0].points[0].value_as_f64(), Some(19.5));
    db.close()
}
```

The time range in a selection filters which series qualify. A subsequent
read takes its own range. This lets you find probes active in the last
minute and fetch a full day for just those probes.

## Order and visibility

Ranges include the start and exclude the end. An empty or reversed range
returns `InvalidTimeRange`. With a valid range and no matches, `collect`
returns an empty vector and `latest` returns `None`.

Reads order samples by timestamp and then by stored value. Exact retries
collapse into one point. Distinct values at a timestamp survive, including
both signs of zero and distinct NaN payloads. Floats use `f64::total_cmp`.
Public equality treats the two zeros as equal and also treats NaNs as
equal. Compare bits to check exact preservation. `latest` selects the last
sample in storage order regardless of the order of insertion.

Use `iter` to capture one series and decode its chunks lazily. Each item
is a `Result<DataPoint>`. Writes and deletions after capture leave that
iterator unchanged. Drop it when finished to release segment references.
Use `collect_into` to reuse an output vector across repeated reads.

For a large selection, open one iterator per series. Keep it across batches
to avoid reading earlier points again. Each iterator captures its own
view. Use a [snapshot](recovery.md) for a consistent view across series.

```rust
# fn main() -> tsink::Result<()> {
use tsink::{Database, SeriesSelection};

let db = Database::in_memory()?;
db.insert("speed", 1, 15.0)?;
db.insert("speed", 2, 18.0)?;
let mut total = 0;
for key in db.series(&SeriesSelection::new())? {
    let mut points = db.query(&key.name).labels(&key.labels).range(0..10).iter()?;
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
For example, on `5..30` an interval of 10 produces windows `5..15`,
`15..25` and `25..30`. Both endpoints and intervals use the database's
[timestamp unit](configuration.md). Set an explicit range to align the
windows. Offset and limit apply to the reduced results.

- `First` and `Last` preserve values, including NaNs. Other reductions
  skip NaNs. An all-NaN selection gives zero for `Count` and no point for
  numeric reductions. A selection with no samples gives no point.
- Positive and negative infinity are accepted, ordered and counted.
  Floating-point arithmetic can return infinity or NaN.
- `Min` and `Max` retain the winning sample. `Sum` and `Range` preserve
  integer types and report overflow. Float-valued reductions require a
  lossless conversion of integer inputs.
- For finite samples, `Mean` accumulates the exact sum and rounds once
  after division. Large values of opposite signs can cancel without
  erasing a smaller reading in the same window.
- Variance and standard deviation use the population divisor. Both scale
  the samples during accumulation, so standard deviation can remain finite
  even when the variance overflows. Exact median buffers the window.

See [labeled monitoring](../examples/monitoring.rs) and [integer
prices](../examples/market_data.rs) for complete queries.

## Deletion

`db.delete(&selection)` hides a half-open time range for each matched
series. An unrestricted selection covers every visible series. Preview
the selection with `db.series` and coordinate writers if the set of
matches must stay fixed between calls.

**A deleted range also hides later writes into that range for the same
series.** For age-based cleanup, configure [retention](configuration.md)
instead. Keep an independent [backup](recovery.md) of data you may need
to recover.

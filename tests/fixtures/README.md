# Local format fixtures

The integration tests read these original directories into scratch space.
The empty process lock was omitted. The writer was built on Linux x86-64
from the library sources at each release commit. For the fixture build,
workspace members and development dependencies were left out of the
temporary manifest.

| Version | Revision | Segment generation | Cases |
| --- | --- | --- | --- |
| 0.8.1 | `9daf635` | TSM2 v1 with delta postings | clean and interrupted |
| 0.9.0 | `97bbccf` | TSM2 v2 with pair postings | clean and interrupted |
| 0.10.2 | `848371b` | TSM2 v2 with family tags and compressed indexes | clean, interrupted and deleted |

Run this example against a fresh directory with arguments `clean` and
then `interrupted exit` for each revision. The second call exits after
acknowledgement without running destructors.

```rust
use tsink::{StorageBuilder, Row, DataPoint, Label, Result};
fn main() -> Result<()> {
    let db = StorageBuilder::new().with_data_path(std::env::args().nth(1).unwrap()).build()?;
    db.insert_rows(&[
       Row::new("counter",DataPoint::new(-5,u64::MAX)),
       Row::new("counter",DataPoint::new(0,1u64)),
       Row::with_labels("wind",vec![Label::new("station","north")],DataPoint::new(99,42.5)),
       Row::new("packet",DataPoint::new(7,vec![0,1,2,3u8])),
       Row::new("ok",DataPoint::new(-3,true)),
       Row::new("delta",DataPoint::new(-2,i64::MIN))
    ])?;
    if std::env::args().nth(2).is_some() { std::process::exit(0); }
    db.close()
}
```

For the deletion case on 0.10.2, replace the process exit line with
the following and run with a fresh `deleted` directory.

```rust
db.delete_series(&tsink::SeriesSelection::new()
    .with_metric("counter")
    .with_time_range(-5, 0))?;
```

The tests compare all five series to these inputs, including the signed
and unsigned extremes, verify deletions, append to the upgraded database,
and check the results after reopening. File timestamps and dictionary
order can vary across runs.

These are original local directories created on Linux x86-64 with the
pre-refactor tsink 0.10.2 tree at 277e7449. Only the empty process lock
was omitted. The integration tests always read these fixtures into a
scratch directory. Do not open the originals for writing.

To reproduce, run the following example twice in that checkout against
fresh directories, first with `clean` as the sole argument, then with
`interrupted exit`. The second call exits after the insert returns,
without running destructors.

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

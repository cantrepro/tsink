// Standalone downstream microbenchmark for tsink 1.2.0 and newer. See docs/testing.md.
use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Instant;
use tsink::{DataPoint, Database, Label, Result, Row, SeriesMatcher, SeriesSelection};

struct Count;
static CALLS: AtomicUsize = AtomicUsize::new(0);
static BYTES: AtomicUsize = AtomicUsize::new(0);
#[global_allocator]
static ALLOC: Count = Count;

// SAFETY: delegate every request unchanged to the same system allocator.
// The counters never allocate. Reallocation charges the full new request.
unsafe impl GlobalAlloc for Count {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        CALLS.fetch_add(1, Relaxed);
        BYTES.fetch_add(size, Relaxed);
        unsafe { System.realloc(ptr, layout, size) }
    }
}

fn measure<T>(what: &str, n: usize, run: impl Fn() -> Result<T>) -> Result<()> {
    for _ in 0..50 {
        black_box(run()?);
    }
    let mut samples = Vec::with_capacity(n);
    BYTES.store(0, Relaxed);
    CALLS.store(0, Relaxed);
    for _ in 0..n {
        let start = Instant::now();
        black_box(run()?);
        samples.push(start.elapsed().as_nanos());
    }
    let calls = CALLS.load(Relaxed) / n;
    let bytes = BYTES.load(Relaxed) / n;
    samples.sort_unstable();
    println!(
        "{what},{n},{},{},{calls},{bytes}",
        samples[n / 2],
        samples[n * 95 / 100]
    );
    Ok(())
}

fn main() -> Result<()> {
    let db = Database::in_memory()?;
    // Unix nanoseconds. First half sealed, second half active, no retention.
    for first in [0, 16] {
        for host in 0..128 {
            let labels = vec![Label::new("host", format!("{host:03}"))];
            let rows = (first..first + 16)
                .map(|t| Row::with_labels("load", labels.clone(), DataPoint::new(t, t + host)))
                .collect::<Vec<_>>();
            db.insert_batch(&rows)?;
        }
        if first == 0 {
            db.flush()?;
        }
    }
    let labels = [Label::new("host", "010")];
    let selection = SeriesSelection::new()
        .with_metric("load")
        .with_matcher(SeriesMatcher::regex_match("host", "0[0-3]."))
        .with_range(16..32);
    let keys = db.series(&selection)?;
    assert_eq!(keys.len(), 40);
    assert!(db.series(&selection.clone().with_range(32..33))?.is_empty());
    println!("read,iterations,p50_ns,p95_ns,allocs,bytes");
    measure("exact", 40000, || {
        db.query("load").labels(&labels).range(0..16).collect()
    })?;
    measure("discovery", 2000, || db.series(&selection))?;
    measure("many", 2000, || db.read_many(&keys, 0..16))?;
    measure("two", 2000, || db.read_many(&db.series(&selection)?, 0..16))?;
    assert_eq!(
        db.read_selection(&selection, 0..16)?,
        db.read_many(&keys, 0..16)?
    );
    measure("one", 2000, || db.read_selection(&selection, 0..16))?;
    db.close()?;
    // Also price the fixed cost of an empty retention candidate set.
    measure("open_close", 2000, || Database::in_memory()?.close())
}

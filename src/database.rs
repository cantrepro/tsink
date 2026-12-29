//! Synchronous access to one in-memory store or one database directory.

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use crate::engine::storage_engine::ChunkStorage;
use crate::storage::QueryOptions;
use crate::{
    Aggregation, Config, DataPoint, DeleteSeriesResult, Label, MetricSeries, Result, Row,
    SeriesPoints, SeriesSelection, Value,
};

/// A thread-safe connection to a single database.
///
/// Clones share the write buffers, directory lock and background workers. Calling
/// [`close`](Self::close) on any clone closes them all. The final handle attempts a
/// best-effort shutdown. Close explicitly to receive any errors.
///
/// ```
/// # fn main() -> tsink::Result<()> {
/// let db = tsink::Database::in_memory()?;
/// db.insert("voltage", 10, 3.3)?;
/// let points = db.query("voltage").range(0..20).collect()?;
/// assert_eq!(points[0].value.as_f64(), Some(3.3));
/// db.close()
/// # }
/// ```
#[derive(Clone)]
pub struct Database {
    handle: Arc<Handle>,
}

// Workers borrow the engine by upgrading a Weak<ChunkStorage>. Only user
// handles own this outer Arc so the last caller can synchronously shut down
// and join workers even while a background pass has the engine pinned.
struct Handle {
    storage: Arc<ChunkStorage>,
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.storage.shutdown_on_drop();
    }
}

impl Database {
    pub(crate) fn from_storage(storage: Arc<ChunkStorage>) -> Self {
        Self {
            handle: Arc::new(Handle { storage }),
        }
    }

    /// Open or create an exclusive local database with synchronized writes.
    ///
    /// Use [`Config::open`] to change timestamp precision, retention or durability.
    /// Opening can fail if another handle owns the directory, its format or
    /// timestamp precision is incompatible, or recovery detects damaged files.
    /// Never modify the files behind a running database or a live iterator.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Config::default().open(path)
    }

    /// Create an empty database without files or background workers.
    pub fn in_memory() -> Result<Self> {
        Config::default().in_memory()
    }

    /// Insert a point into the unlabeled series for `metric`.
    ///
    /// At one timestamp, distinct values survive in deterministic value order.
    /// Bit-identical retries collapse. Inserting 100 then 90 gives 90 and 100,
    /// and [`Query::latest`] returns 100. Use [`upsert`](Self::upsert) to correct
    /// the point. Disk corrections pause writers, flush and rewrite affected
    /// segments. Group corrections with [`upsert_batch`](Self::upsert_batch).
    pub fn insert(&self, metric: &str, timestamp: i64, value: impl Into<Value>) -> Result<()> {
        self.insert_batch(&[Row::new(metric, DataPoint::new(timestamp, value))])
    }

    /// Insert a point identified by a metric and an unordered set of labels.
    ///
    /// Duplicate label names and empty names are rejected. Ties follow
    /// [`insert`](Self::insert). Use [`upsert_labeled`](Self::upsert_labeled)
    /// for a correction.
    pub fn insert_labeled(
        &self,
        metric: &str,
        labels: &[Label],
        timestamp: i64,
        value: impl Into<Value>,
    ) -> Result<()> {
        self.insert_batch(&[Row::with_labels(
            metric,
            labels.to_vec(),
            DataPoint::new(timestamp, value),
        )])
    }

    /// Insert a batch as a unit. When logging is enabled, the batch forms
    /// one logical log entry. Validation errors reject the entire batch.
    ///
    /// A [`CommitUncertain`](crate::TsinkError::CommitUncertain) error means the
    /// batch is visible but synchronization failed after publication. Check
    /// the storage device and call [`sync`](Self::sync) before relying on it.
    /// Repeating identical samples does not duplicate points in query results.
    /// Different values at the same timestamp remain distinct. Use
    /// [`upsert_batch`](Self::upsert_batch) to replace them. A permanent mask
    /// rejects the entire batch with [`crate::TsinkError::RangeMasked`].
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// use tsink::{DataPoint, Database, Row};
    /// let db = Database::in_memory()?;
    /// db.insert_batch(&[
    ///     Row::new("packets", DataPoint::new(0, 10_u64)),
    ///     Row::new("packets", DataPoint::new(1, 15_u64)),
    /// ])?;
    /// # Ok(()) }
    /// ```
    pub fn insert_batch(&self, rows: &[Row]) -> Result<()> {
        self.handle.storage.insert_rows(rows)
    }

    /// Start an exact-series query. With no labels, only unlabeled points match.
    pub fn query<'a>(&'a self, metric: &'a str) -> Query<'a> {
        Query {
            db: self,
            metric,
            options: QueryOptions::new(i64::MIN, i64::MAX),
        }
    }

    /// List the identities of live series, optionally restricted by metric, labels or time.
    pub fn series(&self, selection: &SeriesSelection) -> Result<Vec<MetricSeries>> {
        if selection == &SeriesSelection::default() {
            self.handle.storage.list_metrics()
        } else {
            self.handle.storage.select_series(selection)
        }
    }

    /// Read one half-open time range for each supplied series in input order.
    /// All series share a single view and retention cutoff. A missing series
    /// has an empty points vector.
    /// To stream results, call [`Query::iter`] once per series and consume each
    /// iterator before starting the next series.
    pub fn read_many(
        &self,
        series: &[MetricSeries],
        range: Range<i64>,
    ) -> Result<Vec<SeriesPoints>> {
        self.handle
            .storage
            .select_many(series, range.start, range.end)
    }

    /// Discover matching series and read them at one instant, including one
    /// retention cutoff. Returns the order of [`series`](Self::series).
    ///
    /// The selection's range determines membership. Only `range` determines
    /// which points to return for each qualifying key. A key with no points
    /// in `range` has an empty vector. Both ranges require `start < end`.
    pub fn read_selection(
        &self,
        selection: &SeriesSelection,
        range: Range<i64>,
    ) -> Result<Vec<SeriesPoints>> {
        self.handle
            .storage
            .read_selection(selection, range.start, range.end)
    }

    /// Read one consistent view of every series for a metric, sorted by label
    /// set and omitting empty results.
    pub fn read_metric(&self, metric: &str, range: Range<i64>) -> Result<Vec<SeriesPoints>> {
        self.handle
            .storage
            .select_all(metric, range.start, range.end)
    }

    /// Remove existing points selected by metric, labels and a half-open
    /// range. An unrestricted selection covers every visible series.
    /// Later inserts in the same range are visible. For a permanent exclusion
    /// use [`mask`](Self::mask). For an atomic correction use
    /// [`replace_range`](Self::replace_range).
    ///
    /// Edits pause writers and on disk flush pending data and rewrite affected
    /// segments. On [`CommitUncertain`](crate::TsinkError::CommitUncertain), close and
    /// reopen the database to finish recovery before checking the result.
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// use tsink::{Database, SeriesSelection};
    /// let db = Database::in_memory()?;
    /// db.insert("speed", 5, 12.0)?;
    /// let bad = SeriesSelection::new().with_metric("speed").with_range(5..6);
    /// assert_eq!(db.delete(&bad)?.tombstones_applied, 1);
    /// assert!(db.query("speed").latest()?.is_none());
    /// db.insert("speed", 5, 14.0)?;
    /// assert_eq!(db.query("speed").latest()?.unwrap().value_as_f64(), Some(14.0));
    /// # db.close() }
    /// ```
    pub fn delete(&self, selection: &SeriesSelection) -> Result<DeleteSeriesResult> {
        self.handle.storage.edit_rows(Some(selection), &[])
    }

    /// Remove existing points in `range` for just this metric and complete
    /// label set. Label order is irrelevant. An absent label differs from
    /// an empty one. Like [`delete`](Self::delete), this permits backfills.
    pub fn delete_exact(
        &self,
        series: &MetricSeries,
        range: Range<i64>,
    ) -> Result<DeleteSeriesResult> {
        self.replace_exact_range(series, range, &[])
    }

    /// Permanently hide the selected range for each series with a matching
    /// visible point. Future writes into those ranges return
    /// [`crate::TsinkError::RangeMasked`]. Masks do not extend to new series.
    /// This is the exclusion behavior of earlier versions of [`delete`](Self::delete).
    pub fn mask(&self, selection: &SeriesSelection) -> Result<DeleteSeriesResult> {
        self.handle.storage.mask_series(selection)
    }

    /// Permanently exclude a half-open range for this exact key, including
    /// gaps and future timestamps. The key must have a live point anywhere
    /// or a permanent mask, otherwise this returns [`crate::TsinkError::SeriesNotFound`].
    /// Success matches one series. `tombstones_applied` is one if coverage
    /// grew and zero if the whole interval was already excluded.
    pub fn mask_exact(
        &self,
        series: &MetricSeries,
        range: Range<i64>,
    ) -> Result<DeleteSeriesResult> {
        self.handle.storage.mask_exact(series, range)
    }

    /// Inspect permanent exclusions for this exact key, even when all its
    /// points are hidden. The half-open ranges are sorted, with adjacent
    /// and overlapping ranges merged. Unknown and unmasked keys return an
    /// empty vector. Ordinary deletes and retention never create exclusions.
    pub fn masked_ranges(&self, series: &MetricSeries) -> Result<Vec<Range<i64>>> {
        self.handle.storage.masked_ranges(series)
    }

    /// Atomically delete the selected points and insert the replacement rows.
    /// Each row must match the selection, including its half-open range.
    /// Matching new series are allowed. Omitting a range covers all timestamps.
    /// Distinct input values at the same timestamp are preserved as for
    /// [`insert_batch`](Self::insert_batch). See [`delete`](Self::delete) for
    /// the cost and recovery behavior of edits.
    pub fn replace_range(
        &self,
        selection: &SeriesSelection,
        rows: &[Row],
    ) -> Result<DeleteSeriesResult> {
        self.handle.storage.edit_rows(Some(selection), rows)
    }

    /// Atomically replace one exact series' points in a half-open range.
    /// The points all belong to `series`. A missing key can be created.
    /// An empty slice deletes. Distinct values at a timestamp survive.
    /// A masked, out-of-range or incompatible point rejects the entire edit.
    /// See [`replace_range`](Self::replace_range) for cost and recovery.
    pub fn replace_exact_range(
        &self,
        series: &MetricSeries,
        range: Range<i64>,
        points: &[DataPoint],
    ) -> Result<DeleteSeriesResult> {
        self.handle.storage.edit_exact(series, range, points)
    }

    /// Replace every value at this timestamp for an unlabeled series.
    /// Inserts a new point if none exists. See [`upsert_batch`](Self::upsert_batch).
    pub fn upsert(&self, metric: &str, timestamp: i64, value: impl Into<Value>) -> Result<()> {
        self.upsert_batch(&[Row::new(metric, DataPoint::new(timestamp, value))])
    }

    /// Replace every value at this timestamp for an exact label set.
    /// Inserts a new point if none exists. See [`upsert_batch`](Self::upsert_batch).
    pub fn upsert_labeled(
        &self,
        metric: &str,
        labels: &[Label],
        timestamp: i64,
        value: impl Into<Value>,
    ) -> Result<()> {
        self.upsert_batch(&[Row::with_labels(
            metric,
            labels.to_vec(),
            DataPoint::new(timestamp, value),
        )])
    }

    /// Atomically replace all existing values at each supplied series and
    /// timestamp. If a key occurs more than once the last row wins.
    /// Validation covers the entire batch. See [`delete`](Self::delete) for
    /// the cost and recovery behavior of edits.
    pub fn upsert_batch(&self, rows: &[Row]) -> Result<()> {
        self.handle.storage.edit_rows(None, rows).map(|_| ())
    }

    /// Seal all active partition heads, freeing their slots for later writes.
    /// On disk, publish the immutable segments. With retention enabled,
    /// run pending cleanup and retire eligible identities in either store.
    /// This can require a registry checkpoint on disk. Permanent masks
    /// retain their slots and value families.
    pub fn flush(&self) -> Result<()> {
        self.handle.storage.flush()
    }

    /// Synchronize the log and its commit marker. Without a log, flush the
    /// segments. An in-memory database has no persistent state.
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// use std::time::Duration;
    /// use tsink::{Config, Durability};
    /// let directory = tempfile::tempdir()?;
    /// let db = Config::new()
    ///     .with_durability(Durability::Periodic(Duration::from_secs(5)))
    ///     .open(directory.path())?;
    /// db.insert("pulses", 1, 30_u64)?;
    /// db.sync()?;  // Wait for the log before reporting success to the caller.
    /// db.flush()?; // Also publish the points in immutable segments.
    /// db.close()
    /// # }
    /// ```
    pub fn sync(&self) -> Result<()> {
        self.handle.storage.sync()
    }

    /// Capture a self-contained persistent database in a new directory.
    ///
    /// This pauses writers while it synchronizes and copies the database. The
    /// destination must not exist and must be outside the live database.
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// use tsink::Database;
    /// let root = tempfile::tempdir()?;
    /// let db = Database::open(root.path().join("live"))?;
    /// db.insert("rain", 12, 0.5)?;
    /// let backup = root.path().join("backup");
    /// db.snapshot(&backup)?;
    /// db.close()?;
    /// let copy = root.path().join("copy");
    /// Database::restore(&backup, &copy)?;
    /// let restored = Database::open(copy)?;
    /// assert_eq!(restored.query("rain").latest()?.unwrap().timestamp, 12);
    /// restored.close()
    /// # }
    /// ```
    pub fn snapshot(&self, destination: impl AsRef<Path>) -> Result<()> {
        self.handle.storage.snapshot(destination.as_ref())
    }

    /// Copy a local snapshot into a new database directory.
    /// The source must be closed. An existing destination is never replaced.
    /// See [`snapshot`](Self::snapshot) for a complete example.
    pub fn restore(snapshot: impl AsRef<Path>, destination: impl AsRef<Path>) -> Result<()> {
        crate::engine::restore_storage_from_snapshot(snapshot.as_ref(), destination.as_ref())
    }

    /// Get approximate counts and memory usage. A full memory estimate can walk
    /// the registry and chunk indexes. Fields may reflect slightly different instants.
    pub fn stats(&self) -> Stats {
        self.handle.storage.stats()
    }

    /// Stop admitting work, persist buffered points, stop background workers and
    /// release the directory lock. A failed flush or checkpoint leaves the
    /// directory locked so you can fix the problem and retry. A worker panic
    /// reported during the final join leaves the database closed.
    pub fn close(&self) -> Result<()> {
        self.handle.storage.close()
    }
}

/// A read of one metric and exact label set, in ascending timestamp order.
///
/// ```
/// # fn main() -> tsink::Result<()> {
/// use tsink::{Aggregation, Database, Label};
/// let db = Database::in_memory()?;
/// let room = [Label::new("room", "lab")];
/// db.insert_labeled("temperature", &room, -1, 20.0)?;
/// db.insert_labeled("temperature", &room, 0, 22.0)?;
/// let q = db.query("temperature").labels(&room).range(-1..1);
/// assert_eq!(q.clone().latest()?.unwrap().timestamp, 0);
/// assert_eq!(q.aggregate(Aggregation::Mean)?.unwrap().value.as_f64(), Some(21.0));
/// # Ok(()) }
/// ```
#[must_use = "a query runs when collected or reduced"]
#[derive(Clone)]
pub struct Query<'a> {
    db: &'a Database,
    metric: &'a str,
    options: QueryOptions,
}

impl Query<'_> {
    /// Match exactly these labels, in any order.
    pub fn labels(mut self, labels: &[Label]) -> Self {
        self.options.labels = labels.to_vec();
        self
    }

    /// Include `start` and exclude `end`. Empty and reversed ranges return an error.
    pub fn range(mut self, range: Range<i64>) -> Self {
        self.options.start = range.start;
        self.options.end = range.end;
        self
    }

    /// Return at most this many output points or windows.
    pub fn limit(mut self, limit: usize) -> Self {
        self.options.limit = Some(limit);
        self
    }

    /// Skip this many output points or windows before applying the limit.
    /// Skipped points are read on each call. For successive batches, keep a
    /// single [`Self::iter`] and use [`Iterator::by_ref`] with [`Iterator::take`].
    pub fn offset(mut self, offset: usize) -> Self {
        self.options.offset = offset;
        self
    }

    /// Capture this series and lazily decode matching points in timestamp order.
    ///
    /// The iterator holds references to immutable data, without holding any engine
    /// locks. Subsequent writes and deletes do not change the captured results.
    /// Drop it to release old segment mappings. A decoding error ends iteration.
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// let db = tsink::Database::in_memory()?;
    /// db.insert("flow", 1, 7_i64)?;
    /// for point in db.query("flow").range(0..20).iter()? {
    ///     assert_eq!(point?.value.as_i64(), Some(7));
    /// }
    /// # Ok(()) }
    /// ```
    pub fn iter(self) -> Result<impl Iterator<Item = Result<DataPoint>> + Send + use<>> {
        self.db.handle.storage.query_iter(self.metric, self.options)
    }

    /// Read matching points. No matches produce an empty vector.
    pub fn collect(self) -> Result<Vec<DataPoint>> {
        self.db
            .handle
            .storage
            .select_with_options(self.metric, self.options)
    }

    /// Replace the contents of a reusable output buffer, including for
    /// paginated reads. The buffer is empty if the read fails.
    pub fn collect_into(self, out: &mut Vec<DataPoint>) -> Result<()> {
        self.db
            .handle
            .storage
            .collect_into(self.metric, self.options, out)
    }

    /// Read the last point in the range, if any. Ties follow the deterministic
    /// value order of [`collect`](Self::collect). For example, inserting 100
    /// then 90 at one timestamp returns 100 here. Arrival order is not stored.
    pub fn latest(self) -> Result<Option<DataPoint>> {
        self.aggregate(Aggregation::Last)
    }

    /// Reduce the range to one point. Pagination applies to the result.
    pub fn aggregate(mut self, aggregation: Aggregation) -> Result<Option<DataPoint>> {
        self.options.aggregation = Some(aggregation);
        Ok(self.collect()?.pop())
    }

    /// Reduce each nonempty half-open window to a point at its start. The
    /// interval is positive and measured in timestamp units. Windows align
    /// to Unix epoch zero, including before 1970. An explicit lower bound
    /// sets the origin unless it is `i64::MIN` (unbounded).
    /// A window starting below the first valid tick is labeled `i64::MIN + 1`.
    /// The last window can be shorter. Pagination applies to the results.
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// use tsink::{Aggregation, Database, DataPoint};
    /// let db = Database::in_memory()?;
    /// db.insert("watts", 5, 10.0)?;
    /// db.insert("watts", 8, 16.0)?;
    /// db.insert("watts", 25, 8.0)?;
    /// let windows = db.query("watts").range(5..30).downsample(10, Aggregation::Mean)?;
    /// assert_eq!(windows, [DataPoint::new(5, 13.0), DataPoint::new(25, 8.0)]);
    /// # db.close() }
    /// ```
    pub fn downsample(mut self, interval: i64, aggregation: Aggregation) -> Result<Vec<DataPoint>> {
        self.options = self.options.with_downsample(interval, aggregation);
        self.collect()
    }
}

/// A point-in-time estimate of local resources and maintenance progress.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Stats {
    /// Allocated series identities, including those kept for permanent masks or hidden by retention.
    pub series: usize,
    /// Immutable segments currently visible to queries.
    pub segments: usize,
    /// Estimated memory charged to the configured budget, in bytes.
    pub memory_bytes: usize,
    /// Storage growth reserved by in-flight writers. These reservations are
    /// released on publication or rollback and can overlap current allocations.
    pub reserved_write_bytes: usize,
    /// Bytes reserved against the optional shared query budget. Zero if disabled.
    pub query_memory_bytes: usize,
    /// Bytes in active builders and sealed chunks.
    pub buffer_bytes: usize,
    /// Estimated bytes for the series registry, indexes, caches and masks.
    pub index_bytes: usize,
    /// Virtual length of mapped segment files. Zero on Windows, which
    /// reads these files into owned buffers instead.
    pub mapped_bytes: usize,
    /// Segment file buffers charged to the budget on Windows. Zero elsewhere.
    pub owned_segment_bytes: usize,
    /// Current size of log segments in bytes.
    pub wal_bytes: u64,
    /// True when a visible batch still awaits a durable WAL marker.
    pub wal_sync_pending: bool,
    /// Successful compactions since opening this handle.
    pub compactions: u64,
    /// Points older than this timestamp are invisible when retention is enabled.
    pub retention_cutoff: Option<i64>,
    /// Most recently recorded background failure, if any.
    pub background_error: Option<String>,
    /// Most recently recorded maintenance failure, if any.
    pub maintenance_error: Option<String>,
}

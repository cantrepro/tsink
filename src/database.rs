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
    pub fn insert(&self, metric: &str, timestamp: i64, value: impl Into<Value>) -> Result<()> {
        self.insert_batch(&[Row::new(metric, DataPoint::new(timestamp, value))])
    }

    /// Insert a point identified by a metric and an unordered set of labels.
    ///
    /// Duplicate label names and empty names are rejected.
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
    /// Different values at the same timestamp remain distinct.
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
    /// Each series is read independently, so concurrent writes can be visible
    /// between series. A missing series has an empty points vector.
    pub fn read_many(
        &self,
        series: &[MetricSeries],
        range: Range<i64>,
    ) -> Result<Vec<SeriesPoints>> {
        self.handle
            .storage
            .select_many(series, range.start, range.end)
    }

    /// Read every series for one metric, sorted by label set, omitting empty results.
    pub fn read_metric(&self, metric: &str, range: Range<i64>) -> Result<Vec<SeriesPoints>> {
        self.handle
            .storage
            .select_all(metric, range.start, range.end)
            .map(|series| {
                series
                    .into_iter()
                    .map(|(labels, points)| SeriesPoints {
                        series: MetricSeries {
                            name: metric.into(),
                            labels,
                        },
                        points,
                    })
                    .collect()
            })
    }

    /// Read up to `limit` rows, by input series then timestamp. The continuation
    /// offset is valid for the same selection and range. Independent calls see
    /// new writes and deletions. Use a snapshot for repeatable pagination.
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// use tsink::{Database, SeriesSelection};
    /// let db = Database::in_memory()?;
    /// db.insert("speed", 1, 15.0)?;
    /// db.insert("speed", 2, 18.0)?;
    /// let series = db.series(&SeriesSelection::new().with_metric("speed"))?;
    /// let first = db.scan(&series, 1..3, 0, 1)?;
    /// let next = db.scan(&series, 1..3, first.next_row_offset.unwrap(), 1)?;
    /// assert_eq!(next.rows[0].data_point().timestamp, 2);
    /// # db.close() }
    /// ```
    pub fn scan(
        &self,
        series: &[MetricSeries],
        range: Range<i64>,
        offset: u64,
        limit: usize,
    ) -> Result<crate::QueryRowsPage> {
        self.handle.storage.scan_series_rows(
            series,
            range.start,
            range.end,
            crate::storage::QueryRowsScanOptions {
                max_rows: Some(limit),
                row_offset: Some(offset),
            },
        )
    }

    /// Hide matching points with deletion ranges, persisted on disk for local
    /// databases. An unrestricted selection covers every visible series.
    /// Deletions also hide later writes into a deleted range of the same series.
    ///
    /// ```
    /// # fn main() -> tsink::Result<()> {
    /// use tsink::{Database, SeriesSelection};
    /// let db = Database::in_memory()?;
    /// db.insert("speed", 5, 12.0)?;
    /// let bad = SeriesSelection::new().with_metric("speed").with_range(5..6);
    /// assert_eq!(db.delete(&bad)?.tombstones_applied, 1);
    /// assert!(db.query("speed").latest()?.is_none());
    /// # db.close() }
    /// ```
    pub fn delete(&self, selection: &SeriesSelection) -> Result<DeleteSeriesResult> {
        self.handle.storage.delete_series(selection)
    }

    /// Finish pending writes and publish their immutable segments.
    /// An in-memory database has no files to flush.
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

    /// Copy a compatible pre-1.0 database into a new directory and verify its data.
    ///
    /// Stop the old application and keep the source as a backup. Supply its
    /// timestamp precision explicitly because old files do not record this
    /// setting. The original directory is never upgraded in place.
    ///
    /// ```no_run
    /// # fn main() -> tsink::Result<()> {
    /// use tsink::{Config, Database, TimestampPrecision};
    /// let unit = TimestampPrecision::Milliseconds;
    /// Database::migrate("metrics-legacy", "metrics-new", unit)?;
    /// let db = Config::new().with_timestamp_precision(unit).open("metrics-new")?;
    /// println!("Migrated {} series", db.stats().series);
    /// db.close()
    /// # }
    /// ```
    pub fn migrate(
        source: impl AsRef<Path>,
        destination: impl AsRef<Path>,
        precision: crate::TimestampPrecision,
    ) -> Result<()> {
        crate::engine::storage_engine::migrate(source.as_ref(), destination.as_ref(), precision)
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
        if self.options.offset == 0
            && self.options.limit.is_none()
            && self.options.aggregation.is_none()
        {
            self.db.handle.storage.select(
                self.metric,
                &self.options.labels,
                self.options.start,
                self.options.end,
            )
        } else {
            self.db
                .handle
                .storage
                .select_with_options(self.metric, self.options)
        }
    }

    /// Replace the contents of a reusable output buffer.
    pub fn collect_into(self, out: &mut Vec<DataPoint>) -> Result<()> {
        if self.options.offset == 0 && self.options.limit.is_none() {
            self.db.handle.storage.select_into(
                self.metric,
                &self.options.labels,
                self.options.start,
                self.options.end,
                out,
            )
        } else {
            let points = self.collect()?;
            out.clear();
            out.extend(points);
            Ok(())
        }
    }

    /// Read the last point in the range, if any. Ties follow the same
    /// deterministic value order as [`collect`](Self::collect).
    pub fn latest(self) -> Result<Option<DataPoint>> {
        self.aggregate(Aggregation::Last)
    }

    /// Reduce the range to one point. Pagination applies to the result.
    pub fn aggregate(mut self, aggregation: Aggregation) -> Result<Option<DataPoint>> {
        self.options.aggregation = Some(aggregation);
        Ok(self.collect()?.pop())
    }

    /// Reduce each non-empty window to a point at its start. The interval is
    /// positive and measured in timestamp units. Windows start at the query's
    /// lower bound. The final window can be shorter.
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
    /// Number of allocated series identities, including those hidden by retention.
    pub series: usize,
    /// Immutable segments currently visible to queries.
    pub segments: usize,
    /// Estimated memory charged to the configured budget, in bytes.
    pub memory_bytes: usize,
    /// Bytes mapped from segment files. This is virtual size, not resident memory.
    pub mapped_bytes: usize,
    /// Current size of log segments in bytes.
    pub wal_bytes: u64,
    /// Successful compactions since opening this handle.
    pub compactions: u64,
    /// Points older than this timestamp are invisible when retention is enabled.
    pub retention_cutoff: Option<i64>,
    /// Most recently recorded background failure, if any.
    pub background_error: Option<String>,
    /// Most recently recorded maintenance failure, if any.
    pub maintenance_error: Option<String>,
}

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
//! Read options shared by all read APIs (eager and streaming).

use std::collections::HashMap;
use std::str::FromStr;

use strum::IntoEnumIterator;

use crate::config::HudiConfigs;
use crate::config::error::ConfigError;
use crate::config::read::HudiReadConfig;
pub use crate::config::read::QueryType;
use crate::expr::filter::{Filter, from_str_tuples};

const SPARK_QUERY_TYPE: &str = "hoodie.datasource.query.type";

/// Options for all Hudi read APIs (snapshot, time-travel, incremental, etc).
///
/// `filters`, `projection` and `as_of_version` are typed because they don't have a Hudi
/// config equivalent.
/// Every other knob — query type, timestamps, batch size, ad-hoc Hudi configs — is stored
/// in `hudi_options` under its `HudiReadConfig` key. Builder methods like
/// [`Self::with_query_type`], [`Self::with_as_of_timestamp`], [`Self::with_start_timestamp`],
/// [`Self::with_end_timestamp`], and [`Self::with_batch_size`] are convenience wrappers that
/// insert into `hudi_options` under the right key. Typed accessors
/// ([`Self::query_type`], [`Self::as_of_timestamp`], etc.) read from the bag.
///
/// One source of truth: the bag. Builders + accessors are the ergonomic API on top.
///
/// # Example
///
/// ```
/// # fn main() -> hudi_core::error::Result<()> {
/// use hudi_core::table::{QueryType, ReadOptions};
///
/// let options = ReadOptions::new()
///     .with_filters([("city", "=", "san_francisco")])?
///     .with_projection(["id", "name", "city"])
///     .with_batch_size(4096)?;
///
/// // Time-travel snapshot
/// let options = ReadOptions::new().with_as_of_timestamp("20240101000000000");
///
/// // Incremental read between two commits
/// let options = ReadOptions::new()
///     .with_query_type(QueryType::Incremental)
///     .with_start_timestamp("20240101000000000")
///     .with_end_timestamp("20240201000000000");
///
/// // Read-optimized snapshot (skip log files)
/// let options = ReadOptions::new()
///     .with_hudi_option("hoodie.read.use.read_optimized.mode", "true");
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug, Default)]
pub struct ReadOptions {
    /// Column filters, parsed and cardinality-validated at construction.
    /// `field` is any column name (partition or data).
    ///
    /// Filters drive both **pruning** and **row-level filtering**:
    /// - When the field is a **partition column**, the filter prunes whole partitions
    ///   for both snapshot and incremental queries.
    /// - When the field is a **data column** with column statistics (min/max) in the
    ///   metadata table, the filter prunes whole files **for snapshot queries only**.
    ///   Incremental file planning currently does partition pruning only — data-column
    ///   filters apply at the row-level mask but do not prune files.
    /// - All filters are applied as a row-level mask after reading, so callers
    ///   always get only rows that match regardless of the planning path.
    pub filters: Vec<Filter>,

    /// Column names to project (select). If None, all columns are read.
    pub projection: Option<Vec<String>>,

    /// Resolved bag of Hudi configs for this read. Populated by typed builders
    /// (e.g. [`Self::with_query_type`], [`Self::with_start_timestamp`]) and by
    /// [`Self::with_hudi_option`] for any keys that don't have a typed builder.
    /// Keys are `HudiReadConfig` strings (`hoodie.*`).
    pub hudi_options: HashMap<String, String>,

    /// The version a snapshot reads as of; see [`Self::with_as_of_version`].
    pub as_of_version: Option<usize>,
}

impl ReadOptions {
    /// Creates a new ReadOptions with default values.
    pub fn new() -> Self {
        Self::default()
    }

    // ---- typed builders (insert into hudi_options under the right key) ----

    /// Sets the query type. Stored as [`HudiReadConfig::QueryType`].
    pub fn with_query_type(self, query_type: QueryType) -> Self {
        self.with_hudi_option(HudiReadConfig::QueryType.as_ref(), query_type.as_ref())
    }

    /// Sets the as-of timestamp for snapshot/time-travel queries.
    /// Stored as [`HudiReadConfig::AsOfTimestamp`].
    ///
    /// A read fails when the timestamp is older than the latest clean allows,
    /// since the cleaner may have deleted files the snapshot needs. With
    /// `KEEP_LATEST_FILE_VERSIONS` only timestamps before the first active
    /// commit are refused; a later as-of may still miss file versions the
    /// cleaner removed.
    pub fn with_as_of_timestamp<S: AsRef<str>>(mut self, timestamp: S) -> Self {
        self.hudi_options.insert(
            HudiReadConfig::AsOfTimestamp.as_ref().to_string(),
            timestamp.as_ref().to_string(),
        );
        self
    }

    /// Sets the version a snapshot query reads as of.
    ///
    /// Version `n` is the table after its `n`-th completed commit, counting from 0
    /// at the first: every commit, deltacommit and replacecommit, compactions and
    /// clustering included, as
    /// [`Table::get_history`](crate::table::Table::get_history) numbers them.
    ///
    /// On timeline layout 2 (table versions 8 and 9) commits are numbered in the
    /// order they completed, and the read sees exactly the commits up to version
    /// `n`, so a version keeps its number until the table is restored, its
    /// latest commit is rolled back, or its commits are archived. Layout 1
    /// (table version 6) records no completion times: commits are numbered in
    /// requested-time order, the read plans what [`Self::with_as_of_timestamp`]
    /// plans at version `n`'s requested time but is refused in more cases (see
    /// below), and a version at or after the earliest pending instant is
    /// refused, since that instant takes a version below it when it completes.
    /// A pending log compaction is not counted as pending: it completes as a
    /// deltacommit at its requested time, which renumbers the versions after it.
    ///
    /// The read also fails when the table has archived commits, since the count
    /// of commits before the active timeline is then unknown (read as of a
    /// timestamp instead), when `as_of_timestamp` is set too, and when the
    /// cleaner may have removed a file slice it needs, including on layout 2 a
    /// slice from before a commit requested before the version's that
    /// completed after it. A clean that keeps the latest file versions records
    /// no commit to retain, so after one, a version that leaves out a commit
    /// requested before that clean is refused, on either layout, where a read
    /// as of a timestamp is checked only against the first active commit.
    /// Incremental queries ignore it.
    pub fn with_as_of_version(mut self, version: usize) -> Self {
        self.as_of_version = Some(version);
        self
    }

    /// Sets the lower-bound timestamp (exclusive) for incremental queries.
    /// Stored as [`HudiReadConfig::StartTimestamp`].
    pub fn with_start_timestamp<S: AsRef<str>>(mut self, timestamp: S) -> Self {
        self.hudi_options.insert(
            HudiReadConfig::StartTimestamp.as_ref().to_string(),
            timestamp.as_ref().to_string(),
        );
        self
    }

    /// Sets the upper-bound timestamp (inclusive) for incremental queries.
    /// Stored as [`HudiReadConfig::EndTimestamp`].
    pub fn with_end_timestamp<S: AsRef<str>>(mut self, timestamp: S) -> Self {
        self.hudi_options.insert(
            HudiReadConfig::EndTimestamp.as_ref().to_string(),
            timestamp.as_ref().to_string(),
        );
        self
    }

    /// Sets the target batch size (rows per batch).
    /// Stored as [`HudiReadConfig::StreamBatchSize`]. Errors if `size == 0`
    /// — a zero-row batch yields no batches at the parquet stream reader and
    /// is almost certainly a caller mistake.
    pub fn with_batch_size(mut self, size: usize) -> crate::Result<Self> {
        if size == 0 {
            let key = HudiReadConfig::StreamBatchSize.as_ref();
            return Err(ConfigError::InvalidValue(format!("{key} must be > 0, got 0")).into());
        }
        self.hudi_options.insert(
            HudiReadConfig::StreamBatchSize.as_ref().to_string(),
            size.to_string(),
        );
        Ok(self)
    }

    /// Sets column filters from `(field, op, value)` tuples. Parses and
    /// validates operator + cardinality at build time; an unrecognized
    /// operator or empty `IN`/`NOT IN` value list errors here rather than
    /// at read time. Schema-level validation (column existence, value
    /// castability) still happens at read time when the schema is known.
    ///
    /// An `IN`/`NOT IN` value is parsed as [`from_str_tuples`] describes, so its
    /// items are trimmed; set [`Self::filters`] to filters built with
    /// [`Filter::new`] to match values exactly.
    pub fn with_filters<I, S1, S2, S3>(mut self, filters: I) -> crate::Result<Self>
    where
        I: IntoIterator<Item = (S1, S2, S3)>,
        S1: AsRef<str>,
        S2: AsRef<str>,
        S3: AsRef<str>,
    {
        self.filters = from_str_tuples(filters.into_iter().map(|(f, o, v)| {
            (
                f.as_ref().to_string(),
                o.as_ref().to_string(),
                v.as_ref().to_string(),
            )
        }))?;
        Ok(self)
    }

    /// Sets the column projection (which columns to read).
    pub fn with_projection<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.projection = Some(columns.into_iter().map(|s| s.into()).collect());
        self
    }

    /// Sets a single Hudi config that applies to this read only.
    ///
    /// Spark's `hoodie.datasource.read.begin.instanttime` and `end.instanttime` are
    /// stored as the start and end timestamps, and its `hoodie.datasource.query.type`
    /// as the query type. `read_optimized` is a snapshot with read-optimized mode on,
    /// until the query type is set again; the other Spark query types turn that mode off.
    pub fn with_hudi_option<K, V>(mut self, key: K, value: V) -> Self
    where
        K: Into<String>,
        V: Into<String>,
    {
        let (key, value) = (key.into(), value.into());
        let query_type = HudiReadConfig::QueryType.as_ref();
        let read_optimized_mode = HudiReadConfig::UseReadOptimizedMode.as_ref();
        let key = match key.as_str() {
            SPARK_QUERY_TYPE if value.eq_ignore_ascii_case("read_optimized") => {
                self = self.with_query_type(QueryType::Snapshot);
                if matches!(self.is_read_optimized(), Ok(true)) {
                    return self;
                }
                // Keep Spark's key to mark that the mode is on because of it.
                self = self.with_hudi_option(read_optimized_mode, "true");
                SPARK_QUERY_TYPE
            }
            SPARK_QUERY_TYPE => {
                self = self.with_hudi_option(read_optimized_mode, "false");
                query_type
            }
            "hoodie.datasource.read.begin.instanttime" => HudiReadConfig::StartTimestamp.as_ref(),
            "hoodie.datasource.read.end.instanttime" => HudiReadConfig::EndTimestamp.as_ref(),
            other => other,
        };
        if (key == query_type || key == read_optimized_mode)
            && self.hudi_options.remove(SPARK_QUERY_TYPE).is_some()
        {
            self.hudi_options
                .insert(read_optimized_mode.to_string(), "false".to_string());
        }
        self.hudi_options.insert(key.to_string(), value);
        self
    }

    /// Sets a batch of Hudi configs that apply to this read only, as
    /// [`Self::with_hudi_option`] does. In one batch, a `hoodie.read.*` key wins
    /// over the Spark key for the same config.
    pub fn with_hudi_options<I, K, V>(mut self, opts: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let (spark, other): (Vec<_>, Vec<_>) = opts
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .partition(|(k, _): &(String, String)| k.starts_with("hoodie.datasource."));
        for (k, v) in spark.into_iter().chain(other) {
            self = self.with_hudi_option(k, v);
        }
        self
    }

    // ---- typed accessors (read from hudi_options) ----

    /// The query type (defaults to [`QueryType::Snapshot`] when unset). Errors if
    /// the stored string is not a recognized variant.
    pub fn query_type(&self) -> crate::Result<QueryType> {
        match self.hudi_options.get(HudiReadConfig::QueryType.as_ref()) {
            Some(s) => Ok(QueryType::from_str(s)?),
            None => Ok(QueryType::default()),
        }
    }

    /// The as-of timestamp for snapshot/time-travel queries, if set.
    pub fn as_of_timestamp(&self) -> Option<&str> {
        self.hudi_options
            .get(HudiReadConfig::AsOfTimestamp.as_ref())
            .map(|s| s.as_str())
    }

    /// The start timestamp (exclusive) for incremental queries, if set.
    pub fn start_timestamp(&self) -> Option<&str> {
        self.hudi_options
            .get(HudiReadConfig::StartTimestamp.as_ref())
            .map(|s| s.as_str())
    }

    /// The end timestamp (inclusive) for incremental queries, if set.
    pub fn end_timestamp(&self) -> Option<&str> {
        self.hudi_options
            .get(HudiReadConfig::EndTimestamp.as_ref())
            .map(|s| s.as_str())
    }

    /// Return a copy with timestamps irrelevant to the resolved query type stripped.
    ///
    /// Snapshot keeps only `as_of_timestamp` and `as_of_version`; incremental keeps
    /// only `start_timestamp` / `end_timestamp`.
    pub(crate) fn with_sanitized_timestamps(&self) -> Self {
        let mut opts = self.clone();
        match opts.query_type().unwrap_or_default() {
            QueryType::Snapshot => {
                opts.hudi_options
                    .remove(HudiReadConfig::StartTimestamp.as_ref());
                opts.hudi_options
                    .remove(HudiReadConfig::EndTimestamp.as_ref());
            }
            QueryType::Incremental => {
                opts.hudi_options
                    .remove(HudiReadConfig::AsOfTimestamp.as_ref());
                opts.as_of_version = None;
            }
        }
        opts
    }

    /// Whether read-optimized mode is enabled (base files only, skip log merging).
    pub fn is_read_optimized(&self) -> crate::Result<bool> {
        let key = HudiReadConfig::UseReadOptimizedMode.as_ref();
        match self.hudi_options.get(key) {
            Some(s) => {
                let parsed = s
                    .parse::<bool>()
                    .map_err(|e| ConfigError::ParseBool(key.to_string(), s.clone(), e))?;
                Ok(parsed)
            }
            None => Ok(false),
        }
    }

    /// Fill in defaults from the given configs for keys not already set.
    ///
    /// Values already present in this `ReadOptions` take precedence.
    pub fn with_defaults_from(&self, configs: &HudiConfigs) -> crate::Result<Self> {
        let mut resolved = self.clone();
        for key in HudiReadConfig::iter() {
            let key_str = key.key_str();
            if !resolved.hudi_options.contains_key(key_str)
                && let Some(val) = configs.try_get(key)?
            {
                let s: String = val.into();
                resolved.hudi_options.insert(key_str.to_string(), s);
            }
        }
        Ok(resolved)
    }

    /// The target batch size (rows per batch) for streaming reads, if set.
    /// Errors if the stored string is not a valid `usize` or if the value is `0`
    /// (a zero-row batch yields no batches at the parquet stream reader and is
    /// almost certainly a caller mistake).
    pub fn batch_size(&self) -> crate::Result<Option<usize>> {
        let key = HudiReadConfig::StreamBatchSize.as_ref();
        match self.hudi_options.get(key) {
            Some(s) => {
                let parsed = s
                    .parse::<usize>()
                    .map_err(|e| ConfigError::ParseInt(key.to_string(), s.clone(), e))?;
                if parsed == 0 {
                    return Err(
                        ConfigError::InvalidValue(format!("{key} must be > 0, got 0")).into(),
                    );
                }
                Ok(Some(parsed))
            }
            None => Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_with_projection() {
        let options = ReadOptions::new().with_projection(["col1", "col2", "col3"]);

        assert_eq!(
            options.projection,
            Some(vec![
                "col1".to_string(),
                "col2".to_string(),
                "col3".to_string()
            ])
        );
    }

    #[test]
    fn test_with_query_type_round_trip() -> crate::Result<()> {
        let snapshot = ReadOptions::new();
        assert_eq!(snapshot.query_type()?, QueryType::Snapshot);

        let incr = ReadOptions::new().with_query_type(QueryType::Incremental);
        assert_eq!(incr.query_type()?, QueryType::Incremental);
        assert_eq!(
            incr.hudi_options
                .get(HudiReadConfig::QueryType.as_ref())
                .map(String::as_str),
            Some("incremental")
        );
        Ok(())
    }

    #[test]
    fn test_with_timestamps_round_trip() -> crate::Result<()> {
        let opts = ReadOptions::new()
            .with_as_of_timestamp("20240101120000000")
            .with_start_timestamp("20240101000000000")
            .with_end_timestamp("20240201000000000");
        assert_eq!(opts.as_of_timestamp(), Some("20240101120000000"));
        assert_eq!(opts.start_timestamp(), Some("20240101000000000"));
        assert_eq!(opts.end_timestamp(), Some("20240201000000000"));
        Ok(())
    }

    #[test]
    fn test_with_batch_size_round_trip() -> crate::Result<()> {
        let opts = ReadOptions::new();
        assert_eq!(opts.batch_size()?, None);

        let opts = ReadOptions::new().with_batch_size(2048)?;
        assert_eq!(opts.batch_size()?, Some(2048));
        assert_eq!(
            opts.hudi_options
                .get(HudiReadConfig::StreamBatchSize.as_ref())
                .map(String::as_str),
            Some("2048")
        );

        // Builder rejects 0 immediately rather than deferring to read time.
        let err = ReadOptions::new().with_batch_size(0).unwrap_err();
        assert!(err.to_string().contains("must be > 0"));

        // Out-of-band insertion via the bag still surfaces at the accessor.
        let opts = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::StreamBatchSize.as_ref(), "not_a_number");
        let err = opts.batch_size().unwrap_err();
        assert!(err.to_string().contains("not_a_number"));
        Ok(())
    }

    #[test]
    fn test_with_filters_validates_at_build_time() {
        // Bad operator surfaces at build, not at read.
        let err = ReadOptions::new()
            .with_filters([("col", "BAD_OP", "x")])
            .unwrap_err();
        assert!(err.to_string().contains("BAD_OP"));

        // Empty IN value list (after split + trim) errors via cardinality check.
        let err = ReadOptions::new()
            .with_filters([("col", "IN", "")])
            .unwrap_err();
        assert!(err.to_string().contains("at least one value"));
    }

    #[test]
    fn test_with_hudi_options() {
        let options = ReadOptions::new()
            .with_hudi_option("hoodie.read.use.read_optimized.mode", "true")
            .with_hudi_options([("a", "1"), ("b", "2")]);
        assert_eq!(
            options
                .hudi_options
                .get("hoodie.read.use.read_optimized.mode"),
            Some(&"true".to_string())
        );
        assert_eq!(options.hudi_options.get("a"), Some(&"1".to_string()));
        assert_eq!(options.hudi_options.get("b"), Some(&"2".to_string()));
    }

    #[test]
    fn test_is_read_optimized_round_trip() -> crate::Result<()> {
        assert!(!ReadOptions::new().is_read_optimized()?);

        let opts = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");
        assert!(opts.is_read_optimized()?);

        let opts = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "false");
        assert!(!opts.is_read_optimized()?);

        for invalid in ["1", "yes", "on", "TRUE_ISH"] {
            let opts = ReadOptions::new()
                .with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), invalid);
            let err = opts.is_read_optimized().unwrap_err();
            assert!(
                err.to_string().contains(invalid),
                "expected error to mention '{invalid}'"
            );
        }
        Ok(())
    }

    #[test]
    fn test_query_type_from_str_invalid_errors() {
        let opts =
            ReadOptions::new().with_hudi_option(HudiReadConfig::QueryType.as_ref(), "garbage");
        let err = opts.query_type().unwrap_err();
        assert!(err.to_string().contains("garbage"));
    }

    #[test]
    fn test_spark_keys_set_the_configs_they_name() -> crate::Result<()> {
        const QUERY_TYPE: &str = "hoodie.datasource.query.type";
        let options = ReadOptions::new()
            .with_hudi_option(QUERY_TYPE, "incremental")
            .with_hudi_option("hoodie.datasource.read.begin.instanttime", "1")
            .with_hudi_option("hoodie.datasource.read.end.instanttime", "2");
        assert_eq!(options.query_type()?, QueryType::Incremental);
        assert_eq!(options.start_timestamp(), Some("1"));
        assert_eq!(options.end_timestamp(), Some("2"));

        let options = options.with_hudi_option(QUERY_TYPE, "read_optimized");
        assert_eq!(options.query_type()?, QueryType::Snapshot);
        assert!(options.is_read_optimized()?);
        let options = options.with_hudi_option(QUERY_TYPE, "snapshot");
        assert_eq!(options.query_type()?, QueryType::Snapshot);
        assert!(!options.is_read_optimized()?);

        let options = options.with_hudi_option(QUERY_TYPE, "incrementl");
        let error = options.query_type().unwrap_err().to_string();
        assert!(error.contains("incrementl"), "{error}");
        Ok(())
    }

    #[test]
    fn test_hudi_rs_keys_win_over_spark_keys_set_together() {
        let start = HudiReadConfig::StartTimestamp.as_ref();
        let spark_start = "hoodie.datasource.read.begin.instanttime";
        for options in [
            [(start, "1"), (spark_start, "2")],
            [(spark_start, "2"), (start, "1")],
        ] {
            let options = ReadOptions::new().with_hudi_options(options);
            assert_eq!(options.start_timestamp(), Some("1"));
        }

        let read_optimized = HudiReadConfig::UseReadOptimizedMode.as_ref();
        let spark_query_type = "hoodie.datasource.query.type";
        for options in [
            [(read_optimized, "true"), (spark_query_type, "snapshot")],
            [(spark_query_type, "snapshot"), (read_optimized, "true")],
        ] {
            let options = ReadOptions::new().with_hudi_options(options);
            assert!(options.is_read_optimized().unwrap());
        }
    }

    #[test]
    fn test_overriding_the_query_type_turns_off_spark_read_optimized() -> crate::Result<()> {
        let spark = ("hoodie.datasource.query.type", "read_optimized");
        let query_type = (HudiReadConfig::QueryType.as_ref(), "incremental");
        let mode = (HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");

        for options in [
            ReadOptions::new().with_hudi_options([spark, query_type]),
            ReadOptions::new().with_hudi_options([query_type, spark]),
            ReadOptions::new()
                .with_hudi_option(spark.0, spark.1)
                .with_query_type(QueryType::Incremental),
        ] {
            assert_eq!(options.query_type()?, QueryType::Incremental);
            assert!(!options.is_read_optimized()?);
        }

        let options = ReadOptions::new()
            .with_hudi_option(mode.0, mode.1)
            .with_hudi_option(spark.0, spark.1)
            .with_query_type(QueryType::Incremental);
        assert!(options.is_read_optimized()?);

        // Stored as off, so that a table with the mode on does not turn it back on.
        let options = ReadOptions::new()
            .with_hudi_option(spark.0, spark.1)
            .with_query_type(QueryType::Incremental);
        assert_eq!(options.hudi_options[mode.0], "false");

        // The reader sees the mode under its own key, and the options can be passed on.
        let options = ReadOptions::new().with_hudi_option(spark.0, spark.1);
        assert_eq!(options.hudi_options[mode.0], "true");
        let options = ReadOptions::new().with_hudi_options(options.hudi_options);
        assert!(options.is_read_optimized()?);

        let options = ReadOptions::new().with_hudi_options([spark, (mode.0, "false")]);
        assert!(!options.is_read_optimized()?);

        // A mode set by its own key stays on.
        for options in [
            [mode, spark, query_type],
            [query_type, spark, mode],
            [spark, mode, query_type],
        ] {
            let options = ReadOptions::new().with_hudi_options(options);
            assert_eq!(options.query_type()?, QueryType::Incremental);
            assert!(options.is_read_optimized()?);
        }
        Ok(())
    }

    #[test]
    fn test_debug_format() -> crate::Result<()> {
        let options = ReadOptions::new()
            .with_filters([("city", "=", "sf")])?
            .with_projection(["id"])
            .with_batch_size(1000)?;

        let debug_str = format!("{options:?}");
        assert!(debug_str.contains("ReadOptions"));
        assert!(debug_str.contains("filters"));
        assert!(debug_str.contains("projection"));
        assert!(debug_str.contains("hudi_options"));
        Ok(())
    }
}

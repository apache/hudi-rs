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

use arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, GenericListArray, OffsetSizeTrait, make_array,
};
use arrow::compute::{cast, concat_batches};
use arrow::datatypes::TimestampNanosecondType;
use arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef, TimeUnit};
use arrow::error::ArrowError;
use arrow::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use arrow::pyarrow::{FromPyArrow, IntoPyArrow, Table as ArrowTable, ToPyArrow};
use arrow::record_batch::{RecordBatch, RecordBatchOptions, RecordBatchReader};
use futures::StreamExt;
use futures::stream::BoxStream;
use std::collections::{BTreeMap, HashMap};
use std::convert::From;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicPtr, Ordering};
use tokio::runtime::Runtime;
use tokio::sync::Mutex;

use crate::write_handle_internal::HudiWriteStatus;

#[cfg(feature = "datafusion")]
use datafusion::error::DataFusionError;

use hudi::config::plan::HudiPlanConfig;
use hudi::config::read::HudiReadConfig;
use hudi::config::table::{HudiTableConfig, TableTypeValue};
use hudi::error::Result as HudiResult;
use hudi::error::{CoreError, WriteConflictReason};
use hudi::expr::ExprOperator;
use hudi::expr::filter::Filter;
use hudi::file_group::file_slice::FileSlice;
use hudi::file_group::log_file::BlockMetadataKey;
use hudi::file_group::log_file::summary::LogBlockSummary;
use hudi::file_group::reader::FileGroupReader;
use hudi::metadata::clean::CleanerPlan;
use hudi::storage::error::StorageError;
use hudi::storage::util::{absolute_base_uri, join_path_segments, parse_uri};
use hudi::table::builder::TableBuilder;
use hudi::table::{CleanResult, ClusteringResult, CompactionResult};
use hudi::table::{QueryType, ReadOptions, Table};
use hudi::timeline::Timeline;
use hudi::timeline::instant::Instant;
use hudi::write::clustering::plan_clustering;
use hudi::write::{CommitOptions, StartCommitOptions, WriteOperationType};
use hudi::{HoodieKey, UpsertOptions, WriteResult};
use pyo3::exceptions::PyException;
use pyo3::exceptions::{
    PyAttributeError, PyNotImplementedError, PyRuntimeError, PyTypeError, PyValueError,
};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyCapsule, PyDict, PyList, PyString, PyTuple};
use pyo3::{PyErr, PyResult, Python, create_exception, intern, pyclass, pyfunction, pymethods};
use std::error::Error;

type RecordBatchBoxStream = BoxStream<'static, HudiResult<RecordBatch>>;

create_exception!(
    hudi._internal,
    HudiCoreError,
    PyException,
    "Raised for errors from the Hudi core library.\n\
     \n\
     The failures callers most often handle raise a subclass, so ``except HudiCoreError``\n\
     catches every one of them. Errors raised through DataFusion keep this base class."
);
create_exception!(
    hudi._internal,
    HudiTableNotFoundError,
    HudiCoreError,
    "No Hudi table exists at the base URI: it has neither ``.hoodie/hoodie.properties``\n\
     nor its backup."
);
create_exception!(
    hudi._internal,
    HudiSchemaMismatchError,
    HudiCoreError,
    "A schema error, most often data, a filter or a projection that does not match the\n\
     table's schema, such as an append or upsert whose columns differ from the table's or\n\
     a filter on a column the table lacks. A table schema or stored data that cannot be\n\
     interpreted raises it too."
);
create_exception!(
    hudi._internal,
    HudiUnsupportedError,
    HudiCoreError,
    "The table, config or operation is valid Hudi but not supported here, such as an\n\
     upsert with ``update_columns`` on a merge-on-read table, or an incremental read whose\n\
     window reaches archived commits."
);
create_exception!(
    hudi._internal,
    HudiWriteConflictError,
    HudiCoreError,
    "Another writer's action conflicts with this write, so it stopped before committing.\n\
     It changed no rows; a pending instant may remain for rollback.\n\
     \n\
     Another writer may have started the same instant, or a failed write left an instant\n\
     file behind; or another writer completed, rolled back or changed what this write\n\
     depends on. Make sure no other writer is running on the table before retrying. Table\n\
     creation writes the metadata table's first instants under fixed names, so a conflict\n\
     there comes from files a failed creation left behind, and every retry fails the same\n\
     way until they are removed.\n\
     \n\
     ``reason`` says whether the write's instant is still the caller's.\n\
     ``\"instant_lost\"``: another writer started, completed or rolled back the instant,\n\
     may roll it back, or is writing to the table, or a pending rollback targets it, so\n\
     do not recommit it: finish a pending rollback with ``rollback`` and write again\n\
     under a new instant.\n\
     ``\"conflicting_write\"``: the instant is still the caller's, but another\n\
     writer's commit changed a file group it writes or the table's schema, so roll it\n\
     back and write again against the table's current state, or give up."
);
create_exception!(
    hudi._internal,
    HudiInvalidConfigError,
    HudiCoreError,
    "A config value cannot be parsed or is not one the config accepts, or a user option\n\
     conflicts with the table's ``hoodie.properties``."
);
create_exception!(
    hudi._internal,
    HudiStorageError,
    HudiCoreError,
    "A storage operation failed, such as denied access or a network error. A data file\n\
     that fails to open or decode during a read raises :class:`HudiCoreError` instead."
);

fn convert_to_py_err<I>(err: I) -> PyErr
where
    I: Error,
{
    HudiCoreError::new_err(err.to_string())
}

/// Raises the [`HudiCoreError`] subclass for the kind of failure `err` is.
///
/// [`StorageError`] also carries Arrow, Parquet and column errors from decoding a file,
/// and an object a conditional write found already present; those are not storage
/// failures and keep the base class. So does `Creation`: it reports an HFile or Lance
/// file that failed to open or decode, whatever the cause, and a base URI or storage
/// option no object store can be built from.
#[cfg(not(tarpaulin_include))]
fn core_error_to_py_err(err: CoreError) -> PyErr {
    let message = err.to_string();
    match py_error_class(&err) {
        PyErrorClass::TableNotFound => HudiTableNotFoundError::new_err(message),
        PyErrorClass::SchemaMismatch => HudiSchemaMismatchError::new_err(message),
        PyErrorClass::Unsupported => HudiUnsupportedError::new_err(message),
        PyErrorClass::WriteConflict(reason) => write_conflict_error(message, reason),
        PyErrorClass::InvalidConfig => HudiInvalidConfigError::new_err(message),
        PyErrorClass::Storage => HudiStorageError::new_err(message),
        PyErrorClass::Core => HudiCoreError::new_err(message),
    }
}

/// A [`HudiWriteConflictError`] whose `reason` attribute names `reason`.
#[cfg(not(tarpaulin_include))]
fn write_conflict_error(message: String, reason: WriteConflictReason) -> PyErr {
    let err = HudiWriteConflictError::new_err(message);
    Python::attach(|py| {
        match err
            .value(py)
            .setattr(intern!(py, "reason"), reason.as_str())
        {
            Ok(()) => err,
            Err(failed) => failed,
        }
    })
}

/// The Python exception class for a [`CoreError`], one variant per class.
#[derive(Debug, PartialEq)]
enum PyErrorClass {
    TableNotFound,
    SchemaMismatch,
    Unsupported,
    WriteConflict(WriteConflictReason),
    InvalidConfig,
    Storage,
    Core,
}

fn py_error_class(err: &CoreError) -> PyErrorClass {
    match err {
        CoreError::TableNotFound(_) => PyErrorClass::TableNotFound,
        CoreError::Schema(_) => PyErrorClass::SchemaMismatch,
        CoreError::Unsupported(_) => PyErrorClass::Unsupported,
        CoreError::WriteConflict { reason, .. } => PyErrorClass::WriteConflict(*reason),
        CoreError::Config(_) => PyErrorClass::InvalidConfig,
        CoreError::Storage(
            StorageError::ObjectStoreError(_)
            | StorageError::ObjectStorePathError(_)
            | StorageError::ReaderError(_),
        ) => PyErrorClass::Storage,
        _ => PyErrorClass::Core,
    }
}

#[derive(thiserror::Error, Debug)]
#[allow(clippy::large_enum_variant)]
pub enum PythonError {
    #[error("Error in Hudi core: {0}")]
    HudiCore(#[from] CoreError),
    #[cfg(feature = "datafusion")]
    #[error("Error in Datafusion core: {0}")]
    DataFusionCore(#[from] DataFusionError),
}

#[cfg(not(tarpaulin_include))]
impl From<PythonError> for PyErr {
    fn from(err: PythonError) -> PyErr {
        match err {
            PythonError::HudiCore(err) => core_error_to_py_err(err),
            #[cfg(feature = "datafusion")]
            PythonError::DataFusionCore(err) => convert_to_py_err(err),
        }
    }
}

/// Emits a `DeprecationWarning` attributed to the caller of the deprecated API.
fn warn_deprecated(py: Python, message: &std::ffi::CStr) -> PyResult<()> {
    let category = py.get_type::<pyo3::exceptions::PyDeprecationWarning>();
    PyErr::warn(py, &category, message, 1)
}

/// Selects the read semantic on :class:`HudiReadOptions`.
#[cfg(not(tarpaulin_include))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[pyclass(eq, from_py_object)]
pub struct HudiQueryType {
    inner: QueryType,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiQueryType {
    #[classattr]
    #[pyo3(name = "Snapshot")]
    fn snapshot() -> Self {
        QueryType::Snapshot.into()
    }

    #[classattr]
    #[pyo3(name = "Incremental")]
    fn incremental() -> Self {
        QueryType::Incremental.into()
    }

    fn __repr__(&self) -> String {
        format!("HudiQueryType.{}", self.name())
    }

    /// The member name, ``"Snapshot"`` or ``"Incremental"``.
    #[getter]
    fn name(&self) -> String {
        format!("{:?}", self.inner)
    }

    /// The config value stored under ``hoodie.read.query.type``, ``"snapshot"`` or ``"incremental"``.
    #[getter]
    fn value(&self) -> String {
        self.inner.as_ref().to_string()
    }
}

/// Options for all Hudi read APIs (snapshot, time-travel, incremental, eager and streaming).
///
/// Mirrors the Rust ``ReadOptions`` struct shape: three stored attributes,
/// ``filters``, ``projection`` and ``hudi_options``, plus the version set with
/// ``with_as_of_version`` and read back with ``as_of_version()``. All other knobs
/// (query type, timestamps, batch size) are set via the chainable ``with_*``
/// builders, which insert into ``hudi_options`` under the matching
/// ``HudiReadConfig`` key. Typed accessors (``query_type()``, ``as_of_timestamp()``,
/// etc.) read back from the bag.
///
/// Attributes:
///     filters (List[Tuple[str, str, Union[str, List[str]]]]): Column filters as ``(field, op, value)``
///         tuples. ``IN`` and ``NOT IN`` values are returned as a list, also when set as a string.
///     projection (Optional[List[str]]): Column names to read. If None, all columns are read.
///     hudi_options (Dict[str, str]): Per-read Hudi configs (``hoodie.*``).
#[cfg(not(tarpaulin_include))]
#[derive(Clone, Debug, Default)]
#[pyclass(from_py_object)]
pub struct HudiReadOptions {
    inner: ReadOptions,
}

impl From<QueryType> for HudiQueryType {
    fn from(inner: QueryType) -> Self {
        Self { inner }
    }
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiReadOptions {
    /// Construct read options. Only `filters`, `projection` and `hudi_options`
    /// are accepted directly. All other knobs (`query_type`, timestamps, the
    /// version, `batch_size`) are set via the chainable `with_*` builders,
    /// matching the Rust API.
    ///
    /// `filters` are parsed and cardinality-validated here; an unrecognized
    /// operator or empty `IN`/`NOT IN` value list raises immediately.
    #[new]
    #[pyo3(signature = (filters=None, projection=None, hudi_options=None))]
    fn new(
        filters: Option<Vec<(String, String, OneOrMany)>>,
        projection: Option<Vec<String>>,
        hudi_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let mut inner = ReadOptions::new().with_hudi_options(hudi_options.unwrap_or_default());
        inner.filters = to_filters(filters.unwrap_or_default())?;
        if let Some(projection) = projection {
            inner = inner.with_projection(projection);
        }
        Ok(Self { inner })
    }

    fn __repr__(&self) -> String {
        let version = self
            .inner
            .as_of_version
            .map_or_else(String::new, |v| format!(", as_of_version={v}"));
        format!(
            "HudiReadOptions(filters={:?}, projection={:?}, hudi_options={:?}{version})",
            self.filters(),
            self.inner.projection,
            self.inner.hudi_options,
        )
    }

    #[getter]
    fn filters(&self) -> Vec<(String, String, OneOrMany)> {
        self.inner
            .filters
            .iter()
            .map(|f| {
                let value = if f.operator.is_multi_value() {
                    OneOrMany::Many(f.values.clone())
                } else {
                    OneOrMany::One(f.values.first().cloned().unwrap_or_default())
                };
                (f.field.clone(), f.operator.to_string(), value)
            })
            .collect()
    }

    #[getter]
    fn projection(&self) -> Option<Vec<String>> {
        self.inner.projection.clone()
    }

    #[getter]
    fn hudi_options(&self) -> HashMap<String, String> {
        self.inner.hudi_options.clone()
    }

    // ---- typed builders (return a new instance for chaining) ----

    /// Set the query type. Stored under ``hoodie.read.query.type``; defaults to snapshot when unset.
    fn with_query_type(&self, query_type: &HudiQueryType) -> Self {
        Self {
            inner: self.inner.clone().with_query_type(query_type.inner),
        }
    }

    /// Set the timestamp for a snapshot (time-travel) read. Stored under
    /// ``hoodie.read.as.of.timestamp``; a snapshot read without it reads the latest commit.
    ///
    /// The value is parsed when the read runs, not here. Accepted formats are the Hudi
    /// timeline format (``yyyyMMddHHmmssSSS`` or ``yyyyMMddHHmmss``), epoch time in seconds,
    /// milliseconds, microseconds or nanoseconds, and RFC 3339 (``2024-03-15T14:25:30Z``).
    /// Epoch and RFC 3339 values are converted to the table's timeline timezone
    /// (``hoodie.table.timeline.timezone``).
    ///
    /// A read fails when the timestamp is older than the latest clean allows, since the
    /// cleaner may have deleted files the snapshot needs. With ``KEEP_LATEST_FILE_VERSIONS``
    /// only timestamps before the first active commit are refused; a later as-of may still
    /// miss file versions the cleaner removed.
    fn with_as_of_timestamp(&self, timestamp: &str) -> Self {
        Self {
            inner: self.inner.clone().with_as_of_timestamp(timestamp),
        }
    }

    /// Set the version a snapshot (time-travel) read reads as of.
    ///
    /// Version ``n`` is the table after its ``n``-th completed commit, counting from 0 at
    /// the first. Every commit counts, compactions and clustering included, as
    /// :meth:`HudiTable.get_history` numbers them; each entry there carries its ``version``.
    /// From table version 8, commits are numbered in the order they completed and the read
    /// sees exactly the commits up to version ``n``, so a version keeps its number and its
    /// rows until the table is restored, its latest commit is rolled back, or it is
    /// archived. On table version 6, which records no completion times, commits are
    /// numbered in requested order and the read plans what :meth:`with_as_of_timestamp`
    /// plans at the version's ``requested_time``, though it is refused in more cases; a
    /// pending log compaction is not counted as pending there, and renumbers the versions
    /// after it when it completes. The cleaner limits it as it limits a read as of a
    /// timestamp; from table version 8 the read is also refused when the cleaner may have
    /// removed the files from before a commit that was requested before the version's
    /// commit and completed after it. After a clean that keeps the latest file versions,
    /// which records no commit to retain, a version that leaves out a commit requested
    /// before that clean is refused on any table version, where a read as of a timestamp
    /// is checked only against the first active commit.
    ///
    /// The read raises ``HudiCoreError`` when the version does not exist, when
    /// ``as_of_timestamp`` is also set, when the table has archived commits (by default
    /// once it has more than 30), since the commits before the active timeline then cannot
    /// be counted, or, on table version 6, when the version's commit was requested after
    /// an instant that is still pending; read as of a timestamp instead. Incremental
    /// queries ignore it.
    fn with_as_of_version(&self, version: usize) -> Self {
        Self {
            inner: self.inner.clone().with_as_of_version(version),
        }
    }

    /// Set the exclusive start of an incremental read window. Stored under
    /// ``hoodie.read.start.timestamp``; when unset, the window has no lower bound.
    ///
    /// On table version 8 and later this bounds each commit's completion time, so pass
    /// :attr:`HudiWriteResult.completion_time` rather than its ``requested_time`` to read
    /// the commits after a given write. On earlier table versions it bounds the requested
    /// time. Accepts the same formats as :meth:`with_as_of_timestamp`.
    ///
    /// Archived commits are not read, so on a table with archived commits a window that
    /// starts before the active timeline, or has no start, raises
    /// :class:`HudiUnsupportedError` naming where the active timeline begins. On table
    /// version 8 and later, a window starting there reads the active commits, but a window
    /// starting there or later is refused when an archived commit that wrote rows completed
    /// inside it (an archived compaction, clean or rollback does not count).
    /// As in Java, the lookup assumes that no instant runs for more than about a day, so
    /// one that ran for longer may be missed without an error. To read the
    /// whole table, take a snapshot read and start the next incremental read at the
    /// :meth:`HudiTimeline.get_latest_completion_time` of the same handle's timeline.
    fn with_start_timestamp(&self, timestamp: &str) -> Self {
        Self {
            inner: self.inner.clone().with_start_timestamp(timestamp),
        }
    }

    /// Set the inclusive end of an incremental read window. Stored under
    /// ``hoodie.read.end.timestamp``; when unset, the window covers everything committed
    /// so far.
    ///
    /// Bounds the same timestamp as :meth:`with_start_timestamp` and accepts the same
    /// formats as :meth:`with_as_of_timestamp`.
    fn with_end_timestamp(&self, timestamp: &str) -> Self {
        Self {
            inner: self.inner.clone().with_end_timestamp(timestamp),
        }
    }

    /// Target rows per batch for streaming reads. Raises ``HudiCoreError`` if ``size == 0``.
    fn with_batch_size(&self, size: usize) -> PyResult<Self> {
        Ok(Self {
            inner: self
                .inner
                .clone()
                .with_batch_size(size)
                .map_err(PythonError::from)?,
        })
    }

    /// Set column filters as ``(field, op, value)`` tuples. Parses and cardinality-validates
    /// immediately; an unrecognized operator or empty ``IN`` / ``NOT IN`` value list raises
    /// ``HudiCoreError``.
    ///
    /// For ``IN`` and ``NOT IN``, each item of a list or tuple ``value`` is matched exactly:
    /// ``("id", "IN", [" a", "c,d"])`` matches the keys ``" a"`` and ``"c,d"``. The items must
    /// be ``str``; any other item raises ``TypeError``. A string ``value`` is split on commas
    /// and each item is trimmed of surrounding whitespace; ``\,`` is a literal comma and ``\\``
    /// a literal backslash. Other operators take a string ``value``; a list raises
    /// ``HudiCoreError``.
    fn with_filters(&self, filters: Vec<(String, String, OneOrMany)>) -> PyResult<Self> {
        let mut inner = self.inner.clone();
        inner.filters = to_filters(filters)?;
        Ok(Self { inner })
    }

    /// Set the column names to read, replacing any previous projection.
    fn with_projection(&self, columns: Vec<String>) -> Self {
        Self {
            inner: self.inner.clone().with_projection(columns),
        }
    }

    /// Set one Hudi config (``hoodie.*``) for this read only, replacing any existing value for ``key``.
    fn with_hudi_option(&self, key: &str, value: &str) -> Self {
        Self {
            inner: self.inner.clone().with_hudi_option(key, value),
        }
    }

    /// Set several Hudi configs (``hoodie.*``) for this read only. Keys already set and not in ``opts`` are kept.
    fn with_hudi_options(&self, opts: HashMap<String, String>) -> Self {
        Self {
            inner: self.inner.clone().with_hudi_options(opts),
        }
    }

    // ---- typed accessors (read from hudi_options) ----

    /// The query type, ``HudiQueryType.Snapshot`` if unset. Raises ``HudiCoreError`` if the stored value is not a recognized query type. Raises ``HudiUnsupportedError`` if the options hold ``hoodie.datasource.query.type``, ``hoodie.datasource.read.begin.instanttime`` or ``hoodie.datasource.read.end.instanttime``.
    fn query_type(&self) -> PyResult<HudiQueryType> {
        self.inner
            .query_type()
            .map(HudiQueryType::from)
            .map_err(PythonError::from)
            .map_err(PyErr::from)
    }

    /// The snapshot (time-travel) timestamp as stored, or ``None`` if unset.
    fn as_of_timestamp(&self) -> Option<String> {
        self.inner.as_of_timestamp().map(String::from)
    }

    /// The snapshot (time-travel) version, or ``None`` if unset.
    fn as_of_version(&self) -> Option<usize> {
        self.inner.as_of_version
    }

    /// The exclusive start of the incremental window as stored, or ``None`` if unset.
    fn start_timestamp(&self) -> Option<String> {
        self.inner.start_timestamp().map(String::from)
    }

    /// The inclusive end of the incremental window as stored, or ``None`` if unset.
    fn end_timestamp(&self) -> Option<String> {
        self.inner.end_timestamp().map(String::from)
    }

    /// Target batch size for streaming reads, or ``None`` if unset. Raises ``HudiCoreError`` if the stored value is malformed.
    fn batch_size(&self) -> PyResult<Option<usize>> {
        self.inner
            .batch_size()
            .map_err(PythonError::from)
            .map_err(PyErr::from)
    }
}

/// Filters from `(field, op, value)` tuples. A list value is matched exactly by `IN` /
/// `NOT IN`, without the string form's splitting and trimming.
#[cfg(not(tarpaulin_include))]
fn to_filters(filters: Vec<(String, String, OneOrMany)>) -> PyResult<Vec<Filter>> {
    to_core_filters(filters).map_err(|e| PythonError::from(e).into())
}

fn to_core_filters(filters: Vec<(String, String, OneOrMany)>) -> HudiResult<Vec<Filter>> {
    filters
        .into_iter()
        .map(|(field, op, value)| match value {
            OneOrMany::One(value) => {
                Filter::try_from((field.as_str(), op.as_str(), value.as_str()))
            }
            OneOrMany::Many(values) => ExprOperator::from_str(&op).and_then(|op| {
                if !op.is_multi_value() {
                    return Err(CoreError::Schema(format!(
                        "Operator {op} takes a single string value for field '{field}', \
                         not a list; only IN and NOT IN take a list"
                    )));
                }
                Filter::new(field, op, values)
            }),
        })
        .collect()
}

impl HudiReadOptions {
    fn to_inner(&self) -> ReadOptions {
        self.inner.clone()
    }
}

/// A stream of record batches yielded one at a time.
///
/// Iterating consumes the stream. The stream is single-use.
#[cfg(not(tarpaulin_include))]
#[pyclass]
pub struct HudiRecordBatchStream {
    inner: Arc<Mutex<RecordBatchBoxStream>>,
    /// The schema the read declares up front, when the stream comes from a table.
    schema: Option<SchemaRef>,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiRecordBatchStream {
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __next__(slf: PyRef<'_, Self>, py: Python) -> PyResult<Option<Py<PyAny>>> {
        let stream = slf.inner.clone();
        let result = py.detach(|| next_batch(&stream));

        match result {
            Some(Ok(batch)) => Ok(Some(batch.to_pyarrow(py)?.unbind())),
            Some(Err(e)) => Err(PythonError::from(e).into()),
            None => Ok(None),
        }
    }

    /// Export the rest of the stream as an Arrow C stream (the Arrow PyCapsule interface),
    /// so ``pyarrow.RecordBatchReader.from_stream``, ``duckdb.from_arrow`` and
    /// ``polars.from_arrow`` consume it without copying.
    ///
    /// A stream from :meth:`HudiTable.read_stream` declares
    /// :meth:`HudiTable.get_read_schema` of its options, also when no row matches. A stream
    /// from :class:`HudiFileGroupReader` reads its first batch here to learn the schema and
    /// keeps that batch on the stream; it has no columns when it has no batch.
    /// Exporting consumes the stream like iterating does. A ``requested_schema`` is applied
    /// with pyarrow's casts; a pyarrow too old to cast to it exports the declared schema,
    /// which the capsule protocol allows.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let stream = self.inner.clone();
        let schema = match &self.schema {
            Some(schema) => schema.clone(),
            None => py
                .detach(|| peek_schema(&stream))
                .map_err(|e| PyErr::from(PythonError::from(e)))?,
        };
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(StreamReader { stream, schema });
        let Some(requested) = requested_schema else {
            return export_stream(py, reader);
        };
        // pyarrow's reader casts to the requested schema. The request is best effort in
        // the capsule protocol, so a pyarrow too old to cast exports the declared schema.
        let exported = reader.into_pyarrow(py)?;
        match exported.call_method1(intern!(py, "__arrow_c_stream__"), (requested,)) {
            Ok(capsule) if capsule.is_instance_of::<PyCapsule>() => Ok(capsule),
            Err(e)
                if !e.is_instance_of::<PyNotImplementedError>(py)
                    && !e.is_instance_of::<PyAttributeError>(py) =>
            {
                Err(e)
            }
            _ => export_stream(
                py,
                Box::new(ArrowArrayStreamReader::from_pyarrow_bound(&exported)?),
            ),
        }
    }
}

impl HudiRecordBatchStream {
    fn from_stream(stream: RecordBatchBoxStream, schema: Option<SchemaRef>) -> Self {
        Self {
            // Fused: an Arrow stream consumer may ask for a batch after the end.
            inner: Arc::new(Mutex::new(Box::pin(stream.fuse()))),
            schema,
        }
    }
}

/// Pulls the next batch on the binding's runtime from whichever thread asks.
///
/// An Arrow stream consumer calls in from its own threads, which may belong to
/// another Tokio runtime where blocking on this one would panic across the C
/// boundary, so the pull runs as a task and this thread only waits for it.
fn next_batch(stream: &Arc<Mutex<RecordBatchBoxStream>>) -> Option<HudiResult<RecordBatch>> {
    let stream = stream.clone();
    run_on_runtime(async move { stream.lock().await.next().await }).unwrap_or_else(|e| Some(Err(e)))
}

/// The schema of a file group reader's stream, which it has only once its first
/// batch is read. The batch goes back on the stream, so an export dropped after
/// reading only its schema loses no rows. A stream without batches has no columns.
fn peek_schema(stream: &Arc<Mutex<RecordBatchBoxStream>>) -> HudiResult<SchemaRef> {
    let stream = stream.clone();
    try_on_runtime(async move {
        let mut stream = stream.lock().await;
        match stream.next().await {
            None => Ok(Arc::new(Schema::empty())),
            Some(Err(e)) => Err(e),
            Some(Ok(batch)) => {
                let schema = batch.schema();
                let rest = std::mem::replace(&mut *stream, Box::pin(futures::stream::empty()));
                *stream = Box::pin(futures::stream::iter([Ok(batch)]).chain(rest));
                Ok(schema)
            }
        }
    })
}

/// Runs `future` as a task on the binding's runtime and waits for it.
///
/// A read's future is deep enough to overflow a small stack if polled on the
/// calling thread, and a caller may be a scan thread of another library: DuckDB
/// starts a dataset's read on one with 512 KiB of stack on macOS. Such a thread may
/// also belong to another Tokio runtime, where blocking on this one would panic.
fn run_on_runtime<F>(future: F) -> HudiResult<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    futures::executor::block_on(rt().spawn(future))
        .map_err(|e| CoreError::ReadFileSliceError(format!("the read task failed: {e}")))
}

/// [`run_on_runtime`] for a future that returns a Hudi result itself.
fn try_on_runtime<F, T>(future: F) -> HudiResult<T>
where
    F: std::future::Future<Output = HudiResult<T>> + Send + 'static,
    T: Send + 'static,
{
    run_on_runtime(future)?
}

#[cfg(not(tarpaulin_include))]
fn export_stream<'py>(
    py: Python<'py>,
    reader: Box<dyn RecordBatchReader + Send>,
) -> PyResult<Bound<'py, PyAny>> {
    let stream = FFI_ArrowArrayStream::new(reader);
    Ok(PyCapsule::new_with_value(py, stream, c"arrow_array_stream")?.into_any())
}

/// The Arrow C stream a [`HudiRecordBatchStream`] exports.
struct StreamReader {
    stream: Arc<Mutex<RecordBatchBoxStream>>,
    schema: SchemaRef,
}

impl Iterator for StreamReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        let batch = next_batch(&self.stream)?.map_err(|e| ArrowError::ExternalError(Box::new(e)));
        Some(batch.and_then(|batch| conform_batch(batch, &self.schema)))
    }
}

impl RecordBatchReader for StreamReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Relabels `batch` with `schema`, which a consumer of an Arrow stream or table
/// trusts for every batch. Fails rather than exporting a column whose name or type
/// differs.
fn conform_batch(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch, ArrowError> {
    if batch.schema_ref() == schema {
        return Ok(batch);
    }
    let names = |fields: &arrow::datatypes::Fields| -> Vec<String> {
        fields.iter().map(|field| field.name().clone()).collect()
    };
    let (returned, declared) = (names(batch.schema_ref().fields()), names(schema.fields()));
    if returned != declared {
        return Err(ArrowError::SchemaError(format!(
            "the read returned columns {returned:?}, not the read schema's {declared:?}"
        )));
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(schema.clone(), batch.columns().to_vec(), &options)
}

/// The reader that handles all read operations against a file group.
///
/// Attributes:
///     base_uri (str): The base URI of the file group's residing table.
///     options (Optional[Dict[str, str]]): Additional options for the reader.
#[cfg(not(tarpaulin_include))]
#[derive(Clone, Debug)]
#[pyclass(from_py_object)]
pub struct HudiFileGroupReader {
    inner: FileGroupReader,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiFileGroupReader {
    #[new]
    #[pyo3(signature = (base_uri, options=None))]
    fn new_with_options(
        py: Python,
        base_uri: &str,
        options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let inner = py.detach(|| {
            rt().block_on(FileGroupReader::new_with_options(
                base_uri,
                options.unwrap_or_default(),
            ))
            .map_err(PythonError::from)
        })?;
        Ok(HudiFileGroupReader { inner })
    }

    /// Read the data from the given file slice (base + log files merged).
    #[pyo3(signature = (file_slice, options=None))]
    fn read_file_slice(
        &self,
        file_slice: &HudiFileSlice,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> PyResult<Py<PyAny>> {
        let read_options = options.unwrap_or_default().to_inner();
        let file_slice = file_slice.to_file_slice().map_err(PythonError::from)?;
        py.detach(|| {
            rt().block_on(self.inner.read_file_slice(&file_slice, &read_options))
                .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }

    /// Read a file slice from a base file path and a list of log file paths.
    ///
    /// An empty ``base_file_path`` merges the log files alone. From table version 8,
    /// pass :meth:`HudiFileSlice.log_files_relative_paths` to leave out the log files
    /// of a commit that never completed.
    #[pyo3(signature = (base_file_path, log_file_paths, options=None))]
    fn read_file_slice_from_paths(
        &self,
        base_file_path: &str,
        log_file_paths: Vec<String>,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> PyResult<Py<PyAny>> {
        let read_options = options.unwrap_or_default().to_inner();
        py.detach(|| {
            rt().block_on(self.inner.read_file_slice_from_paths(
                base_file_path,
                log_file_paths,
                &read_options,
            ))
            .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }

    /// Reads a file slice as a stream of record batches.
    ///
    /// For COW tables or read-optimized mode, this yields batches as they are read
    /// without loading all data into memory. For MOR slices with log files, file
    /// group reader version 2 (the default) yields merged chunks incrementally;
    /// version 1 falls back to a single merged batch.
    #[pyo3(signature = (file_slice, options=None))]
    fn read_file_slice_stream(
        &self,
        file_slice: &HudiFileSlice,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> PyResult<HudiRecordBatchStream> {
        let read_options = options.unwrap_or_default().to_inner();
        let file_slice = file_slice.to_file_slice().map_err(PythonError::from)?;
        let stream = py.detach(|| {
            rt().block_on(
                self.inner
                    .read_file_slice_stream(&file_slice, &read_options),
            )
            .map_err(PythonError::from)
        })?;
        Ok(HudiRecordBatchStream::from_stream(stream, None))
    }

    /// Reads a file slice from explicit paths as a stream of record batches.
    #[pyo3(signature = (base_file_path, log_file_paths, options=None))]
    fn read_file_slice_from_paths_stream(
        &self,
        base_file_path: &str,
        log_file_paths: Vec<String>,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> PyResult<HudiRecordBatchStream> {
        let read_options = options.unwrap_or_default().to_inner();
        let stream = py.detach(|| {
            rt().block_on(self.inner.read_file_slice_from_paths_stream(
                base_file_path,
                log_file_paths,
                &read_options,
            ))
            .map_err(PythonError::from)
        })?;
        Ok(HudiRecordBatchStream::from_stream(stream, None))
    }

    /// Describe the blocks of one log file, without decoding its data records.
    ///
    /// Every block is returned, in file order, including corrupt blocks, rollback
    /// blocks, and blocks written by a commit that did not complete.
    ///
    /// Parameters:
    ///     log_file_path (str): The path of the log file, relative to the table's base
    ///         path, such as one of :meth:`HudiFileSlice.log_files_relative_paths`.
    ///
    /// Returns:
    ///     List[HudiLogBlock]: The blocks of the file.
    ///
    /// Raises:
    ///     HudiCoreError: If the file cannot be read, or a block that is not corrupt cannot
    ///         be parsed.
    fn read_log_blocks(&self, log_file_path: &str, py: Python) -> PyResult<Vec<HudiLogBlock>> {
        let blocks = py.detach(|| {
            rt().block_on(self.inner.read_log_blocks(log_file_path))
                .map_err(PythonError::from)
        })?;
        Ok(blocks.into_iter().map(HudiLogBlock::from).collect())
    }

    /// Whether this reader targets a metadata table (base path ends with ``.hoodie/metadata``).
    #[getter]
    fn is_metadata_table(&self) -> bool {
        self.inner.is_metadata_table()
    }
}

/// One block of a log file, as returned by :meth:`HudiFileGroupReader.read_log_blocks`.
///
/// Attributes:
///     block_type (str): The kind of block: ``AVRO_DATA_BLOCK``, ``PARQUET_DATA_BLOCK``,
///         ``HFILE_DATA_BLOCK``, ``CDC_DATA_BLOCK``, ``DELETE_BLOCK``, ``COMMAND_BLOCK`` (a
///         rollback), or ``CORRUPT_BLOCK``.
///     instant_time (Optional[str]): The instant that wrote the block. ``None`` when the header
///         does not record one, as for a corrupt block.
///     target_instant_time (Optional[str]): The instant a rollback block rolls back.
///     record_count (Optional[int]): The records a block declares: rows of a data block,
///         deleted keys of a delete block, and 0 for a command block. Data blocks are
///         not decoded to count them; a delete block is. ``None`` for a corrupt block, and for a block whose content
///         is in a version that cannot be counted, such as the delete blocks of Hudi 0.13 and
///         earlier.
///     header (Dict[str, str]): The block's header, keyed by the names Hudi's Java
///         ``HeaderMetadataType`` uses, such as ``INSTANT_TIME`` and ``SCHEMA``.
///     footer (Dict[str, str]): The block's footer.
///     offset (int): Byte offset in the log file where the block starts.
///     size (int): Bytes from the start of the block to the next one or the end of the file.
#[cfg(not(tarpaulin_include))]
#[derive(Clone, Debug)]
#[pyclass(from_py_object, get_all)]
pub struct HudiLogBlock {
    block_type: String,
    instant_time: Option<String>,
    target_instant_time: Option<String>,
    record_count: Option<u64>,
    header: HashMap<String, String>,
    footer: HashMap<String, String>,
    offset: u64,
    size: u64,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiLogBlock {
    fn __repr__(&self) -> String {
        let or_none = |value: Option<String>| value.unwrap_or_else(|| "None".to_string());
        format!(
            "HudiLogBlock(block_type={}, instant_time={}, record_count={}, offset={}, size={})",
            self.block_type,
            or_none(self.instant_time.clone()),
            or_none(self.record_count.map(|count| count.to_string())),
            self.offset,
            self.size,
        )
    }
}

#[cfg(not(tarpaulin_include))]
impl From<LogBlockSummary> for HudiLogBlock {
    fn from(block: LogBlockSummary) -> Self {
        let named = |metadata: HashMap<BlockMetadataKey, String>| {
            metadata
                .into_iter()
                .map(|(key, value)| (key.java_name().to_string(), value))
                .collect()
        };
        HudiLogBlock {
            block_type: block.block_type.java_name().to_string(),
            instant_time: block.instant_time().map(String::from),
            target_instant_time: block.target_instant_time().map(String::from),
            record_count: block.record_count,
            header: named(block.header),
            footer: named(block.footer),
            offset: block.offset,
            size: block.size,
        }
    }
}

/// Represents a file slice in a Hudi table. A file slice includes information about the base file,
/// the partition it belongs to, and associated metadata.
///
/// Attributes:
///     file_id (str): The id of the file group this file slice belongs to.
///     partition_path (str): The path of the partition containing this file slice.
///     base_instant_time (str): The base instant time of this file slice, the instant that
///         created it.
///     base_file_name (str): The name of the base file, or an empty string when the slice has none.
///     base_file_size (int): The on-disk size of the base file in bytes.
///     base_file_byte_size (int): The in-memory size of the base file in bytes. It is estimated
///         from ``base_file_size`` when the plan does not read the file's footer (see
///         :meth:`HudiTable.get_file_slices`), and 0 when the slice has no base file or
///         nothing is known about the file.
///     log_file_names (List[str]): The names of the ordered log files.
///     log_file_sizes (List[int]): On-disk sizes of the log files, parallel to ``log_file_names``.
///     num_records (int): The number of records in the base file; rows that are only in log
///         files are not counted. It is estimated from ``base_file_size`` when the plan does
///         not read the file's footer (see :meth:`HudiTable.get_file_slices`), and 0 when the
///         slice has no base file or nothing is known about the file.
#[cfg(not(tarpaulin_include))]
#[derive(Clone, Debug)]
#[pyclass(from_py_object)]
pub struct HudiFileSlice {
    #[pyo3(get)]
    file_id: String,
    #[pyo3(get)]
    partition_path: String,
    #[pyo3(get)]
    base_instant_time: String,
    #[pyo3(get)]
    base_file_name: String,
    #[pyo3(get)]
    base_file_size: u64,
    #[pyo3(get)]
    base_file_byte_size: i64,
    #[pyo3(get)]
    log_file_names: Vec<String>,
    #[pyo3(get)]
    log_file_sizes: Vec<u64>,
    #[pyo3(get)]
    num_records: i64,
    column_stats: Option<hudi::statistics::StatisticsContainer>,
}

#[cfg(not(tarpaulin_include))]
impl HudiFileSlice {
    fn to_file_slice(&self) -> HudiResult<FileSlice> {
        FileSlice::from_file_names(
            &self.partition_path,
            &self.base_file_name,
            &self.log_file_names,
        )
    }
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiFileSlice {
    /// Deprecated alias of :attr:`base_instant_time`.
    ///
    /// .. deprecated:: 0.8.0
    ///     Use :attr:`base_instant_time` instead.
    #[getter]
    fn creation_instant_time(&self, py: Python) -> PyResult<String> {
        warn_deprecated(
            py,
            c"HudiFileSlice.creation_instant_time is deprecated; use base_instant_time",
        )?;
        Ok(self.base_instant_time.clone())
    }

    /// Returns the relative path of the base file for this file slice.
    ///
    /// Returns:
    ///     str: The relative path of the base file, or an empty string when the
    ///         slice has no base file.
    fn base_file_relative_path(&self) -> String {
        if self.base_file_name.is_empty() {
            return String::new();
        }
        join_path_segments(&self.partition_path, &self.base_file_name)
    }
    /// Total on-disk size (base + log files) in bytes.
    ///
    /// Use for I/O cost estimation and split sizing. For estimated in-memory
    /// size and record count for query planning, use
    /// :meth:`HudiTable.compute_table_stats` instead.
    fn total_size_bytes(&self) -> u64 {
        self.base_file_size + self.log_file_sizes.iter().sum::<u64>()
    }

    /// True if this slice has at least one log file.
    fn has_log_files(&self) -> bool {
        !self.log_file_names.is_empty()
    }

    /// Column statistics (min, max) from the base file Parquet footer.
    ///
    /// Returns a dict mapping column names to ``(min_array, max_array)``
    /// tuples, where each is a single-element PyArrow array or ``None``.
    /// Only populated when data-column filters trigger footer-based
    /// pruning on COW tables or MOR read-optimized mode.
    fn base_file_column_stats(&self, py: Python) -> PyResult<Option<Py<PyAny>>> {
        use pyo3::types::PyDict;

        let Some(stats) = &self.column_stats else {
            return Ok(None);
        };
        let dict = PyDict::new(py);
        for (name, col_stats) in &stats.columns {
            let min_val = col_stats
                .min_value
                .as_ref()
                .map(|arr| arr.to_data().to_pyarrow(py).map(|b| b.unbind()))
                .transpose()?;
            let max_val = col_stats
                .max_value
                .as_ref()
                .map(|arr| arr.to_data().to_pyarrow(py).map(|b| b.unbind()))
                .transpose()?;
            dict.set_item(name, (min_val, max_val))?;
        }
        Ok(Some(dict.into()))
    }

    /// Returns the relative paths of the log files for this file slice.
    ///
    /// Returns:
    ///     List[str]: A list of relative paths of the log files.
    fn log_files_relative_paths(&self) -> Vec<String> {
        self.log_file_names
            .iter()
            .map(|name| join_path_segments(&self.partition_path, name))
            .collect()
    }
}

#[cfg(not(tarpaulin_include))]
impl From<&FileSlice> for HudiFileSlice {
    fn from(f: &FileSlice) -> Self {
        let file_id = f.file_id().to_string();
        let partition_path = f.partition_path.to_string();
        let base_instant_time = f.base_instant_time().to_string();
        // A slice with no base file reports an empty name and zero sizes rather
        // than changing the shape of what Python already receives.
        let base_file_name = f
            .base_file
            .as_ref()
            .map(|b| b.file_name())
            .unwrap_or_default();
        let file_metadata = f
            .base_file
            .as_ref()
            .and_then(|b| b.file_metadata.clone())
            .unwrap_or_default();
        let base_file_size = file_metadata.size;
        let base_file_byte_size = file_metadata.byte_size;
        let log_file_names = f.log_files.iter().map(|l| l.file_name()).collect();
        let log_file_sizes = f
            .log_files
            .iter()
            .map(|lf| lf.file_metadata.as_ref().map(|m| m.size).unwrap_or(0))
            .collect();
        let num_records = file_metadata.num_records;
        let column_stats = f.base_file_column_stats.clone();
        HudiFileSlice {
            file_id,
            partition_path,
            base_instant_time,
            base_file_name,
            base_file_size,
            base_file_byte_size,
            log_file_names,
            log_file_sizes,
            num_records,
            column_stats,
        }
    }
}

/// An action on a table's timeline at one point in time, as returned by :class:`HudiTimeline`.
#[cfg(not(tarpaulin_include))]
#[derive(Clone, Debug)]
#[pyclass(from_py_object)]
pub struct HudiInstant {
    inner: Instant,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiInstant {
    /// The instant time, i.e. when the action was requested, in the Hudi timeline format
    /// (``yyyyMMddHHmmssSSS`` or ``yyyyMMddHHmmss``).
    ///
    /// Returns:
    ///     str: The requested time of the instant.
    #[getter]
    pub fn requested_time(&self) -> String {
        self.inner.requested_time.to_string()
    }

    /// When the action completed, in the Hudi timeline format.
    ///
    /// On table version 8 and later, pass it to :meth:`HudiReadOptions.with_start_timestamp`
    /// to read the commits that completed after this one.
    ///
    /// Returns:
    ///     Optional[str]: The completion time, or ``None`` when the instant is not completed or
    ///         the table's timeline records no completion times (table version 6).
    #[getter]
    pub fn completion_time(&self) -> Option<String> {
        self.inner.completion_time.clone()
    }

    /// Deprecated alias of :attr:`requested_time`.
    ///
    /// .. deprecated:: 0.8.0
    ///     Use :attr:`requested_time` instead.
    ///
    /// Returns:
    ///     str: The requested time of the instant.
    #[getter]
    pub fn timestamp(&self, py: Python) -> PyResult<String> {
        warn_deprecated(
            py,
            c"HudiInstant.timestamp is deprecated; use requested_time",
        )?;
        Ok(self.requested_time())
    }

    /// The timeline action of the instant.
    ///
    /// Returns:
    ///     str: ``"commit"``, ``"deltacommit"`` or ``"replacecommit"``.
    #[getter]
    pub fn action(&self) -> String {
        self.inner.action.as_ref().to_string()
    }

    /// The state of the instant.
    ///
    /// Returns:
    ///     str: ``"requested"``, ``"inflight"``, or an empty string for a completed instant.
    ///         Instants returned by :class:`HudiTimeline` are all completed.
    #[getter]
    pub fn state(&self) -> String {
        self.inner.state.as_ref().to_string()
    }

    /// The requested time (:attr:`requested_time`) as milliseconds since the Unix epoch, reading
    /// it in the table's timeline timezone (``hoodie.table.timeline.timezone``, local when unset).
    ///
    /// Returns:
    ///     int: Milliseconds since the Unix epoch.
    #[getter]
    pub fn epoch_millis(&self) -> i64 {
        self.inner.epoch_millis
    }

    /// Deprecated alias of :attr:`epoch_millis`.
    ///
    /// .. deprecated:: 0.8.0
    ///     Use :attr:`epoch_millis` instead.
    ///
    /// Returns:
    ///     int: Milliseconds since the Unix epoch.
    #[getter]
    pub fn epoch_mills(&self, py: Python) -> PyResult<i64> {
        warn_deprecated(
            py,
            c"HudiInstant.epoch_mills is deprecated; use epoch_millis",
        )?;
        Ok(self.epoch_millis())
    }
}

impl From<&Instant> for HudiInstant {
    fn from(i: &Instant) -> Self {
        HudiInstant {
            inner: i.to_owned(),
        }
    }
}

/// Represents a Hudi table and provides methods to interact with it.
///
/// A ``HudiTable`` must not be shared across threads while a write is running:
/// each write method takes exclusive access to the instance, so a concurrent
/// call on it raises ``RuntimeError``. Use one instance per thread.
///
/// A child process started with ``fork`` can keep using a ``HudiTable`` the parent
/// opened on local storage. On cloud storage, open the table again in the child, and
/// register DataFusion table providers again there. Fork only while no hudi call or
/// record batch stream is in progress and no background compaction is running: a
/// background compaction started in the parent never completes in the child, so
/// :meth:`await_compaction` there does not return, and writes to that table there
/// do not start a background compaction either.
///
/// Attributes:
///     base_uri (str): The base URI of the Hudi table.
///     options (Optional[Dict[str, str]]): Additional options for table operations.
#[cfg(not(tarpaulin_include))]
#[pyclass]
pub struct HudiTable {
    inner: Table,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiTable {
    #[new]
    #[pyo3(signature = (base_uri, options=None))]
    fn new_with_options(
        py: Python,
        base_uri: &str,
        options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let inner: Table = py.detach(|| {
            rt().block_on(Table::new_with_options(
                base_uri,
                options.unwrap_or_default(),
            ))
            .map_err(PythonError::from)
        })?;
        Ok(HudiTable { inner })
    }

    /// Get hudi options for table.
    ///
    /// Returns:
    ///     Dict[str, str]: A dictionary of hudi options.
    fn hudi_options(&self) -> HashMap<String, String> {
        self.inner.hudi_options()
    }

    /// Get storage options set for table instance.
    ///
    /// Returns:
    ///     Dict[str, str]: A dictionary of storage options.
    fn storage_options(&self) -> HashMap<String, String> {
        self.inner.storage_options()
    }

    /// Get table name.
    ///
    /// Returns:
    ///     str: The name of the table.
    #[getter]
    fn table_name(&self) -> String {
        self.inner.table_name()
    }

    /// Get table type.
    ///
    /// Returns:
    ///     str: The type of the table.
    #[getter]
    fn table_type(&self) -> String {
        self.inner.table_type()
    }

    /// Get whether the table is an MOR table.
    ///
    /// Returns:
    ///     bool: True if the table is a MOR table, False otherwise.
    #[getter]
    fn is_mor(&self) -> bool {
        self.inner.is_mor()
    }

    /// Get timezone.
    ///
    /// Returns:
    ///     str: The timezone of the table's instant times (``hoodie.table.timeline.timezone``),
    ///         ``utc`` or ``local``; ``local`` when the table does not set it.
    #[getter]
    fn timezone(&self) -> String {
        self.inner.timezone()
    }

    /// Returns the Avro schema of the Hudi table, without meta fields.
    ///
    /// Returns:
    ///     str: The Avro schema of the table.
    fn get_schema_in_avro_str(&self, py: Python) -> PyResult<String> {
        py.detach(|| {
            let avro_schema = rt()
                .block_on(self.inner.get_schema_in_avro_str())
                .map_err(PythonError::from)?;
            Ok(avro_schema)
        })
    }

    /// Returns the Avro schema of the Hudi table, with meta fields prepended.
    ///
    /// Returns:
    ///     str: The Avro schema of the table.
    fn get_schema_in_avro_str_with_meta_fields(&self, py: Python) -> PyResult<String> {
        py.detach(|| {
            let avro_schema = rt()
                .block_on(self.inner.get_schema_in_avro_str_with_meta_fields())
                .map_err(PythonError::from)?;
            Ok(avro_schema)
        })
    }

    /// Returns the schema of the Hudi table, without meta fields.
    ///
    /// A Variant column is a struct of binary ``metadata`` and ``value``
    /// fields whose field metadata names the ``arrow.parquet.variant``
    /// extension type; reads return the encoded bytes undecoded.
    ///
    /// Returns:
    ///     pyarrow.Schema: The schema of the table.
    fn get_schema(&self, py: Python) -> PyResult<Py<PyAny>> {
        py.detach(|| {
            rt().block_on(self.inner.get_schema())
                .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }

    /// Returns the schema of the Hudi table, with meta fields prepended.
    ///
    /// Returns:
    ///     pyarrow.Schema: The schema of the table.
    fn get_schema_with_meta_fields(&self, py: Python) -> PyResult<Py<PyAny>> {
        py.detach(|| {
            rt().block_on(self.inner.get_schema_with_meta_fields())
                .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }

    /// Returns the partition schema of the Hudi table.
    ///
    /// Returns:
    ///     pyarrow.Schema: The schema used for partitioning the table.
    fn get_partition_schema(&self, py: Python) -> PyResult<Py<PyAny>> {
        py.detach(|| {
            rt().block_on(self.inner.get_partition_schema())
                .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }

    /// Returns the timeline of the Hudi table.
    fn get_timeline(&self, py: Python) -> HudiTimeline {
        py.detach(|| {
            let timeline = self.inner.get_timeline();
            HudiTimeline::from(timeline)
        })
    }

    /// The table's completed commits, newest version first, at most ``limit`` of them.
    ///
    /// Every commit, deltacommit and replacecommit on the active timeline is listed,
    /// compactions and clustering included, with totals over its commit metadata. Each
    /// entry is a dict with these keys:
    ///
    /// - ``version`` (Optional[int]): what :meth:`HudiReadOptions.with_as_of_version` takes
    ///   to read the table as of this commit; 0 is the first commit. ``None`` when the
    ///   table has archived commits, so versions cannot be counted, or, on table version
    ///   6, when the commit was requested after an instant that is still pending.
    /// - ``requested_time`` (str): the commit's instant time; ``with_as_of_timestamp``
    ///   reads as of it.
    /// - ``completion_time`` (Optional[str]): when it completed; ``None`` on tables whose
    ///   timeline records no completion times (before table version 8).
    /// - ``action`` (str): ``commit``, ``deltacommit`` or ``replacecommit``.
    /// - ``operation_type`` (Optional[str]): as Hudi records it, such as ``INSERT``,
    ///   ``UPSERT``, ``DELETE``, ``COMPACT`` or ``INSERT_OVERWRITE``.
    /// - ``num_writes``, ``num_inserts``, ``num_updates``, ``num_deletes`` (int): rows
    ///   written, inserted, updated and deleted, from the write stats.
    /// - ``files_added`` (int): files written for new file groups.
    /// - ``files_updated`` (int): files written onto existing file groups.
    /// - ``file_groups_replaced`` (int): file groups a replacecommit replaced.
    /// - ``bytes_written`` (int): bytes written.
    ///
    /// ``pyarrow.Table.from_pylist(table.get_history())`` turns it into a table.
    /// Commits archived out of the active timeline are not listed.
    #[pyo3(signature = (limit=None))]
    fn get_history<'py>(
        &self,
        limit: Option<usize>,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, PyList>> {
        let entries = py.detach(|| {
            rt().block_on(self.inner.get_history(limit))
                .map_err(PythonError::from)
        })?;
        let dicts = entries
            .into_iter()
            .map(|entry| {
                let dict = PyDict::new(py);
                dict.set_item("version", entry.version)?;
                dict.set_item("requested_time", entry.requested_time)?;
                dict.set_item("completion_time", entry.completion_time)?;
                dict.set_item("action", entry.action)?;
                dict.set_item("operation_type", entry.operation_type)?;
                dict.set_item("num_writes", entry.num_writes)?;
                dict.set_item("num_inserts", entry.num_inserts)?;
                dict.set_item("num_updates", entry.num_updates)?;
                dict.set_item("num_deletes", entry.num_deletes)?;
                dict.set_item("files_added", entry.files_added)?;
                dict.set_item("files_updated", entry.files_updated)?;
                dict.set_item("file_groups_replaced", entry.file_groups_replaced)?;
                dict.set_item("bytes_written", entry.bytes_written)?;
                Ok(dict)
            })
            .collect::<PyResult<Vec<_>>>()?;
        PyList::new(py, dicts)
    }

    /// Get the file slices the read targets, dispatching on ``options.query_type``.
    ///
    /// - Snapshot: slices visible at ``options.as_of_timestamp`` (defaults to the
    ///   latest commit). ``options.filters`` drive partition pruning; file-level
    ///   stats pruning applies only for COW tables or MOR read-optimized mode.
    ///   With the record-level index, ``=`` or ``IN`` filters on the record key
    ///   keep only the file groups the index names (latest snapshot only, not in
    ///   read-optimized mode).
    ///   When footer stats are loaded for pruning, exact ``num_records``,
    ///   ``byte_size``, and column stats are attached to the returned slices.
    /// - Incremental: slices changed in ``(options.start_timestamp,
    ///   options.end_timestamp]``. ``options.filters`` drive partition pruning only.
    /// - When ``UseReadOptimizedMode`` is enabled (via options or table config),
    ///   log files are stripped from all returned slices.
    #[pyo3(signature = (options=None))]
    fn get_file_slices(
        &self,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> PyResult<Vec<HudiFileSlice>> {
        let read_options = options.unwrap_or_default().to_inner();
        py.detach(|| {
            let file_slices = rt()
                .block_on(self.inner.get_file_slices(&read_options))
                .map_err(PythonError::from)?;
            Ok(file_slices.iter().map(HudiFileSlice::from).collect())
        })
    }

    /// Create a :class:`HudiFileGroupReader` using the table's Hudi configs.
    ///
    /// ``read_options.hudi_options`` override table-level Hudi configs
    /// (last-writer-wins). ``extra_storage_overrides`` override table-level
    /// storage options (cloud credentials, endpoints, etc).
    ///
    /// Timestamps are resolved automatically (e.g. ``AsOfTimestamp`` →
    /// ``EndTimestamp``), so callers can pass the same options used for
    /// :meth:`get_file_slices`.
    #[pyo3(signature = (read_options=None, extra_storage_overrides=None))]
    fn create_file_group_reader_with_options(
        &self,
        read_options: Option<HudiReadOptions>,
        extra_storage_overrides: Option<HashMap<String, String>>,
        py: Python,
    ) -> PyResult<HudiFileGroupReader> {
        let read_options = read_options.map(|o| o.to_inner());
        // Resolving the table's data schema reads the timeline, so this blocks;
        // release the GIL for it like the other I/O-bound methods here.
        let fg_reader = py.detach(|| {
            rt().block_on(self.inner.create_file_group_reader_with_options(
                read_options.as_ref(),
                extra_storage_overrides.unwrap_or_default(),
            ))
            .map_err(PythonError::from)
        })?;
        Ok(HudiFileGroupReader { inner: fg_reader })
    }

    /// Read records, dispatching on ``options.query_type``.
    ///
    /// A read that matches no rows returns an empty list; :meth:`to_pyarrow_table`
    /// returns a table with the read's schema instead.
    #[pyo3(signature = (options=None))]
    fn read(&self, options: Option<HudiReadOptions>, py: Python) -> PyResult<Py<PyAny>> {
        let read_options = options.unwrap_or_default().to_inner();
        py.detach(|| {
            rt().block_on(self.inner.read(&read_options))
                .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }

    /// Get the base URL of the Hudi table.
    #[getter]
    fn base_url(&self) -> String {
        self.inner.base_url().to_string()
    }

    /// Compute estimated (rows, bytes) for snapshot queries.
    ///
    /// Returns snapshot stats derived from the metadata table (MDT).
    /// Returns ``None`` when the MDT is not enabled, statistics cannot
    /// be computed, or the query type is incremental.
    #[pyo3(signature = (options=None))]
    fn compute_table_stats(
        &self,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> Option<(u64, u64)> {
        let read_options = options.map(|o| o.to_inner());
        py.detach(|| rt().block_on(self.inner.compute_table_stats(read_options.as_ref())))
    }

    /// Streaming read; dispatches on ``options.query_type``. Incremental streaming
    /// is not yet supported and raises ``HudiCoreError``.
    #[pyo3(signature = (options=None))]
    fn read_stream(
        &self,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> PyResult<HudiRecordBatchStream> {
        let read_options = options.unwrap_or_default().to_inner();
        let table = self.inner.clone();
        let (stream, schema) = py.detach(|| {
            try_on_runtime(async move {
                let stream = table.read_stream(&read_options).await?;
                let schema = table.get_read_schema(&read_options).await?;
                Ok((stream, schema))
            })
            .map_err(PythonError::from)
        })?;
        Ok(HudiRecordBatchStream::from_stream(
            stream,
            Some(Arc::new(schema)),
        ))
    }

    /// The schema of the batches a read with ``options`` returns, known before reading.
    ///
    /// It is the table's current schema, or for a snapshot read as of a timestamp or
    /// version the schema of the last commit that read includes, with the ``_hoodie_*``
    /// meta fields in front when the table populates them, narrowed to
    /// ``options.projection`` in its order. A table
    /// with no commit and no create schema has an empty read schema whatever the
    /// projection. Otherwise, raises ``HudiCoreError`` when the projection names a
    /// column the table does not have.
    ///
    /// This holds for file group reader version 2, the default. With
    /// ``hoodie.read.file.group.reader.version=1`` a read can return a base file's own
    /// columns, which :meth:`to_pyarrow_table` and the stream export then refuse.
    #[pyo3(signature = (options=None))]
    fn get_read_schema(&self, options: Option<HudiReadOptions>, py: Python) -> PyResult<Py<PyAny>> {
        let read_options = options.unwrap_or_default().to_inner();
        let table = self.inner.clone();
        py.detach(|| {
            try_on_runtime(async move { table.get_read_schema(&read_options).await })
                .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }

    /// Read records into a ``pyarrow.Table``, dispatching on ``options.query_type``
    /// like :meth:`read`.
    ///
    /// The table's schema is :meth:`get_read_schema` of ``options`` whether or not any
    /// row matches, so an empty result is an empty table with the read's columns.
    /// The whole result is held in memory; :meth:`to_dataset` and
    /// :meth:`read_stream` read it lazily.
    #[pyo3(signature = (options=None))]
    fn to_pyarrow_table(
        &self,
        options: Option<HudiReadOptions>,
        py: Python,
    ) -> PyResult<Py<PyAny>> {
        let read_options = options.unwrap_or_default().to_inner();
        let table = self.inner.clone();
        let (batches, schema) = py.detach(|| {
            try_on_runtime(async move {
                let batches = table.read(&read_options).await?;
                let schema = table.get_read_schema(&read_options).await?;
                Ok((batches, Arc::new(schema)))
            })
            .map_err(PythonError::from)
        })?;
        let batches = batches
            .into_iter()
            .map(|batch| conform_batch(batch, &schema))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| PyErr::from(PythonError::from(CoreError::from(e))))?;
        let table = ArrowTable::try_new(batches, schema)
            .map_err(|e| PyErr::from(PythonError::from(CoreError::from(e))))?;
        table.into_pyarrow(py).map(|t| t.unbind())
    }

    /// Read records into a ``pandas.DataFrame``: :meth:`to_pyarrow_table` converted by
    /// ``pyarrow.Table.to_pandas``. Requires pandas.
    #[pyo3(signature = (options=None))]
    fn to_pandas(&self, options: Option<HudiReadOptions>, py: Python) -> PyResult<Py<PyAny>> {
        self.to_pyarrow_table(options, py)?
            .call_method0(py, intern!(py, "to_pandas"))
    }

    /// A lazy, re-scannable :class:`HudiDataset` over reads with ``options``.
    ///
    /// It is not a ``pyarrow.dataset.Dataset``; it provides that class's scanning
    /// methods (``schema``, ``scanner``, ``to_batches``, ``to_table``, ``head``,
    /// ``count_rows``) and an Arrow C stream. Each scan runs a Hudi read, so a
    /// merge-on-read snapshot returns its merged rows, never base-file rows a log file
    /// updated or deleted. Polars scans it with ``polars.scan_pyarrow_dataset``, pushing
    /// its projection and predicate into the scan; DuckDB scans it as an Arrow stream,
    /// or ``dataset.scanner(columns=..., filter=...)`` to read only some columns.
    /// ``options.filters`` prune partitions and files as they do for :meth:`read`.
    /// Needs pyarrow 15 or later.
    #[pyo3(signature = (options=None))]
    fn to_dataset(
        slf: Bound<'_, Self>,
        options: Option<HudiReadOptions>,
    ) -> PyResult<Bound<'_, PyAny>> {
        let py = slf.py();
        py.import(intern!(py, "hudi._dataset"))?
            .getattr(intern!(py, "HudiDataset"))?
            .call1((slf, options))
    }

    /// Create a new Hudi table at ``base_uri`` and open it for reads and writes.
    ///
    /// Arguments left as ``None`` keep the native defaults: table version 9,
    /// metadata table on with the record index, column stats and partition
    /// stats, and hive-style partition paths. Turning ``metadata_table_enabled`` off also
    /// turns off the indexes that live in it.
    ///
    /// Parameters:
    ///     base_uri (str): Location of the new table. A relative local path is resolved against
    ///         the current directory, folding ``..`` lexically without following symbolic links.
    ///     record_key (Union[str, List[str]]): Record key field(s).
    ///     partition_by (Optional[Union[str, List[str]]]): Partition field(s); unpartitioned if omitted.
    ///     ordering_fields (Optional[Union[str, List[str]]]): Field(s) that pick the winning
    ///         record when a key is written more than once; commit order if omitted.
    ///     table_type (str): ``"cow"``/``"COPY_ON_WRITE"`` or ``"mor"``/``"MERGE_ON_READ"``,
    ///         case-insensitive.
    ///     table_name (Optional[str]): Defaults to the last path segment of the resolved
    ///         ``base_uri``.
    ///     table_version (Optional[int]): Table version to write, 8 or 9.
    ///     metadata_table_enabled (Optional[bool]): Metadata table.
    ///     record_index_enabled (Optional[bool]): Record-level index in the metadata table.
    ///     column_stats_enabled (Optional[bool]): Column stats index in the metadata table.
    ///     partition_stats_enabled (Optional[bool]): Partition stats index in the metadata table.
    ///     hive_style_partitioning (Optional[bool]): Use ``field=value`` partition paths.
    ///     hudi_options (Optional[Dict[str, str]]): Extra ``hoodie.*`` table configs, written into
    ///         ``hoodie.properties``. Read options belong on the reader, not here. The write
    ///         option ``hoodie.hfile.compression.algorithm`` is not stored; it applies to the
    ///         metadata table's initial files and to writes through the returned table.
    ///     storage_options (Optional[Dict[str, str]]): Storage options such as cloud credentials.
    ///
    /// Returns:
    ///     HudiTable: The new table.
    ///
    /// Raises:
    ///     ValueError: If ``table_type`` is not recognized.
    ///     HudiCoreError: If a table already exists at ``base_uri`` or the
    ///         options are inconsistent.
    #[staticmethod]
    #[pyo3(signature = (
        base_uri,
        *,
        record_key,
        partition_by=None,
        ordering_fields=None,
        table_type="cow",
        table_name=None,
        table_version=None,
        metadata_table_enabled=None,
        record_index_enabled=None,
        column_stats_enabled=None,
        partition_stats_enabled=None,
        hive_style_partitioning=None,
        hudi_options=None,
        storage_options=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn create(
        py: Python,
        base_uri: &str,
        record_key: OneOrMany,
        partition_by: Option<OneOrMany>,
        ordering_fields: Option<OneOrMany>,
        table_type: &str,
        table_name: Option<String>,
        table_version: Option<isize>,
        metadata_table_enabled: Option<bool>,
        record_index_enabled: Option<bool>,
        column_stats_enabled: Option<bool>,
        partition_stats_enabled: Option<bool>,
        hive_style_partitioning: Option<bool>,
        hudi_options: Option<HashMap<String, String>>,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let table_type = TableTypeValue::from_str(table_type).map_err(|_| {
            PyValueError::new_err(format!(
                "invalid table_type '{table_type}': expected 'cow' (COPY_ON_WRITE) or 'mor' (MERGE_ON_READ)"
            ))
        })?;
        let table_name = table_name.unwrap_or_else(|| default_table_name(base_uri));
        let mut builder = Table::create(base_uri)
            .with_table_name(table_name)
            .with_table_type(table_type)
            .with_record_key_fields(record_key.into_vec());
        if let Some(fields) = partition_by {
            builder = builder.with_partition_fields(fields.into_vec());
        }
        if let Some(fields) = ordering_fields {
            builder = builder.with_ordering_fields(fields.into_vec());
        }
        // Order matters: the version and metadata setters adjust the index
        // flags that follow them, so explicit index choices must come last.
        if let Some(version) = table_version {
            builder = builder.with_table_version(version);
        }
        if let Some(enabled) = metadata_table_enabled {
            builder = builder.with_metadata_table_enabled(enabled);
        }
        if let Some(enabled) = record_index_enabled {
            builder = builder.with_record_index_enabled(enabled);
        }
        if let Some(enabled) = column_stats_enabled {
            builder = builder.with_column_stats_enabled(enabled);
        }
        if let Some(enabled) = partition_stats_enabled {
            builder = builder.with_partition_stats_enabled(enabled);
        }
        if let Some(enabled) = hive_style_partitioning {
            builder = builder.with_hive_style_partitioning(enabled);
        }
        for (k, v) in hudi_options.unwrap_or_default() {
            builder = builder.with_option(k, v);
        }
        for (k, v) in storage_options.unwrap_or_default() {
            builder = builder.with_storage_option(k, v);
        }
        let inner = py.detach(|| rt().block_on(builder.create()).map_err(PythonError::from))?;
        Ok(HudiTable { inner })
    }

    /// Insert ``data`` as one commit without looking up existing keys.
    ///
    /// Parameters:
    ///     data (WriteData): A pyarrow ``Table``, ``RecordBatch``, ``RecordBatchReader``,
    ///         a list of ``RecordBatch``, or any object implementing ``__arrow_c_stream__``
    ///         (for example a polars or pandas >= 2.2 DataFrame).
    ///
    /// Returns:
    ///     HudiWriteResult: ``num_writes`` and ``num_inserts`` are the rows written.
    ///
    /// Raises:
    ///     HudiSchemaMismatchError: If ``data`` does not match the table schema.
    fn append(&mut self, data: &Bound<'_, PyAny>, py: Python) -> PyResult<HudiWriteResult> {
        let batches = to_batches(data)?;
        let result = py.detach(|| {
            rt().block_on(self.inner.append(batches))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Update rows whose record key exists and insert the rest.
    ///
    /// Parameters:
    ///     data (WriteData): Rows to upsert; see :meth:`append` for accepted types.
    ///     update_columns (Optional[List[str]]): When set, matched rows only take these
    ///         columns from ``data`` and keep their other values. Copy-on-write tables only.
    ///
    /// Returns:
    ///     HudiWriteResult: The commit and its update/insert counts.
    ///
    /// Raises:
    ///     HudiSchemaMismatchError: If ``data`` does not match the table schema.
    ///     HudiUnsupportedError: If ``update_columns`` is set on a merge-on-read table.
    #[pyo3(signature = (data, update_columns=None))]
    fn upsert(
        &mut self,
        data: &Bound<'_, PyAny>,
        update_columns: Option<Vec<String>>,
        py: Python,
    ) -> PyResult<HudiWriteResult> {
        let batches = to_batches(data)?;
        let options = UpsertOptions {
            update_columns,
            ..Default::default()
        };
        let result = py.detach(|| {
            rt().block_on(self.inner.upsert_with(batches, options))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Set columns on the rows matching ``predicate``.
    ///
    /// Parameters:
    ///     predicate (str): A single binary predicate such as ``"city = 'nyc'"``.
    ///         ``AND`` and ``OR`` are not supported; quote a value with spaces or symbols in it.
    ///     updates (Union[Dict[str, Any], pyarrow.RecordBatch, pyarrow.Table]): Column values to
    ///         set, either as a dict or as a one-row batch carrying only those columns.
    ///         Dict values must fit their column's type exactly, except that a float32
    ///         column rounds to the nearest float32; a bool fits only a bool column. Date
    ///         columns take ``datetime.date`` and timestamp columns take
    ///         ``datetime.datetime``; a tz-aware datetime needs a timestamp column with a
    ///         time zone. Struct fields missing from a dict value are set to null.
    ///
    /// Returns:
    ///     HudiWriteResult: No commit is created when nothing matches.
    ///
    /// Raises:
    ///     ValueError: For dict input, if a key is not a str column of the table schema
    ///         or a value does not fit its column; for batch input, if it yields no record
    ///         batches (such as an empty ``pyarrow.Table``).
    ///     HudiCoreError: For batch input that does not match the table schema or does not
    ///         hold exactly one row.
    ///     HudiUnsupportedError: On a merge-on-read table, when
    ///         ``hoodie.read.file.group.reader.version`` is ``1``.
    fn update(
        &mut self,
        predicate: &str,
        updates: &Bound<'_, PyAny>,
        py: Python,
    ) -> PyResult<HudiWriteResult> {
        let updates = if let Ok(dict) = updates.cast::<PyDict>() {
            let schema = py.detach(|| {
                rt().block_on(self.inner.get_schema())
                    .map_err(PythonError::from)
            })?;
            one_row_batch_from_dict(py, &schema, dict)?
        } else {
            let batches = to_batches(updates)?;
            let Some(first) = batches.first() else {
                return Err(PyValueError::new_err(
                    "`updates` must contain exactly one row, got no batches",
                ));
            };
            concat_batches(&first.schema(), &batches).map_err(|e| {
                PyValueError::new_err(format!("failed to combine `updates` batches: {e}"))
            })?
        };
        let result = py.detach(|| {
            rt().block_on(self.inner.update(predicate, updates))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Delete the rows matching ``predicate``.
    ///
    /// Parameters:
    ///     predicate (str): A single binary predicate such as ``"id IN ('t1', 't2')"``.
    ///         ``AND`` and ``OR`` are not supported; quote a value with spaces or symbols in it.
    ///         Predicates on the record key use the index; others scan the table.
    ///
    /// Returns:
    ///     HudiWriteResult: No commit is created when nothing matches.
    ///
    /// Raises:
    ///     HudiUnsupportedError: On a merge-on-read table, when the predicate is not looked up
    ///         by record key and ``hoodie.read.file.group.reader.version`` is ``1``.
    fn delete(&mut self, predicate: &str, py: Python) -> PyResult<HudiWriteResult> {
        let result = py.detach(|| {
            rt().block_on(self.inner.delete(predicate))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Delete records by record key.
    ///
    /// Parameters:
    ///     keys (List[Union[str, Tuple[str, str]]]): Record keys, or
    ///         ``(record_key, partition_path)`` tuples. ``partition_path`` is the
    ///         table-relative path as stored, e.g. ``city=nyc`` with hive-style
    ///         partitioning. A bare key is looked up in every partition.
    ///
    /// Returns:
    ///     HudiWriteResult: No commit is created when no key exists, including when
    ///     ``keys`` is empty.
    fn delete_keys(&mut self, keys: &Bound<'_, PyAny>, py: Python) -> PyResult<HudiWriteResult> {
        let keys = to_hoodie_keys(keys)?;
        let result = py.detach(|| {
            rt().block_on(self.inner.delete_keys(keys))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Delete the records named by the rows of ``data``.
    ///
    /// Each row's record key columns form its record key the way :meth:`upsert`
    /// stores it, so a pyarrow table of just the key columns (or whole rows)
    /// deletes without building key strings in Python. When the rows also carry
    /// every partition column, each key is deleted only in its row's partition;
    /// without partition columns, in any partition. Other columns are ignored.
    ///
    /// Parameters:
    ///     data (WriteData): Rows holding the record key columns; see
    ///         :meth:`append` for accepted types.
    ///
    /// Returns:
    ///     HudiWriteResult: No commit is created when no key exists, including when
    ///     ``data`` holds no rows.
    fn delete_records(&mut self, data: &Bound<'_, PyAny>, py: Python) -> PyResult<HudiWriteResult> {
        let batches = to_batches(data)?;
        let result = py.detach(|| {
            rt().block_on(self.inner.delete_records(batches))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Replace all rows in the table with ``data``.
    ///
    /// Parameters:
    ///     data (WriteData): Replacement rows; see :meth:`append` for accepted types.
    ///
    /// Returns:
    ///     HudiWriteResult: The replace commit.
    fn overwrite(&mut self, data: &Bound<'_, PyAny>, py: Python) -> PyResult<HudiWriteResult> {
        let batches = to_batches(data)?;
        let result = py.detach(|| {
            rt().block_on(self.inner.overwrite(batches))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Replace only the partitions present in ``data`` in a partitioned table.
    ///
    /// Parameters:
    ///     data (WriteData): Replacement rows; see :meth:`append` for accepted types.
    ///
    /// Returns:
    ///     HudiWriteResult: The replace commit.
    fn dynamic_partition_overwrite(
        &mut self,
        data: &Bound<'_, PyAny>,
        py: Python,
    ) -> PyResult<HudiWriteResult> {
        let batches = to_batches(data)?;
        let result = py.detach(|| {
            rt().block_on(self.inner.dynamic_partition_overwrite(batches))
                .map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }

    /// Compact a merge-on-read table (experimental), as Java's table service client
    /// compacts inline: run every pending compaction, oldest first, then schedule one
    /// with :meth:`schedule_compaction` and run it. A pending compaction whose
    /// heartbeat is live is running elsewhere and is left to it. Each compacted file
    /// group gets a new base file holding its merged rows. Rows keep their commit
    /// time, so incremental reads see no new rows from a compaction.
    ///
    /// Whether a compaction is scheduled follows Java's trigger and strategy (see
    /// :meth:`plan_compaction`): by default once five delta commits have completed
    /// since the latest compaction (``hoodie.compact.inline.max.delta.commits``).
    ///
    /// Compaction also runs on its own after a delta commit when the table was
    /// opened with ``hoodie.compact.inline`` (in the write call) or
    /// ``hoodie.datasource.compaction.async.enable`` (scheduled in the write call and
    /// run on a background task, see :meth:`await_compaction`) set to ``true``. Both
    /// are off by default.
    ///
    /// Returns:
    ///     HudiCompactionResult: The latest compaction completed; its
    ///     ``requested_time`` is ``None`` when none was.
    ///
    /// Raises:
    ///     HudiCoreError: If the table is copy-on-write, or if
    ///         ``hoodie.read.file.group.reader.version`` is ``1``.
    fn compact(&mut self, py: Python) -> PyResult<HudiCompactionResult> {
        let result = py.detach(|| {
            rt().block_on(self.inner.compact())
                .map_err(PythonError::from)
        })?;
        Ok(HudiCompactionResult::from(result))
    }

    /// Schedule a compaction of a merge-on-read table (experimental): plan it as
    /// :meth:`plan_compaction` does, under the table lock, and store the plan in a
    /// ``.compaction.requested`` instant for :meth:`run_compaction` or any engine to run.
    ///
    /// Returns:
    ///     Optional[str]: The compaction instant time, or ``None`` when nothing is due
    ///     and no instant is written.
    ///
    /// Raises:
    ///     HudiCoreError: If the table is copy-on-write, a compaction option is invalid
    ///         or unsupported, or the table version is not written by this library.
    fn schedule_compaction(&mut self, py: Python) -> PyResult<Option<String>> {
        py.detach(|| {
            rt().block_on(self.inner.schedule_compaction())
                .map_err(PythonError::from)
        })
        .map_err(PyErr::from)
    }

    /// Run the pending compaction at ``instant`` from its plan (experimental),
    /// whichever engine scheduled it, and complete it as a commit. A compaction a
    /// crash left inflight is first rolled back and reverted to requested, keeping its
    /// plan.
    ///
    /// Parameters:
    ///     instant (str): The requested time of the pending compaction.
    ///
    /// Returns:
    ///     HudiCompactionResult: The completed compaction.
    ///
    /// Raises:
    ///     HudiCoreError: If ``instant`` is not a pending compaction, or its heartbeat
    ///         is live because another handle or process runs it.
    fn run_compaction(&mut self, instant: &str, py: Python) -> PyResult<HudiCompactionResult> {
        let result = py.detach(|| {
            rt().block_on(self.inner.run_compaction(instant))
                .map_err(PythonError::from)
        })?;
        Ok(HudiCompactionResult::from(result))
    }

    /// Return the compaction plan Java would schedule for this merge-on-read table
    /// now, as JSON, without writing it; ``None`` when Java would schedule nothing.
    ///
    /// The plan follows Java's ``ScheduleCompactionActionExecutor`` with the table's
    /// options: the trigger (``hoodie.compact.inline.trigger.strategy``,
    /// ``hoodie.compact.inline.max.delta.commits``,
    /// ``hoodie.compact.inline.max.delta.seconds``), incremental partitions
    /// (``hoodie.table.services.incremental.enabled``), file groups under a pending
    /// compaction or clustering left out, and the strategy
    /// (``hoodie.compaction.strategy``: ``LogFileSizeBasedCompactionStrategy``, the
    /// default, ``LogFileNumBasedCompactionStrategy``, ``BoundedIOCompactionStrategy``
    /// or ``UnBoundedCompactionStrategy``, with ``hoodie.compaction.target.io`` and the
    /// log file thresholds). This reloads the table's timeline.
    ///
    /// Parameters:
    ///     instant_time (Optional[str]): The compaction instant to plan for; ``None``
    ///         mints one in the table's timeline timezone.
    ///
    /// Returns:
    ///     Optional[str]: The ``HoodieCompactionPlan`` as JSON, with Java's field names
    ///     (``operations``, ``extraMetadata``, ``version``, ``strategy``,
    ///     ``preserveHoodieMetadata``, ``missingSchedulePartitions``).
    ///
    /// Raises:
    ///     HudiCoreError: If the table is copy-on-write, a compaction option is invalid
    ///         or unsupported, or the timeline or file slices cannot be read.
    #[pyo3(signature = (instant_time=None))]
    fn plan_compaction(
        &mut self,
        instant_time: Option<String>,
        py: Python,
    ) -> PyResult<Option<String>> {
        py.detach(|| {
            let plan = rt()
                .block_on(self.inner.plan_compaction(instant_time.as_deref()))
                .map_err(PythonError::from)?;
            plan.map(|plan| {
                serde_json::to_string(&plan).map_err(|e| {
                    PythonError::from(CoreError::CommitMetadata(format!(
                        "failed to write the compaction plan as JSON: {e}"
                    )))
                })
            })
            .transpose()
            .map_err(PyErr::from)
        })
    }

    /// Wait for a background compaction started by a write of this process under
    /// ``hoodie.datasource.compaction.async.enable`` and return its outcome.
    ///
    /// Returns:
    ///     Optional[HudiCompactionResult]: ``None`` when no background compaction was
    ///     started since the last call.
    ///
    /// Raises:
    ///     HudiCoreError: If the background compaction failed.
    fn await_compaction(&mut self, py: Python) -> PyResult<Option<HudiCompactionResult>> {
        let result = py.detach(|| {
            rt().block_on(self.inner.await_compaction())
                .map_err(PythonError::from)
        })?;
        Ok(result.map(HudiCompactionResult::from))
    }

    /// Preview the clustering plan that Apache Hudi's default size-based strategy
    /// would schedule on this table now, with the table's clustering options
    /// (``hoodie.clustering.*``), or ``None`` when it would schedule none. Nothing
    /// is written to the table.
    ///
    /// The plan has the fields of the ``HoodieClusteringPlan`` Avro record in
    /// camelCase: ``inputGroups`` (each with ``slices``, ``numOutputFileGroups``
    /// and ``metrics``), ``strategy``, ``extraMetadata``, ``version``,
    /// ``preserveHoodieMetadata`` and ``missingSchedulePartitions``.
    ///
    /// Returns:
    ///     Optional[Dict[str, Any]]: The plan, or ``None``.
    ///
    /// Raises:
    ///     HudiCoreError: If a clustering option is unsupported or invalid, or the
    ///         timeline cannot be read.
    fn plan_clustering(&self, py: Python) -> PyResult<Option<Py<PyAny>>> {
        let plan = py.detach(|| {
            rt().block_on(plan_clustering(&self.inner))
                .map_err(PythonError::from)
        })?;
        let Some(plan) = plan else {
            return Ok(None);
        };
        let json = serde_json::to_string(&plan).map_err(|e| {
            PyRuntimeError::new_err(format!("failed to serialize the clustering plan: {e}"))
        })?;
        let loads = py
            .import(intern!(py, "json"))?
            .getattr(intern!(py, "loads"))?;
        Ok(Some(loads.call1((json,))?.unbind()))
    }

    /// Schedule a clustering (experimental): plan it as :meth:`plan_clustering`
    /// previews it, under the table lock, and store the plan in a
    /// ``.clustering.requested`` instant for any engine to run. While it is pending,
    /// writes that would change a file group in its plan are refused.
    ///
    /// Returns:
    ///     Optional[str]: The clustering instant time, or ``None`` when there is
    ///     nothing to cluster and no instant is written.
    ///
    /// Raises:
    ///     HudiCoreError: If a clustering option is unsupported or invalid, the table
    ///         version is not written by this library, or the table does not populate
    ///         meta fields.
    fn schedule_clustering(&mut self, py: Python) -> PyResult<Option<String>> {
        py.detach(|| {
            rt().block_on(self.inner.schedule_clustering())
                .map_err(PythonError::from)
        })
        .map_err(PyErr::from)
    }

    /// Cluster the table (experimental), as Java's table service client clusters
    /// inline: run every pending clustering, oldest first, then schedule one with
    /// :meth:`schedule_clustering` and run it. A pending clustering whose heartbeat
    /// is live runs in another handle or process and is left to it, and one this
    /// build cannot run stays pending. As with Java's default, a clustering is not
    /// checked against commits since its plan; writes to its file groups are
    /// refused instead. Each planned group is rewritten into the plan's number of new file
    /// groups, sorted by ``hoodie.clustering.plan.strategy.sort.columns`` when set,
    /// and the instant completes as a ``replacecommit``. Rows keep their
    /// ``_hoodie_commit_time``.
    ///
    /// Returns:
    ///     HudiClusteringResult: The latest clustering completed; its
    ///     ``requested_time`` is ``None`` when none was.
    ///
    /// Raises:
    ///     HudiCoreError: As :meth:`schedule_clustering` raises.
    fn cluster(&mut self, py: Python) -> PyResult<HudiClusteringResult> {
        let result = py.detach(|| {
            rt().block_on(self.inner.cluster())
                .map_err(PythonError::from)
        })?;
        Ok(HudiClusteringResult::from(result))
    }

    /// Run the pending clustering at ``instant`` from its plan (experimental),
    /// whichever engine scheduled it, and complete it as a ``replacecommit``. A
    /// clustering a crash left inflight is first rolled back and reverted to
    /// requested, keeping its plan.
    ///
    /// Parameters:
    ///     instant (str): The requested time of the pending clustering.
    ///
    /// Returns:
    ///     HudiClusteringResult: The completed clustering.
    ///
    /// Raises:
    ///     HudiCoreError: If ``instant`` is not a pending clustering, its heartbeat is
    ///         live because another handle or process runs it, or its plan cannot run
    ///         here: its execution strategy is not implemented, a sort column cannot be
    ///         resolved, a file it names is gone, or ``hoodie.clustering.max.parallelism``
    ///         or ``hoodie.clustering.plan.strategy.max.bytes.per.group`` is not a count.
    fn run_clustering(&mut self, instant: &str, py: Python) -> PyResult<HudiClusteringResult> {
        let result = py.detach(|| {
            rt().block_on(self.inner.run_clustering(instant))
                .map_err(PythonError::from)
        })?;
        Ok(HudiClusteringResult::from(result))
    }

    /// Start a write whose files are staged by write handles, possibly on other
    /// processes or machines, and return its instant time.
    ///
    /// The instant is created as requested, then inflight, with ``operation``
    /// recorded on it for :meth:`commit`. An insert overwrite, insert overwrite
    /// table or partition delete starts a replacecommit; the other operations
    /// start a commit. Other pending instants stay pending, so
    /// the next instant can start before this one commits. Any other write, such as
    /// :meth:`append` and the other write methods, raises
    /// ``HudiWriteConflictError`` while a pending write's heartbeat is live,
    /// including an instant started here and not yet committed or rolled back. A
    /// pending write whose heartbeat is missing or expired is rolled back by such a
    /// write, which deletes its staged files.
    ///
    /// Supports tables at version 8 or 9. A metadata table with a
    /// ``record_index``, ``column_stats`` or ``partition_stats`` partition allows
    /// only ordinary commits on a copy-on-write table: a commit on a merge-on-read
    /// table and a replacecommit on either table type are refused. To avoid that,
    /// create the table with ``record_index_enabled=False`` and
    /// ``column_stats_enabled=False``, which also turns off ``partition_stats``.
    /// A record index is also refused when ``hoodie.populate.meta.fields`` is
    /// ``false``.
    ///
    /// Start worker processes that build write handles with the ``spawn`` or
    /// ``forkserver`` start method: a forked child inherits this process's async
    /// runtime without its threads.
    ///
    /// Parameters:
    ///     operation (str): The Java ``WriteOperationType`` name or its lower-case
    ///         value, case-insensitive: ``"insert"``, ``"upsert"``, ``"bulk_insert"``,
    ///         ``"delete"``, ``"insert_overwrite"``, ``"insert_overwrite_table"`` or
    ///         ``"delete_partition"``.
    ///     partition_paths (Optional[List[str]]): Relative partition paths, such as
    ///         ``"city=sf"``, or ``""`` on an unpartitioned table, recorded in the
    ///         replacecommit's requested file so :meth:`commit` and :meth:`recommit`,
    ///         even from another :class:`HudiTable` after a restart, replace the same
    ///         partitions. For ``"insert_overwrite"``, the only partitions it replaces
    ///         (a static overwrite): a status in another partition is a plain insert,
    ///         and an overwrite with no statuses empties the partitions. For
    ///         ``"delete_partition"``, the partitions it deletes; required, and the
    ///         commit takes no statuses. Refused for every other operation.
    ///
    /// Returns:
    ///     str: The instant time to pass to each handle and to :meth:`commit`.
    ///
    /// Raises:
    ///     ValueError: If ``operation`` is not a write operation.
    ///     HudiCoreError: If the table is not supported, such as for a metadata
    ///         table index described above; if ``partition_paths`` is
    ///         non-empty for an operation other than ``"insert_overwrite"`` and
    ///         ``"delete_partition"``, or is missing or empty for ``"delete_partition"``;
    ///         or if a partition path has an empty, ``.`` or ``..`` segment, is empty on a
    ///         partitioned table, or is not empty on an unpartitioned table. No
    ///         instant is created.
    #[pyo3(signature = (operation, *, partition_paths=None))]
    fn start_commit(
        &mut self,
        operation: &str,
        partition_paths: Option<Vec<String>>,
        py: Python,
    ) -> PyResult<String> {
        let operation = WriteOperationType::from_str(operation)
            .map_err(|e| PyValueError::new_err(e.to_string()))?;
        let options =
            StartCommitOptions::new().with_partition_paths(partition_paths.unwrap_or_default());
        let instant = py.detach(|| {
            rt().block_on(self.inner.start_commit_with_options(operation, &options))
                .map_err(PythonError::from)
        })?;
        Ok(instant)
    }

    /// Complete the inflight ``instant`` from the statuses of every handle that
    /// staged a file for it.
    ///
    /// Statuses of one file group are merged in flush order. Marked files that no
    /// status names, such as those of a failed task attempt, are deleted first.
    ///
    /// A replacecommit replaces the latest file groups, listed when it commits,
    /// of the ``partition_paths`` given to :meth:`start_commit`, or without them of
    /// the partitions its statuses write (insert overwrite) or of every partition
    /// of the table (insert overwrite table). Its statuses may only name new file
    /// groups.
    ///
    /// Parameters:
    ///     instant (str): The instant from :meth:`start_commit`.
    ///     statuses (List[HudiWriteStatus]): Every flush's status, in flush order.
    ///         A repeated status counts once.
    ///     schema (pyarrow.Schema): The data schema the handles were built with,
    ///         recorded as the commit schema.
    ///     extra_metadata (Optional[Dict[str, str]]): Entries for the commit
    ///         metadata's ``extraMetadata``, such as an engine checkpoint. A
    ///         ``"schema"`` entry is replaced by ``schema``.
    ///
    /// Returns:
    ///     HudiWriteResult: The completed commit and its counts.
    ///
    /// Raises:
    ///     HudiCoreError: If the instant is not inflight, a status belongs to another
    ///         instant, a file group's statuses do not chain, or a merged file group
    ///         changed since its base file was read, or if the statuses do not fit
    ///         the operation. The instant stays inflight and its staged files stay
    ///         in place: retry with :meth:`recommit` or abandon it with
    ///         :meth:`rollback`.
    #[pyo3(signature = (instant, statuses, schema, *, extra_metadata=None))]
    fn commit(
        &mut self,
        instant: &str,
        statuses: Vec<HudiWriteStatus>,
        schema: &Bound<'_, PyAny>,
        extra_metadata: Option<HashMap<String, String>>,
        py: Python,
    ) -> PyResult<HudiWriteResult> {
        let options = commit_options(extra_metadata);
        self.complete(py, instant, statuses, schema, &options, false)
    }

    /// :meth:`commit` after a restart, from the statuses the caller kept for
    /// ``instant``. A replacecommit replaces the partitions :meth:`start_commit`
    /// recorded. An instant that already completed keeps its commit and only has
    /// its markers deleted.
    ///
    /// The table lock is in-process, so recommit an instant only once the writer
    /// that started it has stopped.
    ///
    /// Parameters:
    ///     instant (str): An instant from :meth:`pending_commits`.
    ///     statuses (List[HudiWriteStatus]): Every flush's status, in flush order.
    ///     schema (pyarrow.Schema): The data schema the handles were built with.
    ///     extra_metadata (Optional[Dict[str, str]]): Entries for ``extraMetadata``.
    ///
    /// Returns:
    ///     HudiWriteResult: The completed commit and its counts.
    ///
    /// Raises:
    ///     HudiCoreError: If a status's file does not exist, or as :meth:`commit`.
    #[pyo3(signature = (instant, statuses, schema, *, extra_metadata=None))]
    fn recommit(
        &mut self,
        instant: &str,
        statuses: Vec<HudiWriteStatus>,
        schema: &Bound<'_, PyAny>,
        extra_metadata: Option<HashMap<String, String>>,
        py: Python,
    ) -> PyResult<HudiWriteResult> {
        let options = commit_options(extra_metadata);
        self.complete(py, instant, statuses, schema, &options, true)
    }

    /// Roll back the pending write ``instant``: delete the files its markers name
    /// and what it wrote to the metadata table, remove the instant, and complete a
    /// rollback instant. The writer that started the instant must have stopped.
    ///
    /// Parameters:
    ///     instant (str): A pending instant.
    ///
    /// Returns:
    ///     bool: ``False`` when no write is pending at ``instant``, so a repeated
    ///     rollback is not an error.
    ///
    /// Raises:
    ///     HudiCoreError: If ``instant`` has completed.
    fn rollback(&mut self, instant: &str, py: Python) -> PyResult<bool> {
        let rolled_back = py.detach(|| {
            rt().block_on(self.inner.rollback(instant))
                .map_err(PythonError::from)
        })?;
        Ok(rolled_back)
    }

    /// Inflight instants of the actions :meth:`start_commit` creates, oldest first.
    ///
    /// These include instants other writers left behind, so recommit only the
    /// instants whose statuses you kept, and roll back only instants whose writers
    /// have stopped.
    ///
    /// Returns:
    ///     List[str]: The pending instant times.
    fn pending_commits(&self, py: Python) -> PyResult<Vec<String>> {
        let instants = py.detach(|| {
            rt().block_on(self.inner.pending_commits())
                .map_err(PythonError::from)
        })?;
        Ok(instants)
    }

    /// Plan a clean of this table as Java's clean planner would, without writing
    /// or deleting anything.
    ///
    /// The plan follows the table's ``hoodie.clean.*`` options: the policy, and the
    /// commits, file versions or hours it retains.
    ///
    /// Returns:
    ///     Optional[HudiCleanPlan]: ``None`` when there is nothing to clean.
    ///
    /// Raises:
    ///     HudiUnsupportedError: If the table has a completed savepoint, a pending log
    ///         compaction, or a clean option that is not yet supported.
    ///     HudiCoreError: If a clean option is invalid, a commit completed or was
    ///         removed after the table was loaded, or timeline metadata the plan reads
    ///         does not decode.
    ///     HudiStorageError: If reading the table's storage fails.
    fn plan_clean(&self, py: Python) -> PyResult<Option<HudiCleanPlan>> {
        let plan = py.detach(|| {
            rt().block_on(self.inner.plan_clean())
                .map_err(PythonError::from)
        })?;
        Ok(plan.map(HudiCleanPlan::from))
    }

    /// Schedule a clean (experimental): when Java's trigger is met
    /// (``hoodie.clean.trigger.max.commits`` commits since the latest clean,
    /// default 1), plan it as :meth:`plan_clean` does and store the plan in a
    /// ``.clean.requested`` instant for :meth:`run_clean` or any engine to run.
    ///
    /// Returns:
    ///     Optional[str]: The clean instant time, or ``None`` when nothing is due and
    ///     no instant is written.
    ///
    /// Raises:
    ///     HudiUnsupportedError: If the table version is not written by this library,
    ///         or :meth:`plan_clean` refuses the table.
    ///     HudiCoreError: If a clean option is invalid.
    fn schedule_clean(&mut self, py: Python) -> PyResult<Option<String>> {
        py.detach(|| {
            rt().block_on(self.inner.schedule_clean())
                .map_err(PythonError::from)
        })
        .map_err(PyErr::from)
    }

    /// Run the pending clean at ``instant`` from its plan (experimental), whichever
    /// engine scheduled it: delete its files and partitions, a file already gone
    /// counting as deleted, update the metadata table and complete it as a
    /// ``.clean`` instant. A clean a crash left pending runs again the same way; a
    /// clean is never rolled back.
    ///
    /// Parameters:
    ///     instant (str): The requested time of the pending clean.
    ///
    /// Returns:
    ///     HudiCleanResult: The completed clean.
    ///
    /// Raises:
    ///     HudiCoreError: If ``instant`` is not a pending clean, or its heartbeat is
    ///         live because another handle or process runs it.
    ///     HudiUnsupportedError: If the table version is not written by this library,
    ///         or the plan deletes a bootstrap source file or a path outside the table.
    fn run_clean(&mut self, instant: &str, py: Python) -> PyResult<HudiCleanResult> {
        let result = py.detach(|| {
            rt().block_on(self.inner.run_clean(instant))
                .map_err(PythonError::from)
        })?;
        Ok(HudiCleanResult::from(result))
    }

    /// Clean the table (experimental), as Java's table service client does:
    /// schedule a clean with :meth:`schedule_clean` when no clean is pending (or
    /// always, with ``hoodie.clean.multiple.enabled`` set to ``true``), then run every
    /// pending clean oldest first, as :meth:`run_clean` does. A pending clean another
    /// handle or process runs is left pending.
    ///
    /// Returns:
    ///     HudiCleanResult: The latest clean completed; its ``requested_time`` is
    ///     ``None`` when none was.
    ///
    /// Raises:
    ///     HudiUnsupportedError: If the table version is not written by this library,
    ///         or :meth:`plan_clean` refuses the table.
    ///     HudiCoreError: If a clean option is invalid.
    fn clean(&mut self, py: Python) -> PyResult<HudiCleanResult> {
        let result = py.detach(|| rt().block_on(self.inner.clean()).map_err(PythonError::from))?;
        Ok(HudiCleanResult::from(result))
    }
}

#[cfg(not(tarpaulin_include))]
fn commit_options(extra_metadata: Option<HashMap<String, String>>) -> CommitOptions {
    extra_metadata
        .unwrap_or_default()
        .into_iter()
        .fold(CommitOptions::new(), |options, (k, v)| {
            options.with_extra_metadata(k, v)
        })
}

#[cfg(not(tarpaulin_include))]
impl HudiTable {
    fn complete(
        &mut self,
        py: Python,
        instant: &str,
        statuses: Vec<HudiWriteStatus>,
        schema: &Bound<'_, PyAny>,
        options: &CommitOptions,
        recommit: bool,
    ) -> PyResult<HudiWriteResult> {
        let schema = writable_schema(schema)?;
        let statuses = statuses.into_iter().map(|s| s.inner).collect();
        let result = py.detach(|| {
            let completion = if recommit {
                rt().block_on(self.inner.recommit(instant, statuses, &schema, options))
            } else {
                rt().block_on(self.inner.commit(instant, statuses, &schema, options))
            };
            completion.map_err(PythonError::from)
        })?;
        Ok(HudiWriteResult::from(result))
    }
}

/// A clean plan from :meth:`HudiTable.plan_clean`: the files and partitions
/// a clean would delete.
///
/// Attributes:
///     policy (str): The cleaning policy, such as ``KEEP_LATEST_COMMITS``.
///     earliest_instant_to_retain (Optional[str]): The earliest commit whose files
///         the clean keeps, or ``None`` under ``KEEP_LATEST_FILE_VERSIONS``.
///     last_completed_commit_timestamp (str): The latest completed commit when
///         the plan was made.
///     files_to_delete (Dict[str, List[str]]): Absolute paths of the files to
///         delete, by partition path, sorted.
///     partitions_to_delete (List[str]): Partition paths to delete whole.
#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, get_all)]
pub struct HudiCleanPlan {
    policy: String,
    earliest_instant_to_retain: Option<String>,
    last_completed_commit_timestamp: String,
    files_to_delete: BTreeMap<String, Vec<String>>,
    partitions_to_delete: Vec<String>,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiCleanPlan {
    fn __repr__(&self) -> String {
        let quoted = |t: &Option<String>| {
            t.as_ref()
                .map_or_else(|| "None".to_string(), |t| format!("'{t}'"))
        };
        format!(
            "HudiCleanPlan(policy='{}', earliest_instant_to_retain={}, num_files_to_delete={}, num_partitions_to_delete={})",
            self.policy,
            quoted(&self.earliest_instant_to_retain),
            self.files_to_delete.values().map(Vec::len).sum::<usize>(),
            self.partitions_to_delete.len(),
        )
    }
}

impl From<CleanerPlan> for HudiCleanPlan {
    fn from(plan: CleanerPlan) -> Self {
        let files_to_delete = plan
            .file_paths_to_be_deleted_per_partition
            .unwrap_or_default()
            .into_iter()
            .map(|(partition, files)| {
                let mut paths: Vec<String> = files
                    .into_iter()
                    .filter_map(|file| file.file_path)
                    .collect();
                paths.sort();
                (partition, paths)
            })
            .collect();
        Self {
            policy: plan.policy,
            earliest_instant_to_retain: plan.earliest_instant_to_retain.map(|i| i.timestamp),
            last_completed_commit_timestamp: plan.last_completed_commit_timestamp,
            files_to_delete,
            partitions_to_delete: plan.partitions_to_be_deleted.unwrap_or_default(),
        }
    }
}

/// Outcome of :meth:`HudiTable.clean` and :meth:`HudiTable.run_clean`.
///
/// Attributes:
///     requested_time (Optional[str]): Requested time of the completed clean, or
///         ``None`` when no clean was completed.
///     completion_time (Optional[str]): When the clean completed, or ``None`` when no
///         clean was completed.
///     num_files_deleted (int): Files the clean deleted, counting those already gone.
///     num_partitions_deleted (int): Partitions the clean deleted.
///     earliest_commit_to_retain (Optional[str]): The earliest commit whose files the
///         clean kept, if its plan had one.
#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, get_all)]
pub struct HudiCleanResult {
    requested_time: Option<String>,
    completion_time: Option<String>,
    num_files_deleted: usize,
    num_partitions_deleted: usize,
    earliest_commit_to_retain: Option<String>,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiCleanResult {
    fn __repr__(&self) -> String {
        let quoted = |t: &Option<String>| {
            t.as_ref()
                .map_or_else(|| "None".to_string(), |t| format!("'{t}'"))
        };
        format!(
            "HudiCleanResult(requested_time={}, completion_time={}, num_files_deleted={}, num_partitions_deleted={}, earliest_commit_to_retain={})",
            quoted(&self.requested_time),
            quoted(&self.completion_time),
            self.num_files_deleted,
            self.num_partitions_deleted,
            quoted(&self.earliest_commit_to_retain),
        )
    }
}

impl From<CleanResult> for HudiCleanResult {
    fn from(r: CleanResult) -> Self {
        Self {
            requested_time: r.requested_time,
            completion_time: r.completion_time,
            num_files_deleted: r.num_files_deleted,
            num_partitions_deleted: r.num_partitions_deleted,
            earliest_commit_to_retain: r.earliest_commit_to_retain,
        }
    }
}

/// Outcome of :meth:`HudiTable.compact` and :meth:`HudiTable.run_compaction`.
///
/// Attributes:
///     requested_time (Optional[str]): Requested time of the completed compaction commit,
///         or ``None`` when no compaction was completed.
///     completion_time (Optional[str]): When the commit completed, or ``None`` when
///         nothing was written or the timeline records no completion times.
///     num_file_groups (int): File groups that received a new base file.
///     num_log_files (int): Log files folded into those base files.
///     num_writes (int): Rows written to the new base files.
#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, get_all)]
pub struct HudiCompactionResult {
    requested_time: Option<String>,
    completion_time: Option<String>,
    num_file_groups: usize,
    num_log_files: usize,
    num_writes: usize,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiCompactionResult {
    fn __repr__(&self) -> String {
        let quoted = |t: &Option<String>| {
            t.as_ref()
                .map_or_else(|| "None".to_string(), |t| format!("'{t}'"))
        };
        format!(
            "HudiCompactionResult(requested_time={}, completion_time={}, num_file_groups={}, num_log_files={}, num_writes={})",
            quoted(&self.requested_time),
            quoted(&self.completion_time),
            self.num_file_groups,
            self.num_log_files,
            self.num_writes,
        )
    }
}

impl From<CompactionResult> for HudiCompactionResult {
    fn from(r: CompactionResult) -> Self {
        Self {
            requested_time: r.requested_time,
            completion_time: r.completion_time,
            num_file_groups: r.num_file_groups,
            num_log_files: r.num_log_files,
            num_writes: r.num_writes,
        }
    }
}

/// Outcome of :meth:`HudiTable.cluster` and :meth:`HudiTable.run_clustering`.
///
/// Attributes:
///     requested_time (Optional[str]): Requested time of the completed clustering,
///         or ``None`` when no clustering was completed.
///     completion_time (Optional[str]): When its ``replacecommit`` completed.
///     num_replaced_file_groups (int): File groups the clustering replaced.
///     num_new_file_groups (int): File groups it wrote.
///     num_writes (int): Rows written to the new file groups.
#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, get_all)]
pub struct HudiClusteringResult {
    requested_time: Option<String>,
    completion_time: Option<String>,
    num_replaced_file_groups: usize,
    num_new_file_groups: usize,
    num_writes: usize,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiClusteringResult {
    fn __repr__(&self) -> String {
        let quoted = |t: &Option<String>| {
            t.as_ref()
                .map_or_else(|| "None".to_string(), |t| format!("'{t}'"))
        };
        format!(
            "HudiClusteringResult(requested_time={}, completion_time={}, num_replaced_file_groups={}, num_new_file_groups={}, num_writes={})",
            quoted(&self.requested_time),
            quoted(&self.completion_time),
            self.num_replaced_file_groups,
            self.num_new_file_groups,
            self.num_writes,
        )
    }
}

impl From<ClusteringResult> for HudiClusteringResult {
    fn from(r: ClusteringResult) -> Self {
        Self {
            requested_time: r.requested_time,
            completion_time: r.completion_time,
            num_replaced_file_groups: r.num_replaced_file_groups,
            num_new_file_groups: r.num_new_file_groups,
            num_writes: r.num_writes,
        }
    }
}

/// Outcome of a write on :class:`HudiTable`.
///
/// Attributes:
///     requested_time (Optional[str]): Requested time of the completed commit, or ``None``
///         when no commit was made.
///     completion_time (Optional[str]): When the commit completed, or ``None`` when no
///         commit was made or the table's timeline records no completion times (table
///         version 6). When set, incremental reads compare their start bound against
///         completion times, so ``with_start_timestamp(completion_time)`` returns the
///         commits after this one while passing ``requested_time`` would include this commit.
///     num_writes (int): Rows written to data files.
///     num_updates (int): Input rows that replaced existing records.
///     num_inserts (int): Input rows that were new records.
///     num_deletes (int): Records deleted.
#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, get_all)]
pub struct HudiWriteResult {
    requested_time: Option<String>,
    completion_time: Option<String>,
    num_writes: usize,
    num_updates: usize,
    num_inserts: usize,
    num_deletes: usize,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiWriteResult {
    fn __repr__(&self) -> String {
        let quoted = |t: &Option<String>| {
            t.as_ref()
                .map_or_else(|| "None".to_string(), |t| format!("'{t}'"))
        };
        format!(
            "HudiWriteResult(requested_time={}, completion_time={}, num_writes={}, num_updates={}, num_inserts={}, num_deletes={})",
            quoted(&self.requested_time),
            quoted(&self.completion_time),
            self.num_writes,
            self.num_updates,
            self.num_inserts,
            self.num_deletes,
        )
    }
}

impl From<WriteResult> for HudiWriteResult {
    fn from(r: WriteResult) -> Self {
        Self {
            requested_time: r.requested_time,
            completion_time: r.completion_time,
            num_writes: r.num_writes,
            num_updates: r.num_updates,
            num_inserts: r.num_inserts,
            num_deletes: r.num_deletes,
        }
    }
}

/// A Python value that is either one string or a list of strings.
#[cfg(not(tarpaulin_include))]
#[derive(FromPyObject, IntoPyObject)]
enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

#[cfg(not(tarpaulin_include))]
impl std::fmt::Debug for OneOrMany {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            OneOrMany::One(value) => value.fmt(f),
            OneOrMany::Many(values) => values.fmt(f),
        }
    }
}

#[cfg(not(tarpaulin_include))]
impl OneOrMany {
    fn into_vec(self) -> Vec<String> {
        match self {
            OneOrMany::One(s) => vec![s],
            OneOrMany::Many(v) => v,
        }
    }
}

/// The name of the directory `base_uri` resolves to. A local path resolves to a
/// percent-encoded `file://` URL, so its name is read back from the decoded path.
fn default_table_name(base_uri: &str) -> String {
    let resolved = absolute_base_uri(base_uri);
    parse_uri(&resolved)
        .ok()
        .filter(|url| url.scheme() == "file")
        .and_then(|url| url.to_file_path().ok())
        .and_then(|path| path.file_name().map(|n| n.to_string_lossy().into_owned()))
        .unwrap_or_else(|| last_path_segment(&resolved))
}

fn last_path_segment(base_uri: &str) -> String {
    base_uri
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .to_string()
}

/// Convert any supported Python tabular object into record batches.
///
/// Objects implementing the Arrow PyCapsule interface (`__arrow_c_stream__`,
/// `__arrow_c_array__`) are imported zero-copy, which covers pyarrow, polars
/// and pandas >= 2.2. The pyarrow class checks serve pyarrow releases that
/// predate the PyCapsule interface.
#[cfg(not(tarpaulin_include))]
pub(crate) fn to_batches(data: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    collect_batches(data)?
        .into_iter()
        .map(|batch| normalize_batch(batch).map_err(PyValueError::new_err))
        .collect()
}

/// Rewrite a batch into types the writer accepts: drop the columns pandas
/// adds for an unnamed index, and cast view and large string, binary and
/// list types (Polars exports `Utf8View`, pandas exports `LargeUtf8`) and
/// dictionaries to their plain forms at any nesting depth.
///
/// Errors are plain strings so the function runs without an interpreter.
fn normalize_batch(batch: RecordBatch) -> Result<RecordBatch, String> {
    let schema = batch.schema();
    let mut changed = false;
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, column) in schema.fields().iter().zip(batch.columns()) {
        if is_pandas_index_field(schema.metadata(), field) {
            changed = true;
            continue;
        }
        match writable_field(field) {
            Some(target) => {
                // The cast to microseconds truncates silently.
                if has_sub_microsecond(column.as_ref()) {
                    return Err(format!(
                        "column '{}' has timestamps with sub-microsecond precision, \
                         which Hudi tables cannot store",
                        field.name()
                    ));
                }
                let casted = cast(column.as_ref(), target.data_type()).map_err(|e| {
                    format!(
                        "failed to cast column '{}' from {} to {}: {e}",
                        field.name(),
                        field.data_type(),
                        target.data_type()
                    )
                })?;
                fields.push(target);
                columns.push(casted);
                changed = true;
            }
            None => {
                fields.push(field.clone());
                columns.push(column.clone());
            }
        }
    }
    if !changed {
        return Ok(batch);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
        columns,
        &options,
    )
    .map_err(|e| format!("failed to rebuild record batch: {e}"))
}

/// Whether a nanosecond timestamp anywhere in `array` is not a whole microsecond.
///
/// Only values the array references are checked: a sliced list keeps its
/// whole child buffer and a dictionary may hold unused values.
fn has_sub_microsecond(array: &dyn Array) -> bool {
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Nanosecond, _) => array
            .as_primitive::<TimestampNanosecondType>()
            .iter()
            .flatten()
            .any(|v| v % 1000 != 0),
        DataType::List(_) => {
            has_sub_microsecond(referenced_values(array.as_list::<i32>()).as_ref())
        }
        DataType::LargeList(_) => {
            has_sub_microsecond(referenced_values(array.as_list::<i64>()).as_ref())
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .any(|c| has_sub_microsecond(c.as_ref())),
        DataType::Dictionary(_, value) => {
            cast(array, value).is_ok_and(|plain| has_sub_microsecond(plain.as_ref()))
        }
        _ => false,
    }
}

fn referenced_values<O: OffsetSizeTrait>(list: &GenericListArray<O>) -> ArrayRef {
    let offsets = list.value_offsets();
    let start = offsets[0].as_usize();
    let end = offsets[offsets.len() - 1].as_usize();
    list.values().slice(start, end - start)
}

/// Whether `field` of a schema with `metadata` is an unnamed index pandas
/// added, which writes drop.
fn is_pandas_index_field(metadata: &HashMap<String, String>, field: &FieldRef) -> bool {
    metadata.contains_key(PANDAS_METADATA_KEY) && is_unnamed_pandas_index(field.name())
}

const PANDAS_METADATA_KEY: &str = "pandas";

/// pandas exports an unnamed index as `__index_level_N__`; a named index
/// keeps its name and may be the record key.
fn is_unnamed_pandas_index(name: &str) -> bool {
    name.strip_prefix("__index_level_")
        .and_then(|rest| rest.strip_suffix("__"))
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// A pyarrow schema with the fields and types [`to_batches`] gives its
/// batches, without the pandas metadata that describes the dropped index.
#[cfg(not(tarpaulin_include))]
pub(crate) fn writable_schema(schema: &Bound<'_, PyAny>) -> PyResult<SchemaRef> {
    let mut schema = Schema::from_pyarrow_bound(schema)?;
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .filter(|field| !is_pandas_index_field(schema.metadata(), field))
        .map(|field| writable_field(field).unwrap_or_else(|| field.clone()))
        .collect();
    schema.metadata.remove(PANDAS_METADATA_KEY);
    Ok(Arc::new(Schema::new_with_metadata(fields, schema.metadata)))
}

/// The writable form of `field`, or `None` when it is already writable.
/// Names, nullability and metadata are kept, including list item names.
fn writable_field(field: &FieldRef) -> Option<FieldRef> {
    writable_type(field.data_type()).map(|dt| Arc::new(field.as_ref().clone().with_data_type(dt)))
}

fn writable_type(dt: &DataType) -> Option<DataType> {
    match dt {
        DataType::Utf8View | DataType::LargeUtf8 => Some(DataType::Utf8),
        DataType::BinaryView | DataType::LargeBinary => Some(DataType::Binary),
        DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            Some(DataType::Timestamp(TimeUnit::Microsecond, tz.clone()))
        }
        DataType::Dictionary(_, value) => {
            Some(writable_type(value).unwrap_or_else(|| value.as_ref().clone()))
        }
        DataType::List(item) => writable_field(item).map(DataType::List),
        DataType::LargeList(item) => Some(DataType::List(
            writable_field(item).unwrap_or_else(|| item.clone()),
        )),
        DataType::Struct(children) => {
            let mapped: Vec<Option<FieldRef>> = children.iter().map(writable_field).collect();
            if mapped.iter().all(Option::is_none) {
                return None;
            }
            Some(DataType::Struct(
                children
                    .iter()
                    .zip(mapped)
                    .map(|(child, m)| m.unwrap_or_else(|| child.clone()))
                    .collect(),
            ))
        }
        _ => None,
    }
}

#[cfg(not(tarpaulin_include))]
fn collect_batches(data: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    let py = data.py();
    if let Ok(list) = data.cast::<PyList>() {
        return list
            .iter()
            .enumerate()
            .map(|(i, item)| {
                RecordBatch::from_pyarrow_bound(&item).map_err(|e| {
                    PyTypeError::new_err(format!(
                        "data[{i}] is not a pyarrow.RecordBatch or an Arrow array-capsule object: {e}"
                    ))
                })
            })
            .collect();
    }
    if data.hasattr(intern!(py, "__arrow_c_stream__"))? {
        return collect_stream(data);
    }
    if data.hasattr(intern!(py, "__arrow_c_array__"))? {
        return Ok(vec![RecordBatch::from_pyarrow_bound(data)?]);
    }
    let pa = py.import(intern!(py, "pyarrow"))?;
    if data.is_instance(&pa.getattr(intern!(py, "RecordBatchReader"))?)? {
        return collect_stream(data);
    }
    if data.is_instance(&pa.getattr(intern!(py, "RecordBatch"))?)? {
        return Ok(vec![RecordBatch::from_pyarrow_bound(data)?]);
    }
    if data.is_instance(&pa.getattr(intern!(py, "Table"))?)? {
        return collect_batches(&data.call_method0(intern!(py, "to_batches"))?);
    }
    Err(PyTypeError::new_err(format!(
        "unsupported data type '{}': expected a pyarrow Table, RecordBatch, RecordBatchReader, \
         a list of RecordBatch, or an object implementing __arrow_c_stream__",
        data.get_type().name()?
    )))
}

#[cfg(not(tarpaulin_include))]
fn collect_stream(data: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    ArrowArrayStreamReader::from_pyarrow_bound(data)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| PyValueError::new_err(format!("failed to read Arrow stream: {e}")))
}

/// Build the one-row `SET` batch for `update`, typing each value by the
/// table schema so that e.g. a Python int lands in a float64 column.
#[cfg(not(tarpaulin_include))]
fn one_row_batch_from_dict(
    py: Python,
    schema: &Schema,
    updates: &Bound<'_, PyDict>,
) -> PyResult<RecordBatch> {
    if updates.is_empty() {
        return Err(PyValueError::new_err(
            "`updates` must name at least one column",
        ));
    }
    let pa = py.import(intern!(py, "pyarrow"))?;
    let mut fields = Vec::with_capacity(updates.len());
    let mut columns = Vec::with_capacity(updates.len());
    for (key, value) in updates.iter() {
        let name: String = key.extract().map_err(|_| {
            PyValueError::new_err(format!(
                "update column names must be str, got {}",
                key.repr().map(|r| r.to_string()).unwrap_or_default()
            ))
        })?;
        let field = schema.field_with_name(&name).map_err(|_| {
            PyValueError::new_err(format!("update column '{name}' is not in the table schema"))
        })?;
        let value = unwrap_scalars(&value, &pa.getattr(intern!(py, "Scalar"))?)?;
        let kwargs = PyDict::new(py);
        kwargs.set_item(intern!(py, "type"), field.data_type().to_pyarrow(py)?)?;
        let array = pa
            .call_method(
                intern!(py, "array"),
                (PyList::new(py, [&value])?,),
                Some(&kwargs),
            )
            .map_err(|e| {
                PyValueError::new_err(format!(
                    "cannot convert update value for column '{name}' to {}: {e}",
                    field.data_type()
                ))
            })?;
        let stored = array
            .get_item(0)
            .and_then(|v| v.call_method0(intern!(py, "as_py")))
            .map_err(|e| {
                PyValueError::new_err(format!(
                    "cannot read back update value for column '{name}' as {}: {e}",
                    field.data_type()
                ))
            })?;
        if let Some(reason) = misfit(field.data_type(), &value, &stored)? {
            return Err(PyValueError::new_err(format!(
                "update value {} for column '{name}' does not fit {} exactly: {reason} \
                 (stored as {})",
                value.repr()?,
                field.data_type(),
                stored.repr()?
            )));
        }
        columns.push(make_array(ArrayData::from_pyarrow_bound(&array)?));
        fields.push(field.clone());
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
        .map_err(|e| PyValueError::new_err(format!("invalid `updates`: {e}")))
}

/// `value` with every `pyarrow.Scalar`, at any depth of dicts, lists and
/// tuples, replaced by its `as_py()`.
#[cfg(not(tarpaulin_include))]
fn unwrap_scalars<'py>(
    value: &Bound<'py, PyAny>,
    scalar: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let py = value.py();
    if value.is_instance(scalar)? {
        return value.call_method0(intern!(py, "as_py"));
    }
    if let Ok(dict) = value.cast::<PyDict>() {
        let out = PyDict::new(py);
        for (k, v) in dict.iter() {
            out.set_item(k, unwrap_scalars(&v, scalar)?)?;
        }
        return Ok(out.into_any());
    }
    let is_tuple = value.is_instance_of::<PyTuple>();
    if is_tuple || value.is_instance_of::<PyList>() {
        let items = value
            .try_iter()?
            .map(|v| unwrap_scalars(&v?, scalar))
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(if is_tuple {
            PyTuple::new(py, items)?.into_any()
        } else {
            PyList::new(py, items)?.into_any()
        });
    }
    Ok(value.clone())
}

/// Why `value` does not survive the typed `pa.array` constructor for `dt`,
/// given `stored`, the `as_py()` of what it produced; `None` when it fits.
///
/// The constructor coerces silently: 1.5 into int64 stores 1, a numpy bool
/// into int64 stores 1, a datetime into date32 drops the time, a number into
/// a timestamp is read as epoch units, a coarser timestamp unit drops
/// sub-unit digits, and unknown struct keys are dropped. Python equality
/// accepts exact conversions (3 == 3.0);
/// timestamps are not compared whole because a naive input never equals its
/// UTC-aware stored form.
#[cfg(not(tarpaulin_include))]
fn misfit(
    dt: &DataType,
    value: &Bound<'_, PyAny>,
    stored: &Bound<'_, PyAny>,
) -> PyResult<Option<String>> {
    if value.is_none() || stored.is_none() {
        return Ok(None);
    }
    let py = value.py();
    match dt {
        DataType::Struct(children) => {
            let by_name = value.cast::<PyDict>().ok();
            if let Some(d) = &by_name {
                for key in d.keys() {
                    let known = key
                        .extract::<String>()
                        .is_ok_and(|k| children.iter().any(|c| c.name() == &k));
                    if !known {
                        return Ok(Some(format!("unknown struct field {}", key.repr()?)));
                    }
                }
            }
            let mut positional = match by_name {
                Some(_) => None,
                None => Some(value.try_iter()?),
            };
            for child in children {
                let v = match (&by_name, positional.as_mut()) {
                    (Some(d), _) => d.get_item(child.name())?,
                    (None, Some(it)) => it.next().transpose()?,
                    (None, None) => None,
                };
                if let Some(v) = v {
                    let s = stored.get_item(child.name())?;
                    if let Some(reason) = misfit(child.data_type(), &v, &s)? {
                        return Ok(Some(reason));
                    }
                }
            }
            Ok(None)
        }
        DataType::List(item) | DataType::LargeList(item) => {
            for (v, s) in value.try_iter()?.zip(stored.try_iter()?) {
                if let Some(reason) = misfit(item.data_type(), &v?, &s?)? {
                    return Ok(Some(reason));
                }
            }
            Ok(None)
        }
        dt if dt.is_numeric() && is_bool(value)? => Ok(Some("a bool is not a number".into())),
        DataType::Float16 | DataType::Float32 => {
            let (v, s): (f64, f64) = (value.extract()?, stored.extract()?);
            Ok((v.is_finite() && !s.is_finite())
                .then(|| "the value overflows the float type".into()))
        }
        dt if dt.is_numeric() => {
            let both_nan = stored.ne(stored)? && value.ne(value)?;
            Ok((!(stored.eq(value)? || both_nan)).then(|| "the value would change".into()))
        }
        DataType::Date32 | DataType::Date64 => {
            let datetime = py.import(intern!(py, "datetime"))?;
            let is_date = value.is_instance(&datetime.getattr(intern!(py, "date"))?)?;
            let is_datetime = value.is_instance(&datetime.getattr(intern!(py, "datetime"))?)?;
            Ok((!is_date || is_datetime).then(|| "expected a datetime.date".into()))
        }
        DataType::Timestamp(unit, tz) => {
            let datetime = py
                .import(intern!(py, "datetime"))?
                .getattr(intern!(py, "datetime"))?;
            if !value.is_instance(&datetime)? {
                return Ok(Some("expected a datetime.datetime".into()));
            }
            if tz.is_none() && !value.getattr(intern!(py, "tzinfo"))?.is_none() {
                return Ok(Some(
                    "a tz-aware datetime is ambiguous for a timestamp without a time zone".into(),
                ));
            }
            let nanos = intern!(py, "nanosecond");
            let micros = intern!(py, "microsecond");
            let truncated = (*unit != TimeUnit::Nanosecond
                && value.hasattr(nanos)?
                && !value.getattr(nanos)?.eq(0)?)
                || !stored.getattr(micros)?.eq(value.getattr(micros)?)?;
            Ok(truncated.then(|| "the timestamp unit would truncate the value".into()))
        }
        _ => Ok(None),
    }
}

#[cfg(not(tarpaulin_include))]
fn is_bool(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    if value.is_instance_of::<PyBool>() {
        return Ok(true);
    }
    let ty = value.get_type();
    let module: String = ty.getattr(intern!(value.py(), "__module__"))?.extract()?;
    let name = ty.name()?;
    Ok(module == "numpy" && (name == "bool" || name == "bool_"))
}

/// Accept record keys as `str` (empty partition path) or `(record_key, partition_path)`.
#[cfg(not(tarpaulin_include))]
fn to_hoodie_keys(keys: &Bound<'_, PyAny>) -> PyResult<Vec<HoodieKey>> {
    if keys.is_instance_of::<PyString>() {
        return Err(PyTypeError::new_err(
            "keys must be a list of record keys, not a single str",
        ));
    }
    keys.try_iter()?
        .map(|item| {
            let item = item?;
            if let Ok(record_key) = item.extract::<String>() {
                return Ok(HoodieKey {
                    record_key,
                    partition_path: String::new(),
                });
            }
            let (record_key, partition_path) =
                item.extract::<(String, String)>().map_err(|_| {
                    PyTypeError::new_err(format!(
                        "each key must be a str or a (record_key, partition_path) tuple, got {}",
                        item.get_type()
                            .name()
                            .map(|n| n.to_string())
                            .unwrap_or_default()
                    ))
                })?;
            Ok(HoodieKey {
                record_key,
                partition_path,
            })
        })
        .collect()
}

/// The timeline of a Hudi table, obtained from :meth:`HudiTable.get_timeline`.
///
/// Only the active timeline is read; archived instants are not returned.
#[cfg(not(tarpaulin_include))]
#[pyclass]
pub struct HudiTimeline {
    inner: Timeline,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiTimeline {
    /// Returns the completed ``commit`` instants. On a MOR table, compactions complete as commits.
    ///
    /// Parameters:
    ///     desc (bool): Sort by instant time in descending order instead of ascending.
    ///
    /// Returns:
    ///     List[HudiInstant]: The completed commit instants.
    #[pyo3(signature = (desc=false))]
    pub fn get_completed_commits(&self, desc: bool, py: Python) -> PyResult<Vec<HudiInstant>> {
        py.detach(|| {
            let instants = rt()
                .block_on(self.inner.get_completed_commits(desc))
                .map_err(PythonError::from)?;
            Ok(instants.iter().map(HudiInstant::from).collect())
        })
    }

    /// Returns the completed ``deltacommit`` instants. Empty for a COW table.
    ///
    /// Parameters:
    ///     desc (bool): Sort by instant time in descending order instead of ascending.
    ///
    /// Returns:
    ///     List[HudiInstant]: The completed delta commit instants.
    #[pyo3(signature = (desc=false))]
    pub fn get_completed_deltacommits(&self, desc: bool, py: Python) -> PyResult<Vec<HudiInstant>> {
        py.detach(|| {
            let instants = rt()
                .block_on(self.inner.get_completed_deltacommits(desc))
                .map_err(PythonError::from)?;
            Ok(instants.iter().map(HudiInstant::from).collect())
        })
    }

    /// Returns the completed ``replacecommit`` instants, such as overwrites and clustering.
    ///
    /// Parameters:
    ///     desc (bool): Sort by instant time in descending order instead of ascending.
    ///
    /// Returns:
    ///     List[HudiInstant]: The completed replace commit instants.
    #[pyo3(signature = (desc=false))]
    pub fn get_completed_replacecommits(
        &self,
        desc: bool,
        py: Python,
    ) -> PyResult<Vec<HudiInstant>> {
        py.detach(|| {
            let instants = rt()
                .block_on(self.inner.get_completed_replacecommits(desc))
                .map_err(PythonError::from)?;
            Ok(instants.iter().map(HudiInstant::from).collect())
        })
    }

    /// Returns the completed ``replacecommit`` instants whose commit metadata has
    /// ``operationType`` ``CLUSTER``.
    ///
    /// Reads the commit metadata of every completed replace commit, and raises
    /// ``HudiCoreError`` if one of them has no operation type.
    ///
    /// Parameters:
    ///     desc (bool): Sort by instant time in descending order instead of ascending.
    ///
    /// Returns:
    ///     List[HudiInstant]: The completed clustering instants.
    #[pyo3(signature = (desc=false))]
    pub fn get_completed_clustering_commits(
        &self,
        desc: bool,
        py: Python,
    ) -> PyResult<Vec<HudiInstant>> {
        py.detach(|| {
            let instants = rt()
                .block_on(self.inner.get_completed_clustering_commits(desc))
                .map_err(PythonError::from)?;
            Ok(instants.iter().map(HudiInstant::from).collect())
        })
    }

    /// Returns the commit metadata stored in the instant's timeline file, as JSON.
    ///
    /// Parameters:
    ///     instant (HudiInstant): A completed instant from this timeline.
    ///
    /// Returns:
    ///     str: The commit metadata as a JSON string.
    pub fn get_instant_metadata_in_json(
        &self,
        instant: &HudiInstant,
        py: Python,
    ) -> PyResult<String> {
        py.detach(|| {
            let commit_metadata = rt()
                .block_on(self.inner.get_instant_metadata_in_json(&instant.inner))
                .map_err(PythonError::from)?;
            Ok(commit_metadata)
        })
    }

    /// Returns the requested time of the latest completed commit, delta commit, or replace
    /// commit. Raises ``HudiCoreError`` if the table has no completed commit.
    ///
    /// The latest commit is the one with the greatest requested time. On table version 8 and
    /// above, commits can complete out of requested order, so this can differ from the latest
    /// completion time.
    ///
    /// Returns:
    ///     str: The requested time in the Hudi timeline format.
    pub fn get_latest_commit_time(&self, py: Python) -> PyResult<String> {
        py.detach(|| {
            let commit_time = self
                .inner
                .get_latest_commit_time()
                .map_err(PythonError::from)?;
            Ok(commit_time)
        })
    }

    /// Deprecated alias of :meth:`get_latest_commit_time`.
    ///
    /// .. deprecated:: 0.8.0
    ///     Use :meth:`get_latest_commit_time` instead.
    ///
    /// Returns:
    ///     str: The requested time in the Hudi timeline format.
    pub fn get_latest_commit_timestamp(&self, py: Python) -> PyResult<String> {
        warn_deprecated(
            py,
            c"HudiTimeline.get_latest_commit_timestamp is deprecated; use get_latest_commit_time",
        )?;
        self.get_latest_commit_time(py)
    }

    /// Returns the greatest completion time among the completed commits, delta commits and
    /// replace commits. Raises ``HudiCoreError`` if the table has no completed commit.
    ///
    /// Pass it to :meth:`HudiReadOptions.with_start_timestamp` as the checkpoint for the next
    /// incremental read, which then reads the commits that complete after it. That covers every
    /// commit not yet complete when this timeline was loaded as long as completion times
    /// increase: a commit that completes at or before the checkpoint, from a writer whose clock
    /// lags or in the same millisecond, is skipped.
    ///
    /// On table version 6, whose timeline records no completion times, returns the latest
    /// requested time, which is what incremental reads bound there. A commit requested earlier
    /// that was still pending when the timeline was loaded, as with concurrent writers, is then
    /// skipped.
    ///
    /// Where either can happen, start the next read from an earlier checkpoint and drop the rows
    /// already read, matched by ``_hoodie_commit_time`` and record key.
    ///
    /// Returns:
    ///     str: The completion time in the Hudi timeline format.
    pub fn get_latest_completion_time(&self, py: Python) -> PyResult<String> {
        py.detach(|| {
            let completion_time = self
                .inner
                .get_latest_completion_time()
                .map_err(PythonError::from)?;
            Ok(completion_time)
        })
    }

    /// Returns the Avro schema recorded in the latest completed commit's metadata.
    ///
    /// Raises ``HudiCoreError`` if the table has no completed commit or the commit metadata
    /// holds no schema. :meth:`HudiTable.get_schema_in_avro_str` instead falls back to the
    /// schema in the table config when the table has no completed commit.
    ///
    /// Returns:
    ///     str: The Avro schema as a JSON string.
    pub fn get_latest_avro_schema(&self, py: Python) -> PyResult<String> {
        py.detach(|| {
            let schema = rt()
                .block_on(self.inner.get_latest_avro_schema())
                .map_err(PythonError::from)?;
            Ok(schema)
        })
    }

    /// Returns the data schema, without Hudi meta fields, of the latest completed commit.
    ///
    /// Taken from the commit metadata, or, when the metadata holds no schema, from a base
    /// file referenced by the commit's write stats. Raises ``HudiCoreError`` if the table
    /// has no completed commit; :meth:`HudiTable.get_schema` instead falls back to the
    /// schema in the table config.
    ///
    /// Returns:
    ///     pyarrow.Schema: The schema of the latest commit.
    pub fn get_latest_schema(&self, py: Python) -> PyResult<Py<PyAny>> {
        py.detach(|| {
            rt().block_on(self.inner.get_latest_schema())
                .map_err(PythonError::from)
        })?
        .to_pyarrow(py)
        .map(|b| b.unbind())
    }
}

impl From<&Timeline> for HudiTimeline {
    fn from(t: &Timeline) -> Self {
        HudiTimeline {
            inner: t.to_owned(),
        }
    }
}

/// Builds hudi table from base_uri and options.
///
/// Parameters:
///     base_uri (str): location of a hudi table.
///     hudi_options (Optional[Dict[str, str]]): hudi options.
///     storage_options (Optional[Dict[str, str]]): storage_options.
///     options (Optional[Dict[str, str]]): hudi or storage options.
///
/// Returns:
///     HudiTable: An instance of hudi table.
#[cfg(not(tarpaulin_include))]
#[pyfunction]
#[pyo3(signature = (base_uri, hudi_options=None, storage_options=None, options=None))]
pub fn build_hudi_table(
    py: Python,
    base_uri: String,
    hudi_options: Option<HashMap<String, String>>,
    storage_options: Option<HashMap<String, String>>,
    options: Option<HashMap<String, String>>,
) -> PyResult<HudiTable> {
    let inner = py.detach(|| {
        rt().block_on(
            TableBuilder::from_base_uri(&base_uri)
                .with_hudi_options(hudi_options.unwrap_or_default())
                .with_storage_options(storage_options.unwrap_or_default())
                .with_options(options.unwrap_or_default())
                .build(),
        )
        .map_err(PythonError::from)
    })?;
    Ok(HudiTable { inner })
}

#[cfg(not(tarpaulin_include))]
#[pyfunction]
pub fn _config_keys() -> HashMap<String, Vec<(String, String)>> {
    fn collect<E>() -> Vec<(String, String)>
    where
        E: ::strum::IntoEnumIterator + AsRef<str>,
        for<'a> &'a E: Into<&'static str>,
    {
        E::iter()
            .map(|v| {
                let pascal: &'static str = (&v).into();
                (pascal_to_screaming_snake(pascal), v.as_ref().to_string())
            })
            .collect()
    }

    let mut out = HashMap::new();
    out.insert("HudiTableConfig".to_string(), collect::<HudiTableConfig>());
    out.insert("HudiReadConfig".to_string(), collect::<HudiReadConfig>());
    out.insert("HudiPlanConfig".to_string(), collect::<HudiPlanConfig>());
    out
}

fn pascal_to_screaming_snake(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 4);
    let chars: Vec<char> = input.chars().collect();
    for (i, &ch) in chars.iter().enumerate() {
        let is_boundary = i > 0
            && ch.is_uppercase()
            && (chars[i - 1].is_lowercase()
                || (i + 1 < chars.len() && chars[i + 1].is_lowercase()));
        if is_boundary {
            out.push('_');
        }
        for upper_ch in ch.to_uppercase() {
            out.push(upper_ch);
        }
    }
    out
}

#[cfg(not(tarpaulin_include))]
pub fn rt() -> &'static Runtime {
    static TOKIO_RT: AtomicPtr<ProcessRuntime> = AtomicPtr::new(std::ptr::null_mut());
    runtime_for_process(&TOKIO_RT, std::process::id())
}

struct ProcessRuntime {
    pid: u32,
    runtime: Runtime,
}

/// The runtime in `slot` built by process `pid`. A runtime does not survive `fork`: the
/// child has none of its worker threads (and on macOS none of its kqueue), so
/// a forked child builds its own. The parent's runtime is leaked rather than
/// dropped, since dropping it would join threads that do not exist in the child.
/// A lock-free swap keeps a lock held by another parent thread at fork time from
/// deadlocking the child.
fn runtime_for_process(slot: &'static AtomicPtr<ProcessRuntime>, pid: u32) -> &'static Runtime {
    loop {
        let current = slot.load(Ordering::Acquire);
        // SAFETY: a stored pointer comes from `Box::into_raw` and is never freed.
        if let Some(existing) = unsafe { current.as_ref() }
            && existing.pid == pid
        {
            return &existing.runtime;
        }
        let runtime = Runtime::new().expect("Failed to create a tokio runtime.");
        let fresh = Box::into_raw(Box::new(ProcessRuntime { pid, runtime }));
        match slot.compare_exchange(current, fresh, Ordering::AcqRel, Ordering::Acquire) {
            // SAFETY: `fresh` is now stored, so it is never freed.
            Ok(_) => return unsafe { &(*fresh).runtime },
            Err(_) => {
                // SAFETY: the swap failed, so `fresh` was never shared.
                let lost = unsafe { Box::from_raw(fresh) };
                lost.runtime.shutdown_background();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        HudiRecordBatchStream, HudiWriteResult, OneOrMany, ProcessRuntime, PyErrorClass,
        RecordBatchBoxStream, StreamReader, conform_batch, default_table_name, has_sub_microsecond,
        is_unnamed_pandas_index, last_path_segment, next_batch, normalize_batch,
        pascal_to_screaming_snake, peek_schema, py_error_class, run_on_runtime,
        runtime_for_process, to_core_filters, writable_field, writable_type,
    };
    use arrow::array::{
        Array, ArrayRef, DictionaryArray, Int8Array, Int64Array, LargeListArray, LargeStringArray,
        ListArray, StringArray, StructArray, TimestampMicrosecondArray, TimestampNanosecondArray,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::{DataType, Field, Fields, Schema, TimeUnit};
    use arrow::error::ArrowError;
    use arrow::record_batch::{RecordBatch, RecordBatchReader};
    use hudi::WriteResult;
    use hudi::config::error::ConfigError;
    use hudi::error::{CoreError, Result as HudiResult, WriteConflictReason};
    use hudi::expr::ExprOperator;
    use hudi::expr::filter::Filter;
    use hudi::object_store;
    use hudi::storage::error::StorageError;
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::AtomicPtr;
    use tokio::sync::Mutex;

    #[test]
    fn runtime_for_process_is_rebuilt_when_the_process_changes() {
        // A slot of its own, so the binding's runtime and other tests cannot interfere.
        static SLOT: AtomicPtr<ProcessRuntime> = AtomicPtr::new(std::ptr::null_mut());
        let parent = runtime_for_process(&SLOT, 1);
        assert!(std::ptr::eq(parent, runtime_for_process(&SLOT, 1)));

        let child = runtime_for_process(&SLOT, 2);
        assert!(!std::ptr::eq(parent, child));
        assert!(std::ptr::eq(child, runtime_for_process(&SLOT, 2)));
        let spawned = child.block_on(async { tokio::spawn(async { 7 }).await });
        assert_eq!(spawned.unwrap(), 7);
    }

    #[test]
    fn runtime_for_process_is_shared_by_threads_racing_to_build_it() {
        static SLOT: AtomicPtr<ProcessRuntime> = AtomicPtr::new(std::ptr::null_mut());
        let start = std::sync::Barrier::new(8);
        let runtimes: Vec<_> = std::thread::scope(|s| {
            let racers: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        start.wait();
                        runtime_for_process(&SLOT, 1)
                    })
                })
                .collect();
            racers.into_iter().map(|r| r.join().unwrap()).collect()
        });
        assert!(runtimes.iter().all(|r| std::ptr::eq(*r, runtimes[0])));
        assert!(std::ptr::eq(runtimes[0], runtime_for_process(&SLOT, 1)));
    }

    /// Columns are relabelled by position, so a batch whose columns are the read
    /// schema's in another order is refused even when their types agree.
    #[test]
    fn conform_batch_refuses_columns_in_another_order() {
        let field = |name: &str| Field::new(name, DataType::Utf8, true);
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![field("id"), field("city")])),
            vec![
                Arc::new(StringArray::from(vec!["t1"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["sf"])),
            ],
        )
        .unwrap();
        let swapped = Arc::new(Schema::new(vec![field("city"), field("id")]));
        let err = conform_batch(batch.clone(), &swapped).unwrap_err();
        assert!(err.to_string().contains("not the read schema's"), "{err}");

        let relabelled = Arc::new(Schema::new(vec![
            field("id").with_metadata(HashMap::from([("k".into(), "v".into())])),
            field("city"),
        ]));
        let conformed = conform_batch(batch, &relabelled).unwrap();
        assert_eq!(conformed.schema_ref(), &relabelled);
    }

    fn int_batch(values: Vec<i64>) -> RecordBatch {
        RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(values)) as ArrayRef)]).unwrap()
    }

    /// A stream that panics if polled again after it ends, as `unfold` does.
    fn stream_of(items: Vec<HudiResult<RecordBatch>>) -> Arc<Mutex<RecordBatchBoxStream>> {
        let stream = futures::stream::unfold(items.into_iter(), |mut items| async move {
            items.next().map(|item| (item, items))
        });
        HudiRecordBatchStream::from_stream(Box::pin(stream), None).inner
    }

    fn unsupported() -> CoreError {
        CoreError::Unsupported("boom".to_string())
    }

    #[test]
    fn next_batch_yields_each_item_and_then_none_again() {
        let stream = stream_of(vec![Ok(int_batch(vec![1])), Err(unsupported())]);
        assert_eq!(next_batch(&stream).unwrap().unwrap(), int_batch(vec![1]));
        assert!(matches!(
            next_batch(&stream),
            Some(Err(CoreError::Unsupported(_)))
        ));
        assert!(next_batch(&stream).is_none());
        assert!(next_batch(&stream).is_none());
    }

    #[test]
    fn peek_schema_puts_the_first_batch_back() {
        let schema = peek_schema(&stream_of(vec![])).unwrap();
        assert!(schema.fields().is_empty());

        let err = peek_schema(&stream_of(vec![Err(unsupported())])).unwrap_err();
        assert!(matches!(err, CoreError::Unsupported(_)), "{err}");

        let (first, second) = (int_batch(vec![1]), int_batch(vec![2, 3]));
        let stream = stream_of(vec![Ok(first.clone()), Ok(second.clone())]);
        assert_eq!(peek_schema(&stream).unwrap(), first.schema());
        assert_eq!(next_batch(&stream).unwrap().unwrap(), first);
        assert_eq!(next_batch(&stream).unwrap().unwrap(), second);
        assert!(next_batch(&stream).is_none());
    }

    #[test]
    fn run_on_runtime_reports_a_failed_task() {
        assert_eq!(run_on_runtime(async { 7 }).unwrap(), 7);
        fn fail() -> i32 {
            panic!("boom")
        }
        let err = run_on_runtime(async { fail() }).unwrap_err();
        assert!(
            matches!(&err, CoreError::ReadFileSliceError(m) if m.starts_with("the read task failed")),
            "{err}"
        );
    }

    #[test]
    fn stream_reader_exports_batches_under_the_declared_schema() {
        let batch = int_batch(vec![1]);
        // Equal to the batch's schema but another allocation.
        let schema = Arc::new(batch.schema().as_ref().clone());
        let mut reader = StreamReader {
            stream: stream_of(vec![Ok(batch.clone()), Err(unsupported())]),
            schema: schema.clone(),
        };
        assert!(Arc::ptr_eq(&reader.schema(), &schema));
        let exported = reader.next().unwrap().unwrap();
        assert!(Arc::ptr_eq(&exported.schema(), &batch.schema()));
        let err = reader.next().unwrap().unwrap_err();
        assert!(matches!(err, ArrowError::ExternalError(_)), "{err}");
        assert!(reader.next().is_none());
    }

    #[test]
    fn writable_field_rewrites_nested_types_and_keeps_names_and_metadata() {
        let metadata = HashMap::from([("k".to_string(), "v".to_string())]);
        let item =
            Arc::new(Field::new("item", DataType::Utf8View, true).with_metadata(metadata.clone()));
        let field = Arc::new(
            Field::new(
                "f",
                DataType::Struct(Fields::from(vec![
                    Field::new("tags", DataType::LargeList(item), true),
                    Field::new(
                        "kind",
                        DataType::Dictionary(
                            Box::new(DataType::Int8),
                            Box::new(DataType::LargeUtf8),
                        ),
                        true,
                    ),
                    Field::new("n", DataType::Int64, true),
                ])),
                false,
            )
            .with_metadata(metadata.clone()),
        );

        let written = writable_field(&field).unwrap();
        assert_eq!(written.name(), "f");
        assert!(!written.is_nullable());
        assert_eq!(written.metadata(), &metadata);
        let DataType::Struct(children) = written.data_type() else {
            panic!("expected struct, got {}", written.data_type());
        };
        let DataType::List(item) = children[0].data_type() else {
            panic!("expected list, got {}", children[0].data_type());
        };
        assert_eq!(item.name(), "item");
        assert_eq!(item.data_type(), &DataType::Utf8);
        assert_eq!(item.metadata(), &metadata);
        assert_eq!(children[1].data_type(), &DataType::Utf8);
        assert_eq!(children[2].data_type(), &DataType::Int64);

        let plain = Arc::new(Field::new(
            "n",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ));
        assert!(writable_field(&plain).is_none());
    }

    #[test]
    fn unnamed_pandas_index_detection() {
        assert!(is_unnamed_pandas_index("__index_level_0__"));
        assert!(is_unnamed_pandas_index("__index_level_12__"));
        assert!(!is_unnamed_pandas_index("__index_level___"));
        assert!(!is_unnamed_pandas_index("__index_level_x__"));
        assert!(!is_unnamed_pandas_index("id"));
    }

    #[test]
    fn writable_type_maps_leaf_types() {
        let utc: Option<Arc<str>> = Some("UTC".into());
        for (from, to) in [
            (DataType::LargeBinary, Some(DataType::Binary)),
            (DataType::BinaryView, Some(DataType::Binary)),
            (
                DataType::Timestamp(TimeUnit::Nanosecond, utc.clone()),
                Some(DataType::Timestamp(TimeUnit::Microsecond, utc.clone())),
            ),
            (
                DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Int64)),
                Some(DataType::Int64),
            ),
            (DataType::Timestamp(TimeUnit::Microsecond, utc), None),
            (DataType::Binary, None),
            (DataType::Int64, None),
            (
                DataType::Struct(Fields::from(vec![Field::new("n", DataType::Int64, true)])),
                None,
            ),
        ] {
            assert_eq!(writable_type(&from), to, "for {from}");
        }

        // A large list narrows to a list even when its item is already writable.
        let item = Arc::new(Field::new("element", DataType::Int64, false));
        assert_eq!(
            writable_type(&DataType::LargeList(item.clone())),
            Some(DataType::List(item))
        );
    }

    fn nanos(values: Vec<Option<i64>>) -> TimestampNanosecondArray {
        TimestampNanosecondArray::from(values)
    }

    fn list_of(values: TimestampNanosecondArray) -> ArrayRef {
        let field = Arc::new(Field::new("item", values.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths([values.len()]);
        Arc::new(ListArray::new(field, offsets, Arc::new(values), None))
    }

    fn large_list_of(values: TimestampNanosecondArray) -> ArrayRef {
        let field = Arc::new(Field::new("item", values.data_type().clone(), true));
        let offsets = OffsetBuffer::from_lengths([values.len()]);
        Arc::new(LargeListArray::new(field, offsets, Arc::new(values), None))
    }

    fn struct_of(values: TimestampNanosecondArray) -> ArrayRef {
        let field = Arc::new(Field::new("ts", values.data_type().clone(), true));
        Arc::new(StructArray::from(vec![(
            field,
            Arc::new(values) as ArrayRef,
        )]))
    }

    fn dictionary_of(values: TimestampNanosecondArray) -> ArrayRef {
        let keys = Int8Array::from_iter_values(0..values.len() as i8);
        Arc::new(DictionaryArray::new(keys, Arc::new(values)))
    }

    #[test]
    fn has_sub_microsecond_checks_values_at_any_depth() {
        let whole = || nanos(vec![Some(2_000), None]);
        let partial = || nanos(vec![Some(2_000), Some(2_001)]);
        assert!(!has_sub_microsecond(&whole()));
        assert!(has_sub_microsecond(&partial()));
        for wrap in [list_of, large_list_of, struct_of, dictionary_of] {
            assert!(!has_sub_microsecond(wrap(whole()).as_ref()));
            assert!(has_sub_microsecond(wrap(partial()).as_ref()));
        }
        // Values outside a slice and unused dictionary values are ignored.
        let lists = ListArray::new(
            Arc::new(Field::new(
                "item",
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            )),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(nanos(vec![Some(1), Some(2_000)])),
            None,
        );
        assert!(!has_sub_microsecond(&lists.slice(1, 1)));
        assert!(has_sub_microsecond(&lists.slice(0, 1)));
        let unused = DictionaryArray::new(
            Int8Array::from(vec![1]),
            Arc::new(nanos(vec![Some(1), Some(2_000)])),
        );
        assert!(!has_sub_microsecond(&unused));
        // Only nanosecond timestamps can hold sub-microsecond digits.
        assert!(!has_sub_microsecond(&TimestampMicrosecondArray::from(
            vec![1]
        )));
        assert!(!has_sub_microsecond(&Int64Array::from(vec![1])));
    }

    fn batch(columns: Vec<(&str, ArrayRef)>, pandas: bool) -> RecordBatch {
        let fields: Vec<Field> = columns
            .iter()
            .map(|(name, c)| Field::new(*name, c.data_type().clone(), true))
            .collect();
        let metadata = if pandas {
            HashMap::from([("pandas".to_string(), "{}".to_string())])
        } else {
            HashMap::new()
        };
        let schema = Arc::new(Schema::new_with_metadata(fields, metadata));
        RecordBatch::try_new(schema, columns.into_iter().map(|(_, c)| c).collect()).unwrap()
    }

    #[test]
    fn normalize_batch_returns_a_writable_batch_unchanged() {
        let input = batch(
            vec![
                ("id", Arc::new(StringArray::from(vec!["a"]))),
                ("__index_level_0__", Arc::new(Int64Array::from(vec![0]))),
            ],
            false,
        );
        let output = normalize_batch(input.clone()).unwrap();
        assert!(Arc::ptr_eq(&input.schema(), &output.schema()));
    }

    #[test]
    fn normalize_batch_drops_pandas_index_and_casts_columns() {
        let input = batch(
            vec![
                ("__index_level_0__", Arc::new(Int64Array::from(vec![5]))),
                ("id", Arc::new(LargeStringArray::from(vec!["a"]))),
                ("ts", list_of(nanos(vec![Some(3_000), None]))),
            ],
            true,
        );
        let output = normalize_batch(input.clone()).unwrap();
        assert_eq!(output.schema().metadata(), input.schema().metadata());
        let names: Vec<_> = output
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        assert_eq!(names, ["id", "ts"]);
        assert_eq!(output.column(0).data_type(), &DataType::Utf8);
        let DataType::List(item) = output.column(1).data_type() else {
            panic!("expected list, got {}", output.column(1).data_type());
        };
        assert_eq!(
            item.data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        let values = output
            .column(1)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        let values = values
            .values()
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), [Some(3), None]);
    }

    #[test]
    fn normalize_batch_keeps_row_count_when_only_the_index_was_present() {
        let input = batch(
            vec![(
                "__index_level_0__",
                Arc::new(Int64Array::from(vec![0, 1, 2])),
            )],
            true,
        );
        let output = normalize_batch(input).unwrap();
        assert_eq!((output.num_columns(), output.num_rows()), (0, 3));
    }

    #[test]
    fn normalize_batch_rejects_sub_microsecond_timestamps() {
        for column in [
            Arc::new(nanos(vec![Some(1)])) as ArrayRef,
            struct_of(nanos(vec![Some(1_000_001)])),
        ] {
            let err = normalize_batch(batch(vec![("ts", column)], false)).unwrap_err();
            assert!(
                err.contains("column 'ts' has timestamps with sub-microsecond"),
                "{err}"
            );
        }
    }

    #[test]
    fn write_results_convert_to_python_counts() {
        let rewrite = HudiWriteResult::from(WriteResult {
            requested_time: Some("20240101000000000".to_string()),
            completion_time: None,
            num_writes: 4,
            num_updates: 1,
            num_inserts: 2,
            num_deletes: 3,
        });
        assert_eq!(rewrite.requested_time.as_deref(), Some("20240101000000000"));
        assert_eq!(
            (
                rewrite.num_writes,
                rewrite.num_updates,
                rewrite.num_inserts,
                rewrite.num_deletes
            ),
            (4, 1, 2, 3)
        );
    }

    #[test]
    fn last_path_segment_names_the_table_directory() {
        assert_eq!(last_path_segment("/data/trips"), "trips");
        assert_eq!(last_path_segment("file:///data/trips//"), "trips");
        assert_eq!(last_path_segment("s3://bucket/warehouse/trips"), "trips");
        assert_eq!(last_path_segment("trips"), "trips");
    }

    fn filter_parts(f: &Filter) -> (&str, ExprOperator, Vec<&str>) {
        let values = f.values.iter().map(String::as_str).collect();
        (f.field.as_str(), f.operator, values)
    }

    #[test]
    fn to_core_filters_splits_a_string_and_keeps_list_values_exact() {
        let filters = to_core_filters(vec![
            ("city".into(), "=".into(), OneOrMany::One("sf".into())),
            ("city".into(), "IN".into(), OneOrMany::One("sf, la".into())),
            (
                "city".into(),
                "IN".into(),
                OneOrMany::Many(vec!["sf, la".into(), " ny ".into()]),
            ),
            (
                "city".into(),
                "not in".into(),
                OneOrMany::Many(vec!["sf".into()]),
            ),
        ])
        .unwrap();
        let parts: Vec<_> = filters.iter().map(filter_parts).collect();
        assert_eq!(
            parts,
            [
                ("city", ExprOperator::Eq, vec!["sf"]),
                ("city", ExprOperator::In, vec!["sf", "la"]),
                ("city", ExprOperator::In, vec!["sf, la", " ny "]),
                ("city", ExprOperator::NotIn, vec!["sf"]),
            ]
        );
    }

    #[test]
    fn to_core_filters_rejects_a_list_for_a_single_value_operator() {
        let err = to_core_filters(vec![(
            "city".into(),
            ">=".into(),
            OneOrMany::Many(vec!["sf".into()]),
        )])
        .unwrap_err();
        assert_eq!(
            err.to_string(),
            "Data type error: Operator >= takes a single string value for field 'city', not a \
             list; only IN and NOT IN take a list"
        );
        let err = to_core_filters(vec![("city".into(), "IN".into(), OneOrMany::Many(vec![]))])
            .unwrap_err();
        assert!(
            err.to_string().contains("requires at least one value"),
            "{err}"
        );
    }

    #[test]
    fn default_table_name_reads_the_resolved_directory_name() {
        assert_eq!(default_table_name("lake/trips"), "trips");
        // A relative path resolves to a percent-encoded file:// URL.
        assert_eq!(default_table_name("lake/my trips/"), "my trips");
        if cfg!(not(windows)) {
            assert_eq!(default_table_name("file:///lake/my%20trips/"), "my trips");
        }
        assert_eq!(default_table_name("s3://bucket/my%20trips"), "my%20trips");
    }

    #[test]
    fn py_error_class_maps_each_core_error_kind() {
        let msg = || "m".to_string();
        let storage = |e| CoreError::Storage(e);
        let object_store_error = object_store::Error::Generic {
            store: "s",
            source: "boom".into(),
        };
        let path_error = object_store::path::Path::parse("a//b").unwrap_err();
        let io_error = std::io::Error::other("boom");
        for (err, class) in [
            (CoreError::TableNotFound(msg()), PyErrorClass::TableNotFound),
            (CoreError::Schema(msg()), PyErrorClass::SchemaMismatch),
            (CoreError::Unsupported(msg()), PyErrorClass::Unsupported),
            (
                CoreError::WriteConflict {
                    reason: WriteConflictReason::InstantLost,
                    message: msg(),
                },
                PyErrorClass::WriteConflict(WriteConflictReason::InstantLost),
            ),
            (
                CoreError::WriteConflict {
                    reason: WriteConflictReason::ConflictingWrite,
                    message: msg(),
                },
                PyErrorClass::WriteConflict(WriteConflictReason::ConflictingWrite),
            ),
            (
                CoreError::Config(ConfigError::ParseLine(msg())),
                PyErrorClass::InvalidConfig,
            ),
            (storage(object_store_error.into()), PyErrorClass::Storage),
            (storage(path_error.into()), PyErrorClass::Storage),
            (storage(io_error.into()), PyErrorClass::Storage),
            (storage(StorageError::Creation(msg())), PyErrorClass::Core),
            (
                storage(StorageError::AlreadyExists(msg(), "exists".into())),
                PyErrorClass::Core,
            ),
            (
                storage(StorageError::InvalidColumn(msg())),
                PyErrorClass::Core,
            ),
            (CoreError::Write(msg()), PyErrorClass::Core),
            (CoreError::TimelineNoCommit, PyErrorClass::Core),
        ] {
            assert_eq!(py_error_class(&err), class, "{err:?}");
        }
    }

    #[test]
    fn pascal_to_screaming_snake_basic() {
        assert_eq!(
            pascal_to_screaming_snake("BaseFileFormat"),
            "BASE_FILE_FORMAT"
        );
        assert_eq!(pascal_to_screaming_snake("TableName"), "TABLE_NAME");
        assert_eq!(pascal_to_screaming_snake("URLEncoded"), "URL_ENCODED");
        assert_eq!(pascal_to_screaming_snake("A"), "A");
    }

    #[cfg(not(tarpaulin_include))]
    fn file_slice(partition_path: &str) -> super::HudiFileSlice {
        super::HudiFileSlice {
            file_id: "fg-0".to_string(),
            partition_path: partition_path.to_string(),
            base_instant_time: "20240101000000000".to_string(),
            base_file_name: "fg-0_0-1-1_20240101000000000.parquet".to_string(),
            base_file_size: 0,
            base_file_byte_size: 0,
            log_file_names: vec![".fg-0_20240101000000000.log.1_0-1-1".to_string()],
            log_file_sizes: vec![0],
            num_records: 0,
            column_stats: None,
        }
    }

    #[cfg(not(tarpaulin_include))]
    #[test]
    fn file_slice_relative_paths_use_forward_slashes() {
        let slice = file_slice("a=1/b=2");
        assert_eq!(
            slice.base_file_relative_path(),
            "a=1/b=2/fg-0_0-1-1_20240101000000000.parquet"
        );
        assert_eq!(
            slice.log_files_relative_paths(),
            vec!["a=1/b=2/.fg-0_20240101000000000.log.1_0-1-1"]
        );

        let slice = file_slice("");
        assert_eq!(
            slice.base_file_relative_path(),
            "fg-0_0-1-1_20240101000000000.parquet"
        );
        assert_eq!(
            slice.log_files_relative_paths(),
            vec![".fg-0_20240101000000000.log.1_0-1-1"]
        );
    }

    #[cfg(not(tarpaulin_include))]
    #[test]
    fn log_only_file_slice_has_no_base_file_path() {
        for partition_path in ["", "a=1/b=2"] {
            let mut slice = file_slice(partition_path);
            slice.base_file_name = String::new();
            assert_eq!(slice.base_file_relative_path(), "");

            let inner = slice.to_file_slice().unwrap();
            assert!(inner.base_file.is_none());
            assert_eq!(inner.file_id(), "fg-0");
            assert_eq!(inner.partition_path, partition_path);
            assert_eq!(inner.log_files.len(), 1);
        }
    }
}

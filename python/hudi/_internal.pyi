#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.
"""Type stubs and API reference for the ``hudi`` package.

Resources:

- Quick start: https://hudi.apache.org/docs/python-rust-quick-start-guide, and the shorter
  README quick start at https://github.com/apache/hudi-rs#quick-start.
- Python user guide, one page per task:
  https://github.com/apache/hudi-rs/blob/main/docs/python/README.md.
- Python API reference: the docstrings in this file.
- Rust API reference: https://docs.rs/hudi (also https://docs.rs/hudi-core and
  https://docs.rs/hudi-datafusion).
- Runnable Rust example:
  https://github.com/apache/hudi-rs/blob/main/crates/core/examples/table_writes.rs.
- Reader semantics: https://github.com/apache/hudi-rs/blob/main/docs/reader-spec.md.
  Writer design: https://github.com/apache/hudi-rs/blob/main/docs/writer-design.md.
- Packages: https://pypi.org/project/hudi/ and https://crates.io/crates/hudi.
  Source: https://github.com/apache/hudi-rs.
- Hudi concepts (timeline, table types, query types): https://hudi.apache.org/docs/overview.
"""

from dataclasses import dataclass
from typing import (
    Any,
    ClassVar,
    Dict,
    List,
    Literal,
    Optional,
    Protocol,
    Sequence,
    Tuple,
    Union,
)

import pyarrow  # type: ignore[import-untyped]

from hudi._dataset import HudiDataset

__version__: str

class _ArrowStreamExportable(Protocol):
    def __arrow_c_stream__(self, requested_schema: Any = None) -> Any: ...

WriteData = Union[
    "pyarrow.Table",
    "pyarrow.RecordBatch",
    "pyarrow.RecordBatchReader",
    List["pyarrow.RecordBatch"],
    _ArrowStreamExportable,
]
"""Tabular input accepted by the :class:`HudiTable` write methods."""

def _config_keys() -> Dict[str, List[Tuple[str, str]]]: ...

class HudiCoreError(Exception):
    """
    Raised for errors from the Hudi core library.

    The failures callers most often handle raise a subclass, so ``except HudiCoreError``
    catches every one of them. Errors raised through DataFusion keep this base class.
    """

class HudiTableNotFoundError(HudiCoreError):
    """
    No Hudi table exists at the base URI: it has neither ``.hoodie/hoodie.properties``
    nor its backup.
    """

class HudiSchemaMismatchError(HudiCoreError):
    """
    A schema error, most often data, a filter or a projection that does not match the
    table's schema, such as an append or upsert whose columns differ from the table's or
    a filter on a column the table lacks. A table schema or stored data that cannot be
    interpreted raises it too.
    """

class HudiUnsupportedError(HudiCoreError):
    """
    The table, config or operation is valid Hudi but not supported here, such as an
    upsert with ``update_columns`` on a merge-on-read table, or an incremental read whose
    window reaches archived commits.
    """

class HudiWriteConflictError(HudiCoreError):
    """
    Another writer's action conflicts with this write, so it stopped before committing.
    It changed no rows; a pending instant may remain for rollback.

    Another writer may have started the same instant, or a failed write left an instant
    file behind; or another writer completed, rolled back or changed what this write
    depends on. Make sure no other writer is running on the table before retrying. Table
    creation writes the metadata table's first instants under fixed names, so a conflict
    there comes from files a failed creation left behind, and every retry fails the same
    way until they are removed.

    ``reason`` says whether the write's instant is still the caller's.
    ``"instant_lost"``: another writer started, completed or rolled back the instant,
    may roll it back, or is writing to the table, or a pending rollback targets it, so
    do not recommit it: finish a pending rollback with ``rollback`` and write again
    under a new instant.
    ``"conflicting_write"``: the instant is still the caller's, but another
    writer's commit changed a file group it writes or the table's schema, so roll it
    back and write again against the table's current state, or give up.
    """

    reason: Literal["instant_lost", "conflicting_write"]

class HudiInvalidConfigError(HudiCoreError):
    """
    A config value cannot be parsed or is not one the config accepts, or a user option
    conflicts with the table's ``hoodie.properties``.
    """

class HudiStorageError(HudiCoreError):
    """
    A storage operation failed, such as denied access or a network error. A data file
    that fails to open or decode during a read raises :class:`HudiCoreError` instead.
    """

class HudiQueryType:
    """Selects the read semantic on :class:`HudiReadOptions`."""

    Snapshot: ClassVar["HudiQueryType"]
    Incremental: ClassVar["HudiQueryType"]

    @property
    def name(self) -> str:
        """The member name, ``"Snapshot"`` or ``"Incremental"``."""
        ...
    @property
    def value(self) -> str:
        """The config value stored under ``hoodie.read.query.type``, ``"snapshot"`` or ``"incremental"``."""
        ...

@dataclass(init=False)
class HudiReadOptions:
    """
    Options for all Hudi read APIs (snapshot, time-travel, incremental, eager and streaming).

    Mirrors the Rust ``ReadOptions`` struct shape: three stored attributes,
    ``filters``, ``projection`` and ``hudi_options``, plus the version set with
    ``with_as_of_version`` and read back with ``as_of_version()``. All other knobs
    (query type, timestamps, batch size) are set via the chainable ``with_*``
    builders, which insert into ``hudi_options`` under the matching
    ``HudiReadConfig`` key. Typed accessors (``query_type()``, ``as_of_timestamp()``,
    etc.) read back from the bag.

    Attributes:
        filters (List[Tuple[str, str, Union[str, List[str]]]]): Column filters as ``(field, op, value)``
            tuples. ``IN`` and ``NOT IN`` values are returned as a list, also when set as a string.
        projection (Optional[List[str]]): Column names to read. If None, all columns are read.
        hudi_options (Dict[str, str]): Per-read Hudi configs (``hoodie.*``).
    """

    filters: List[Tuple[str, str, Union[str, List[str]]]]
    projection: Optional[List[str]]
    hudi_options: Dict[str, str]

    def __init__(
        self,
        filters: Optional[List[Tuple[str, str, Union[str, Sequence[str]]]]] = None,
        projection: Optional[List[str]] = None,
        hudi_options: Optional[Dict[str, str]] = None,
    ):
        """
        Initializes the HudiReadOptions.

        Parameters:
            filters (Optional[List[Tuple[str, str, Union[str, Sequence[str]]]]]): Column filters as
                ``(field, op, value)`` tuples, with ``value`` as in :meth:`with_filters`. Parsed
                and cardinality-validated immediately; an unrecognized operator or empty ``IN`` /
                ``NOT IN`` value list raises ``HudiCoreError``.
            projection (Optional[List[str]]): Column names to read. If None, all columns are read.
            hudi_options (Optional[Dict[str, str]]): Per-read Hudi configs (``hoodie.*``).
        """
        ...

    # Builders return a new HudiReadOptions for chaining.
    def with_query_type(self, query_type: HudiQueryType) -> "HudiReadOptions":
        """Set the query type. Stored under ``hoodie.read.query.type``; defaults to snapshot when unset."""
        ...
    def with_as_of_timestamp(self, timestamp: str) -> "HudiReadOptions":
        """
        Set the timestamp for a snapshot (time-travel) read. Stored under
        ``hoodie.read.as.of.timestamp``; a snapshot read without it reads the latest commit.

        The value is parsed when the read runs, not here. Accepted formats are the Hudi
        timeline format (``yyyyMMddHHmmssSSS`` or ``yyyyMMddHHmmss``), epoch time in seconds,
        milliseconds, microseconds or nanoseconds, and RFC 3339 (``2024-03-15T14:25:30Z``).
        Epoch and RFC 3339 values are converted to the table's timeline timezone
        (``hoodie.table.timeline.timezone``).

        A read fails when the timestamp is older than the latest clean allows, since the
        cleaner may have deleted files the snapshot needs. With ``KEEP_LATEST_FILE_VERSIONS``
        only timestamps before the first active commit are refused; a later as-of may still
        miss file versions the cleaner removed.
        """
        ...
    def with_as_of_version(self, version: int) -> "HudiReadOptions":
        """
        Set the version a snapshot (time-travel) read reads as of.

        Version ``n`` is the table after its ``n``-th completed commit, counting from 0 at
        the first. Every commit counts, compactions and clustering included, as
        :meth:`HudiTable.get_history` numbers them; each entry there carries its ``version``.
        From table version 8, commits are numbered in the order they completed and the read
        sees exactly the commits up to version ``n``, so a version keeps its number and its
        rows until the table is restored, its latest commit is rolled back, or it is
        archived. On table version 6, which records no completion times, commits are
        numbered in requested order and the read plans what :meth:`with_as_of_timestamp`
        plans at the version's ``requested_time``, though it is refused in more cases; a
        pending log compaction is not counted as pending there, and renumbers the versions
        after it when it completes. The cleaner limits it as it limits a read as of a
        timestamp; from table version 8 the read is also refused when the cleaner may have
        removed the files from before a commit that was requested before the version's
        commit and completed after it. After a clean that keeps the latest file versions,
        which records no commit to retain, a version that leaves out a commit requested
        before that clean is refused on any table version, where a read as of a timestamp
        is checked only against the first active commit.

        The read raises ``HudiCoreError`` when the version does not exist, when
        ``as_of_timestamp`` is also set, when the table has archived commits (by default
        once it has more than 30), since the commits before the active timeline then cannot
        be counted, or, on table version 6, when the version's commit was requested after
        an instant that is still pending; read as of a timestamp instead. Incremental
        queries ignore it.
        """
        ...
    def with_start_timestamp(self, timestamp: str) -> "HudiReadOptions":
        """
        Set the exclusive start of an incremental read window. Stored under
        ``hoodie.read.start.timestamp``; when unset, the window has no lower bound.

        On table version 8 and later this bounds each commit's completion time, so pass
        :attr:`HudiWriteResult.completion_time` rather than its ``requested_time`` to read
        the commits after a given write. On earlier table versions it bounds the requested
        time. Accepts the same formats as :meth:`with_as_of_timestamp`.

        Archived commits are not read, so on a table with archived commits a window that
        starts before the active timeline, or has no start, raises
        :class:`HudiUnsupportedError` naming where the active timeline begins. On table
        version 8 and later, a window starting there reads the active commits, but a window
        starting there or later is refused when an archived commit that wrote rows completed
        inside it (an archived compaction, clean or rollback does not count).
        As in Java, the lookup assumes that no instant runs for more than about a day, so
        one that ran for longer may be missed without an error. To read the
        whole table, take a snapshot read and start the next incremental read at the
        :meth:`HudiTimeline.get_latest_completion_time` of the same handle's timeline.
        """
        ...
    def with_end_timestamp(self, timestamp: str) -> "HudiReadOptions":
        """
        Set the inclusive end of an incremental read window. Stored under
        ``hoodie.read.end.timestamp``; when unset, the window covers everything committed
        so far.

        Bounds the same timestamp as :meth:`with_start_timestamp` and accepts the same
        formats as :meth:`with_as_of_timestamp`.
        """
        ...
    def with_batch_size(self, size: int) -> "HudiReadOptions":
        """Target rows per batch for streaming reads. Raises ``HudiCoreError`` if ``size == 0``."""
        ...
    def with_filters(
        self, filters: List[Tuple[str, str, Union[str, Sequence[str]]]]
    ) -> "HudiReadOptions":
        """
        Set column filters as ``(field, op, value)`` tuples. Parses and cardinality-validates
        immediately; an unrecognized operator or empty ``IN`` / ``NOT IN`` value list raises
        ``HudiCoreError``.

        For ``IN`` and ``NOT IN``, each item of a list or tuple ``value`` is matched exactly:
        ``("id", "IN", [" a", "c,d"])`` matches the keys ``" a"`` and ``"c,d"``. The items must
        be ``str``; any other item raises ``TypeError``. A string ``value`` is split on commas
        and each item is trimmed of surrounding whitespace; ``\\,`` is a literal comma and ``\\\\``
        a literal backslash. Other operators take a string ``value``; a list raises
        ``HudiCoreError``.
        """
        ...
    def with_projection(self, columns: List[str]) -> "HudiReadOptions":
        """Set the column names to read, replacing any previous projection."""
        ...
    def with_hudi_option(self, key: str, value: str) -> "HudiReadOptions":
        """Set one Hudi config (``hoodie.*``) for this read only, replacing any existing value for ``key``."""
        ...
    def with_hudi_options(self, opts: Dict[str, str]) -> "HudiReadOptions":
        """Set several Hudi configs (``hoodie.*``) for this read only. Keys already set and not in ``opts`` are kept."""
        ...

    # Typed accessors read from hudi_options.
    def query_type(self) -> HudiQueryType:
        """The query type, ``HudiQueryType.Snapshot`` if unset. Raises ``HudiCoreError`` if the stored value is not a recognized query type. Raises ``HudiUnsupportedError`` if the options hold ``hoodie.datasource.query.type``, ``hoodie.datasource.read.begin.instanttime`` or ``hoodie.datasource.read.end.instanttime``."""
        ...
    def as_of_timestamp(self) -> Optional[str]:
        """The snapshot (time-travel) timestamp as stored, or ``None`` if unset."""
        ...
    def as_of_version(self) -> Optional[int]:
        """The snapshot (time-travel) version, or ``None`` if unset."""
        ...
    def start_timestamp(self) -> Optional[str]:
        """The exclusive start of the incremental window as stored, or ``None`` if unset."""
        ...
    def end_timestamp(self) -> Optional[str]:
        """The inclusive end of the incremental window as stored, or ``None`` if unset."""
        ...
    def batch_size(self) -> Optional[int]:
        """Target batch size for streaming reads, or ``None`` if unset. Raises ``HudiCoreError`` if the stored value is malformed."""
        ...

@dataclass(init=False)
class HudiRecordBatchStream:
    """
    A stream of record batches yielded one at a time.

    Iterating consumes the stream. The stream is single-use.
    """

    def __iter__(self) -> "HudiRecordBatchStream": ...
    def __next__(self) -> "pyarrow.RecordBatch": ...
    def __arrow_c_stream__(self, requested_schema: Optional[object] = None) -> object:
        """
        Export the rest of the stream as an Arrow C stream (the Arrow PyCapsule interface),
        so ``pyarrow.RecordBatchReader.from_stream``, ``duckdb.from_arrow`` and
        ``polars.from_arrow`` consume it without copying.

        A stream from :meth:`HudiTable.read_stream` declares
        :meth:`HudiTable.get_read_schema` of its options, also when no row matches. A stream
        from :class:`HudiFileGroupReader` reads its first batch here to learn the schema and
        keeps that batch on the stream; it has no columns when it has no batch.
        Exporting consumes the stream like iterating does. A ``requested_schema`` is applied
        with pyarrow's casts; a pyarrow too old to cast to it exports the declared schema,
        which the capsule protocol allows.
        """
        ...

@dataclass(init=False)
class HudiFileGroupReader:
    """
    The reader that handles all read operations against a file group.

    Attributes:
        base_uri (str): The base URI of the file group's residing table.
        options (Optional[Dict[str, str]]): Additional options for the reader.
    """
    def __init__(self, base_uri: str, options: Optional[Dict[str, str]] = None):
        """
        Initializes the HudiFileGroupReader.

        Parameters:
            base_uri (str): The base URI of the Hudi table.
            options (Optional[Dict[str, str]]): Additional configuration options (optional).
        """
        ...
    def read_file_slice(
        self,
        file_slice: HudiFileSlice,
        options: Optional[HudiReadOptions] = None,
    ) -> "pyarrow.RecordBatch":
        """
        Read the data from the given file slice (base + log files merged).
        """
        ...

    def read_file_slice_from_paths(
        self,
        base_file_path: str,
        log_file_paths: List[str],
        options: Optional[HudiReadOptions] = None,
    ) -> "pyarrow.RecordBatch":
        """
        Read a file slice from a base file path and a list of log file paths.

        An empty ``base_file_path`` merges the log files alone. From table version 8,
        pass :meth:`HudiFileSlice.log_files_relative_paths` to leave out the log files
        of a commit that never completed.
        """
        ...

    def read_file_slice_stream(
        self,
        file_slice: HudiFileSlice,
        options: Optional[HudiReadOptions] = None,
    ) -> HudiRecordBatchStream:
        """
        Reads a file slice as a stream of record batches.

        For COW tables or read-optimized mode, this yields batches as they are read
        without loading all data into memory. For MOR slices with log files, file
        group reader version 2 (the default) yields merged chunks incrementally;
        version 1 falls back to a single merged batch.
        """
        ...

    def read_file_slice_from_paths_stream(
        self,
        base_file_path: str,
        log_file_paths: List[str],
        options: Optional[HudiReadOptions] = None,
    ) -> HudiRecordBatchStream:
        """
        Reads a file slice from explicit paths as a stream of record batches.
        """
        ...

    def read_log_blocks(self, log_file_path: str) -> List["HudiLogBlock"]:
        """
        Describe the blocks of one log file, without decoding its data records.

        Every block is returned, in file order, including corrupt blocks, rollback
        blocks, and blocks written by a commit that did not complete.

        Parameters:
            log_file_path (str): The path of the log file, relative to the table's base
                path, such as one of :meth:`HudiFileSlice.log_files_relative_paths`.

        Returns:
            List[HudiLogBlock]: The blocks of the file.

        Raises:
            HudiCoreError: If the file cannot be read, or a block that is not corrupt cannot
                be parsed.
        """
        ...

    @property
    def is_metadata_table(self) -> bool:
        """
        Whether this reader targets a metadata table (base path ends with ``.hoodie/metadata``).
        """
        ...

@dataclass(init=False)
class HudiLogBlock:
    """
    One block of a log file, as returned by :meth:`HudiFileGroupReader.read_log_blocks`.

    Attributes:
        block_type (str): The kind of block: ``AVRO_DATA_BLOCK``, ``PARQUET_DATA_BLOCK``,
            ``HFILE_DATA_BLOCK``, ``CDC_DATA_BLOCK``, ``DELETE_BLOCK``, ``COMMAND_BLOCK`` (a
            rollback), or ``CORRUPT_BLOCK``.
        instant_time (Optional[str]): The instant that wrote the block. ``None`` when the header
            does not record one, as for a corrupt block.
        target_instant_time (Optional[str]): The instant a rollback block rolls back.
        record_count (Optional[int]): The records a block declares: rows of a data block,
            deleted keys of a delete block, and 0 for a command block. Data blocks are
            not decoded to count them; a delete block is. ``None`` for a corrupt block, and for a block whose content
            is in a version that cannot be counted, such as the delete blocks of Hudi 0.13 and
            earlier.
        header (Dict[str, str]): The block's header, keyed by the names Hudi's Java
            ``HeaderMetadataType`` uses, such as ``INSTANT_TIME`` and ``SCHEMA``.
        footer (Dict[str, str]): The block's footer.
        offset (int): Byte offset in the log file where the block starts.
        size (int): Bytes from the start of the block to the next one or the end of the file.
    """

    block_type: str
    instant_time: Optional[str]
    target_instant_time: Optional[str]
    record_count: Optional[int]
    header: Dict[str, str]
    footer: Dict[str, str]
    offset: int
    size: int

@dataclass(init=False)
class HudiFileSlice:
    """
    Represents a file slice in a Hudi table. A file slice includes information about the base file,
    the partition it belongs to, and associated metadata.

    Attributes:
        file_id (str): The id of the file group this file slice belongs to.
        partition_path (str): The path of the partition containing this file slice.
        base_instant_time (str): The base instant time of this file slice, the instant that
            created it.
        base_file_name (str): The name of the base file, or an empty string when the slice has none.
        base_file_size (int): The on-disk size of the base file in bytes.
        base_file_byte_size (int): The in-memory size of the base file in bytes. It is estimated
            from ``base_file_size`` when the plan does not read the file's footer (see
            :meth:`HudiTable.get_file_slices`), and 0 when the slice has no base file or
            nothing is known about the file.
        log_file_names (List[str]): The names of the ordered log files.
        log_file_sizes (List[int]): On-disk sizes of the log files, parallel to ``log_file_names``.
        num_records (int): The number of records in the base file; rows that are only in log
            files are not counted. It is estimated from ``base_file_size`` when the plan does
            not read the file's footer (see :meth:`HudiTable.get_file_slices`), and 0 when the
            slice has no base file or nothing is known about the file.
    """

    file_id: str
    partition_path: str
    base_instant_time: str
    base_file_name: str
    base_file_size: int
    base_file_byte_size: int
    log_file_names: List[str]
    log_file_sizes: List[int]
    num_records: int

    @property
    def creation_instant_time(self) -> str:
        """
        Deprecated alias of :attr:`base_instant_time`.

        .. deprecated:: 0.8.0
            Use :attr:`base_instant_time` instead.
        """
        ...
    def total_size_bytes(self) -> int:
        """Total on-disk size (base + log files) in bytes.

        Use for I/O cost estimation and split sizing. For estimated in-memory
        size and record count for query planning, use
        :meth:`HudiTable.compute_table_stats` instead.
        """
        ...
    def has_log_files(self) -> bool:
        """True if this slice has at least one log file."""
        ...
    def base_file_column_stats(
        self,
    ) -> Optional[
        Dict[str, Tuple[Optional["pyarrow.Array"], Optional["pyarrow.Array"]]]
    ]:
        """Column statistics (min, max) from the base file Parquet footer.

        Returns a dict mapping column names to ``(min_array, max_array)``
        tuples, where each is a single-element PyArrow array or ``None``.
        Only populated when data-column filters trigger footer-based
        pruning on COW tables or MOR read-optimized mode.
        """
        ...
    def base_file_relative_path(self) -> str:
        """
        Returns the relative path of the base file for this file slice.

        Returns:
            str: The relative path of the base file, or an empty string when the
                slice has no base file.
        """
        ...
    def log_files_relative_paths(self) -> List[str]:
        """
        Returns the relative paths of the log files for this file slice.

        Returns:
            List[str]: A list of relative paths of the log files.
        """
        ...

@dataclass(init=False)
class HudiInstant:
    """
    An action on a table's timeline at one point in time, as returned by :class:`HudiTimeline`.
    """

    @property
    def requested_time(self) -> str:
        """
        The instant time, i.e. when the action was requested, in the Hudi timeline format
        (``yyyyMMddHHmmssSSS`` or ``yyyyMMddHHmmss``).

        Returns:
            str: The requested time of the instant.
        """
        ...
    @property
    def completion_time(self) -> Optional[str]:
        """
        When the action completed, in the Hudi timeline format.

        On table version 8 and later, pass it to :meth:`HudiReadOptions.with_start_timestamp`
        to read the commits that completed after this one.

        Returns:
            Optional[str]: The completion time, or ``None`` when the instant is not completed or
                the table's timeline records no completion times (table version 6).
        """
        ...
    @property
    def timestamp(self) -> str:
        """
        Deprecated alias of :attr:`requested_time`.

        .. deprecated:: 0.8.0
            Use :attr:`requested_time` instead.

        Returns:
            str: The requested time of the instant.
        """
        ...
    @property
    def action(self) -> str:
        """
        The timeline action of the instant.

        Returns:
            str: ``"commit"``, ``"deltacommit"`` or ``"replacecommit"``.
        """
        ...
    @property
    def state(self) -> str:
        """
        The state of the instant.

        Returns:
            str: ``"requested"``, ``"inflight"``, or an empty string for a completed instant.
                Instants returned by :class:`HudiTimeline` are all completed.
        """
        ...
    @property
    def epoch_millis(self) -> int:
        """
        The requested time (:attr:`requested_time`) as milliseconds since the Unix epoch, reading
        it in the table's timeline timezone (``hoodie.table.timeline.timezone``, local when unset).

        Returns:
            int: Milliseconds since the Unix epoch.
        """
        ...
    @property
    def epoch_mills(self) -> int:
        """
        Deprecated alias of :attr:`epoch_millis`.

        .. deprecated:: 0.8.0
            Use :attr:`epoch_millis` instead.

        Returns:
            int: Milliseconds since the Unix epoch.
        """
        ...

@dataclass(init=False)
class HudiTable:
    """
    Represents a Hudi table and provides methods to interact with it.

    A ``HudiTable`` must not be shared across threads while a write is running:
    each write method takes exclusive access to the instance, so a concurrent
    call on it raises ``RuntimeError``. Use one instance per thread.

    A child process started with ``fork`` can keep using a ``HudiTable`` the parent
    opened on local storage. On cloud storage, open the table again in the child, and
    register DataFusion table providers again there. Fork only while no hudi call or
    record batch stream is in progress and no background compaction is running: a
    background compaction started in the parent never completes in the child, so
    :meth:`await_compaction` there does not return, and writes to that table there
    do not start a background compaction either.

    Attributes:
        base_uri (str): The base URI of the Hudi table.
        options (Optional[Dict[str, str]]): Additional options for table operations.
    """

    def __init__(
        self,
        base_uri: str,
        options: Optional[Dict[str, str]] = None,
    ):
        """
        Initializes the HudiTable.

        Parameters:
            base_uri (str): The base URI of the Hudi table.
            options (Optional[Dict[str, str]]): Additional configuration options (optional).

        Raises:
            HudiTableNotFoundError: If no table exists at ``base_uri``.
            HudiInvalidConfigError: If an option conflicts with the table's
                ``hoodie.properties`` or has an invalid value.
        """
        ...
    def hudi_options(self) -> Dict[str, str]:
        """
        Get hudi options for table.

        Returns:
            Dict[str, str]: A dictionary of hudi options.
        """
        ...
    def storage_options(self) -> Dict[str, str]:
        """
        Get storage options set for table instance.

        Returns:
            Dict[str, str]: A dictionary of storage options.
        """
        ...
    @property
    def table_name(self) -> str:
        """
        Get table name.

        Returns:
            str: The name of the table.
        """
        ...
    @property
    def table_type(self) -> str:
        """
        Get table type.

        Returns:
            str: The type of the table.
        """
        ...
    @property
    def is_mor(self) -> bool:
        """
        Get whether the table is an MOR table.

        Returns:
            bool: True if the table is a MOR table, False otherwise.
        """
        ...
    @property
    def timezone(self) -> str:
        """
        Get timezone.

        Returns:
            str: The timezone of the table's instant times (``hoodie.table.timeline.timezone``),
                ``utc`` or ``local``; ``local`` when the table does not set it.
        """
        ...
    def get_schema_in_avro_str(self) -> str:
        """
        Returns the Avro schema of the Hudi table, without meta fields.

        Returns:
            str: The Avro schema of the table.
        """
        ...
    def get_schema_in_avro_str_with_meta_fields(self) -> str:
        """
        Returns the Avro schema of the Hudi table, with meta fields prepended.

        Returns:
            str: The Avro schema of the table.
        """
        ...
    def get_schema(self) -> "pyarrow.Schema":
        """
        Returns the schema of the Hudi table, without meta fields.

        A Variant column is a struct of binary ``metadata`` and ``value``
        fields whose field metadata names the ``arrow.parquet.variant``
        extension type; reads return the encoded bytes undecoded.

        Returns:
            pyarrow.Schema: The schema of the table.
        """
        ...
    def get_schema_with_meta_fields(self) -> "pyarrow.Schema":
        """
        Returns the schema of the Hudi table, with meta fields prepended.

        Returns:
            pyarrow.Schema: The schema of the table.
        """
        ...
    def get_partition_schema(self) -> "pyarrow.Schema":
        """
        Returns the partition schema of the Hudi table.

        Returns:
            pyarrow.Schema: The schema used for partitioning the table.
        """
        ...
    def get_history(self, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        The table's completed commits, newest version first, at most ``limit`` of them.

        Every commit, deltacommit and replacecommit on the active timeline is listed,
        compactions and clustering included, with totals over its commit metadata. Each
        entry is a dict with these keys:

        - ``version`` (Optional[int]): what :meth:`HudiReadOptions.with_as_of_version` takes
          to read the table as of this commit; 0 is the first commit. ``None`` when the
          table has archived commits, so versions cannot be counted, or, on table version
          6, when the commit was requested after an instant that is still pending.
        - ``requested_time`` (str): the commit's instant time; ``with_as_of_timestamp``
          reads as of it.
        - ``completion_time`` (Optional[str]): when it completed; ``None`` on tables whose
          timeline records no completion times (before table version 8).
        - ``action`` (str): ``commit``, ``deltacommit`` or ``replacecommit``.
        - ``operation_type`` (Optional[str]): as Hudi records it, such as ``INSERT``,
          ``UPSERT``, ``DELETE``, ``COMPACT`` or ``INSERT_OVERWRITE``.
        - ``num_writes``, ``num_inserts``, ``num_updates``, ``num_deletes`` (int): rows
          written, inserted, updated and deleted, from the write stats.
        - ``files_added`` (int): files written for new file groups.
        - ``files_updated`` (int): files written onto existing file groups.
        - ``file_groups_replaced`` (int): file groups a replacecommit replaced.
        - ``bytes_written`` (int): bytes written.

        ``pyarrow.Table.from_pylist(table.get_history())`` turns it into a table.
        Commits archived out of the active timeline are not listed.
        """
        ...
    def get_timeline(self) -> HudiTimeline:
        """
        Returns the timeline of the Hudi table.
        """
        ...
    @property
    def base_url(self) -> str:
        """
        Get the base URL of the Hudi table.
        """
        ...
    def get_file_slices(
        self, options: Optional[HudiReadOptions] = None
    ) -> List[HudiFileSlice]:
        """
        Get the file slices the read targets, dispatching on ``options.query_type``.

        - Snapshot: slices visible at ``options.as_of_timestamp`` (defaults to the
          latest commit). ``options.filters`` drive partition pruning; file-level
          stats pruning applies only for COW tables or MOR read-optimized mode.
          With the record-level index, ``=`` or ``IN`` filters on the record key
          keep only the file groups the index names (latest snapshot only, not in
          read-optimized mode).
          When footer stats are loaded for pruning, exact ``num_records``,
          ``byte_size``, and column stats are attached to the returned slices.
        - Incremental: slices changed in ``(options.start_timestamp,
          options.end_timestamp]``. ``options.filters`` drive partition pruning only.
        - When ``UseReadOptimizedMode`` is enabled (via options or table config),
          log files are stripped from all returned slices.
        """
        ...
    def create_file_group_reader_with_options(
        self,
        read_options: Optional[HudiReadOptions] = None,
        extra_storage_overrides: Optional[Dict[str, str]] = None,
    ) -> HudiFileGroupReader:
        """
        Create a :class:`HudiFileGroupReader` using the table's Hudi configs.

        ``read_options.hudi_options`` override table-level Hudi configs
        (last-writer-wins). ``extra_storage_overrides`` override table-level
        storage options (cloud credentials, endpoints, etc).

        Timestamps are resolved automatically (e.g. ``AsOfTimestamp`` →
        ``EndTimestamp``), so callers can pass the same options used for
        :meth:`get_file_slices`.
        """
        ...
    def read(
        self, options: Optional[HudiReadOptions] = None
    ) -> List["pyarrow.RecordBatch"]:
        """
        Read records, dispatching on ``options.query_type``.

        A read that matches no rows returns an empty list; :meth:`to_pyarrow_table`
        returns a table with the read's schema instead.
        """
        ...
    def get_read_schema(
        self, options: Optional[HudiReadOptions] = None
    ) -> "pyarrow.Schema":
        """
        The schema of the batches a read with ``options`` returns, known before reading.

        It is the table's current schema, or for a snapshot read as of a timestamp or
        version the schema of the last commit that read includes, with the ``_hoodie_*``
        meta fields in front when the table populates them, narrowed to
        ``options.projection`` in its order. A table
        with no commit and no create schema has an empty read schema whatever the
        projection. Otherwise, raises ``HudiCoreError`` when the projection names a
        column the table does not have.

        This holds for file group reader version 2, the default. With
        ``hoodie.read.file.group.reader.version=1`` a read can return a base file's own
        columns, which :meth:`to_pyarrow_table` and the stream export then refuse.
        """
        ...
    def to_pyarrow_table(
        self, options: Optional[HudiReadOptions] = None
    ) -> "pyarrow.Table":
        """
        Read records into a ``pyarrow.Table``, dispatching on ``options.query_type``
        like :meth:`read`.

        The table's schema is :meth:`get_read_schema` of ``options`` whether or not any
        row matches, so an empty result is an empty table with the read's columns.
        The whole result is held in memory; :meth:`to_dataset` and
        :meth:`read_stream` read it lazily.
        """
        ...
    def to_pandas(self, options: Optional[HudiReadOptions] = None) -> Any:
        """
        Read records into a ``pandas.DataFrame``: :meth:`to_pyarrow_table` converted by
        ``pyarrow.Table.to_pandas``. Requires pandas.
        """
        ...
    def to_dataset(self, options: Optional[HudiReadOptions] = None) -> "HudiDataset":
        """
        A lazy, re-scannable :class:`HudiDataset` over reads with ``options``.

        It is not a ``pyarrow.dataset.Dataset``; it provides that class's scanning
        methods (``schema``, ``scanner``, ``to_batches``, ``to_table``, ``head``,
        ``count_rows``) and an Arrow C stream. Each scan runs a Hudi read, so a
        merge-on-read snapshot returns its merged rows, never base-file rows a log file
        updated or deleted. Polars scans it with ``polars.scan_pyarrow_dataset``, pushing
        its projection and predicate into the scan; DuckDB scans it as an Arrow stream,
        or ``dataset.scanner(columns=..., filter=...)`` to read only some columns.
        ``options.filters`` prune partitions and files as they do for :meth:`read`.
        Needs pyarrow 15 or later.
        """
        ...
    def compute_table_stats(
        self,
        options: Optional[HudiReadOptions] = None,
    ) -> Optional[Tuple[int, int]]:
        """Compute estimated (rows, bytes) for snapshot queries.

        Returns snapshot stats derived from the metadata table (MDT).
        Returns ``None`` when the MDT is not enabled, statistics cannot
        be computed, or the query type is incremental.
        """
        ...
    def read_stream(
        self, options: Optional[HudiReadOptions] = None
    ) -> HudiRecordBatchStream:
        """
        Streaming read; dispatches on ``options.query_type``. Incremental streaming
        is not yet supported and raises ``HudiCoreError``.
        """
        ...
    @staticmethod
    def create(
        base_uri: str,
        *,
        record_key: Union[str, List[str]],
        partition_by: Optional[Union[str, List[str]]] = None,
        ordering_fields: Optional[Union[str, List[str]]] = None,
        table_type: str = "cow",
        table_name: Optional[str] = None,
        table_version: Optional[int] = None,
        metadata_table_enabled: Optional[bool] = None,
        record_index_enabled: Optional[bool] = None,
        column_stats_enabled: Optional[bool] = None,
        partition_stats_enabled: Optional[bool] = None,
        hive_style_partitioning: Optional[bool] = None,
        hudi_options: Optional[Dict[str, str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
    ) -> "HudiTable":
        """
        Create a new Hudi table at ``base_uri`` and open it for reads and writes.

        Arguments left as ``None`` keep the native defaults: table version 9,
        metadata table on with the record index, column stats and partition
        stats, and hive-style partition paths. Turning ``metadata_table_enabled`` off also
        turns off the indexes that live in it.

        Parameters:
            base_uri (str): Location of the new table. A relative local path is resolved against
                the current directory, folding ``..`` lexically without following symbolic links.
            record_key (Union[str, List[str]]): Record key field(s).
            partition_by (Optional[Union[str, List[str]]]): Partition field(s); unpartitioned if omitted.
            ordering_fields (Optional[Union[str, List[str]]]): Field(s) that pick the winning
                record when a key is written more than once; commit order if omitted.
            table_type (str): ``"cow"``/``"COPY_ON_WRITE"`` or ``"mor"``/``"MERGE_ON_READ"``,
                case-insensitive.
            table_name (Optional[str]): Defaults to the last path segment of the resolved
                ``base_uri``.
            table_version (Optional[int]): Table version to write, 8 or 9.
            metadata_table_enabled (Optional[bool]): Metadata table.
            record_index_enabled (Optional[bool]): Record-level index in the metadata table.
            column_stats_enabled (Optional[bool]): Column stats index in the metadata table.
            partition_stats_enabled (Optional[bool]): Partition stats index in the metadata table.
            hive_style_partitioning (Optional[bool]): Use ``field=value`` partition paths.
            hudi_options (Optional[Dict[str, str]]): Extra ``hoodie.*`` table configs, written into
                ``hoodie.properties``. Read options belong on the reader, not here. The write
                option ``hoodie.hfile.compression.algorithm`` is not stored; it applies to the
                metadata table's initial files and to writes through the returned table.
            storage_options (Optional[Dict[str, str]]): Storage options such as cloud credentials.

        Returns:
            HudiTable: The new table.

        Raises:
            ValueError: If ``table_type`` is not recognized.
            HudiCoreError: If a table already exists at ``base_uri`` or the
                options are inconsistent.
        """
        ...
    def append(self, data: WriteData) -> "HudiWriteResult":
        """
        Insert ``data`` as one commit without looking up existing keys.

        Parameters:
            data (WriteData): A pyarrow ``Table``, ``RecordBatch``, ``RecordBatchReader``,
                a list of ``RecordBatch``, or any object implementing ``__arrow_c_stream__``
                (for example a polars or pandas >= 2.2 DataFrame).

        Returns:
            HudiWriteResult: ``num_writes`` and ``num_inserts`` are the rows written.

        Raises:
            HudiSchemaMismatchError: If ``data`` does not match the table schema.
        """
        ...
    def upsert(
        self,
        data: WriteData,
        update_columns: Optional[List[str]] = None,
    ) -> "HudiWriteResult":
        """
        Update rows whose record key exists and insert the rest.

        Parameters:
            data (WriteData): Rows to upsert; see :meth:`append` for accepted types.
            update_columns (Optional[List[str]]): When set, matched rows only take these
                columns from ``data`` and keep their other values. Copy-on-write tables only.

        Returns:
            HudiWriteResult: The commit and its update/insert counts.

        Raises:
            HudiSchemaMismatchError: If ``data`` does not match the table schema.
            HudiUnsupportedError: If ``update_columns`` is set on a merge-on-read table.
        """
        ...
    def update(
        self,
        predicate: str,
        updates: Union[
            Dict[str, Any],
            "pyarrow.RecordBatch",
            "pyarrow.Table",
            _ArrowStreamExportable,
        ],
    ) -> "HudiWriteResult":
        """
        Set columns on the rows matching ``predicate``.

        Parameters:
            predicate (str): A single binary predicate such as ``"city = 'nyc'"``.
                ``AND`` and ``OR`` are not supported; quote a value with spaces or symbols in it.
            updates (Union[Dict[str, Any], pyarrow.RecordBatch, pyarrow.Table]): Column values to
                set, either as a dict or as a one-row batch carrying only those columns.
                Dict values must fit their column's type exactly, except that a float32
                column rounds to the nearest float32; a bool fits only a bool column. Date
                columns take ``datetime.date`` and timestamp columns take
                ``datetime.datetime``; a tz-aware datetime needs a timestamp column with a
                time zone. Struct fields missing from a dict value are set to null.

        Returns:
            HudiWriteResult: No commit is created when nothing matches.

        Raises:
            ValueError: For dict input, if a key is not a str column of the table schema
                or a value does not fit its column; for batch input, if it yields no record
                batches (such as an empty ``pyarrow.Table``).
            HudiCoreError: For batch input that does not match the table schema or does not
                hold exactly one row.
            HudiUnsupportedError: On a merge-on-read table, when
                ``hoodie.read.file.group.reader.version`` is ``1``.
        """
        ...
    def delete(self, predicate: str) -> "HudiWriteResult":
        """
        Delete the rows matching ``predicate``.

        Parameters:
            predicate (str): A single binary predicate such as ``"id IN ('t1', 't2')"``.
                ``AND`` and ``OR`` are not supported; quote a value with spaces or symbols in it.
                Predicates on the record key use the index; others scan the table.

        Returns:
            HudiWriteResult: No commit is created when nothing matches.

        Raises:
            HudiUnsupportedError: On a merge-on-read table, when the predicate is not looked up
                by record key and ``hoodie.read.file.group.reader.version`` is ``1``.
        """
        ...
    def delete_keys(self, keys: List[Union[str, Tuple[str, str]]]) -> "HudiWriteResult":
        """
        Delete records by record key.

        Parameters:
            keys (List[Union[str, Tuple[str, str]]]): Record keys, or
                ``(record_key, partition_path)`` tuples. ``partition_path`` is the
                table-relative path as stored, e.g. ``city=nyc`` with hive-style
                partitioning. A bare key is looked up in every partition.

        Returns:
            HudiWriteResult: No commit is created when no key exists, including when
            ``keys`` is empty.
        """
        ...
    def delete_records(self, data: WriteData) -> "HudiWriteResult":
        """
        Delete the records named by the rows of ``data``.

        Each row's record key columns form its record key the way :meth:`upsert`
        stores it, so a pyarrow table of just the key columns (or whole rows)
        deletes without building key strings in Python. When the rows also carry
        every partition column, each key is deleted only in its row's partition;
        without partition columns, in any partition. Other columns are ignored.

        Parameters:
            data (WriteData): Rows holding the record key columns; see
                :meth:`append` for accepted types.

        Returns:
            HudiWriteResult: No commit is created when no key exists, including when
            ``data`` holds no rows.
        """
        ...
    def overwrite(self, data: WriteData) -> "HudiWriteResult":
        """
        Replace all rows in the table with ``data``.

        Parameters:
            data (WriteData): Replacement rows; see :meth:`append` for accepted types.

        Returns:
            HudiWriteResult: The replace commit.
        """
        ...
    def dynamic_partition_overwrite(self, data: WriteData) -> "HudiWriteResult":
        """
        Replace only the partitions present in ``data`` in a partitioned table.

        Parameters:
            data (WriteData): Replacement rows; see :meth:`append` for accepted types.

        Returns:
            HudiWriteResult: The replace commit.
        """
        ...
    def compact(self) -> "HudiCompactionResult":
        """
        Compact a merge-on-read table (experimental), as Java's table service client
        compacts inline: run every pending compaction, oldest first, then schedule one
        with :meth:`schedule_compaction` and run it. A pending compaction whose
        heartbeat is live is running elsewhere and is left to it. Each compacted file
        group gets a new base file holding its merged rows. Rows keep their commit
        time, so incremental reads see no new rows from a compaction.

        Whether a compaction is scheduled follows Java's trigger and strategy (see
        :meth:`plan_compaction`): by default once five delta commits have completed
        since the latest compaction (``hoodie.compact.inline.max.delta.commits``).

        Compaction also runs on its own after a delta commit when the table was
        opened with ``hoodie.compact.inline`` (in the write call) or
        ``hoodie.datasource.compaction.async.enable`` (scheduled in the write call and
        run on a background task, see :meth:`await_compaction`) set to ``true``. Both
        are off by default.

        Returns:
            HudiCompactionResult: The latest compaction completed; its
            ``requested_time`` is ``None`` when none was.

        Raises:
            HudiCoreError: If the table is copy-on-write, or if
                ``hoodie.read.file.group.reader.version`` is ``1``.
        """
        ...
    def schedule_compaction(self) -> Optional[str]:
        """
        Schedule a compaction of a merge-on-read table (experimental): plan it as
        :meth:`plan_compaction` does, under the table lock, and store the plan in a
        ``.compaction.requested`` instant for :meth:`run_compaction` or any engine to run.

        Returns:
            Optional[str]: The compaction instant time, or ``None`` when nothing is due
            and no instant is written.

        Raises:
            HudiCoreError: If the table is copy-on-write, a compaction option is invalid
                or unsupported, or the table version is not written by this library.
        """
        ...
    def run_compaction(self, instant: str) -> "HudiCompactionResult":
        """
        Run the pending compaction at ``instant`` from its plan (experimental),
        whichever engine scheduled it, and complete it as a commit. A compaction a
        crash left inflight is first rolled back and reverted to requested, keeping its
        plan.

        Parameters:
            instant (str): The requested time of the pending compaction.

        Returns:
            HudiCompactionResult: The completed compaction.

        Raises:
            HudiCoreError: If ``instant`` is not a pending compaction, or its heartbeat
                is live because another handle or process runs it.
        """
        ...
    def plan_compaction(self, instant_time: Optional[str] = None) -> Optional[str]:
        """
        Return the compaction plan Java would schedule for this merge-on-read table
        now, as JSON, without writing it; ``None`` when Java would schedule nothing.

        The plan follows Java's ``ScheduleCompactionActionExecutor`` with the table's
        options: the trigger (``hoodie.compact.inline.trigger.strategy``,
        ``hoodie.compact.inline.max.delta.commits``,
        ``hoodie.compact.inline.max.delta.seconds``), incremental partitions
        (``hoodie.table.services.incremental.enabled``), file groups under a pending
        compaction or clustering left out, and the strategy
        (``hoodie.compaction.strategy``: ``LogFileSizeBasedCompactionStrategy``, the
        default, ``LogFileNumBasedCompactionStrategy``, ``BoundedIOCompactionStrategy``
        or ``UnBoundedCompactionStrategy``, with ``hoodie.compaction.target.io`` and the
        log file thresholds). This reloads the table's timeline.

        Parameters:
            instant_time (Optional[str]): The compaction instant to plan for; ``None``
                mints one in the table's timeline timezone.

        Returns:
            Optional[str]: The ``HoodieCompactionPlan`` as JSON, with Java's field names
            (``operations``, ``extraMetadata``, ``version``, ``strategy``,
            ``preserveHoodieMetadata``, ``missingSchedulePartitions``).

        Raises:
            HudiCoreError: If the table is copy-on-write, a compaction option is invalid
                or unsupported, or the timeline or file slices cannot be read.
        """
        ...
    def await_compaction(self) -> Optional["HudiCompactionResult"]:
        """
        Wait for a background compaction started by a write of this process under
        ``hoodie.datasource.compaction.async.enable`` and return its outcome.

        Returns:
            Optional[HudiCompactionResult]: ``None`` when no background compaction was
            started since the last call.

        Raises:
            HudiCoreError: If the background compaction failed.
        """
        ...
    def plan_clustering(self) -> Optional[Dict[str, Any]]:
        """
        Preview the clustering plan that Apache Hudi's default size-based strategy
        would schedule on this table now, with the table's clustering options
        (``hoodie.clustering.*``), or ``None`` when it would schedule none. Nothing
        is written to the table.

        The plan has the fields of the ``HoodieClusteringPlan`` Avro record in
        camelCase: ``inputGroups`` (each with ``slices``, ``numOutputFileGroups``
        and ``metrics``), ``strategy``, ``extraMetadata``, ``version``,
        ``preserveHoodieMetadata`` and ``missingSchedulePartitions``.

        Returns:
            Optional[Dict[str, Any]]: The plan, or ``None``.

        Raises:
            HudiCoreError: If a clustering option is unsupported or invalid, or the
                timeline cannot be read.
        """
        ...
    def schedule_clustering(self) -> Optional[str]:
        """
        Schedule a clustering (experimental): plan it as :meth:`plan_clustering`
        previews it, under the table lock, and store the plan in a
        ``.clustering.requested`` instant for any engine to run. While it is pending,
        writes that would change a file group in its plan are refused.

        Returns:
            Optional[str]: The clustering instant time, or ``None`` when there is
            nothing to cluster and no instant is written.

        Raises:
            HudiCoreError: If a clustering option is unsupported or invalid, the table
                version is not written by this library, or the table does not populate
                meta fields.
        """
        ...
    def cluster(self) -> "HudiClusteringResult":
        """
        Cluster the table (experimental), as Java's table service client clusters
        inline: run every pending clustering, oldest first, then schedule one with
        :meth:`schedule_clustering` and run it. A pending clustering whose heartbeat
        is live runs in another handle or process and is left to it, and one this
        build cannot run stays pending. As with Java's default, a clustering is not
        checked against commits since its plan; writes to its file groups are
        refused instead. Each planned group is rewritten into the plan's number of new file
        groups, sorted by ``hoodie.clustering.plan.strategy.sort.columns`` when set,
        and the instant completes as a ``replacecommit``. Rows keep their
        ``_hoodie_commit_time``.

        Returns:
            HudiClusteringResult: The latest clustering completed; its
            ``requested_time`` is ``None`` when none was.

        Raises:
            HudiCoreError: As :meth:`schedule_clustering` raises.
        """
        ...
    def run_clustering(self, instant: str) -> "HudiClusteringResult":
        """
        Run the pending clustering at ``instant`` from its plan (experimental),
        whichever engine scheduled it, and complete it as a ``replacecommit``. A
        clustering a crash left inflight is first rolled back and reverted to
        requested, keeping its plan.

        Parameters:
            instant (str): The requested time of the pending clustering.

        Returns:
            HudiClusteringResult: The completed clustering.

        Raises:
            HudiCoreError: If ``instant`` is not a pending clustering, its heartbeat is
                live because another handle or process runs it, or its plan cannot run
                here: its execution strategy is not implemented, a sort column cannot be
                resolved, a file it names is gone, or ``hoodie.clustering.max.parallelism``
                or ``hoodie.clustering.plan.strategy.max.bytes.per.group`` is not a count.
        """
        ...
    def start_commit(
        self, operation: str, *, partition_paths: Optional[List[str]] = None
    ) -> str:
        """
        Start a write whose files are staged by write handles, possibly on other
        processes or machines, and return its instant time.

        The instant is created as requested, then inflight, with ``operation``
        recorded on it for :meth:`commit`. An insert overwrite, insert overwrite
        table or partition delete starts a replacecommit; the other operations
        start a commit. Other pending instants stay pending, so
        the next instant can start before this one commits. Any other write, such as
        :meth:`append` and the other write methods, raises
        ``HudiWriteConflictError`` while a pending write's heartbeat is live,
        including an instant started here and not yet committed or rolled back. A
        pending write whose heartbeat is missing or expired is rolled back by such a
        write, which deletes its staged files.

        Supports tables at version 8 or 9. A metadata table with a
        ``record_index``, ``column_stats`` or ``partition_stats`` partition allows
        only ordinary commits on a copy-on-write table: a commit on a merge-on-read
        table and a replacecommit on either table type are refused. To avoid that,
        create the table with ``record_index_enabled=False`` and
        ``column_stats_enabled=False``, which also turns off ``partition_stats``.
        A record index is also refused when ``hoodie.populate.meta.fields`` is
        ``false``.

        Start worker processes that build write handles with the ``spawn`` or
        ``forkserver`` start method: a forked child inherits this process's async
        runtime without its threads.

        Parameters:
            operation (str): The Java ``WriteOperationType`` name or its lower-case
                value, case-insensitive: ``"insert"``, ``"upsert"``, ``"bulk_insert"``,
                ``"delete"``, ``"insert_overwrite"``, ``"insert_overwrite_table"`` or
                ``"delete_partition"``.
            partition_paths (Optional[List[str]]): Relative partition paths, such as
                ``"city=sf"``, or ``""`` on an unpartitioned table, recorded in the
                replacecommit's requested file so :meth:`commit` and :meth:`recommit`,
                even from another :class:`HudiTable` after a restart, replace the same
                partitions. For ``"insert_overwrite"``, the only partitions it replaces
                (a static overwrite): a status in another partition is a plain insert,
                and an overwrite with no statuses empties the partitions. For
                ``"delete_partition"``, the partitions it deletes; required, and the
                commit takes no statuses. Refused for every other operation.

        Returns:
            str: The instant time to pass to each handle and to :meth:`commit`.

        Raises:
            ValueError: If ``operation`` is not a write operation.
            HudiCoreError: If the table is not supported, such as for a metadata
                table index described above; if ``partition_paths`` is
                non-empty for an operation other than ``"insert_overwrite"`` and
                ``"delete_partition"``, or is missing or empty for ``"delete_partition"``;
                or if a partition path has an empty, ``.`` or ``..`` segment, is empty on a
                partitioned table, or is not empty on an unpartitioned table. No
                instant is created.
        """
        ...
    def commit(
        self,
        instant: str,
        statuses: List["HudiWriteStatus"],
        schema: "pyarrow.Schema",
        *,
        extra_metadata: Optional[Dict[str, str]] = None,
    ) -> "HudiWriteResult":
        """
        Complete the inflight ``instant`` from the statuses of every handle that
        staged a file for it.

        Statuses of one file group are merged in flush order. Marked files that no
        status names, such as those of a failed task attempt, are deleted first.

        A replacecommit replaces the latest file groups, listed when it commits,
        of the ``partition_paths`` given to :meth:`start_commit`, or without them of
        the partitions its statuses write (insert overwrite) or of every partition
        of the table (insert overwrite table). Its statuses may only name new file
        groups.

        Parameters:
            instant (str): The instant from :meth:`start_commit`.
            statuses (List[HudiWriteStatus]): Every flush's status, in flush order.
                A repeated status counts once.
            schema (pyarrow.Schema): The data schema the handles were built with,
                recorded as the commit schema.
            extra_metadata (Optional[Dict[str, str]]): Entries for the commit
                metadata's ``extraMetadata``, such as an engine checkpoint. A
                ``"schema"`` entry is replaced by ``schema``.

        Returns:
            HudiWriteResult: The completed commit and its counts.

        Raises:
            HudiCoreError: If the instant is not inflight, a status belongs to another
                instant, a file group's statuses do not chain, or a merged file group
                changed since its base file was read, or if the statuses do not fit
                the operation. The instant stays inflight and its staged files stay
                in place: retry with :meth:`recommit` or abandon it with
                :meth:`rollback`.
        """
        ...
    def recommit(
        self,
        instant: str,
        statuses: List["HudiWriteStatus"],
        schema: "pyarrow.Schema",
        *,
        extra_metadata: Optional[Dict[str, str]] = None,
    ) -> "HudiWriteResult":
        """
        :meth:`commit` after a restart, from the statuses the caller kept for
        ``instant``. A replacecommit replaces the partitions :meth:`start_commit`
        recorded. An instant that already completed keeps its commit and only has
        its markers deleted.

        The table lock is in-process, so recommit an instant only once the writer
        that started it has stopped.

        Parameters:
            instant (str): An instant from :meth:`pending_commits`.
            statuses (List[HudiWriteStatus]): Every flush's status, in flush order.
            schema (pyarrow.Schema): The data schema the handles were built with.
            extra_metadata (Optional[Dict[str, str]]): Entries for ``extraMetadata``.

        Returns:
            HudiWriteResult: The completed commit and its counts.

        Raises:
            HudiCoreError: If a status's file does not exist, or as :meth:`commit`.
        """
        ...
    def rollback(self, instant: str) -> bool:
        """
        Roll back the pending write ``instant``: delete the files its markers name
        and what it wrote to the metadata table, remove the instant, and complete a
        rollback instant. The writer that started the instant must have stopped.

        Parameters:
            instant (str): A pending instant.

        Returns:
            bool: ``False`` when no write is pending at ``instant``, so a repeated
            rollback is not an error.

        Raises:
            HudiCoreError: If ``instant`` has completed.
        """
        ...
    def pending_commits(self) -> List[str]:
        """
        Inflight instants of the actions :meth:`start_commit` creates, oldest first.

        These include instants other writers left behind, so recommit only the
        instants whose statuses you kept, and roll back only instants whose writers
        have stopped.

        Returns:
            List[str]: The pending instant times.
        """
        ...
    def plan_clean(self) -> Optional["HudiCleanPlan"]:
        """
        Plan a clean of this table as Java's clean planner would, without writing
        or deleting anything.

        The plan follows the table's ``hoodie.clean.*`` options: the policy, and the
        commits, file versions or hours it retains.

        Returns:
            Optional[HudiCleanPlan]: ``None`` when there is nothing to clean.

        Raises:
            HudiUnsupportedError: If the table has a completed savepoint, a pending log
                compaction, or a clean option that is not yet supported.
            HudiCoreError: If a clean option is invalid, a commit completed or was
                removed after the table was loaded, or timeline metadata the plan reads
                does not decode.
            HudiStorageError: If reading the table's storage fails.
        """
        ...
    def schedule_clean(self) -> Optional[str]:
        """
        Schedule a clean (experimental): when Java's trigger is met
        (``hoodie.clean.trigger.max.commits`` commits since the latest clean,
        default 1), plan it as :meth:`plan_clean` does and store the plan in a
        ``.clean.requested`` instant for :meth:`run_clean` or any engine to run.

        Returns:
            Optional[str]: The clean instant time, or ``None`` when nothing is due and
            no instant is written.

        Raises:
            HudiUnsupportedError: If the table version is not written by this library,
                or :meth:`plan_clean` refuses the table.
            HudiCoreError: If a clean option is invalid.
        """
        ...
    def run_clean(self, instant: str) -> "HudiCleanResult":
        """
        Run the pending clean at ``instant`` from its plan (experimental), whichever
        engine scheduled it: delete its files and partitions, a file already gone
        counting as deleted, update the metadata table and complete it as a
        ``.clean`` instant. A clean a crash left pending runs again the same way; a
        clean is never rolled back.

        Parameters:
            instant (str): The requested time of the pending clean.

        Returns:
            HudiCleanResult: The completed clean.

        Raises:
            HudiCoreError: If ``instant`` is not a pending clean, or its heartbeat is
                live because another handle or process runs it.
            HudiUnsupportedError: If the table version is not written by this library,
                or the plan deletes a bootstrap source file or a path outside the table.
        """
        ...
    def clean(self) -> "HudiCleanResult":
        """
        Clean the table (experimental), as Java's table service client does:
        schedule a clean with :meth:`schedule_clean` when no clean is pending (or
        always, with ``hoodie.clean.multiple.enabled`` set to ``true``), then run every
        pending clean oldest first, as :meth:`run_clean` does. A pending clean another
        handle or process runs is left pending.

        Returns:
            HudiCleanResult: The latest clean completed; its ``requested_time`` is
            ``None`` when none was.

        Raises:
            HudiUnsupportedError: If the table version is not written by this library,
                or :meth:`plan_clean` refuses the table.
            HudiCoreError: If a clean option is invalid.
        """
        ...

@dataclass(init=False)
class HudiWriteResult:
    """
    Outcome of a write on :class:`HudiTable`.

    Attributes:
        requested_time (Optional[str]): Requested time of the completed commit, or ``None``
            when no commit was made.
        completion_time (Optional[str]): When the commit completed, or ``None`` when no
            commit was made or the table's timeline records no completion times (table
            version 6). When set, incremental reads compare their start bound against
            completion times, so ``with_start_timestamp(completion_time)`` returns the
            commits after this one while passing ``requested_time`` would include this commit.
        num_writes (int): Rows written to data files.
        num_updates (int): Input rows that replaced existing records.
        num_inserts (int): Input rows that were new records.
        num_deletes (int): Records deleted.
    """

    requested_time: Optional[str]
    completion_time: Optional[str]
    num_writes: int
    num_updates: int
    num_inserts: int
    num_deletes: int

@dataclass(init=False)
class HudiCleanPlan:
    """
    A clean plan from :meth:`HudiTable.plan_clean`: the files and partitions
    a clean would delete.

    Attributes:
        policy (str): The cleaning policy, such as ``KEEP_LATEST_COMMITS``.
        earliest_instant_to_retain (Optional[str]): The earliest commit whose files
            the clean keeps, or ``None`` under ``KEEP_LATEST_FILE_VERSIONS``.
        last_completed_commit_timestamp (str): The latest completed commit when
            the plan was made.
        files_to_delete (Dict[str, List[str]]): Absolute paths of the files to
            delete, by partition path, sorted.
        partitions_to_delete (List[str]): Partition paths to delete whole.
    """

    policy: str
    earliest_instant_to_retain: Optional[str]
    last_completed_commit_timestamp: str
    files_to_delete: Dict[str, List[str]]
    partitions_to_delete: List[str]

@dataclass(init=False)
class HudiCleanResult:
    """
    Outcome of :meth:`HudiTable.clean` and :meth:`HudiTable.run_clean`.

    Attributes:
        requested_time (Optional[str]): Requested time of the completed clean, or
            ``None`` when no clean was completed.
        completion_time (Optional[str]): When the clean completed, or ``None`` when no
            clean was completed.
        num_files_deleted (int): Files the clean deleted, counting those already gone.
        num_partitions_deleted (int): Partitions the clean deleted.
        earliest_commit_to_retain (Optional[str]): The earliest commit whose files the
            clean kept, if its plan had one.
    """

    requested_time: Optional[str]
    completion_time: Optional[str]
    num_files_deleted: int
    num_partitions_deleted: int
    earliest_commit_to_retain: Optional[str]

@dataclass(init=False)
class HudiClusteringResult:
    """
    Outcome of :meth:`HudiTable.cluster` and :meth:`HudiTable.run_clustering`.

    Attributes:
        requested_time (Optional[str]): Requested time of the completed clustering,
            or ``None`` when no clustering was completed.
        completion_time (Optional[str]): When its ``replacecommit`` completed.
        num_replaced_file_groups (int): File groups the clustering replaced.
        num_new_file_groups (int): File groups it wrote.
        num_writes (int): Rows written to the new file groups.
    """

    requested_time: Optional[str]
    completion_time: Optional[str]
    num_replaced_file_groups: int
    num_new_file_groups: int
    num_writes: int

@dataclass(init=False)
class HudiCompactionResult:
    """
    Outcome of :meth:`HudiTable.compact` and :meth:`HudiTable.run_compaction`.

    Attributes:
        requested_time (Optional[str]): Requested time of the completed compaction commit,
            or ``None`` when no compaction was completed.
        completion_time (Optional[str]): When the commit completed, or ``None`` when
            nothing was written or the timeline records no completion times.
        num_file_groups (int): File groups that received a new base file.
        num_log_files (int): Log files folded into those base files.
        num_writes (int): Rows written to the new base files.
    """

    requested_time: Optional[str]
    completion_time: Optional[str]
    num_file_groups: int
    num_log_files: int
    num_writes: int

class HudiWriteStatus:
    """
    The statistics of one file a write handle staged, to pass to
    :meth:`HudiTable.commit`.

    It pickles, so a worker can return it to the committing process, and
    round-trips through :meth:`to_json` for a checkpoint that
    :meth:`HudiTable.recommit` reads after a restart. The JSON form carries no
    format version: read it with the same ``hudi`` version that wrote it, on the
    driver and every worker. Unknown fields are ignored.

    Attributes:
        file_id (Optional[str]): The file group ID.
        partition_path (Optional[str]): The table-relative partition path.
        path (Optional[str]): The staged file's path relative to the table root.
        prev_base_file (Optional[str]): The base file a merge rewrote.
        num_writes (Optional[int]): Rows in the staged file.
        num_inserts (Optional[int]): Rows that were new records.
        num_update_writes (Optional[int]): Rows that replaced existing records.
        num_deletes (Optional[int]): Records deleted.
        file_size_in_bytes (Optional[int]): Size of the staged file.
    """

    file_id: Optional[str]
    partition_path: Optional[str]
    path: Optional[str]
    prev_base_file: Optional[str]
    num_writes: Optional[int]
    num_inserts: Optional[int]
    num_update_writes: Optional[int]
    num_deletes: Optional[int]
    file_size_in_bytes: Optional[int]

    def to_json(self) -> str:
        """
        The status as JSON, with the Java ``HoodieWriteStat`` field names under
        ``stat``.
        """
        ...
    @classmethod
    def from_json(cls, json: str) -> "HudiWriteStatus":
        """
        Read a status written by :meth:`to_json`.

        Raises:
            ValueError: If ``json`` is not a write status.
        """
        ...

class HudiCreateHandle:
    """
    Stages one new Parquet base file of a file group for a write started with
    :meth:`HudiTable.start_commit`. It needs no :class:`HudiTable`, so a worker
    builds it from what the driver sends.

    Call :meth:`write`, then :meth:`close` and send the status to the driver;
    :meth:`close` stores the handle's marker before the file unless
    :meth:`create_marker` already did. Delete-marked rows are counted and skipped.
    A handle is invalidated by a failed write; retry the task with a new write
    token. A handle serializes calls from several threads.

    Use handles in the process that built them, or in worker processes started
    with the ``spawn`` or ``forkserver`` method, not ``fork``: a forked child
    inherits the parent's async runtime without its threads.
    """

    def __init__(
        self,
        base_uri: str,
        *,
        hudi_options: Dict[str, str],
        data_schema: "pyarrow.Schema",
        instant: str,
        partition_path: str,
        file_id: str,
        write_token: str,
        task_partition_id: int,
        storage_options: Optional[Dict[str, str]] = None,
    ):
        """
        Validate the inputs and derive the output path. Creates no file.

        Parameters:
            base_uri (str): The table's base URI, as :attr:`HudiTable.base_url` gives.
            hudi_options (Dict[str, str]): The resolved table options,
                :meth:`HudiTable.hudi_options`.
            data_schema (pyarrow.Schema): The table data schema without Hudi meta
                fields, as :meth:`HudiTable.get_schema` returns.
            instant (str): The instant from :meth:`HudiTable.start_commit`.
            partition_path (str): The table-relative partition path, ``""`` for an
                unpartitioned table.
            file_id (str): The file group ID, unique within the partition: ASCII
                letters, digits and ``-``.
            write_token (str): The Java write token of this task attempt, such as
                ``"0-1-0"``, distinct per attempt.
            task_partition_id (int): The task's partition ID, recorded in
                ``_hoodie_commit_seqno``.
            storage_options (Optional[Dict[str, str]]): Storage options,
                :meth:`HudiTable.storage_options`.

        Raises:
            HudiCoreError: For an invalid input or an unsupported table option.
        """
        ...
    def path(self) -> str:
        """The output path relative to the table root."""
        ...
    def create_marker(self) -> None:
        """Create the CREATE marker for :meth:`path` now, to fail before encoding
        rows. Optional: :meth:`close` stores it otherwise."""
        ...
    def can_write(self) -> bool:
        """
        Whether the estimated file size is below ``hoodie.parquet.max.file.size``.
        When ``False``, close this handle and open one for a new file group.
        """
        ...
    def write(self, data: WriteData) -> None:
        """
        Add rows routed to this file group.

        Parameters:
            data (WriteData): Rows with a string ``_hoodie_record_key`` column and
                the data schema's columns. A Boolean ``_hoodie_is_deleted`` column
                marks deletes; see :meth:`HudiTable.append` for accepted types.

        Raises:
            ValueError: If a timestamp has sub-microsecond precision or a column
                cannot be cast to its writable type.
            TypeError: If ``data`` is not a supported tabular type.
            HudiCoreError: If the rows do not match the data schema or the handle is
                closed.
        """
        ...
    def close(self) -> HudiWriteStatus:
        """
        Finish and store the file without committing it.

        Raises:
            HudiCoreError: If no rows were written (delete-marked rows count), the
                handle is closed or was invalidated by a failed write, or the output
                already exists.
        """
        ...

class HudiMergeHandle:
    """
    Stages one rewrite of a copy-on-write base file with upserts and deletes for
    its file group, for a write started with :meth:`HudiTable.start_commit`.

    The base may be the latest committed base file or a file an earlier flush of
    the same instant staged; pass each flush's status to :meth:`HudiTable.commit`
    in flush order.
    """

    def __init__(
        self,
        base_uri: str,
        *,
        hudi_options: Dict[str, str],
        data_schema: "pyarrow.Schema",
        instant: str,
        partition_path: str,
        file_id: str,
        write_token: str,
        task_partition_id: int,
        base_file_path: Optional[str] = None,
        log_file_paths: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
    ):
        """
        Validate the inputs and derive the output path. Reads and creates no file.

        Parameters:
            base_file_path (Optional[str]): The table-relative path of the base file to
                rewrite, such as an earlier status's ``path``. Required.
            log_file_paths (Optional[List[str]]): Must be empty: copy-on-write slices
                have no log files.

        The other parameters are those of :class:`HudiCreateHandle`.

        Raises:
            HudiCoreError: For an invalid input, a missing base file path, or an
                unsupported table option.
        """
        ...
    def path(self) -> str:
        """The output path relative to the table root."""
        ...
    def create_marker(self) -> None:
        """Create the MERGE marker for :meth:`path` now, to fail before encoding
        rows. Optional: :meth:`close` stores it otherwise."""
        ...
    def write(self, data: WriteData) -> None:
        """
        Add upserts and deletes for this file group; see :meth:`HudiCreateHandle.write`.
        The table's merge mode and ordering fields decide which version of a key wins.

        The rows are buffered without a copy until :meth:`close`, so do not mutate
        the buffers behind ``data`` before then.
        """
        ...
    def close(self) -> Optional[HudiWriteStatus]:
        """
        Rewrite the base file and store the result without committing it.

        Returns:
            Optional[HudiWriteStatus]: ``None`` when nothing changed: no rows were
            written, or they only deleted keys the base file does not have. Deleting
            the last row is a rewrite and returns a status.
        """
        ...

class HudiAppendHandle:
    """
    Stages one log file of a merge-on-read file group, with at most one data block
    and one delete block.

    :meth:`HudiTable.commit` completes merge-on-read instants, except on a table
    whose metadata table has a ``record_index``, ``column_stats`` or
    ``partition_stats`` partition, which :meth:`HudiTable.start_commit` refuses.
    """

    def __init__(
        self,
        base_uri: str,
        *,
        hudi_options: Dict[str, str],
        data_schema: "pyarrow.Schema",
        instant: str,
        partition_path: str,
        file_id: str,
        write_token: str,
        task_partition_id: int,
        log_version: int,
        base_file_path: Optional[str] = None,
        log_file_paths: Optional[List[str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
    ):
        """
        Validate the inputs and derive the output path. Reads and creates no file.

        Parameters:
            log_version (int): The log file version, starting at 1 and increasing
                when a flush rolls over within one instant.
            base_file_path (Optional[str]): The table-relative path of the file
                group's base file, if any.
            log_file_paths (Optional[List[str]]): The table-relative paths of the file
                group's log files. Omit both for a new file group.

        The other parameters are those of :class:`HudiCreateHandle`.

        Raises:
            HudiCoreError: For an invalid input, a copy-on-write table, or an
                unsupported table option.
        """
        ...
    def path(self) -> str:
        """The log file path relative to the table root."""
        ...
    def create_marker(self) -> None:
        """Create the CREATE marker for :meth:`path` now, to fail before encoding
        rows. Optional: :meth:`close` stores it otherwise."""
        ...
    def can_write(self) -> bool:
        """Whether the buffered rows are below ``hoodie.logfile.max.size``."""
        ...
    def write(self, data: WriteData) -> None:
        """
        Add upserts and deletes; see :meth:`HudiCreateHandle.write`.

        The rows are buffered without a copy until :meth:`close`, so do not mutate
        the buffers behind ``data`` before then.
        """
        ...
    def close(self) -> HudiWriteStatus:
        """
        Resolve each key's winning operation and store the log file without
        committing it.

        Raises:
            HudiCoreError: If no rows were written or the handle is closed.
        """
        ...

@dataclass(init=False)
class HudiTimeline:
    """
    The timeline of a Hudi table, obtained from :meth:`HudiTable.get_timeline`.

    Only the active timeline is read; archived instants are not returned.
    """

    def get_completed_commits(self, desc: bool = False) -> List[HudiInstant]:
        """
        Returns the completed ``commit`` instants. On a MOR table, compactions complete as commits.

        Parameters:
            desc (bool): Sort by instant time in descending order instead of ascending.

        Returns:
            List[HudiInstant]: The completed commit instants.
        """
        ...
    def get_completed_deltacommits(self, desc: bool = False) -> List[HudiInstant]:
        """
        Returns the completed ``deltacommit`` instants. Empty for a COW table.

        Parameters:
            desc (bool): Sort by instant time in descending order instead of ascending.

        Returns:
            List[HudiInstant]: The completed delta commit instants.
        """
        ...
    def get_completed_replacecommits(self, desc: bool = False) -> List[HudiInstant]:
        """
        Returns the completed ``replacecommit`` instants, such as overwrites and clustering.

        Parameters:
            desc (bool): Sort by instant time in descending order instead of ascending.

        Returns:
            List[HudiInstant]: The completed replace commit instants.
        """
        ...
    def get_completed_clustering_commits(self, desc: bool = False) -> List[HudiInstant]:
        """
        Returns the completed ``replacecommit`` instants whose commit metadata has
        ``operationType`` ``CLUSTER``.

        Reads the commit metadata of every completed replace commit, and raises
        ``HudiCoreError`` if one of them has no operation type.

        Parameters:
            desc (bool): Sort by instant time in descending order instead of ascending.

        Returns:
            List[HudiInstant]: The completed clustering instants.
        """
        ...
    def get_instant_metadata_in_json(self, instant: HudiInstant) -> str:
        """
        Returns the commit metadata stored in the instant's timeline file, as JSON.

        Parameters:
            instant (HudiInstant): A completed instant from this timeline.

        Returns:
            str: The commit metadata as a JSON string.
        """
        ...
    def get_latest_commit_time(self) -> str:
        """
        Returns the requested time of the latest completed commit, delta commit, or replace
        commit. Raises ``HudiCoreError`` if the table has no completed commit.

        The latest commit is the one with the greatest requested time. On table version 8 and
        above, commits can complete out of requested order, so this can differ from the latest
        completion time.

        Returns:
            str: The requested time in the Hudi timeline format.
        """
        ...
    def get_latest_commit_timestamp(self) -> str:
        """
        Deprecated alias of :meth:`get_latest_commit_time`.

        .. deprecated:: 0.8.0
            Use :meth:`get_latest_commit_time` instead.

        Returns:
            str: The requested time in the Hudi timeline format.
        """
        ...
    def get_latest_completion_time(self) -> str:
        """
        Returns the greatest completion time among the completed commits, delta commits and
        replace commits. Raises ``HudiCoreError`` if the table has no completed commit.

        Pass it to :meth:`HudiReadOptions.with_start_timestamp` as the checkpoint for the next
        incremental read, which then reads the commits that complete after it. That covers every
        commit not yet complete when this timeline was loaded as long as completion times
        increase: a commit that completes at or before the checkpoint, from a writer whose clock
        lags or in the same millisecond, is skipped.

        On table version 6, whose timeline records no completion times, returns the latest
        requested time, which is what incremental reads bound there. A commit requested earlier
        that was still pending when the timeline was loaded, as with concurrent writers, is then
        skipped.

        Where either can happen, start the next read from an earlier checkpoint and drop the rows
        already read, matched by ``_hoodie_commit_time`` and record key.

        Returns:
            str: The completion time in the Hudi timeline format.
        """
        ...
    def get_latest_avro_schema(self) -> str:
        """
        Returns the Avro schema recorded in the latest completed commit's metadata.

        Raises ``HudiCoreError`` if the table has no completed commit or the commit metadata
        holds no schema. :meth:`HudiTable.get_schema_in_avro_str` instead falls back to the
        schema in the table config when the table has no completed commit.

        Returns:
            str: The Avro schema as a JSON string.
        """
        ...
    def get_latest_schema(self) -> "pyarrow.Schema":
        """
        Returns the data schema, without Hudi meta fields, of the latest completed commit.

        Taken from the commit metadata, or, when the metadata holds no schema, from a base
        file referenced by the commit's write stats. Raises ``HudiCoreError`` if the table
        has no completed commit; :meth:`HudiTable.get_schema` instead falls back to the
        schema in the table config.

        Returns:
            pyarrow.Schema: The schema of the latest commit.
        """
        ...

def build_hudi_table(
    base_uri: str,
    hudi_options: Optional[Dict[str, str]] = None,
    storage_options: Optional[Dict[str, str]] = None,
    options: Optional[Dict[str, str]] = None,
) -> HudiTable:
    """
    Builds hudi table from base_uri and options.

    Parameters:
        base_uri (str): location of a hudi table.
        hudi_options (Optional[Dict[str, str]]): hudi options.
        storage_options (Optional[Dict[str, str]]): storage_options.
        options (Optional[Dict[str, str]]): hudi or storage options.

    Returns:
        HudiTable: An instance of hudi table.
    """
    ...

@dataclass(init=False)
class HudiDataFusionDataSource:
    """
    A Hudi table as a DataFusion table provider.

    Register it on a ``datafusion.SessionContext`` with ``register_table`` and query it with
    SQL. Requires the ``datafusion`` package, installed with the ``hudi[datafusion]`` extra.
    """

    def __init__(
        self,
        base_uri: str,
        options: Optional[List[Tuple[str, str]]] = None,
    ):
        """
        Initializes the HudiDataFusionDataSource.

        String and binary columns are read as ``Utf8``/``Binary`` unless ``options`` sets
        ``datafusion.execution.parquet.schema_force_view_types`` to ``true``.

        Parameters:
            base_uri (str): The base URI of the Hudi table.
            options (Optional[List[Tuple[str, str]]]): Additional configuration options (optional).
        """
        ...

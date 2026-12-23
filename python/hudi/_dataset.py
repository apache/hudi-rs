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

"""A lazy view of a Hudi table read that engines scan through pyarrow-dataset-style methods."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Iterator, List, Optional

import pyarrow as pa  # type: ignore[import-untyped]

from hudi._internal import HudiQueryType, HudiReadOptions, HudiTable

if TYPE_CHECKING:
    import pyarrow.dataset as ds  # type: ignore[import-untyped]


class HudiDataset:
    """
    A lazy, re-scannable read of a Hudi table, returned by :meth:`HudiTable.to_dataset`.

    It is not a ``pyarrow.dataset.Dataset``: it provides that class's scanning methods
    (``schema``, ``scanner``, ``to_batches``, ``to_table``, ``head``, ``count_rows``) and
    exports an Arrow C stream (``__arrow_c_stream__``), which is what Polars
    ``scan_pyarrow_dataset`` and DuckDB use. APIs that require a
    ``pyarrow.dataset.Dataset`` instance, such as ``pyarrow.dataset.dataset(...)``,
    do not accept it. Nothing is read until a scan starts, and every scan is a new
    Hudi read with the options the dataset was made with, so a merge-on-read snapshot
    returns merged rows. Each scan reads the table as of the timeline its
    :class:`HudiTable` holds when the scan starts, unless the options set
    ``as_of_timestamp``, and :attr:`schema` follows that timeline.

    A scan reads only the ``columns`` it returns, or every column when its ``filter``
    names one it does not return or names a column by position. The ``filter`` is
    applied to the rows Hudi returns; Hudi's partition, file and record-index pruning
    comes from the ``filters`` of the read options. An incremental query is read in
    full at the start of each scan.

    - Polars: ``polars.scan_pyarrow_dataset(dataset)`` passes its projection and
      predicate to the scan.
    - DuckDB: ``duckdb.sql("select ... from dataset")`` reads the whole stream and
      projects and filters it itself. To have DuckDB read fewer columns, scan
      ``dataset.scanner(columns=[...], filter=...)`` instead.
    - pandas: ``dataset.to_table().to_pandas()``.

    A read error during a scan surfaces as the scanning library's exception (for
    example ``pyarrow.ArrowInvalid``), carrying Hudi's message.

    Raises:
        ImportError: If the installed pyarrow is older than 15 or has no
            ``pyarrow.dataset`` module, which scanning needs.
    """

    def __init__(
        self, table: HudiTable, options: Optional[HudiReadOptions] = None
    ) -> None:
        if int(pa.__version__.split(".")[0]) < 15:
            raise ImportError(
                f"HudiDataset needs pyarrow 15 or later; pyarrow {pa.__version__} is installed"
            )
        import pyarrow.dataset  # noqa: F401

        self._table = table
        self._options = options if options is not None else HudiReadOptions()
        # A projection naming a column the table lacks fails when the dataset is made.
        table.get_read_schema(self._options)

    @property
    def schema(self) -> pa.Schema:
        """
        The schema of a scan without ``columns``: :meth:`HudiTable.get_read_schema` of the
        options, as the table's timeline stands now.
        """
        return self._table.get_read_schema(self._options)

    def scanner(
        self,
        columns: Optional[List[str]] = None,
        filter: Optional[ds.Expression] = None,
        batch_size: Optional[int] = None,
        **kwargs: Any,
    ) -> ds.Scanner:
        """
        A single-use scanner over a new read.

        Parameters:
            columns (Optional[List[str]]): Columns to return, in this order. None returns
                every column of :attr:`schema`.
            filter (Optional[pyarrow.dataset.Expression]): Rows to keep.
            batch_size (Optional[int]): Target rows per batch of the Hudi read.
            **kwargs: Passed to ``pyarrow.dataset.Scanner.from_batches``.
        """
        import pyarrow.dataset as ds

        options = self._options
        projection = self._projection(columns, filter, self.schema)
        if projection is not None:
            options = options.with_projection(projection)
        if batch_size is not None:
            options = options.with_batch_size(batch_size)
        return ds.Scanner.from_batches(
            self._reader(options), columns=columns, filter=filter, **kwargs
        )

    def to_batches(
        self,
        columns: Optional[List[str]] = None,
        filter: Optional[ds.Expression] = None,
        batch_size: Optional[int] = None,
        **kwargs: Any,
    ) -> Iterator[pa.RecordBatch]:
        """Read the scan as record batches, one at a time. Takes the arguments of :meth:`scanner`."""
        scanner = self.scanner(columns, filter, batch_size, **kwargs)
        return iter(scanner.to_batches())

    def to_table(
        self,
        columns: Optional[List[str]] = None,
        filter: Optional[ds.Expression] = None,
        batch_size: Optional[int] = None,
        **kwargs: Any,
    ) -> pa.Table:
        """Read the scan into a ``pyarrow.Table``. Takes the arguments of :meth:`scanner`."""
        return self.scanner(columns, filter, batch_size, **kwargs).to_table()

    def head(
        self,
        num_rows: int,
        columns: Optional[List[str]] = None,
        filter: Optional[ds.Expression] = None,
        batch_size: Optional[int] = None,
        **kwargs: Any,
    ) -> pa.Table:
        """The first ``num_rows`` rows of the scan; reading stops once they are found."""
        scanner = self.scanner(columns, filter, batch_size, **kwargs)
        return scanner.head(num_rows)

    def count_rows(
        self,
        filter: Optional[ds.Expression] = None,
        batch_size: Optional[int] = None,
        **kwargs: Any,
    ) -> int:
        """The number of rows the scan returns."""
        scanner = self.scanner([], filter, batch_size, **kwargs)
        return int(scanner.count_rows())

    def __arrow_c_stream__(self, requested_schema: Optional[object] = None) -> object:
        """Export a new read of every column as an Arrow C stream."""
        if self._options.query_type() != HudiQueryType.Incremental:
            return self._table.read_stream(self._options).__arrow_c_stream__(
                requested_schema
            )
        reader = self._reader(self._options)
        try:
            return reader.__arrow_c_stream__(requested_schema)
        except NotImplementedError:
            # pyarrow 15 cannot cast to a requested schema, which the capsule protocol
            # treats as best effort, so the read's own schema is exported.
            return reader.__arrow_c_stream__()

    def _reader(self, options: HudiReadOptions) -> pa.RecordBatchReader:
        if options.query_type() == HudiQueryType.Incremental:
            # Incremental reads are not streamed; the window is read eagerly.
            return self._table.to_pyarrow_table(options).to_reader()
        return pa.RecordBatchReader.from_stream(self._table.read_stream(options))

    def _projection(
        self,
        columns: Optional[List[str]],
        filter: Optional[ds.Expression],
        schema: pa.Schema,
    ) -> Optional[List[str]]:
        """The columns the Hudi read needs for a scan, or None to keep the options' projection."""
        import pyarrow.dataset as ds

        if not isinstance(columns, list):
            return None
        # Unknown columns fail here, as they do on any pyarrow dataset.
        ds.Scanner.from_batches(iter(()), schema=schema, columns=columns, filter=filter)
        # A scan of no columns still needs one to carry the row count.
        names = list(dict.fromkeys(columns)) or schema.names[:1]
        if filter is not None:
            # A column named by position (``pc.field(0)``) would mean a different one in
            # the narrowed read. Arrow prints every positional reference, nested or not,
            # as ``FieldPath(...)``, and its string form is the only view pyarrow gives
            # of an expression's references; a false match only reads more columns.
            if "FieldPath(" in str(filter):
                return None
            narrowed = pa.schema([schema.field(name) for name in names])
            try:
                ds.Scanner.from_batches(iter(()), schema=narrowed, filter=filter)
            except pa.ArrowInvalid:
                # The filter reads a column the scan does not return, so the read must
                # carry it too; pyarrow does not list an expression's columns.
                return None
        return names

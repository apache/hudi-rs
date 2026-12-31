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

"""
Read Apache Hudi tables with Ray Data.

Install Ray with the package: ``pip install "hudi[ray]"``. ``import hudi`` does not import
this module, so Ray stays optional.
"""

from __future__ import annotations

import inspect
from functools import partial
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple, Union

try:
    import ray
    import ray.data
    from ray.data import Dataset, Datasource
    from ray.data.block import BlockMetadata
    from ray.data.datasource import ReadTask
except ImportError as e:
    raise ImportError(
        'hudi.ray needs Ray Data. Install it with: pip install "hudi[ray]"'
    ) from e

import pyarrow as pa  # type: ignore[import-untyped]

from hudi._internal import HudiQueryType, HudiReadOptions, HudiTable
from hudi.table.builder import HudiTableBuilder

__all__ = ["HudiDatasource", "read_hudi"]

Filters = List[Tuple[str, str, Union[str, Sequence[str]]]]

_QUERY_TYPES = {
    "snapshot": HudiQueryType.Snapshot,
    "incremental": HudiQueryType.Incremental,
}
_START_TIMESTAMP = "hoodie.read.start.timestamp"
_END_TIMESTAMP = "hoodie.read.end.timestamp"
# The names `ray.data.read_hudi` takes for the incremental window.
_RAY_OPTION_NAMES = {
    "hoodie.read.file_group.start_timestamp": _START_TIMESTAMP,
    "hoodie.read.file_group.end_timestamp": _END_TIMESTAMP,
}


class HudiDatasource(Datasource):  # type: ignore[misc]
    """
    A Ray Data datasource for one read of a Hudi table. :func:`read_hudi` is the usual way
    to use it; the arguments are described there.
    """

    def __init__(
        self,
        table_uri: str,
        query_type: str = "snapshot",
        filters: Optional[Filters] = None,
        hudi_options: Optional[Dict[str, str]] = None,
        storage_options: Optional[Dict[str, str]] = None,
    ) -> None:
        super().__init__()
        self._query_type = query_type.lower()
        if self._query_type not in _QUERY_TYPES:
            raise ValueError(
                f"Unsupported query type: {query_type!r}. "
                f"Supported types are: {sorted(_QUERY_TYPES)}."
            )
        self._table_uri = table_uri
        self._filters = filters or []
        self._hudi_options = {
            _RAY_OPTION_NAMES.get(key, key): value
            for key, value in (hudi_options or {}).items()
        }
        self._storage_options = storage_options or {}

    def get_name(self) -> str:
        return "Hudi"

    def estimate_inmemory_data_size(self) -> Optional[int]:
        return None

    def get_read_tasks(
        self,
        parallelism: int,
        per_task_row_limit: Optional[int] = None,
        data_context: Any = None,
    ) -> List[ReadTask]:
        table = _open_table(self._table_uri, self._hudi_options, self._storage_options)
        # hudi objects can't be pickled, so a read task gets only plain values.
        options = HudiReadOptions(
            filters=self._filters, hudi_options=self._hudi_options
        ).with_query_type(_QUERY_TYPES[self._query_type])

        file_slices = table.get_file_slices(options)
        schema = table.get_read_schema(options)
        if file_slices:
            options = _pin_latest_commit(table, options)

        tasks = []
        # With nothing to read, one task without files keeps the schema.
        num_tasks = max(1, min(parallelism, len(file_slices)))
        for i in range(num_tasks):
            start = i * len(file_slices) // num_tasks
            end = (i + 1) * len(file_slices) // num_tasks
            paths = []
            size_bytes = 0
            for file_slice in file_slices[start:end]:
                paths.append(
                    (
                        # Empty when the slice has only log files.
                        file_slice.base_file_relative_path(),
                        file_slice.log_files_relative_paths(),
                    )
                )
                size_bytes += file_slice.total_size_bytes()
            metadata = BlockMetadata(
                # Merging and filters change the row count, and `Dataset.count()` trusts
                # this value.
                num_rows=None,
                # An incremental read returns only some rows of the files it reads.
                size_bytes=size_bytes if self._query_type == "snapshot" else None,
                input_files=[
                    f"{self._table_uri.rstrip('/')}/{path}"
                    for base_file, log_files in paths
                    for path in (base_file, *log_files)
                    if path
                ],
                exec_stats=None,
            )
            tasks.append(
                ReadTask(
                    partial(
                        _read_file_slices,
                        # Absolute, because a worker can run in another directory.
                        table.base_url,
                        self._hudi_options,
                        self._storage_options,
                        self._filters,
                        options.hudi_options,
                        paths,
                    ),
                    metadata,
                    schema=schema,
                    per_task_row_limit=per_task_row_limit,
                )
            )
        return tasks


def _open_table(
    table_uri: str, hudi_options: Dict[str, str], storage_options: Dict[str, str]
) -> HudiTable:
    return (
        HudiTableBuilder.from_base_uri(table_uri)
        .with_hudi_options(hudi_options)
        .with_storage_options(storage_options)
        .build()
    )


def _pin_latest_commit(table: HudiTable, options: HudiReadOptions) -> HudiReadOptions:
    """
    Bound the read by the commits ``table`` knows. Each read task loads the timeline again,
    and would otherwise also read commits that completed after planning.
    """
    timeline = table.get_timeline()
    if options.query_type() == HudiQueryType.Incremental:
        if options.end_timestamp() is None:
            return options.with_end_timestamp(timeline.get_latest_completion_time())
    elif options.as_of_timestamp() is None:
        return options.with_as_of_timestamp(timeline.get_latest_commit_time())
    return options


def _read_file_slices(
    table_uri: str,
    hudi_options: Dict[str, str],
    storage_options: Dict[str, str],
    filters: Filters,
    read_options: Dict[str, str],
    paths: List[Tuple[str, List[str]]],
) -> Iterator[pa.Table]:
    options = HudiReadOptions(filters=filters, hudi_options=read_options)
    reader = _open_table(
        table_uri, hudi_options, storage_options
    ).create_file_group_reader_with_options(options)
    for base_file, log_files in paths:
        for batch in reader.read_file_slice_from_paths_stream(
            base_file, log_files, options
        ):
            yield pa.Table.from_batches([batch])


def read_hudi(
    table_uri: str,
    *,
    query_type: str = "snapshot",
    filters: Optional[Filters] = None,
    hudi_options: Optional[Dict[str, str]] = None,
    storage_options: Optional[Dict[str, str]] = None,
    num_cpus: Optional[float] = None,
    num_gpus: Optional[float] = None,
    memory: Optional[float] = None,
    concurrency: Optional[int] = None,
    override_num_blocks: Optional[int] = None,
    label_selector: Optional[Dict[str, str]] = None,
    fallback_strategy: Optional[List[Dict[str, Any]]] = None,
    max_calls: Optional[int] = None,
    resources: Optional[Dict[str, float]] = None,
    accelerator_type: Optional[str] = None,
    runtime_env: Optional[Dict[str, Any]] = None,
    ray_remote_args: Optional[Dict[str, Any]] = None,
) -> Dataset:
    """
    Create a Ray ``Dataset`` from a Hudi table.

    Takes the same arguments as ``ray.data.read_hudi``. Reads of a merge-on-read table merge
    its log files. A commit that completes while the read runs is not included, except on a
    version 6 merge-on-read table with concurrent writers: some read tasks can then include a
    commit that was requested before the latest one.

    Examples:
        >>> import hudi.ray
        >>> hudi.ray.read_hudi("s3://bucket/trips")  # doctest: +SKIP
        >>> hudi.ray.read_hudi(  # doctest: +SKIP
        ...     "s3://bucket/trips",
        ...     query_type="incremental",
        ...     hudi_options={"hoodie.read.start.timestamp": "20260101000000000"},
        ... )

    Parameters:
        table_uri (str): The base URI of the table.
        query_type (str): ``"snapshot"`` or ``"incremental"``.
        filters (Optional[List[Tuple[str, str, Union[str, Sequence[str]]]]]): ``(field, op, value)``
            tuples, combined with AND, as :class:`hudi.HudiReadOptions` takes them. Only
            matching rows are returned, while ``ray.data.read_hudi`` can return others too.
        hudi_options (Optional[Dict[str, str]]): Hudi configs (``hoodie.*``), such as:

            - ``hoodie.read.start.timestamp`` and ``hoodie.read.end.timestamp``: the window of an
              incremental read. The names ``hoodie.read.file_group.start_timestamp`` and
              ``hoodie.read.file_group.end_timestamp`` work too.
            - ``hoodie.read.as.of.timestamp``: read the table as of this time.
            - ``hoodie.read.use.read_optimized.mode``: ``"true"`` reads only the base files of a
              merge-on-read table, without the changes in its log files.
        storage_options (Optional[Dict[str, str]]): Storage options, such as credentials.
        num_cpus (Optional[float]): CPUs to reserve for each read task.
        num_gpus (Optional[float]): GPUs to reserve for each read task.
        memory (Optional[float]): Heap memory in bytes to reserve for each read task.
        concurrency (Optional[int]): The most read tasks to run at once.
        override_num_blocks (Optional[int]): The number of output blocks.
        label_selector (Optional[Dict[str, str]]): Node labels each read task needs.
        fallback_strategy (Optional[List[Dict[str, Any]]]): Label requirements to try when
            ``label_selector`` can't be met.
        max_calls (Optional[int]): Read tasks a worker runs before it exits.
        resources (Optional[Dict[str, float]]): Custom resources to reserve for each read task.
        accelerator_type (Optional[str]): The accelerator type each read task needs.
        runtime_env (Optional[Dict[str, Any]]): The runtime environment of each read task.
        ray_remote_args (Optional[Dict[str, Any]]): Other ``ray.remote`` options for each read
            task.

    Returns:
        ray.data.Dataset: The rows of the read, with the ``_hoodie_*`` meta fields.

    Raises:
        TypeError: If the installed Ray version does not support an argument that is set.
    """
    datasource = HudiDatasource(
        table_uri, query_type, filters, hudi_options, storage_options
    )
    ray_args = {
        "num_cpus": num_cpus,
        "num_gpus": num_gpus,
        "memory": memory,
        "concurrency": concurrency,
        "override_num_blocks": override_num_blocks,
        "label_selector": label_selector,
        "fallback_strategy": fallback_strategy,
        "max_calls": max_calls,
        "resources": resources,
        "accelerator_type": accelerator_type,
        "runtime_env": runtime_env,
        "ray_remote_args": ray_remote_args,
    }
    ray_args = {name: value for name, value in ray_args.items() if value is not None}
    # Ray before 2.59 drops the arguments it doesn't know, without an error.
    unsupported = (
        ray_args.keys() - inspect.signature(ray.data.read_datasource).parameters.keys()
    )
    if unsupported:
        raise TypeError(
            f"Ray {ray.__version__} does not support {', '.join(sorted(unsupported))} here. "
            "Upgrade Ray, or pass them in ray_remote_args."
        )
    return ray.data.read_datasource(datasource, **ray_args)

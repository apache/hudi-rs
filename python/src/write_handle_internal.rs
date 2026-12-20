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

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Mutex, PoisonError};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use hudi::error::Result as HudiResult;
use hudi::write::{AppendHandle, CreateHandle, MergeHandle, WriteHandleBuilder, WriteStatus};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyType;
use pyo3::{intern, pyclass, pymethods};

use crate::internal::{HudiCoreError, PythonError, rt, to_batches, writable_schema};

/// Python wrapper around [`hudi::write::WriteStatus`]. Pickles through its
/// serde JSON form so workers can send it to the committing process.
#[cfg(not(tarpaulin_include))]
#[derive(Clone)]
#[pyclass(frozen, from_py_object, module = "hudi._internal")]
pub struct HudiWriteStatus {
    pub(crate) inner: WriteStatus,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiWriteStatus {
    fn to_json(&self) -> PyResult<String> {
        serde_json::to_string(&self.inner)
            .map_err(|e| HudiCoreError::new_err(format!("failed to serialize write status: {e}")))
    }

    #[classmethod]
    fn from_json(_cls: &Bound<'_, PyType>, json: &str) -> PyResult<Self> {
        serde_json::from_str(json)
            .map(|inner| Self { inner })
            .map_err(|e| PyValueError::new_err(format!("invalid write status JSON: {e}")))
    }

    fn __reduce__<'py>(slf: &Bound<'py, Self>) -> PyResult<(Bound<'py, PyAny>, (String,))> {
        let from_json = slf.get_type().getattr(intern!(slf.py(), "from_json"))?;
        Ok((from_json, (slf.get().to_json()?,)))
    }

    #[getter]
    fn file_id(&self) -> Option<String> {
        self.inner.stat().file_id.clone()
    }

    #[getter]
    fn partition_path(&self) -> Option<String> {
        self.inner.stat().partition_path.clone()
    }

    #[getter]
    fn path(&self) -> Option<String> {
        self.inner.stat().path.clone()
    }

    #[getter]
    fn prev_base_file(&self) -> Option<String> {
        self.inner.stat().prev_base_file.clone()
    }

    #[getter]
    fn num_writes(&self) -> Option<i64> {
        self.inner.stat().num_writes
    }

    #[getter]
    fn num_inserts(&self) -> Option<i64> {
        self.inner.stat().num_inserts
    }

    #[getter]
    fn num_update_writes(&self) -> Option<i64> {
        self.inner.stat().num_update_writes
    }

    #[getter]
    fn num_deletes(&self) -> Option<i64> {
        self.inner.stat().num_deletes
    }

    #[getter]
    fn file_size_in_bytes(&self) -> Option<i64> {
        self.inner.stat().file_size_in_bytes
    }

    fn __repr__(&self) -> String {
        let stat = self.inner.stat();
        let text = |v: &Option<String>| {
            v.as_ref()
                .map_or_else(|| "None".into(), |v| format!("'{v}'"))
        };
        let int = |v: Option<i64>| v.map_or_else(|| "None".into(), |v| v.to_string());
        format!(
            "HudiWriteStatus(file_id={}, partition_path={}, path={}, num_writes={}, num_inserts={}, num_update_writes={}, num_deletes={})",
            text(&stat.file_id),
            text(&stat.partition_path),
            text(&stat.path),
            int(stat.num_writes),
            int(stat.num_inserts),
            int(stat.num_update_writes),
            int(stat.num_deletes),
        )
    }
}

/// The builder inputs every handle takes.
struct HandleArgs {
    hudi_options: HashMap<String, String>,
    storage_options: Option<HashMap<String, String>>,
    data_schema: SchemaRef,
    instant: String,
    partition_path: String,
    file_id: String,
    write_token: String,
    task_partition_id: u32,
}

impl HandleArgs {
    fn apply<H>(self, builder: WriteHandleBuilder<H>) -> WriteHandleBuilder<H> {
        builder
            .with_resolved_options(self.hudi_options)
            .with_storage_options(self.storage_options.unwrap_or_default())
            .with_data_schema(self.data_schema)
            .with_instant_time(self.instant)
            .with_partition_path(self.partition_path)
            .with_file_id(self.file_id)
            .with_write_token(self.write_token)
            .with_task_partition_id(self.task_partition_id)
    }
}

/// What the Python handle classes share across the three Rust handles.
trait StagedHandle: Send {
    type Status;

    fn path(&self) -> &str;
    fn create_marker(&self) -> impl Future<Output = HudiResult<()>> + 'static;
    fn write<'a>(&'a mut self, batch: &'a RecordBatch)
    -> impl Future<Output = HudiResult<()>> + 'a;
    fn close(self) -> impl Future<Output = HudiResult<Self::Status>>;
}

macro_rules! staged_handle {
    ($handle:ty, $status:ty) => {
        impl StagedHandle for $handle {
            type Status = $status;

            fn path(&self) -> &str {
                <$handle>::path(self)
            }

            fn create_marker(&self) -> impl Future<Output = HudiResult<()>> + 'static {
                <$handle>::create_marker(self)
            }

            fn write<'a>(
                &'a mut self,
                batch: &'a RecordBatch,
            ) -> impl Future<Output = HudiResult<()>> + 'a {
                <$handle>::write(self, batch)
            }

            fn close(self) -> impl Future<Output = HudiResult<Self::Status>> {
                <$handle>::close(self)
            }
        }
    };
}

staged_handle!(CreateHandle, WriteStatus);
staged_handle!(MergeHandle, Option<WriteStatus>);
staged_handle!(AppendHandle, WriteStatus);

/// An open handle and its output path. `close` takes the handle out; the
/// lock also serializes calls from several Python threads. Every call that
/// takes the lock releases the GIL first, so a thread waiting on a long
/// write does not stall the interpreter.
struct Slot<H> {
    path: String,
    handle: Mutex<Option<H>>,
}

impl<H: StagedHandle> Slot<H> {
    fn new(handle: H) -> Self {
        Self {
            path: handle.path().to_owned(),
            handle: Mutex::new(Some(handle)),
        }
    }

    fn with<R>(&self, py: Python<'_>, f: impl FnOnce(&mut H) -> HudiResult<R> + Send) -> PyResult<R>
    where
        R: Send,
    {
        py.detach(|| {
            let mut slot = self.handle.lock().unwrap_or_else(PoisonError::into_inner);
            let handle = slot.as_mut().ok_or_else(closed)?;
            Ok(f(handle).map_err(PythonError::from)?)
        })
    }

    fn create_marker(&self, py: Python<'_>) -> PyResult<()> {
        self.with(py, |h| rt().block_on(h.create_marker()))
    }

    fn write(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let batches = to_batches(data)?;
        self.with(py, |h| {
            rt().block_on(async {
                for batch in &batches {
                    h.write(batch).await?;
                }
                Ok(())
            })
        })
    }

    fn close(&self, py: Python<'_>) -> PyResult<H::Status>
    where
        H::Status: Send,
    {
        py.detach(|| {
            let handle = self
                .handle
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .ok_or_else(closed)?;
            Ok(rt().block_on(handle.close()).map_err(PythonError::from)?)
        })
    }
}

fn closed() -> PyErr {
    HudiCoreError::new_err("write handle is closed")
}

fn slice_paths(log_file_paths: &Option<Vec<String>>) -> Vec<&str> {
    log_file_paths
        .iter()
        .flatten()
        .map(String::as_str)
        .collect()
}

#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, module = "hudi._internal")]
pub struct HudiCreateHandle {
    slot: Slot<CreateHandle>,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiCreateHandle {
    #[new]
    #[pyo3(signature = (
        base_uri,
        *,
        hudi_options,
        data_schema,
        instant,
        partition_path,
        file_id,
        write_token,
        task_partition_id,
        storage_options=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        base_uri: &str,
        hudi_options: HashMap<String, String>,
        data_schema: &Bound<'_, PyAny>,
        instant: String,
        partition_path: String,
        file_id: String,
        write_token: String,
        task_partition_id: u32,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let args = HandleArgs {
            hudi_options,
            storage_options,
            data_schema: writable_schema(data_schema)?,
            instant,
            partition_path,
            file_id,
            write_token,
            task_partition_id,
        };
        let handle = args
            .apply(CreateHandle::builder(base_uri))
            .build()
            .map_err(PythonError::from)?;
        Ok(Self {
            slot: Slot::new(handle),
        })
    }

    fn path(&self) -> &str {
        &self.slot.path
    }

    fn create_marker(&self, py: Python<'_>) -> PyResult<()> {
        self.slot.create_marker(py)
    }

    fn can_write(&self, py: Python<'_>) -> PyResult<bool> {
        self.slot.with(py, |h| Ok(h.can_write()))
    }

    fn write(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        self.slot.write(py, data)
    }

    fn close(&self, py: Python<'_>) -> PyResult<HudiWriteStatus> {
        let inner = self.slot.close(py)?;
        Ok(HudiWriteStatus { inner })
    }
}

#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, module = "hudi._internal")]
pub struct HudiMergeHandle {
    slot: Slot<MergeHandle>,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiMergeHandle {
    #[new]
    #[pyo3(signature = (
        base_uri,
        *,
        hudi_options,
        data_schema,
        instant,
        partition_path,
        file_id,
        write_token,
        task_partition_id,
        base_file_path=None,
        log_file_paths=None,
        storage_options=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        base_uri: &str,
        hudi_options: HashMap<String, String>,
        data_schema: &Bound<'_, PyAny>,
        instant: String,
        partition_path: String,
        file_id: String,
        write_token: String,
        task_partition_id: u32,
        base_file_path: Option<String>,
        log_file_paths: Option<Vec<String>>,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let args = HandleArgs {
            hudi_options,
            storage_options,
            data_schema: writable_schema(data_schema)?,
            instant,
            partition_path,
            file_id,
            write_token,
            task_partition_id,
        };
        let handle = args
            .apply(MergeHandle::builder(base_uri))
            .with_file_slice(base_file_path.as_deref(), &slice_paths(&log_file_paths))
            .build()
            .map_err(PythonError::from)?;
        Ok(Self {
            slot: Slot::new(handle),
        })
    }

    fn path(&self) -> &str {
        &self.slot.path
    }

    fn create_marker(&self, py: Python<'_>) -> PyResult<()> {
        self.slot.create_marker(py)
    }

    fn write(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        self.slot.write(py, data)
    }

    fn close(&self, py: Python<'_>) -> PyResult<Option<HudiWriteStatus>> {
        let inner = self.slot.close(py)?;
        Ok(inner.map(|inner| HudiWriteStatus { inner }))
    }
}

#[cfg(not(tarpaulin_include))]
#[pyclass(frozen, module = "hudi._internal")]
pub struct HudiAppendHandle {
    slot: Slot<AppendHandle>,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiAppendHandle {
    #[new]
    #[pyo3(signature = (
        base_uri,
        *,
        hudi_options,
        data_schema,
        instant,
        partition_path,
        file_id,
        write_token,
        task_partition_id,
        log_version,
        base_file_path=None,
        log_file_paths=None,
        storage_options=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn new(
        base_uri: &str,
        hudi_options: HashMap<String, String>,
        data_schema: &Bound<'_, PyAny>,
        instant: String,
        partition_path: String,
        file_id: String,
        write_token: String,
        task_partition_id: u32,
        log_version: i32,
        base_file_path: Option<String>,
        log_file_paths: Option<Vec<String>>,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let args = HandleArgs {
            hudi_options,
            storage_options,
            data_schema: writable_schema(data_schema)?,
            instant,
            partition_path,
            file_id,
            write_token,
            task_partition_id,
        };
        let handle = args
            .apply(AppendHandle::builder(base_uri))
            .with_file_slice(base_file_path.as_deref(), &slice_paths(&log_file_paths))
            .with_log_version(log_version)
            .build()
            .map_err(PythonError::from)?;
        Ok(Self {
            slot: Slot::new(handle),
        })
    }

    fn path(&self) -> &str {
        &self.slot.path
    }

    fn create_marker(&self, py: Python<'_>) -> PyResult<()> {
        self.slot.create_marker(py)
    }

    fn can_write(&self, py: Python<'_>) -> PyResult<bool> {
        self.slot.with(py, |h| Ok(h.can_write()))
    }

    fn write(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        self.slot.write(py, data)
    }

    fn close(&self, py: Python<'_>) -> PyResult<HudiWriteStatus> {
        let inner = self.slot.close(py)?;
        Ok(HudiWriteStatus { inner })
    }
}

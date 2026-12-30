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

use std::sync::Arc;

use datafusion_ffi::proto::logical_extension_codec::FFI_LogicalExtensionCodec;
use datafusion_ffi::table_provider::FFI_TableProvider;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyCapsuleMethods};

use crate::internal::{PythonError, rt};
use hudi::HudiDataSource as InternalDataFusionHudiDataSource;
use hudi::SCHEMA_FORCE_VIEW_TYPES;

/// Extract the codec from the capsule a DataFusion session's
/// `__datafusion_logical_extension_codec__` method returns, or from the capsule itself.
fn extract_codec(session: Bound<PyAny>) -> PyResult<FFI_LogicalExtensionCodec> {
    let capsule_obj = if session.hasattr("__datafusion_logical_extension_codec__")? {
        session
            .getattr("__datafusion_logical_extension_codec__")?
            .call0()?
    } else {
        session
    };
    let capsule = capsule_obj.cast::<PyCapsule>()?;
    // `pointer_checked` refuses a capsule that has no name or another one.
    let codec = capsule
        .pointer_checked(Some(c"datafusion_logical_extension_codec"))
        .map_err(|e| {
            PyValueError::new_err(format!(
                "Expected a PyCapsule named 'datafusion_logical_extension_codec': {e}"
            ))
        })?;
    // SAFETY: DataFusion puts that name only on a capsule holding an
    // `FFI_LogicalExtensionCodec`, so the check above settles what the capsule
    // holds. It does not settle which `datafusion-ffi` built it, because the
    // name carries no version: a `datafusion` wheel built against another major
    // would present the same name over a different layout. Holding the two in
    // step is what the major-bounded `datafusion` extra in pyproject.toml is for.
    let codec = unsafe { codec.cast::<FFI_LogicalExtensionCodec>().as_ref() };
    Ok(codec.clone())
}

/// A Hudi table as a DataFusion table provider.
///
/// Register it on a ``datafusion.SessionContext`` with ``register_table`` and query it with
/// SQL. Requires the ``datafusion`` package, installed with the ``hudi[datafusion]`` extra.
#[cfg(not(tarpaulin_include))]
#[pyclass(name = "HudiDataFusionDataSource", from_py_object)]
#[derive(Clone)]
pub struct HudiDataFusionDataSource {
    table: InternalDataFusionHudiDataSource,
}

#[cfg(not(tarpaulin_include))]
#[pymethods]
impl HudiDataFusionDataSource {
    #[new]
    #[pyo3(signature = (base_uri, options=None))]
    fn new(base_uri: &str, options: Option<Vec<(String, String)>>) -> PyResult<Self> {
        let mut options = options.unwrap_or_default();
        // A Python session's own setting cannot be seen from here, so strings
        // stay `Utf8` unless the caller passes the option.
        if !options.iter().any(|(k, _)| k == SCHEMA_FORCE_VIEW_TYPES) {
            options.push((SCHEMA_FORCE_VIEW_TYPES.to_string(), "false".to_string()));
        }
        let inner: InternalDataFusionHudiDataSource = rt()
            .block_on(InternalDataFusionHudiDataSource::new_with_options(
                base_uri, options,
            ))
            .map_err(PythonError::from)?;
        Ok(HudiDataFusionDataSource { table: inner })
    }

    fn __datafusion_table_provider__<'py>(
        &self,
        py: Python<'py>,
        session: Bound<'py, PyAny>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let provider = Arc::new(self.table.clone());
        let codec = extract_codec(session)?;
        // datafusion-python polls the stream on a tokio runtime this extension cannot see, and the
        // Lance reader's I/O aborts without one, so datafusion-ffi enters ours on every poll.
        let runtime = Some(rt().handle().clone());
        let ffi_provider = FFI_TableProvider::new_with_ffi_codec(provider, false, runtime, codec);
        PyCapsule::new_with_value(py, ffi_provider, c"datafusion_table_provider")
    }
}

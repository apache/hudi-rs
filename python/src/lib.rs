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
use pyo3::prelude::*;

mod internal;
mod write_handle_internal;

#[cfg(feature = "datafusion")]
mod datafusion_internal;

#[cfg(feature = "testing")]
mod testing_internal;

#[cfg(not(tarpaulin_include))]
#[pymodule]
fn _internal(_py: Python, m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;

    use internal::{
        HudiClusteringResult, HudiCompactionResult, HudiFileGroupReader, HudiFileSlice,
        HudiInstant, HudiLogBlock, HudiQueryType, HudiReadOptions, HudiRecordBatchStream,
        HudiTable, HudiTimeline, HudiWriteResult,
    };
    m.add_class::<HudiFileGroupReader>()?;
    m.add_class::<HudiFileSlice>()?;
    m.add_class::<HudiInstant>()?;
    m.add_class::<HudiLogBlock>()?;
    m.add_class::<HudiQueryType>()?;
    m.add_class::<HudiReadOptions>()?;
    m.add_class::<HudiRecordBatchStream>()?;
    m.add_class::<HudiTable>()?;
    m.add_class::<HudiTimeline>()?;
    m.add_class::<HudiWriteResult>()?;
    m.add_class::<HudiClusteringResult>()?;
    m.add_class::<HudiCompactionResult>()?;

    use write_handle_internal::{
        HudiAppendHandle, HudiCreateHandle, HudiMergeHandle, HudiWriteStatus,
    };
    m.add_class::<HudiAppendHandle>()?;
    m.add_class::<HudiCreateHandle>()?;
    m.add_class::<HudiMergeHandle>()?;
    m.add_class::<HudiWriteStatus>()?;
    m.add(
        "HudiCoreError",
        m.py().get_type::<internal::HudiCoreError>(),
    )?;
    m.add(
        "HudiTableNotFoundError",
        m.py().get_type::<internal::HudiTableNotFoundError>(),
    )?;
    m.add(
        "HudiSchemaMismatchError",
        m.py().get_type::<internal::HudiSchemaMismatchError>(),
    )?;
    m.add(
        "HudiUnsupportedError",
        m.py().get_type::<internal::HudiUnsupportedError>(),
    )?;
    m.add(
        "HudiWriteConflictError",
        m.py().get_type::<internal::HudiWriteConflictError>(),
    )?;
    m.add(
        "HudiInvalidConfigError",
        m.py().get_type::<internal::HudiInvalidConfigError>(),
    )?;
    m.add(
        "HudiStorageError",
        m.py().get_type::<internal::HudiStorageError>(),
    )?;

    m.add_function(wrap_pyfunction!(internal::_config_keys, m)?)?;
    m.add_function(wrap_pyfunction!(internal::read_table_version, m)?)?;
    m.add_function(wrap_pyfunction!(internal::is_table_version_readable, m)?)?;
    m.add(
        "READABLE_TABLE_VERSIONS",
        pyo3::types::PyTuple::new(m.py(), hudi::table::READABLE_TABLE_VERSIONS)?,
    )?;

    #[cfg(feature = "datafusion")]
    {
        use datafusion_internal::HudiDataFusionDataSource;
        m.add_class::<HudiDataFusionDataSource>()?;
    }

    #[cfg(feature = "testing")]
    {
        use testing_internal::{get_test_table_path, verify_v9_txns_table};
        m.add_function(wrap_pyfunction!(get_test_table_path, m)?)?;
        m.add_function(wrap_pyfunction!(verify_v9_txns_table, m)?)?;
    }

    use internal::build_hudi_table;
    m.add_function(wrap_pyfunction!(build_hudi_table, m)?)?;
    Ok(())
}

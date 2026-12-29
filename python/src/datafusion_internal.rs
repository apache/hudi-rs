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

use std::fmt;
use std::future::poll_fn;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Statistics, internal_err};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::object_store::ObjectStore;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
};
use datafusion_ffi::proto::logical_extension_codec::FFI_LogicalExtensionCodec;
use datafusion_ffi::table_provider::FFI_TableProvider;
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyCapsuleMethods};
use tokio::runtime::Handle;

use crate::internal::{PythonError, rt};
use hudi::HudiDataSource as InternalDataFusionHudiDataSource;
use hudi::SCHEMA_FORCE_VIEW_TYPES;

/// Extract the `FFI_LogicalExtensionCodec` from a DataFusion session object.
///
/// The session object is expected to have a `__datafusion_logical_extension_codec__`
/// method that returns a PyCapsule containing the codec.
fn extract_codec(session: Bound<PyAny>) -> PyResult<FFI_LogicalExtensionCodec> {
    let capsule_obj = if session.hasattr("__datafusion_logical_extension_codec__")? {
        session
            .getattr("__datafusion_logical_extension_codec__")?
            .call0()?
    } else {
        session
    };
    let capsule = capsule_obj.cast::<PyCapsule>()?;
    // `pointer_checked` is the name check and the pointer read in one step: it
    // refuses any capsule not carrying exactly this name. An unnamed capsule no
    // longer passes, where the previous name-then-read pair let one through.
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

/// Gives scans of a Hudi table what datafusion-ffi does not carry across the FFI boundary.
///
/// - The tokio runtime while planning. `FFI_TableProvider` enters the runtime it is given around
///   execution, but not around `scan`, which finds the files. An object store client needs a
///   runtime for its timers and sockets, and panics when datafusion-python polls the scan from
///   its own copy of tokio.
/// - The table's object store while executing, see [`ObjectStoreExec`].
#[derive(Debug)]
struct FfiScanTableProvider {
    table: InternalDataFusionHudiDataSource,
    runtime: Handle,
}

#[async_trait]
impl TableProvider for FfiScanTableProvider {
    fn schema(&self) -> SchemaRef {
        self.table.schema()
    }

    fn table_type(&self) -> TableType {
        self.table.table_type()
    }

    fn statistics(&self) -> Option<Statistics> {
        self.table.statistics()
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        let mut scan = self.table.scan(state, projection, filters, limit);
        let input = poll_fn(|cx| {
            let _guard = self.runtime.enter();
            scan.as_mut().poll(cx)
        })
        .await?;

        let url = ListingTableUrl::parse(self.table.base_uri())?.object_store();
        let store = state.runtime_env().object_store(&url)?;
        Ok(Arc::new(ObjectStoreExec { input, url, store }))
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DataFusionResult<Vec<TableProviderFilterPushDown>> {
        self.table.supports_filters_pushdown(filters)
    }

    async fn insert_into(
        &self,
        state: &dyn Session,
        input: Arc<dyn ExecutionPlan>,
        insert_op: InsertOp,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        self.table.insert_into(state, input, insert_op).await
    }
}

/// Registers the table's object store with the runtime environment its input executes in.
///
/// A scan registers the store with the session that plans it, but datafusion-ffi executes the
/// plan in a new `RuntimeEnv`, where DataFusion's parquet source finds only the local one.
#[derive(Debug)]
struct ObjectStoreExec {
    input: Arc<dyn ExecutionPlan>,
    url: ObjectStoreUrl,
    store: Arc<dyn ObjectStore>,
}

impl DisplayAs for ObjectStoreExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.input.fmt_as(t, f)
    }
}

impl ExecutionPlan for ObjectStoreExec {
    fn name(&self) -> &str {
        self.input.name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        // A scan is a leaf, and stays one here.
        vec![]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        self.input.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!(
                "{} is a leaf node and does not accept children",
                self.name()
            )
        }
    }

    fn repartitioned(
        &self,
        target_partitions: usize,
        config: &ConfigOptions,
    ) -> DataFusionResult<Option<Arc<dyn ExecutionPlan>>> {
        let input = self.input.repartitioned(target_partitions, config)?;
        Ok(input.map(|input| {
            Arc::new(Self {
                input,
                url: self.url.clone(),
                store: self.store.clone(),
            }) as Arc<dyn ExecutionPlan>
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        context
            .runtime_env()
            .register_object_store(self.url.as_ref(), self.store.clone());
        self.input.execute(partition, context)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.input.metrics()
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> DataFusionResult<Arc<Statistics>> {
        self.input.statistics_from_inputs(input_stats, args)
    }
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
        let runtime = rt().handle().clone();
        let provider = Arc::new(FfiScanTableProvider {
            table: self.table.clone(),
            runtime: runtime.clone(),
        });
        let codec = extract_codec(session)?;
        // datafusion-python polls the provider's stream on its own tokio runtime,
        // which this extension's copy of tokio cannot see. Hand over the binding's
        // runtime so datafusion-ffi enters it around execution and every poll;
        // Lance's I/O scheduler spawns onto the current runtime and aborts without one.
        let ffi_provider =
            FFI_TableProvider::new_with_ffi_codec(provider, false, Some(runtime), codec);
        PyCapsule::new_with_value(py, ffi_provider, c"datafusion_table_provider")
    }
}

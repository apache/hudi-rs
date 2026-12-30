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

//! `INSERT INTO` and `INSERT OVERWRITE` on a [`HudiDataSource`].

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow::compute::{CastOptions, cast_with_options};
use arrow_array::{RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::error::Result;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    InputDistributionRequirements, PhysicalExpr, PlanProperties, execute_input_stream,
};
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{SchemaExt, exec_err, internal_datafusion_err, internal_err, not_impl_err};
use datafusion_expr::dml::InsertOp;
use futures::{TryStreamExt, future};
use hudi_core::metadata::meta_field::MetaField;
use hudi_core::table::Table as HudiTable;
use hudi_core::write::lock::table_lock_key;
use log::warn;
use url::Url;

use crate::{HudiDataSource, TableSnapshot, external_error};

/// The plan that writes `input` to the provider's table.
pub(crate) fn insert_into(
    provider: &HudiDataSource,
    input: Arc<dyn ExecutionPlan>,
    insert_op: InsertOp,
) -> Result<Arc<dyn ExecutionPlan>> {
    let overwrite = match insert_op {
        InsertOp::Append => false,
        InsertOp::Overwrite => true,
        InsertOp::Replace => {
            return not_impl_err!(
                "REPLACE INTO is not supported for Hudi tables; use INSERT INTO or INSERT OVERWRITE"
            );
        }
    };
    let schema = sink_schema(&provider.schema(), &input.schema())?;
    let sink = HudiSink {
        provider: provider.clone(),
        overwrite,
        schema,
    };
    Ok(Arc::new(HudiSinkExec::new(input, Arc::new(sink))))
}

/// A [`DataSinkExec`] that writes every partition of its input.
///
/// `DataSinkExec` reads only its input's first partition, relying on the
/// optimizer to merge the input as its required distribution asks. A consumer
/// across the FFI boundary sees a foreign plan, which does not carry that
/// requirement, so the input can reach the sink with several partitions.
#[derive(Debug)]
struct HudiSinkExec {
    exec: DataSinkExec,
    sink: Arc<HudiSink>,
}

impl HudiSinkExec {
    fn new(input: Arc<dyn ExecutionPlan>, sink: Arc<HudiSink>) -> Self {
        let exec = DataSinkExec::new(input, Arc::clone(&sink) as Arc<dyn DataSink>, None);
        Self { exec, sink }
    }
}

impl DisplayAs for HudiSinkExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        self.exec.fmt_as(t, f)
    }
}

impl ExecutionPlan for HudiSinkExec {
    fn name(&self) -> &str {
        self.exec.name()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.exec.properties()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.exec.benefits_from_input_partitioning()
    }

    fn input_distribution_requirements(&self) -> InputDistributionRequirements {
        self.exec.input_distribution_requirements()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.exec.maintains_input_order()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.exec.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = <[_; 1]>::try_from(children)
            .map_err(|_| internal_datafusion_err!("HudiSinkExec takes one input"))?;
        Ok(Arc::new(Self::new(input, Arc::clone(&self.sink))))
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.exec.apply_expressions(f)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return internal_err!("HudiSinkExec can only be called on partition 0");
        }
        let input = self.exec.input();
        let schema = Arc::clone(&self.sink.schema);
        // Polled on the caller's task rather than spawned: the input of a
        // foreign consumer runs its own runtime's operators, which a task
        // spawned on this crate's runtime does not enter.
        let partitions = (0..input.output_partitioning().partition_count())
            .map(|i| {
                execute_input_stream(
                    Arc::clone(input),
                    Arc::clone(&schema),
                    i,
                    Arc::clone(&context),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let data = Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::select_all(partitions),
        ));
        let sink = Arc::clone(&self.sink);
        let count_schema = self.schema();
        let batch_schema = Arc::clone(&count_schema);
        let count = futures::stream::once(async move {
            let rows = sink.write_all(data, &context).await?;
            let column = Arc::new(UInt64Array::from(vec![rows]));
            Ok(RecordBatch::try_new(batch_schema, vec![column])?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(count_schema, count)))
    }
}

/// The schema the sink writes: the table's columns, without the meta columns
/// when the input leaves them out, checked against the input the way
/// DataFusion's own tables check it. The meta columns are nullable, since the
/// writer assigns them, and strings and binaries take the types the writer
/// takes rather than the view types a scan declares.
fn sink_schema(table_schema: &Schema, input: &Schema) -> Result<SchemaRef> {
    let with_meta_columns = input.fields().len() == table_schema.fields().len();
    let fields: Vec<Field> = table_schema
        .fields()
        .iter()
        .filter_map(|field| {
            let is_meta = MetaField::is_meta_field(field.name());
            if is_meta && !with_meta_columns {
                return None;
            }
            let field = match field.data_type() {
                DataType::Utf8View => field.as_ref().clone().with_data_type(DataType::Utf8),
                DataType::BinaryView => field.as_ref().clone().with_data_type(DataType::Binary),
                _ => field.as_ref().clone(),
            };
            let nullable = field.is_nullable() || is_meta;
            Some(field.with_nullable(nullable))
        })
        .collect();
    let schema = Schema::new_with_metadata(fields, table_schema.metadata().clone());
    schema.logically_equivalent_names_and_types(input)?;
    Ok(Arc::new(schema))
}

/// Writes its input to the table as one commit, then points the provider and
/// its clones at a snapshot that includes it, or marks them stale when that
/// reload does not happen.
#[derive(Debug)]
struct HudiSink {
    provider: HudiDataSource,
    overwrite: bool,
    schema: SchemaRef,
}

impl HudiSink {
    /// The `Table` write verb the sink runs.
    fn verb(&self) -> &'static str {
        if self.overwrite {
            "overwrite"
        } else {
            "append"
        }
    }
}

impl DisplayAs for HudiSink {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "HudiSink: verb={}", self.verb())
    }
}

#[async_trait]
impl DataSink for HudiSink {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    async fn write_all(
        &self,
        data: SendableRecordBatchStream,
        context: &Arc<TaskContext>,
    ) -> Result<u64> {
        // The whole input is held until the write ends, charged to the
        // session's memory pool.
        let reservation = MemoryConsumer::new("HudiSink").register(context.memory_pool());
        let batches: Vec<RecordBatch> = data
            .try_filter(|batch| future::ready(batch.num_rows() > 0))
            .and_then(|batch| future::ready(cast_to_schema(&self.schema, batch)))
            .and_then(|batch| {
                let charged = reservation.try_grow(batch.get_array_memory_size());
                future::ready(charged.map(|()| batch))
            })
            .try_collect()
            .await?;
        let num_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if num_rows == 0 {
            if self.overwrite {
                return exec_err!(
                    "INSERT OVERWRITE of a Hudi table needs at least one row to write"
                );
            }
            return Ok(0);
        }
        self.provider.write(batches, self.overwrite).await?;
        Ok(num_rows as u64)
    }
}

/// `batch` under the sink schema, each column cast to its type. DataFusion
/// admits an input column of any type that casts to the table's, and the
/// writer takes the table's types only; the input's nullability is dropped
/// too, so it does not reach the commit schema.
fn cast_to_schema(schema: &SchemaRef, batch: RecordBatch) -> Result<RecordBatch> {
    // A lossy cast must fail rather than write nulls.
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .map(|(column, field)| cast_with_options(column, field.data_type(), &options))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(Arc::clone(schema), columns)?)
}

impl HudiDataSource {
    /// Commits `batches` and replaces the snapshot with one that includes the
    /// commit. When the snapshot is not replaced, the provider is left stale
    /// and its next scan reloads the table.
    async fn write(&self, batches: Vec<RecordBatch>, overwrite: bool) -> Result<()> {
        let base_url = self.snapshot().table.base_url();
        let _writer = table_write_lock(&base_url).lock_owned().await;
        // Opened under the lock rather than taken from the snapshot, so the
        // write's checks and index maintenance read the table configs as they
        // are now; the snapshot that running scans hold stays as it was.
        let mut table = HudiTable::new_with_options(base_url.as_str(), self.options.clone())
            .await
            .map_err(|e| external_error("Failed to open the Hudi table to write", e))?;
        // From here the write may commit: a write error can follow a stored
        // instant, and a cancelled query drops this future at any await. Only
        // a successful reload disarms it.
        let stale = StaleOnDrop(Some(self.stale.as_ref()));
        let written = if overwrite {
            table.overwrite(batches).await
        } else {
            table.append(batches).await
        }
        .map_err(|e| external_error("Failed to write to the Hudi table", e))?;
        // The commit is durable, so the write succeeds; a scan reloads the
        // table before it reads.
        match self.reload_snapshot(&base_url).await {
            Ok(()) => stale.disarm(),
            Err(e) => warn!(
                "Committed instant {} to the Hudi table, but could not reload the table: {e}",
                written.requested_time.as_deref().unwrap_or_default()
            ),
        }
        Ok(())
    }

    /// The snapshot to scan, reloaded first when a write committed without
    /// reloading it.
    pub(crate) async fn current_snapshot(&self) -> Result<Arc<TableSnapshot>> {
        if self.stale.load(Ordering::SeqCst) {
            let base_url = self.snapshot().table.base_url();
            let _writer = table_write_lock(&base_url).lock_owned().await;
            if self.stale.load(Ordering::SeqCst) {
                self.reload_snapshot(&base_url).await?;
                self.stale.store(false, Ordering::SeqCst);
            }
        }
        Ok(self.snapshot())
    }

    async fn reload_snapshot(&self, base_url: &Url) -> Result<()> {
        let reloaded = TableSnapshot::reopen(base_url.as_str(), self.options.clone()).await?;
        *self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(reloaded);
        Ok(())
    }
}

/// Marks a provider stale when dropped, unless disarmed. Dropped before the
/// writer lock it is created under, so the flag is set while the lock is held.
struct StaleOnDrop<'a>(Option<&'a AtomicBool>);

impl StaleOnDrop<'_> {
    /// The snapshot was replaced, so it is current, whatever an earlier write
    /// left the flag at.
    fn disarm(mut self) {
        if let Some(stale) = self.0.take() {
            stale.store(false, Ordering::SeqCst);
        }
    }
}

impl Drop for StaleOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(stale) = self.0 {
            stale.store(true, Ordering::SeqCst);
        }
    }
}

/// The lock a write through any provider for the table at `base_url` holds
/// from before it reads the timeline until its snapshot is replaced, so one
/// write's eager rollback of pending instants never reaches another write
/// still running in this process. Core's in-process table lock cannot serve: the
/// write takes it itself, for shorter sections inside the verb. Writers in
/// other processes are not yet coordinated. A local table is keyed by its
/// canonical path, so every alias of its directory shares one lock; any other
/// by core's lock key, so `s3://` and `s3a://` spellings of one table do too.
fn table_write_lock(base_url: &Url) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let remote_key = || table_lock_key(base_url.as_str());
    let key = match base_url.to_file_path() {
        Ok(path) => std::fs::canonicalize(path)
            .map_or_else(|_| remote_key(), |path| path.display().to_string()),
        Err(()) => remote_key(),
    };
    let mut locks = LOCKS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    Arc::clone(locks.entry(key).or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_write_lock_is_shared_per_table() {
        let url = |path: &str| Url::parse(path).unwrap();
        let first = table_write_lock(&url("file:///tmp/lock_registry_a/"));
        assert!(Arc::ptr_eq(
            &first,
            &table_write_lock(&url("file:///tmp/lock_registry_a/"))
        ));
        assert!(!Arc::ptr_eq(
            &first,
            &table_write_lock(&url("file:///tmp/lock_registry_b/"))
        ));
    }

    /// Spellings that open one remote table, registered as two tables in one
    /// process, must not write it at once.
    #[test]
    fn table_write_lock_is_shared_by_spellings_of_a_remote_table() {
        let url = |path: &str| Url::parse(path).unwrap();
        let lock = table_write_lock(&url("s3://lock-registry/t"));
        for spelling in [
            "s3a://lock-registry/t",
            "s3://lock-registry/t/",
            "s3://lock-registry/t?x=1",
        ] {
            assert!(
                Arc::ptr_eq(&lock, &table_write_lock(&url(spelling))),
                "{spelling} takes another lock"
            );
        }
        assert!(!Arc::ptr_eq(
            &lock,
            &table_write_lock(&url("s3://lock-registry/t2"))
        ));
    }

    #[cfg(unix)]
    #[test]
    fn table_write_lock_is_shared_by_aliases_of_a_local_table() {
        let dir = tempfile::tempdir().unwrap();
        let table = dir.path().join("table");
        std::fs::create_dir(&table).unwrap();
        let alias = dir.path().join("alias");
        std::os::unix::fs::symlink(&table, &alias).unwrap();

        let lock = table_write_lock(&Url::from_directory_path(&table).unwrap());
        let aliased = table_write_lock(&Url::from_directory_path(&alias).unwrap());

        assert!(Arc::ptr_eq(&lock, &aliased));
    }

    /// A write whose commit lands but whose reload of the table fails reports
    /// the rows it committed, and the provider reloads the table before its
    /// next scan rather than scanning the snapshot without the commit.
    #[tokio::test]
    async fn a_commit_the_write_cannot_reload_is_reloaded_by_the_next_scan() {
        use arrow_array::StringArray;
        use datafusion::prelude::SessionContext;

        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let ids = |ids: &[&str]| {
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
            let column = Arc::new(StringArray::from_iter_values(ids.iter().copied()));
            RecordBatch::try_new(schema, vec![column]).unwrap()
        };
        let mut table = HudiTable::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([ids(&["a"])]).await.unwrap();
        let provider = HudiDataSource::new(base_uri).await.unwrap();
        // The table ignores this option and the snapshot rejects it, so the
        // write succeeds and only its reload fails.
        let mut failing = provider.clone();
        failing.options.insert(
            crate::SCHEMA_FORCE_VIEW_TYPES.to_string(),
            "maybe".to_string(),
        );
        let session = |provider: HudiDataSource| {
            let ctx = SessionContext::new();
            ctx.register_table("t", Arc::new(provider)).unwrap();
            ctx
        };
        let failing_ctx = session(failing);

        let inserted = failing_ctx
            .sql("INSERT INTO t (id) VALUES ('b')")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        assert_eq!(inserted[0].num_rows(), 1);
        let count = inserted[0]
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>();
        assert_eq!(count.unwrap().value(0), 1);
        let scan = failing_ctx
            .sql("SELECT id FROM t")
            .await
            .unwrap()
            .collect()
            .await;
        let error = scan.unwrap_err().to_string();
        assert!(error.contains("Invalid value 'maybe'"), "{error}");
        let batches = session(provider.clone())
            .sql("SELECT id FROM t ORDER BY id")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        let read: Vec<&str> = batches
            .iter()
            .flat_map(|batch| hudi_test::util::str_values(batch.column(0)))
            .collect();
        assert_eq!(read, ["a", "b"]);
        assert!(!provider.stale.load(Ordering::SeqCst));
    }

    /// A write that fails once it has started may have stored its instant, so
    /// it leaves the provider stale; a later write that reloads the table
    /// leaves it current again.
    #[tokio::test]
    async fn a_failed_write_marks_the_provider_stale_until_a_reload() {
        use arrow_array::{Int64Array, StringArray};

        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
        let ids = |ids: &[&str]| {
            let column = Arc::new(StringArray::from_iter_values(ids.iter().copied()));
            RecordBatch::try_new(Arc::clone(&schema), vec![column]).unwrap()
        };
        let mut table = HudiTable::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        table.append([ids(&["a"])]).await.unwrap();
        let provider = HudiDataSource::new(base_uri).await.unwrap();
        let mismatched = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)])),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .unwrap();

        provider.write(vec![mismatched], false).await.unwrap_err();

        assert!(provider.stale.load(Ordering::SeqCst));
        provider.write(vec![ids(&["b"])], false).await.unwrap();
        assert!(!provider.stale.load(Ordering::SeqCst));
    }

    /// A reload that cannot read the table schema is a failed reload: the
    /// provider stays stale and the scan reports the error, rather than
    /// declaring an empty schema that no later statement can plan against.
    #[tokio::test]
    async fn a_reload_that_cannot_read_the_schema_keeps_the_provider_stale() {
        let dir = tempfile::tempdir().unwrap();
        let base_uri = dir.path().to_str().unwrap();
        // A table that was never written has no schema to read.
        HudiTable::create(base_uri)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let provider = HudiDataSource::new(base_uri).await.unwrap();
        assert!(provider.schema().fields().is_empty());
        provider.stale.store(true, Ordering::SeqCst);

        let error = provider.current_snapshot().await.unwrap_err().to_string();

        assert!(
            error.contains("Failed to read the Hudi table schema"),
            "{error}"
        );
        assert!(provider.stale.load(Ordering::SeqCst));
    }
}

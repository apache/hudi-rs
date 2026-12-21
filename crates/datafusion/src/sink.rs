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
use std::sync::{Arc, Mutex, OnceLock, PoisonError};

use arrow::compute::{CastOptions, cast_with_options};
use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::datasource::TableProvider;
use datafusion::datasource::sink::{DataSink, DataSinkExec};
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan};
use datafusion_common::{SchemaExt, exec_err, not_impl_err};
use datafusion_expr::dml::InsertOp;
use futures::{TryStreamExt, future};
use hudi_core::metadata::meta_field::MetaField;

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
    Ok(Arc::new(DataSinkExec::new(input, Arc::new(sink), None)))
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
/// its clones at a snapshot that includes it.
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
        _context: &Arc<TaskContext>,
    ) -> Result<u64> {
        let batches: Vec<RecordBatch> = data
            .try_filter(|batch| future::ready(batch.num_rows() > 0))
            .and_then(|batch| future::ready(cast_to_schema(&self.schema, batch)))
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
    /// commit.
    async fn write(&self, batches: Vec<RecordBatch>, overwrite: bool) -> Result<()> {
        let base_url = self.snapshot().table.base_url().to_string();
        let _writer = table_write_lock(&base_url).lock_owned().await;
        // Writing on a clone of the handle leaves the snapshot that running
        // scans hold as it was.
        let mut table = self.snapshot().table.as_ref().clone();
        let written = if overwrite {
            table.overwrite(batches).await
        } else {
            table.append(batches).await
        }
        .map_err(|e| external_error("Failed to write to the Hudi table", e))?;
        let refreshed = TableSnapshot::new_with_options(&base_url, self.options.clone())
            .await
            .map_err(|e| {
                e.context(format!(
                    "Committed instant {} to the Hudi table, but could not reload the table to read it",
                    written.requested_time.as_deref().unwrap_or_default()
                ))
            })?;
        *self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Arc::new(refreshed);
        Ok(())
    }
}

/// The lock a write through any provider for the table at `base_url` holds
/// from before it reads the timeline until its snapshot is replaced, so one
/// write's eager rollback of pending instants never reaches another write
/// still running in this process. Core's in-process table lock cannot serve: the
/// write takes it itself, for shorter sections inside the verb. Writers in
/// other processes are not yet coordinated.
fn table_write_lock(base_url: &str) -> Arc<tokio::sync::Mutex<()>> {
    static LOCKS: OnceLock<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    let mut locks = LOCKS
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    Arc::clone(locks.entry(base_url.to_string()).or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_write_lock_is_shared_per_table() {
        let first = table_write_lock("file:///tmp/lock_registry_a/");
        assert!(Arc::ptr_eq(
            &first,
            &table_write_lock("file:///tmp/lock_registry_a/")
        ));
        assert!(!Arc::ptr_eq(
            &first,
            &table_write_lock("file:///tmp/lock_registry_b/")
        ));
    }
}

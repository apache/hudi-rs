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

//! Compile-time checks that a caller can prove the public futures `Send`
//! well under the default recursion limit of 128.
//!
//! A caller's `Send` check walks every type a future holds, so a public future
//! that holds the storage, metadata table or Parquet readers by concrete type
//! fails to compile in an engine that spawns it a few async calls deep. Every
//! public async method of `Table`, `TableBuilder`, `OptionResolver`,
//! `FileGroupReader` and the write handles that reaches storage therefore
//! awaits its body as a boxed trait object, including
//! the ones that would stay shallow without it, so the rule has no exceptions.
//!
//! This crate lowers its limit to 40, a margin over the deepest of these
//! futures, so it fails when one of them deepens past that. Removing a box
//! from a future that stays under 40 is not caught.
#![recursion_limit = "40"]

use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use hudi_core::HoodieKey;
use hudi_core::cdc::CdcFileSplit;
use hudi_core::expr::variant::VariantScan;
use hudi_core::file_group::file_slice::{FileSlice, FileSlicePaths};
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::builder::{OptionResolver, TableBuilder};
use hudi_core::table::partition::PartitionPruner;
use hudi_core::table::{AppendOptions, ReadOptions, Table, UpsertOptions};
use hudi_core::write::{
    AppendHandle, CommitOptions, CreateHandle, MergeHandle, SavepointOptions, StartCommitOptions,
    WriteOperationType, WriteStatus,
};

fn assert_send<F: std::future::Future + Send>(_: F) {}

fn batch() -> RecordBatch {
    RecordBatch::new_empty(Arc::new(Schema::empty()))
}

#[allow(dead_code)]
fn open_futures_are_send() {
    assert_send(Table::new("x"));
    assert_send(Table::new_with_options("x", [("k", "v")]));
    assert_send(TableBuilder::from_base_uri("x").build());
    assert_send(Table::create("x").create());
    let mut resolver = OptionResolver::new("x");
    assert_send(resolver.resolve_options());
    assert_send(FileGroupReader::new_with_options("x", [("k", "v")]));
}

#[allow(dead_code)]
fn write_futures_are_send(table: &mut Table) {
    let key = HoodieKey {
        record_key: "a".to_string(),
        partition_path: String::new(),
    };
    assert_send(table.upsert(vec![batch()]));
    assert_send(table.upsert_with(vec![batch()], UpsertOptions::default()));
    assert_send(table.overwrite(vec![batch()]));
    assert_send(table.dynamic_partition_overwrite(vec![batch()]));
    assert_send(table.delete("id = 'a'"));
    assert_send(table.delete_keys(vec![key]));
    assert_send(table.delete_records(vec![batch()]));
    assert_send(table.update("id = 'a'", batch()));
    assert_send(table.append(vec![batch()]));
    assert_send(table.append_with(vec![batch()], AppendOptions::default()));
    assert_send(table.compact());
    assert_send(table.await_compaction());
    assert_send(table.create_savepoint(SavepointOptions::default()));
    assert_send(table.delete_savepoint("0"));
}

#[allow(dead_code)]
fn staged_write_futures_are_send(
    table: &mut Table,
    mut create: CreateHandle,
    mut merge: MergeHandle,
    mut append: AppendHandle,
) {
    let schema = Schema::empty();
    let options = CommitOptions::new();
    assert_send(table.start_commit(WriteOperationType::Insert));
    let start = StartCommitOptions::new();
    assert_send(table.start_commit_with_options(WriteOperationType::InsertOverwrite, &start));
    assert_send(table.commit("0", Vec::new(), &schema, &options));
    assert_send(table.recommit("0", Vec::new(), &schema, &options));
    assert_send(table.rollback("0"));
    assert_send(table.pending_commits());
    assert_send(table.has_live_heartbeat("0"));
    assert_send(table.last_heartbeat_time("0"));
    let batch = batch();
    assert_send(create.create_marker());
    assert_send(create.write(&batch));
    assert_send(merge.write(&batch));
    assert_send(append.write(&batch));
    assert_send(create.close());
    assert_send(merge.close());
    assert_send(append.close());
}

#[allow(dead_code)]
fn metadata_table_futures_are_send(table: &Table, pruner: &PartitionPruner) {
    assert_send(table.new_metadata_table());
    assert_send(table.read_metadata_table_files_partition(pruner));
    assert_send(table.read_metadata_table_files_partition_arrow(&["k"]));
    assert_send(table.read_metadata_table_partition_arrow("files", &["k"]));
    let valid = std::collections::HashSet::new();
    assert_send(table.fetch_files_partition_records(pruner, &valid));
}

#[allow(dead_code)]
fn changelog_futures_are_send(
    reader: &FileGroupReader,
    paths: &FileSlicePaths,
    split: &CdcFileSplit,
) {
    let options = ReadOptions::new();
    assert_send(reader.read_changelog_stream(paths, &options));
    assert_send(reader.read_cdc_file_split_stream("0", split, &options));
}

#[allow(dead_code)]
fn read_futures_are_send(table: &Table, reader: &FileGroupReader, slice: &FileSlice) {
    let options = ReadOptions::new();
    assert_send(table.get_schema());
    assert_send(table.get_schema_with_meta_fields());
    assert_send(table.get_schema_in_avro_str());
    assert_send(table.get_schema_in_avro_str_with_meta_fields());
    assert_send(table.get_read_schema(&options));
    assert_send(table.get_partition_schema());
    assert_send(table.get_history(None));
    assert_send(table.savepoints());
    assert_send(table.get_file_slices(&options));
    assert_send(table.get_file_slices_stream(&options));
    assert_send(table.create_file_group_reader_with_options(Some(&options), [("k", "v")]));
    assert_send(table.read(&options));
    assert_send(table.read_with_variant(&options, VariantScan::default()));
    assert_send(table.read_stream(&options));
    assert_send(table.read_stream_with_variant(&options, VariantScan::default()));
    assert_send(table.compute_table_stats(Some(&options)));
    assert_send(table.base_file_column_stats(&[]));
    assert_send(reader.read_file_slice(slice, &options));
    assert_send(reader.read_log_blocks("a"));
    assert_send(reader.read_log_records(["a"], None));
    assert_send(reader.read_file_slice_from_paths("a", ["b"], &options));
    assert_send(reader.read_file_slice_stream(slice, &options));
    assert_send(reader.read_file_slice_from_paths_stream("a", ["b"], &options));
    assert_send(
        reader.read_file_slice_from_paths_stream_with_base_file_size("a", None, ["b"], &options),
    );
}

/// An engine's writer task awaits a staged commit three async calls deep and
/// is handed to `tokio::spawn`, which needs the whole task `Send + 'static`.
#[allow(dead_code)]
fn staged_commit_spawned_from_a_nested_task(table: Table, statuses: Vec<WriteStatus>) {
    async fn complete(table: &mut Table, statuses: Vec<WriteStatus>) {
        let schema = Schema::empty();
        let options = CommitOptions::new();
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        if table
            .commit(&instant, statuses.clone(), &schema, &options)
            .await
            .is_err()
        {
            table
                .recommit(&instant, statuses, &schema, &options)
                .await
                .unwrap();
        }
    }
    async fn finish(table: &mut Table, statuses: Vec<WriteStatus>) {
        complete(table, statuses).await
    }
    async fn close(table: &mut Table, statuses: Vec<WriteStatus>) {
        finish(table, statuses).await
    }
    async fn serve(mut table: Table, statuses: Vec<WriteStatus>) {
        close(&mut table, statuses).await
    }
    drop(tokio::spawn(serve(table, statuses)));
}

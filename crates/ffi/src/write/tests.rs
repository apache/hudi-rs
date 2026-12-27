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
use std::ffi::{CStr, CString};
use std::path::Path;
use std::ptr::{null, null_mut};
use std::sync::Arc;

use arrow::array::{ArrayData, ArrayRef, BooleanArray, Int64Array, StringArray};
use arrow::buffer::Buffer;
use arrow::compute::cast;
use arrow::datatypes::Field;
use arrow::ffi::to_ffi;
use arrow::ffi_stream::{ArrowArrayStreamReader, FFI_ArrowArrayStream};
use hudi::config::table::TableTypeValue;
use hudi::table::{ReadOptions, Table};

use super::*;
use crate::{
    HUDI_FFI_ERROR, HUDI_FFI_NO_WRITE_CONFLICT, HUDI_FFI_OK, HUDI_FFI_WRITE_CONFLICT_INSTANT_LOST,
    HudiFfiReader, hudi_ffi_free_reader, hudi_ffi_free_stream, hudi_ffi_free_table,
    hudi_ffi_last_error, hudi_ffi_last_write_conflict, hudi_ffi_read_slice, hudi_ffi_reader_open,
    hudi_ffi_table_open,
};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn ffi_schema() -> FFI_ArrowSchema {
    FFI_ArrowSchema::try_from(schema().as_ref()).unwrap()
}

fn c(s: &str) -> CString {
    CString::new(s).unwrap()
}

fn create_table(dir: &Path, table_type: TableTypeValue) -> String {
    let base = dir.to_str().unwrap().to_string();
    runtime()
        .unwrap()
        .block_on(
            Table::create(&base)
                .with_table_name("t")
                .with_table_type(table_type)
                .with_record_key_fields(["id"])
                .with_partition_fields(["city"])
                .with_record_index_enabled(false)
                .with_column_stats_enabled(false)
                .create(),
        )
        .unwrap();
    base
}

fn open_table(base: &str) -> *mut HudiFfiTable {
    let table = unsafe { hudi_ffi_table_open(c(base).as_ptr(), null(), null(), 0) };
    assert!(!table.is_null(), "{}", last_error());
    table
}

fn last_error() -> String {
    let message = hudi_ffi_last_error();
    assert!(!message.is_null(), "the call must leave an error");
    unsafe { CStr::from_ptr(message) }
        .to_str()
        .unwrap()
        .to_string()
}

fn take_string(value: *mut c_char) -> String {
    assert!(!value.is_null(), "{}", last_error());
    let text = unsafe { CStr::from_ptr(value) }
        .to_str()
        .unwrap()
        .to_string();
    unsafe { hudi_ffi_free_string(value) };
    text
}

fn start(table: *mut HudiFfiTable, operation: &str) -> String {
    take_string(unsafe { hudi_ffi_table_start_commit(table, c(operation).as_ptr(), null()) })
}

/// Start `operation` with `partition_paths`; `None` when it fails.
fn start_partitions(
    table: *mut HudiFfiTable,
    operation: &str,
    partition_paths: &[&str],
) -> Option<String> {
    let options = hudi_ffi_start_commit_options_new();
    for path in partition_paths {
        let status =
            unsafe { hudi_ffi_start_commit_options_add_partition_path(options, c(path).as_ptr()) };
        assert_eq!(status, HUDI_FFI_OK);
    }
    let instant = unsafe { hudi_ffi_table_start_commit(table, c(operation).as_ptr(), options) };
    unsafe { hudi_ffi_free_start_commit_options(options) };
    (!instant.is_null()).then(|| take_string(instant))
}

fn pending(table: *mut HudiFfiTable) -> Vec<String> {
    let list = unsafe { hudi_ffi_table_pending_commits(table) };
    assert!(!list.is_null(), "{}", last_error());
    let instants = unsafe { std::slice::from_raw_parts((*list).values, (*list).len) }
        .iter()
        .map(|value| {
            unsafe { CStr::from_ptr(*value) }
                .to_str()
                .unwrap()
                .to_string()
        })
        .collect();
    unsafe { hudi_ffi_free_string_list(list) };
    instants
}

/// A context for `instant` with the table's resolved options, as a C engine
/// builds one.
fn new_context(table: *mut HudiFfiTable, base: &str, instant: &str) -> *mut HudiFfiWriteContext {
    let options = unsafe { hudi_ffi_table_hudi_options(table) };
    assert!(!options.is_null(), "{}", last_error());
    let context = unsafe {
        let o = &*options;
        hudi_ffi_write_context_new(
            c(base).as_ptr(),
            o.keys,
            o.values,
            o.len,
            null(),
            null(),
            0,
            &ffi_schema(),
            c(instant).as_ptr(),
        )
    };
    unsafe { hudi_ffi_free_options(options) };
    assert!(!context.is_null(), "{}", last_error());
    context
}

fn open_create(
    context: *const HudiFfiWriteContext,
    city: &str,
    file_id: &str,
) -> *mut HudiFfiWriteHandle {
    let handle = unsafe {
        hudi_ffi_create_handle_open(
            context,
            c(&format!("city={city}")).as_ptr(),
            c(file_id).as_ptr(),
            c("0-1-0").as_ptr(),
            7,
        )
    };
    assert!(!handle.is_null(), "{}", last_error());
    handle
}

fn open_merge(
    context: *const HudiFfiWriteContext,
    city: &str,
    file_id: &str,
    base: &str,
) -> *mut HudiFfiWriteHandle {
    let handle = unsafe {
        hudi_ffi_merge_handle_open(
            context,
            c(&format!("city={city}")).as_ptr(),
            c(file_id).as_ptr(),
            c("0-2-0").as_ptr(),
            7,
            c(base).as_ptr(),
        )
    };
    assert!(!handle.is_null(), "{}", last_error());
    handle
}

/// Rows keyed by `_hoodie_record_key`, with `_hoodie_is_deleted` when given.
fn batch(city: &str, rows: &[(&str, i64)], deleted: Option<Vec<bool>>) -> RecordBatch {
    let ids = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef;
    batch_with_keys(ids, city, rows, deleted)
}

fn batch_with_keys(
    keys: ArrayRef,
    city: &str,
    rows: &[(&str, i64)],
    deleted: Option<Vec<bool>>,
) -> RecordBatch {
    let ids = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef;
    let mut columns = vec![
        ("_hoodie_record_key", keys),
        ("id", ids),
        (
            "city",
            Arc::new(StringArray::from(vec![city; rows.len()])) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
        ),
    ];
    if let Some(deleted) = deleted {
        columns.push(("_hoodie_is_deleted", Arc::new(BooleanArray::from(deleted))));
    }
    RecordBatch::try_from_iter(columns).unwrap()
}

fn export(batch: RecordBatch) -> (FFI_ArrowArray, FFI_ArrowSchema) {
    to_ffi(&StructArray::from(batch).into_data()).unwrap()
}

fn write(handle: *mut HudiFfiWriteHandle, batch: RecordBatch) -> c_int {
    let (mut array, schema) = export(batch);
    unsafe { hudi_ffi_write_handle_write(handle, &mut array, &schema) }
}

fn mark(handle: *mut HudiFfiWriteHandle) {
    let status = unsafe { hudi_ffi_write_handle_create_marker(handle) };
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
}

/// Close `handle`, returning its status JSON, and free it.
fn close(handle: *mut HudiFfiWriteHandle) -> Option<String> {
    let mut json = null_mut();
    let status = unsafe { hudi_ffi_write_handle_close(handle, &mut json) };
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
    unsafe { hudi_ffi_free_write_handle(handle) };
    (!json.is_null()).then(|| take_string(json))
}

/// Mark, write and close a create handle; returns its path and status.
fn stage(
    context: *const HudiFfiWriteContext,
    city: &str,
    file_id: &str,
    rows: &[(&str, i64)],
) -> (String, String) {
    let handle = open_create(context, city, file_id);
    let path = take_string(unsafe { hudi_ffi_write_handle_path(handle) });
    mark(handle);
    let status = write(handle, batch(city, rows, None));
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
    (path, close(handle).unwrap())
}

/// Commit, or recommit, with `extra` metadata; returns the status code and
/// the result JSON.
fn commit(
    table: *mut HudiFfiTable,
    instant: &str,
    statuses: &[String],
    extra: &[(&str, &str)],
    recommit: bool,
) -> (c_int, Option<serde_json::Value>) {
    let options = hudi_ffi_commit_options_new();
    for (key, value) in extra {
        let status = unsafe {
            hudi_ffi_commit_options_set_extra_metadata(options, c(key).as_ptr(), c(value).as_ptr())
        };
        assert_eq!(status, HUDI_FFI_OK);
    }
    let statuses: Vec<CString> = statuses.iter().map(|s| c(s)).collect();
    let statuses: Vec<*const c_char> = statuses.iter().map(|s| s.as_ptr()).collect();
    let call = if recommit {
        hudi_ffi_table_recommit
    } else {
        hudi_ffi_table_commit
    };
    let mut result = null_mut();
    let status = unsafe {
        call(
            table,
            c(instant).as_ptr(),
            statuses.as_ptr(),
            statuses.len(),
            &ffi_schema(),
            options,
            &mut result,
        )
    };
    unsafe { hudi_ffi_free_commit_options(options) };
    let result = (!result.is_null()).then(|| serde_json::from_str(&take_string(result)).unwrap());
    (status, result)
}

fn commit_ok(table: *mut HudiFfiTable, instant: &str, statuses: &[String]) -> serde_json::Value {
    let (status, result) = commit(table, instant, statuses, &[], false);
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
    result.unwrap()
}

/// `(id, value)` of every row a fresh table reads, sorted.
fn rows(base: &str) -> Vec<(String, i64)> {
    let batches = runtime().unwrap().block_on(async {
        let table = Table::new(base).await.unwrap();
        table.read(&ReadOptions::new()).await.unwrap()
    });
    batch_rows(batches)
}

/// `(id, value)` of every row in `batches`, sorted.
fn batch_rows(batches: impl IntoIterator<Item = RecordBatch>) -> Vec<(String, i64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = cast(batch.column_by_name("id").unwrap(), &DataType::Utf8).unwrap();
        let ids = ids.as_any().downcast_ref::<StringArray>().unwrap();
        let values = batch.column_by_name("value").unwrap();
        let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row).to_string(), values.value(row)));
        }
    }
    rows.sort();
    rows
}

fn expected(rows: &[(&str, i64)]) -> Vec<(String, i64)> {
    rows.iter().map(|(k, v)| (k.to_string(), *v)).collect()
}

/// The commit metadata's `extraMetadata` of the completed `instant`.
fn extra_metadata(base: &str, instant: &str) -> serde_json::Value {
    runtime().unwrap().block_on(async {
        let table = Table::new(base).await.unwrap();
        let timeline = table.get_timeline();
        let completed = timeline
            .completed_commits
            .iter()
            .find(|i| i.requested_time == instant)
            .unwrap();
        let json = timeline
            .get_instant_metadata_in_json(completed)
            .await
            .unwrap();
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["extraMetadata"].clone()
    })
}

/// Files under `dir`, outside any `.hoodie` directory below it.
fn files(dir: &Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(next) = stack.pop() {
        for entry in std::fs::read_dir(next).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() && !path.ends_with(".hoodie") {
                stack.push(path);
            } else if path.is_file() {
                found.push(path.display().to_string());
            }
        }
    }
    found
}

/// Files a C engine stages through handles commit to exact rows, with the
/// extra metadata it passed and the write result it gets back.
#[test]
fn test_commit_staged_files_reads_back_rows_and_extra_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);

    let instant = start(table, "insert");
    assert_eq!(pending(table), std::slice::from_ref(&instant));
    let context = new_context(table, &base, &instant);
    let (_, sf) = stage(context, "sf", "group-0", &[("a", 1), ("b", 2)]);
    let outliving = open_create(context, "nyc", "group-1");
    unsafe { hudi_ffi_free_write_context(context) };
    mark(outliving);
    let status = write(outliving, batch("nyc", &[("c", 3)], None));
    assert_eq!(status, HUDI_FFI_OK, "a handle outlives its context");
    let nyc = close(outliving).unwrap();
    let (status, result) = commit(table, &instant, &[sf, nyc], &[("checkpoint", "42")], false);
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());

    let result = result.unwrap();
    assert_eq!(result["requested_time"], instant.as_str());
    assert!(
        result["completion_time"]
            .as_str()
            .is_some_and(|t| t > instant.as_str())
    );
    assert_eq!(result["num_writes"], 3);
    assert_eq!(result["num_inserts"], 3);
    assert_eq!(result["num_updates"], 0);
    assert_eq!(result["num_deletes"], 0);
    assert_eq!(rows(&base), expected(&[("a", 1), ("b", 2), ("c", 3)]));
    assert_eq!(extra_metadata(&base, &instant)["checkpoint"], "42");
    assert!(pending(table).is_empty());
    unsafe { hudi_ffi_free_table(table) };
}

/// Threads share one context, each opening, writing and closing its own
/// handle; the main thread commits every status.
#[test]
fn test_threads_stage_files_from_one_shared_context() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "bulk_insert");
    let context = new_context(table, &base, &instant);
    let shared: &HudiFfiWriteContext = unsafe { &*context };

    let statuses: Vec<String> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|i| {
                scope.spawn(move || {
                    let key = format!("k{i}");
                    let rows = [(key.as_str(), i as i64)];
                    stage(shared, &format!("c{i}"), &format!("group-{i}"), &rows).1
                })
            })
            .collect();
        workers.into_iter().map(|w| w.join().unwrap()).collect()
    });
    unsafe { hudi_ffi_free_write_context(context) };
    commit_ok(table, &instant, &statuses);

    let want: Vec<(String, i64)> = (0..4).map(|i| (format!("k{i}"), i)).collect();
    assert_eq!(rows(&base), want);
    unsafe { hudi_ffi_free_table(table) };
}

/// A merge flush rewrites the base file it is given; a merge with no rows
/// stages nothing and returns no status.
#[test]
fn test_merge_flush_rewrites_the_base_file() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let first = start(table, "INSERT");
    let context = new_context(table, &base, &first);
    let (path, status) = stage(context, "sf", "group-0", &[("a", 1), ("b", 2)]);
    unsafe { hudi_ffi_free_write_context(context) };
    commit_ok(table, &first, &[status]);

    let instant = start(table, "UPSERT");
    let context = new_context(table, &base, &instant);
    let idle = open_merge(context, "sf", "group-0", &path);
    assert_eq!(close(idle), None, "a merge with no rows stages nothing");

    let merge = open_merge(context, "sf", "group-0", &path);
    let mut can_write = true;
    let status = unsafe { hudi_ffi_write_handle_can_write(merge, &mut can_write) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("no size limit"));
    assert!(!can_write);
    mark(merge);
    let input = batch("sf", &[("a", 10), ("b", 0)], Some(vec![false, true]));
    assert_eq!(write(merge, input), HUDI_FFI_OK, "{}", last_error());
    let status = close(merge).expect("the merge changed rows");
    let stat: WriteStatus = serde_json::from_str(&status).unwrap();
    assert_eq!(stat.stat().num_update_writes, Some(1));
    assert_eq!(stat.stat().num_deletes, Some(1));
    unsafe { hudi_ffi_free_write_context(context) };
    let result = commit_ok(table, &instant, &[status]);

    assert_eq!(result["num_updates"], 1);
    assert_eq!(result["num_deletes"], 1);
    assert_eq!(rows(&base), expected(&[("a", 10)]));
    unsafe { hudi_ffi_free_table(table) };
}

/// After a restart, a checkpointed status JSON recommits its instant on a
/// reopened table, and recommitting the completed instant again succeeds.
#[test]
fn test_recommit_from_checkpointed_json_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let (instant, checkpoint) = {
        let table = open_table(&base);
        let instant = start(table, "upsert");
        let context = new_context(table, &base, &instant);
        let (_, status) = stage(context, "sf", "group-0", &[("a", 1)]);
        unsafe {
            hudi_ffi_free_write_context(context);
            hudi_ffi_free_table(table);
        }
        (instant, status)
    };

    let table = open_table(&base);
    assert_eq!(pending(table), std::slice::from_ref(&instant));
    for _ in 0..2 {
        let (status, _) = commit(
            table,
            &instant,
            std::slice::from_ref(&checkpoint),
            &[],
            true,
        );
        assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
    }
    assert_eq!(rows(&base), expected(&[("a", 1)]));
    assert!(pending(table).is_empty());
    unsafe { hudi_ffi_free_table(table) };
}

/// A commit the table refuses leaves the instant inflight and no result, and
/// a recommit with the right statuses then completes it.
#[test]
fn test_refused_commit_leaves_the_instant_inflight_for_recommit() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let other = start(table, "insert");
    let context = new_context(table, &base, &other);
    let (_, foreign) = stage(context, "sf", "group-0", &[("a", 1)]);
    unsafe { hudi_ffi_free_write_context(context) };
    let instant = start(table, "insert");
    let context = new_context(table, &base, &instant);
    let (_, own) = stage(context, "nyc", "group-1", &[("b", 2)]);
    unsafe { hudi_ffi_free_write_context(context) };

    let (status, result) = commit(table, &instant, &[foreign], &[], false);
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains(&format!("failed to commit {instant}")));
    assert_eq!(hudi_ffi_last_write_conflict(), HUDI_FFI_NO_WRITE_CONFLICT);
    assert!(result.is_none());
    assert_eq!(pending(table), [other.clone(), instant.clone()]);

    let (status, result) = commit(table, &instant, &[own], &[], true);
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
    assert_eq!(result.unwrap()["requested_time"], instant.as_str());
    assert_eq!(pending(table), [other]);
    assert_eq!(rows(&base), expected(&[("b", 2)]));
    unsafe { hudi_ffi_free_table(table) };
}

/// A commit of an instant another call rolled back fails with the write
/// conflict code saying the instant is no longer the caller's, and the next
/// call that succeeds clears it.
#[test]
fn test_commit_of_rolled_back_instant_reports_instant_lost() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "insert");
    let context = new_context(table, &base, &instant);
    let (_, staged) = stage(context, "sf", "group-0", &[("a", 1)]);
    unsafe { hudi_ffi_free_write_context(context) };
    let mut rolled_back = false;
    let status = unsafe { hudi_ffi_table_rollback(table, c(&instant).as_ptr(), &mut rolled_back) };
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
    assert!(rolled_back);

    let (status, result) = commit(table, &instant, &[staged], &[], false);
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(result.is_none());
    assert_eq!(
        hudi_ffi_last_write_conflict(),
        HUDI_FFI_WRITE_CONFLICT_INSTANT_LOST,
        "{}",
        last_error()
    );
    assert!(pending(table).is_empty());
    let _ = start(table, "insert");
    assert_eq!(hudi_ffi_last_write_conflict(), HUDI_FFI_NO_WRITE_CONFLICT);
    unsafe { hudi_ffi_free_table(table) };
}

/// An engine's static INSERT OVERWRITE replaces only the partition it named
/// at start, also when a new table handle recommits it after a restart; a
/// partition delete names the partitions it deletes at start and commits no
/// statuses. Rows read back exactly.
#[test]
fn test_partition_paths_given_at_start_overwrite_and_delete_named_partitions() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "insert");
    let context = new_context(table, &base, &instant);
    let statuses = [
        stage(context, "sf", "group-0", &[("a", 1), ("b", 2)]).1,
        stage(context, "nyc", "group-1", &[("c", 3)]).1,
        stage(context, "la", "group-2", &[("d", 4)]).1,
    ];
    unsafe { hudi_ffi_free_write_context(context) };
    commit_ok(table, &instant, &statuses);

    // Its sf file is a plain insert; sf keeps its file group.
    let instant = start_partitions(table, "INSERT_OVERWRITE", &["city=nyc"]).unwrap();
    let context = new_context(table, &base, &instant);
    let (_, status) = stage(context, "sf", "group-3", &[("q", 8)]);
    unsafe { hudi_ffi_free_write_context(context) };
    commit_ok(table, &instant, &[status]);
    let after_overwrite = expected(&[("a", 1), ("b", 2), ("d", 4), ("q", 8)]);
    assert_eq!(rows(&base), after_overwrite);

    let instant = start_partitions(table, "insert_overwrite", &["city=la"]).unwrap();
    let context = new_context(table, &base, &instant);
    let (_, status) = stage(context, "sf", "group-4", &[("r", 9)]);
    unsafe {
        hudi_ffi_free_write_context(context);
        hudi_ffi_free_table(table);
    }
    let table = open_table(&base);
    let (code, _) = commit(table, &instant, &[status], &[], true);
    assert_eq!(code, HUDI_FFI_OK, "{}", last_error());
    let after_recommit = expected(&[("a", 1), ("b", 2), ("q", 8), ("r", 9)]);
    assert_eq!(rows(&base), after_recommit);

    let instant = start_partitions(table, "delete_partition", &["city=sf"]).unwrap();
    let result = commit_ok(table, &instant, &[]);
    assert_eq!(result["num_writes"], 0);
    assert!(pending(table).is_empty());
    assert!(rows(&base).is_empty());
    unsafe { hudi_ffi_free_table(table) };
}

/// Partition paths that do not fit the operation fail at start, with no
/// instant created.
#[test]
fn test_start_refuses_partition_paths_that_do_not_fit() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    for (operation, paths, refusal) in [
        (
            "upsert",
            &["city=sf"][..],
            "cannot start UPSERT: partition paths are for INSERT_OVERWRITE and DELETE_PARTITION",
        ),
        ("delete_partition", &[], "names no partitions to delete"),
        (
            "insert_overwrite",
            &["city=sf/.."],
            "'city=sf/..' is not a partition path",
        ),
    ] {
        assert_eq!(start_partitions(table, operation, paths), None);
        assert!(last_error().contains(refusal), "{}", last_error());
    }
    assert!(pending(table).is_empty());
    unsafe { hudi_ffi_free_table(table) };
}

/// An engine's ROLLBACK: handles that marked and wrote, one closed and one
/// freed without closing, are rolled back to nothing; a second rollback
/// reports nothing pending.
#[test]
fn test_rollback_after_freeing_open_handles() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "insert");
    let context = new_context(table, &base, &instant);
    let (path, _) = stage(context, "sf", "group-0", &[("a", 1)]);
    let open = open_create(context, "nyc", "group-1");
    mark(open);
    assert_eq!(write(open, batch("nyc", &[("b", 2)], None)), HUDI_FFI_OK);
    unsafe {
        hudi_ffi_free_write_handle(open);
        hudi_ffi_free_write_context(context);
    }
    assert!(dir.path().join(&path).exists());
    let markers = dir.path().join(".hoodie/.temp").join(&instant);
    assert_eq!(files(&markers).len(), 2, "both handles marked their files");

    for expected in [true, false] {
        let mut rolled_back = !expected;
        let status =
            unsafe { hudi_ffi_table_rollback(table, c(&instant).as_ptr(), &mut rolled_back) };
        assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
        assert_eq!(rolled_back, expected);
    }
    assert_eq!(files(dir.path()), Vec::<String>::new());
    assert_eq!(files(&markers), Vec::<String>::new());
    assert!(pending(table).is_empty());
    assert!(rows(&base).is_empty());
    unsafe { hudi_ffi_free_table(table) };
}

/// An append handle stages a log file whose status names its path.
#[test]
fn test_append_handle_stages_a_log_file() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::MergeOnRead);
    let table = open_table(&base);
    let context = new_context(table, &base, "20261201000000001");
    let handle = unsafe {
        hudi_ffi_append_handle_open(
            context,
            c("city=sf").as_ptr(),
            c("group-0").as_ptr(),
            c("0-1-0").as_ptr(),
            7,
            null(),
            null(),
            0,
            1,
        )
    };
    assert!(!handle.is_null(), "{}", last_error());
    let path = take_string(unsafe { hudi_ffi_write_handle_path(handle) });
    mark(handle);
    let mut can_write = false;
    let status = unsafe { hudi_ffi_write_handle_can_write(handle, &mut can_write) };
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());
    assert!(can_write);
    let status = write(handle, batch("sf", &[("a", 1)], None));
    assert_eq!(status, HUDI_FFI_OK, "{}", last_error());

    let status: WriteStatus = serde_json::from_str(&close(handle).unwrap()).unwrap();
    assert_eq!(status.stat().path.as_deref(), Some(path.as_str()));
    assert_eq!(status.stat().total_log_blocks, Some(1));
    assert!(dir.path().join(&path).exists());
    unsafe {
        hudi_ffi_free_write_context(context);
        hudi_ffi_free_table(table);
    }
}

/// Bad input fails with an error status or null and a message naming it,
/// resets out-params first, and changes nothing.
#[test]
fn test_invalid_arguments_fail_with_a_message() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);

    let merge = c("merge");
    assert!(unsafe { hudi_ffi_table_start_commit(table, merge.as_ptr(), null()) }.is_null());
    assert!(last_error().contains("unknown write operation type 'merge'"));
    assert!(unsafe { hudi_ffi_table_start_commit(null_mut(), merge.as_ptr(), null()) }.is_null());
    assert!(last_error().contains("table is null"));
    assert!(unsafe { hudi_ffi_table_hudi_options(null_mut()) }.is_null());
    assert!(last_error().contains("table is null"));
    let status = unsafe {
        hudi_ffi_commit_options_set_extra_metadata(null_mut(), merge.as_ptr(), merge.as_ptr())
    };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("options is null"));
    let status =
        unsafe { hudi_ffi_start_commit_options_add_partition_path(null_mut(), merge.as_ptr()) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("options is null"));
    let options = hudi_ffi_start_commit_options_new();
    let status = unsafe { hudi_ffi_start_commit_options_add_partition_path(options, null()) };
    unsafe { hudi_ffi_free_start_commit_options(options) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("partition_path is null"));

    let instant = start(table, "insert");
    let (status, _) = commit(table, &instant, &["{".to_string()], &[], false);
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("statuses[0] is not a write status"));
    let c_instant = c(&instant);
    let mut result = c_instant.as_ptr() as *mut c_char;
    let status = unsafe {
        hudi_ffi_table_commit(
            table,
            c_instant.as_ptr(),
            null(),
            0,
            null(),
            null(),
            &mut result,
        )
    };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("schema is null"));
    assert!(result.is_null(), "a failed commit leaves no result");
    let status = unsafe { hudi_ffi_table_rollback(table, c_instant.as_ptr(), null_mut()) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("rolled_back is null"));
    let mut rolled_back = true;
    let status =
        unsafe { hudi_ffi_table_rollback(null_mut(), c_instant.as_ptr(), &mut rolled_back) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(!rolled_back, "a failed rollback reports none");
    let mut can_write = true;
    let status = unsafe { hudi_ffi_write_handle_can_write(null_mut(), &mut can_write) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(!can_write, "a failed check reports no room");
    assert_eq!(pending(table), std::slice::from_ref(&instant));

    let context = unsafe {
        hudi_ffi_write_context_new(
            c(&base).as_ptr(),
            null(),
            null(),
            0,
            null(),
            null(),
            0,
            null(),
            c_instant.as_ptr(),
        )
    };
    assert!(context.is_null());
    assert!(last_error().contains("data_schema is null"));
    let handle = unsafe {
        hudi_ffi_create_handle_open(
            null(),
            c("city=sf").as_ptr(),
            c("group-0").as_ptr(),
            c("0-1-0").as_ptr(),
            7,
        )
    };
    assert!(handle.is_null());
    assert!(last_error().contains("context is null"));
    let context = new_context(table, &base, &instant);
    let handle = unsafe {
        hudi_ffi_merge_handle_open(
            context,
            c("city=sf").as_ptr(),
            c("group-0").as_ptr(),
            c("0-1-0").as_ptr(),
            7,
            null(),
        )
    };
    assert!(handle.is_null());
    assert!(last_error().contains("base_file_path is null"));
    unsafe {
        hudi_ffi_free_write_context(context);
        hudi_ffi_free_table(table);
    }
}

/// Every call but the free fails on a closed handle, including one whose
/// close failed.
#[test]
fn test_closed_handle_refuses_every_call() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "insert");
    let context = new_context(table, &base, &instant);
    let handle = open_create(context, "sf", "group-0");
    let mut json = null_mut();
    let status = unsafe { hudi_ffi_write_handle_close(handle, &mut json) };
    assert_eq!(status, HUDI_FFI_ERROR, "an empty create handle has no file");
    assert!(last_error().contains("failed to close"));

    assert!(unsafe { hudi_ffi_write_handle_path(handle) }.is_null());
    assert!(last_error().contains("handle is closed"));
    let status = unsafe { hudi_ffi_write_handle_create_marker(handle) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("handle is closed"));
    let mut can_write = true;
    let status = unsafe { hudi_ffi_write_handle_can_write(handle, &mut can_write) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("handle is closed"));
    assert_eq!(
        write(handle, batch("sf", &[("a", 1)], None)),
        HUDI_FFI_ERROR
    );
    assert!(last_error().contains("handle is closed"));
    let status = unsafe { hudi_ffi_write_handle_close(handle, &mut json) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("handle is closed"));
    assert!(json.is_null());
    unsafe {
        hudi_ffi_free_write_handle(handle);
        hudi_ffi_free_write_context(context);
        hudi_ffi_free_table(table);
    }
}

/// A write takes the array: the caller's struct is left released, its buffers
/// are freed when the call fails too, and passing it again is refused rather
/// than freed twice.
#[test]
fn test_write_takes_the_array_on_every_path() {
    let values = Int64Array::from(vec![1, 2]);
    let buffer = values.values().inner().clone();
    let ids = Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef;
    let input = RecordBatch::try_from_iter([
        ("_hoodie_record_key", ids.clone()),
        ("id", ids),
        (
            "city",
            Arc::new(StringArray::from(vec!["sf", "sf"])) as ArrayRef,
        ),
        ("value", Arc::new(values) as ArrayRef),
    ])
    .unwrap();
    let (mut array, schema) = export(input);
    assert!(buffer.strong_count() > 1, "the export holds the buffer");

    let status = unsafe { hudi_ffi_write_handle_write(null_mut(), &mut array, &schema) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("handle is null"));
    assert!(array.is_released(), "the caller's array is left released");
    assert_eq!(buffer.strong_count(), 1, "a failed write frees the array");

    let status = unsafe { hudi_ffi_write_handle_write(null_mut(), &mut array, &schema) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("array is released"));
    let status = unsafe { hudi_ffi_write_handle_write(null_mut(), null_mut(), &schema) };
    assert_eq!(status, HUDI_FFI_ERROR);
    assert!(last_error().contains("array is null"));
}

/// A batch that fails to import (released schema, a schema whose field count
/// differs from the array's, invalid UTF-8) is refused and released, and the
/// handle still takes a valid batch.
#[test]
fn test_invalid_batches_are_refused_and_leave_the_handle_usable() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "insert");
    let context = new_context(table, &base, &instant);
    let handle = open_create(context, "sf", "group-0");
    mark(handle);

    let bad_utf8 = unsafe {
        ArrayData::builder(DataType::Utf8)
            .len(1)
            .add_buffer(Buffer::from_slice_ref([0i32, 2]))
            .add_buffer(Buffer::from_slice_ref([0xffu8, 0xfe]))
            .build_unchecked()
    };
    let bad_keys = Arc::new(StringArray::from(bad_utf8)) as ArrayRef;
    let valid = || batch("sf", &[("a", 1)], None);
    let x = Field::new("x", DataType::Int64, false);
    let narrow_struct = RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StructArray::from(vec![(
                Arc::new(x.clone()),
                Arc::new(Int64Array::from(vec![1])) as ArrayRef,
            )])),
        ),
    ])
    .unwrap();
    let wide = DataType::Struct(vec![x, Field::new("y", DataType::Int64, false)].into());
    let wide_struct = Schema::new(vec![
        Field::new("_hoodie_record_key", DataType::Utf8, true),
        Field::new("s", wide, false),
    ]);
    let cases = [
        (
            export(valid()).0,
            FFI_ArrowSchema::empty(),
            "schema is released",
        ),
        (
            export(valid()).0,
            ffi_schema(),
            "batch: the schema has 3 children but the array has 4",
        ),
        (
            export(narrow_struct).0,
            FFI_ArrowSchema::try_from(&wide_struct).unwrap(),
            "batch.s: the schema has 2 children but the array has 1",
        ),
        (
            export(batch_with_keys(bad_keys, "sf", &[("a", 1)], None)).0,
            export(valid()).1,
            "utf",
        ),
    ];
    for (mut array, schema, message) in cases {
        let status = unsafe { hudi_ffi_write_handle_write(handle, &mut array, &schema) };
        assert_eq!(status, HUDI_FFI_ERROR, "{message}");
        let error = last_error();
        assert!(error.to_lowercase().contains(message), "{error}");
        assert!(array.is_released());
    }

    assert_eq!(write(handle, valid()), HUDI_FFI_OK, "{}", last_error());
    let status: WriteStatus = serde_json::from_str(&close(handle).unwrap()).unwrap();
    assert_eq!(status.stat().num_inserts, Some(1));
    unsafe {
        hudi_ffi_free_write_context(context);
        hudi_ffi_free_table(table);
    }
}

/// Freeing null is a no-op on every new free, and leaves the last error.
#[test]
fn test_freeing_null_keeps_the_last_error() {
    assert!(unsafe { hudi_ffi_table_pending_commits(null_mut()) }.is_null());
    unsafe {
        hudi_ffi_free_write_handle(null_mut());
        hudi_ffi_free_write_context(null_mut());
        hudi_ffi_free_commit_options(null_mut());
        hudi_ffi_free_start_commit_options(null_mut());
        hudi_ffi_free_string(null_mut());
        hudi_ffi_free_string_list(null_mut());
        hudi_ffi_free_options(null_mut());
    }
    assert!(last_error().contains("table is null"));
}

/// The threading contract: a context, a table and a reader are shared across
/// threads, and write handles may move between them.
#[test]
fn test_handles_may_move_between_threads() {
    fn send<T: Send>() {}
    fn sync<T: Send + Sync>() {}
    sync::<HudiFfiTable>();
    sync::<HudiFfiReader>();
    send::<HudiFfiWriteHandle>();
    sync::<HudiFfiWriteContext>();
}

/// A call from inside a Tokio runtime fails with a message instead of
/// blocking a runtime thread.
#[test]
fn test_a_call_from_inside_a_tokio_runtime_fails() {
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let caller = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let list = caller.block_on(async { unsafe { hudi_ffi_table_pending_commits(table) } });
    assert!(list.is_null());
    let error = last_error();
    assert!(
        error.contains("Cannot start a runtime from within a runtime"),
        "{error}"
    );
    assert!(pending(table).is_empty(), "the table stays usable");
    unsafe { hudi_ffi_free_table(table) };
}

/// Sets environment variables for one test and removes them after.
struct EnvGuard(Vec<&'static str>);

impl EnvGuard {
    fn set(vars: &[(&'static str, &str)]) -> Self {
        for (key, value) in vars {
            unsafe { std::env::set_var(key, value) };
        }
        Self(vars.iter().map(|(key, _)| *key).collect())
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        for key in &self.0 {
            unsafe { std::env::remove_var(key) };
        }
    }
}

/// A context built from a table and one built from the table's options both
/// resolve storage options from the environment as the table did.
#[test]
#[serial_test::serial(env_vars)]
fn test_contexts_resolve_storage_options_as_the_table_does() {
    let _env = EnvGuard::set(&[
        ("HOODIE_ENV_hudi_DOT_ffi_DOT_test", "from-hoodie-env"),
        ("AWS_HUDI_FFI_TEST_KEY", "from-aws-env"),
    ]);
    let dir = tempfile::tempdir().unwrap();
    let base = create_table(dir.path(), TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "insert");

    let schema = ffi_schema();
    let from_table =
        unsafe { hudi_ffi_write_context_new_from_table(table, &schema, c(&instant).as_ptr()) };
    assert!(!from_table.is_null(), "{}", last_error());
    let explicit = new_context(table, &base, &instant);
    let (from_table_ref, explicit_ref) = unsafe { (&*from_table, &*explicit) };
    assert_eq!(from_table_ref.storage_options, explicit_ref.storage_options);
    assert_eq!(
        from_table_ref.storage_options["hudi.ffi.test"],
        "from-hoodie-env"
    );
    assert_eq!(
        from_table_ref.storage_options["aws_hudi_ffi_test_key"],
        "from-aws-env"
    );
    assert_eq!(from_table_ref.options, explicit_ref.options);
    assert_eq!(from_table_ref.base_uri, explicit_ref.base_uri);

    let (_, status) = stage(from_table, "sf", "group-0", &[("a", 1)]);
    commit_ok(table, &instant, &[status]);
    assert_eq!(rows(&base), expected(&[("a", 1)]));
    unsafe {
        hudi_ffi_free_write_context(from_table);
        hudi_ffi_free_write_context(explicit);
        hudi_ffi_free_table(table);
    }
}

/// Consume and release a stream, returning its rows.
fn stream_rows(stream: *mut FFI_ArrowArrayStream) -> Vec<(String, i64)> {
    assert!(!stream.is_null(), "{}", last_error());
    let reader = unsafe { ArrowArrayStreamReader::from_raw(stream) }.unwrap();
    let batches: Vec<RecordBatch> = reader.map(Result::unwrap).collect();
    unsafe { hudi_ffi_free_stream(stream) };
    batch_rows(batches)
}

/// A committed table, its base file's path, and a reader over it.
fn committed_slice(dir: &Path) -> (*mut HudiFfiTable, String, *mut HudiFfiReader) {
    let base = create_table(dir, TableTypeValue::CopyOnWrite);
    let table = open_table(&base);
    let instant = start(table, "insert");
    let context = new_context(table, &base, &instant);
    let (path, status) = stage(context, "sf", "group-0", &[("a", 1), ("b", 2)]);
    unsafe { hudi_ffi_free_write_context(context) };
    commit_ok(table, &instant, &[status]);
    let reader = unsafe { hudi_ffi_reader_open(c(&base).as_ptr(), null(), null(), 0) };
    assert!(!reader.is_null(), "{}", last_error());
    (table, path, reader)
}

/// A stream read on the shared runtime stays readable on another thread
/// after its reader and table are freed.
#[test]
fn test_read_slice_stream_outlives_its_reader_on_another_thread() {
    let dir = tempfile::tempdir().unwrap();
    let (table, path, reader) = committed_slice(dir.path());
    let stream = unsafe { hudi_ffi_read_slice(reader, c(&path).as_ptr(), null(), 0) };
    assert!(!stream.is_null(), "{}", last_error());
    unsafe {
        hudi_ffi_free_reader(reader);
        hudi_ffi_free_table(table);
    }
    let stream = stream as usize;
    let rows = std::thread::spawn(move || stream_rows(stream as *mut FFI_ArrowArrayStream))
        .join()
        .unwrap();
    assert_eq!(rows, expected(&[("a", 1), ("b", 2)]));
}

/// Threads read slices through one reader at once.
#[test]
fn test_concurrent_read_slice_on_one_reader() {
    let dir = tempfile::tempdir().unwrap();
    let (table, path, reader) = committed_slice(dir.path());
    let shared: &HudiFfiReader = unsafe { &*reader };
    std::thread::scope(|scope| {
        let readers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let stream = unsafe {
                        hudi_ffi_read_slice(
                            shared as *const _ as *mut _,
                            c(&path).as_ptr(),
                            null(),
                            0,
                        )
                    };
                    stream_rows(stream)
                })
            })
            .collect();
        for reader in readers {
            assert_eq!(reader.join().unwrap(), expected(&[("a", 1), ("b", 2)]));
        }
    });
    unsafe {
        hudi_ffi_free_reader(reader);
        hudi_ffi_free_table(table);
    }
}

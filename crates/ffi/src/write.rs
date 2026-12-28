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
//! Staged writes: write handles that stage files at an instant, and the table
//! calls that start, commit, recommit and roll back that instant.
//!
//! An engine starts an instant with [`hudi_ffi_table_start_commit`], builds one
//! [`HudiFfiWriteContext`] for it, opens a handle per file from any thread,
//! passes each closed handle's status (JSON) to [`hudi_ffi_table_commit`], or
//! abandons the instant with [`hudi_ffi_table_rollback`].
//!
//! # Threading
//!
//! A write context is immutable and may be used by any number of threads at
//! once. A table or write handle may move between threads, but calls on one
//! write handle must not overlap, and a commit-API call on a table (start,
//! commit, recommit, rollback) must not overlap any other call on that table.
//! An engine keeps a write handle per thread and commits on one thread once
//! every handle has closed.
//!
//! # Arrow ownership
//!
//! An `FFI_ArrowSchema*` argument is borrowed: the caller still releases it.
//! The `FFI_ArrowArray*` passed to [`hudi_ffi_write_handle_write`] is moved,
//! as the Arrow C Data Interface defines: the call takes it whether it
//! succeeds or fails, and leaves the caller's struct marked released. Its
//! release callback can then run on a runtime thread of this library while the
//! caller is still blocked in a call, so it must not wait on a lock the
//! blocked thread holds.

use std::collections::HashMap;
use std::ffi::{CString, c_char, c_int};
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, StructArray};
use arrow::datatypes::{DataType, Schema, SchemaRef};
use arrow::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi};
use hudi::object_store::{ObjectStore, parse_url_opts};
use hudi::storage::util::parse_uri;
use hudi::table::builder::resolve_storage_env_vars;
use hudi::write::{
    AppendHandle, CommitOptions, CreateHandle, MergeHandle, StartCommitOptions, WriteHandleBuilder,
    WriteOperationType, WriteStatus,
};

use crate::{
    Failure, HudiFfiTable, as_pairs, as_str, as_strs, guard, guard_status, release, release_box,
    runtime,
};

/// Strings owned by this library: `len` null-terminated UTF-8 strings at
/// `values`. Release it with [`hudi_ffi_free_string_list`].
#[repr(C)]
pub struct HudiFfiStringList {
    pub values: *const *const c_char,
    pub len: usize,
}

/// Options owned by this library, as parallel arrays of `len` keys and values
/// typed as the option arguments of [`hudi_ffi_write_context_new`] take them.
/// Release it with [`hudi_ffi_free_options`].
#[repr(C)]
pub struct HudiFfiOptions {
    pub keys: *const *const c_char,
    pub values: *const *const c_char,
    pub len: usize,
}

/// Options for [`hudi_ffi_table_start_commit`], built with
/// [`hudi_ffi_start_commit_options_new`] and its setters.
pub struct HudiFfiStartCommitOptions {
    inner: StartCommitOptions,
}

/// Options for [`hudi_ffi_table_commit`] and [`hudi_ffi_table_recommit`],
/// built with [`hudi_ffi_commit_options_new`] and its setters. Commit options
/// added later become further setters, so a caller keeps one constructor.
pub struct HudiFfiCommitOptions {
    inner: CommitOptions,
}

/// What every handle of one instant shares: the table's base URI and resolved
/// options, the data schema, the instant, and one object store.
///
/// Immutable once built, so it may be used by any number of threads at once.
/// A handle does not borrow it, so it may be freed while its handles live.
pub struct HudiFfiWriteContext {
    base_uri: String,
    options: HashMap<String, String>,
    /// What `store` was built from.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "tests compare it across constructors")
    )]
    storage_options: HashMap<String, String>,
    store: Arc<dyn ObjectStore>,
    schema: SchemaRef,
    instant: String,
}

/// A create, merge or append handle staging one file.
pub struct HudiFfiWriteHandle {
    /// `None` once [`hudi_ffi_write_handle_close`] has run.
    inner: Option<Staged>,
}

enum Staged {
    Create(Box<CreateHandle>),
    Merge(MergeHandle),
    Append(AppendHandle),
}

fn into_c_string(value: String) -> Result<*mut c_char, String> {
    CString::new(value)
        .map(CString::into_raw)
        .map_err(|e| format!("a returned string contains a nul byte: {e}"))
}

fn into_c_strings(values: Vec<String>) -> Result<*const *const c_char, String> {
    let strings = values
        .into_iter()
        .map(CString::new)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("a returned string contains a nul byte: {e}"))?;
    let raw: Box<[*const c_char]> = strings
        .into_iter()
        .map(|s| s.into_raw() as *const c_char)
        .collect();
    Ok(Box::into_raw(raw) as *const *const c_char)
}

unsafe fn free_c_strings(values: *const *const c_char, len: usize) {
    if values.is_null() {
        return;
    }
    let raw = std::ptr::slice_from_raw_parts_mut(values as *mut *const c_char, len);
    for value in unsafe { Box::from_raw(raw) }.iter() {
        drop(unsafe { CString::from_raw(*value as *mut c_char) });
    }
}

unsafe fn as_table<'a>(table: *mut HudiFfiTable) -> Result<&'a mut HudiFfiTable, String> {
    if table.is_null() {
        return Err("table is null".to_string());
    }
    Ok(unsafe { &mut *table })
}

/// [`as_table`] for a call that only reads the table.
unsafe fn as_table_ref<'a>(table: *const HudiFfiTable) -> Result<&'a HudiFfiTable, String> {
    unsafe { table.as_ref() }.ok_or_else(|| "table is null".to_string())
}

unsafe fn as_handle<'a>(
    handle: *mut HudiFfiWriteHandle,
) -> Result<&'a mut HudiFfiWriteHandle, String> {
    if handle.is_null() {
        return Err("handle is null".to_string());
    }
    Ok(unsafe { &mut *handle })
}

unsafe fn as_schema<'a>(
    schema: *const FFI_ArrowSchema,
    name: &str,
) -> Result<&'a FFI_ArrowSchema, String> {
    if schema.is_null() {
        return Err(format!("{name} is null"));
    }
    let schema = unsafe { &*schema };
    if schema.release.is_none() {
        return Err(format!("{name} is released"));
    }
    Ok(schema)
}

unsafe fn import_schema(schema: *const FFI_ArrowSchema, name: &str) -> Result<Schema, String> {
    Schema::try_from(unsafe { as_schema(schema, name) }?)
        .map_err(|e| format!("{name} is not an Arrow schema: {e}"))
}

/// Import and fully validate a batch, consuming `array` whether or not the
/// import succeeds.
unsafe fn import_batch(
    array: *mut FFI_ArrowArray,
    schema: *const FFI_ArrowSchema,
) -> Result<RecordBatch, String> {
    if array.is_null() {
        return Err("array is null".to_string());
    }
    // Moved out first, so every later failure releases it on drop.
    let array = unsafe { FFI_ArrowArray::from_raw(array) };
    if array.is_released() {
        return Err("array is released".to_string());
    }
    let schema = unsafe { as_schema(schema, "schema") }?;
    check_shape(schema, &array, "batch")?;
    let data = unsafe { from_ffi(array, schema) }
        .map_err(|e| format!("failed to import the batch: {e}"))?;
    if !matches!(data.data_type(), DataType::Struct(_)) {
        return Err(format!(
            "the batch must be a struct array, got {}",
            data.data_type()
        ));
    }
    // The producer is outside Rust's checks: invalid offsets or UTF-8 would
    // otherwise be read out of bounds or as `str` later.
    data.validate_full()
        .map_err(|e| format!("the batch is not a valid Arrow array: {e}"))?;
    let batch = StructArray::from(data);
    if batch.null_count() > 0 {
        return Err("the batch's struct array has null rows".to_string());
    }
    Ok(RecordBatch::from(batch))
}

/// Compare child counts of `schema` and `array` at every level, which the
/// import asserts rather than reports.
fn check_shape(schema: &FFI_ArrowSchema, array: &FFI_ArrowArray, path: &str) -> Result<(), String> {
    let fields = schema.children().count();
    if fields != array.num_children() {
        return Err(format!(
            "{path}: the schema has {fields} children but the array has {}",
            array.num_children()
        ));
    }
    for (i, field) in schema.children().enumerate() {
        let name = field.name().unwrap_or("?");
        check_shape(field, array.child(i), &format!("{path}.{name}"))?;
    }
    match (schema.dictionary(), array.dictionary()) {
        (Some(schema), Some(array)) => check_shape(schema, array, &format!("{path} dictionary")),
        (None, None) => Ok(()),
        _ => Err(format!(
            "{path}: only one of the schema and the array has a dictionary"
        )),
    }
}

impl HudiFfiWriteHandle {
    fn staged(&mut self) -> Result<&mut Staged, String> {
        self.inner.as_mut().ok_or_else(closed)
    }
}

fn closed() -> String {
    "handle is closed".to_string()
}

/// Start an instant for `operation` (Rust `Table::start_commit_with_options`),
/// a Java `WriteOperationType` name matched case-insensitively (`"INSERT"`,
/// `"upsert"`, ...). `INSERT_OVERWRITE`, `INSERT_OVERWRITE_TABLE` and
/// `DELETE_PARTITION` start a replacecommit,
/// whose requested file records the partition paths of `options`, so
/// [`hudi_ffi_table_commit`] and [`hudi_ffi_table_recommit`], from any table
/// handle after a restart, replace the same partitions. `options` may be null
/// for no partition paths.
///
/// Fails, creating no instant, for partition paths with an operation other
/// than `INSERT_OVERWRITE` and `DELETE_PARTITION`, a `DELETE_PARTITION` with
/// none, and a malformed path (see
/// [`hudi_ffi_start_commit_options_add_partition_path`]).
///
/// Returns the instant time, owned by the caller and released with
/// [`hudi_ffi_free_string`], or null on failure.
///
/// # Safety
/// `table` must come from [`crate::hudi_ffi_table_open`] and not yet be freed,
/// with no other call on it running. `operation` must be a null-terminated C
/// string, and `options`, when not null, must come from
/// [`hudi_ffi_start_commit_options_new`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_table_start_commit(
    table: *mut HudiFfiTable,
    operation: *const c_char,
    options: *const HudiFfiStartCommitOptions,
) -> *mut c_char {
    guard("hudi_ffi_table_start_commit", || {
        let table = unsafe { as_table(table) }?;
        let operation: WriteOperationType = unsafe { as_str(operation, "operation") }?
            .parse()
            .map_err(|e| format!("{e}"))?;
        let default = StartCommitOptions::new();
        let options = unsafe { options.as_ref() }.map_or(&default, |options| &options.inner);
        let instant = runtime()?
            .block_on(table.inner.start_commit_with_options(operation, options))
            .map_err(|e| Failure::core("failed to start a commit", e))?;
        Ok(into_c_string(instant)?)
    })
}

/// New start-commit options with no partition paths.
///
/// Returns options owned by the caller and released with
/// [`hudi_ffi_free_start_commit_options`], or null on failure.
#[unsafe(no_mangle)]
pub extern "C" fn hudi_ffi_start_commit_options_new() -> *mut HudiFfiStartCommitOptions {
    guard("hudi_ffi_start_commit_options_new", || {
        Ok(Box::into_raw(Box::new(HudiFfiStartCommitOptions {
            inner: StartCommitOptions::new(),
        })))
    })
}

/// Add one relative partition path, such as `city=sf`, or `""` on an
/// unpartitioned table, to the options' partition paths (Rust
/// `StartCommitOptions::partition_paths`). For an `INSERT_OVERWRITE` instant
/// they are the only partitions it replaces, so a status in another partition
/// is a plain insert and an overwrite with no statuses empties them. For a
/// `DELETE_PARTITION` instant, which commits no statuses, they are the
/// partitions it deletes and are required. [`hudi_ffi_table_start_commit`]
/// fails for any other operation with partition paths, and for a path with an
/// empty, `.` or `..` segment, an empty one on a partitioned table, or a
/// non-empty one on an unpartitioned table.
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// `options` must come from [`hudi_ffi_start_commit_options_new`] and not yet
/// be freed, with no other call on it running. `partition_path` must be a
/// null-terminated C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_start_commit_options_add_partition_path(
    options: *mut HudiFfiStartCommitOptions,
    partition_path: *const c_char,
) -> c_int {
    guard_status("hudi_ffi_start_commit_options_add_partition_path", || {
        let options = unsafe { options.as_mut() }.ok_or("options is null")?;
        let partition_path = unsafe { as_str(partition_path, "partition_path") }?;
        options.inner = std::mem::take(&mut options.inner).with_partition_paths([partition_path]);
        Ok(())
    })
}

/// Release start-commit options. Null is accepted and ignored.
///
/// # Safety
/// `options` must come from [`hudi_ffi_start_commit_options_new`] and be
/// released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_start_commit_options(
    options: *mut HudiFfiStartCommitOptions,
) {
    unsafe { release_box("hudi_ffi_free_start_commit_options", options) }
}

/// New commit options with no extra metadata.
///
/// Returns options owned by the caller and released with
/// [`hudi_ffi_free_commit_options`], or null on failure.
#[unsafe(no_mangle)]
pub extern "C" fn hudi_ffi_commit_options_new() -> *mut HudiFfiCommitOptions {
    guard("hudi_ffi_commit_options_new", || {
        Ok(Box::into_raw(Box::new(HudiFfiCommitOptions {
            inner: CommitOptions::new(),
        })))
    })
}

/// Set one entry of the commit metadata's `extraMetadata`, such as an engine
/// checkpoint, replacing an earlier value of `key`.
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// `options` must come from [`hudi_ffi_commit_options_new`] and not yet be
/// freed, with no other call on it running. `key` and `value` must be
/// null-terminated C strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_commit_options_set_extra_metadata(
    options: *mut HudiFfiCommitOptions,
    key: *const c_char,
    value: *const c_char,
) -> c_int {
    guard_status("hudi_ffi_commit_options_set_extra_metadata", || {
        let options = unsafe { options.as_mut() }.ok_or("options is null")?;
        let key = unsafe { as_str(key, "key") }?;
        let value = unsafe { as_str(value, "value") }?;
        options.inner = std::mem::take(&mut options.inner).with_extra_metadata(key, value);
        Ok(())
    })
}

/// Release commit options. Null is accepted and ignored.
///
/// # Safety
/// `options` must come from [`hudi_ffi_commit_options_new`] and be released
/// once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_commit_options(options: *mut HudiFfiCommitOptions) {
    unsafe { release_box("hudi_ffi_free_commit_options", options) }
}

#[allow(clippy::too_many_arguments)]
unsafe fn commit(
    table: *mut HudiFfiTable,
    instant: *const c_char,
    statuses: *const *const c_char,
    status_count: usize,
    schema: *const FFI_ArrowSchema,
    options: *const HudiFfiCommitOptions,
    result_json: *mut *mut c_char,
    recommit: bool,
) -> Result<(), Failure> {
    if !result_json.is_null() {
        unsafe { *result_json = std::ptr::null_mut() };
    }
    let table = unsafe { as_table(table) }?;
    let instant = unsafe { as_str(instant, "instant") }?;
    let statuses = unsafe { as_strs(statuses, status_count, "statuses") }?
        .into_iter()
        .enumerate()
        .map(|(i, json)| {
            serde_json::from_str::<WriteStatus>(json)
                .map_err(|e| format!("statuses[{i}] is not a write status: {e}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let schema = unsafe { import_schema(schema, "schema") }?;
    let default = CommitOptions::new();
    let options = unsafe { options.as_ref() }.map_or(&default, |options| &options.inner);
    let runtime = runtime()?;
    let result = if recommit {
        runtime.block_on(table.inner.recommit(instant, statuses, &schema, options))
    } else {
        runtime.block_on(table.inner.commit(instant, statuses, &schema, options))
    }
    .map_err(|e| Failure::core(format_args!("failed to commit {instant}"), e))?;
    if !result_json.is_null() {
        let json = serde_json::json!({
            "requested_time": result.requested_time,
            "completion_time": result.completion_time,
            "num_writes": result.num_writes,
            "num_updates": result.num_updates,
            "num_inserts": result.num_inserts,
            "num_deletes": result.num_deletes,
        });
        unsafe { *result_json = into_c_string(json.to_string())? };
    }
    Ok(())
}

/// Complete the inflight `instant` with the JSON write statuses of every flush
/// it staged, in flush order (Rust `Table::commit`).
///
/// `schema` is the data schema the handles were opened with, recorded as the
/// commit schema. `options` may be null for no extra metadata. When
/// `result_json` is not null it is set to null, then on success to the write
/// result as a JSON object with `requested_time`, `completion_time`,
/// `num_writes`, `num_updates`, `num_inserts` and `num_deletes`, owned by the
/// caller and released with [`hudi_ffi_free_string`].
///
/// A failure before the commit is stored leaves the instant inflight with its
/// files staged. Retry with [`hudi_ffi_table_recommit`], which is safe even if
/// the commit was stored before the failure, or abandon the instant with
/// [`hudi_ffi_table_rollback`].
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// `table` must come from [`crate::hudi_ffi_table_open`] and not yet be freed,
/// with no other call on it running. Strings must be null-terminated,
/// `statuses` must hold `status_count` entries, `schema` must be a valid Arrow
/// C schema, which stays owned by the caller, and `options`, when not null,
/// must come from [`hudi_ffi_commit_options_new`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_table_commit(
    table: *mut HudiFfiTable,
    instant: *const c_char,
    statuses: *const *const c_char,
    status_count: usize,
    schema: *const FFI_ArrowSchema,
    options: *const HudiFfiCommitOptions,
    result_json: *mut *mut c_char,
) -> c_int {
    guard_status("hudi_ffi_table_commit", || unsafe {
        commit(
            table,
            instant,
            statuses,
            status_count,
            schema,
            options,
            result_json,
            false,
        )
    })
}

/// [`hudi_ffi_table_commit`] after a restart, from the statuses the caller
/// checkpointed for `instant` (Rust `Table::recommit`). An instant that
/// already completed keeps its commit, and the call fails when that commit
/// does not hold the files of the statuses; without statuses it is not checked.
/// After that failure, on a table without a metadata table, readers may already
/// return the rows of those files, so read the table before writing them again.
/// Recommit only once the writer that started the instant has stopped.
///
/// # Safety
/// As for [`hudi_ffi_table_commit`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_table_recommit(
    table: *mut HudiFfiTable,
    instant: *const c_char,
    statuses: *const *const c_char,
    status_count: usize,
    schema: *const FFI_ArrowSchema,
    options: *const HudiFfiCommitOptions,
    result_json: *mut *mut c_char,
) -> c_int {
    guard_status("hudi_ffi_table_recommit", || unsafe {
        commit(
            table,
            instant,
            statuses,
            status_count,
            schema,
            options,
            result_json,
            true,
        )
    })
}

/// Roll back the pending write `instant` (Rust `Table::rollback`), deleting
/// the files its markers name, including those of handles freed without
/// closing. Sets `*rolled_back` to false, then to whether a write was
/// pending, so a repeated rollback is not an error. Rolling back a completed
/// instant fails. The writer that started the instant must have stopped.
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// `table` must come from [`crate::hudi_ffi_table_open`] and not yet be freed,
/// with no other call on it running. `instant` must be a null-terminated C
/// string and `rolled_back` writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_table_rollback(
    table: *mut HudiFfiTable,
    instant: *const c_char,
    rolled_back: *mut bool,
) -> c_int {
    guard_status("hudi_ffi_table_rollback", || {
        if rolled_back.is_null() {
            return Err("rolled_back is null".to_string().into());
        }
        unsafe { *rolled_back = false };
        let table = unsafe { as_table(table) }?;
        let instant = unsafe { as_str(instant, "instant") }?;
        let pending = runtime()?
            .block_on(table.inner.rollback(instant))
            .map_err(|e| Failure::core(format_args!("failed to roll back {instant}"), e))?;
        unsafe { *rolled_back = pending };
        Ok(())
    })
}

/// Inflight instants of the actions [`hudi_ffi_table_start_commit`] creates,
/// oldest first, including those other writers left behind (Rust
/// `Table::pending_commits`).
///
/// Returns a list owned by the caller and released with
/// [`hudi_ffi_free_string_list`], or null on failure.
///
/// # Safety
/// `table` must come from [`crate::hudi_ffi_table_open`] and not yet be freed,
/// with no commit-API call on it running.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_table_pending_commits(
    table: *const HudiFfiTable,
) -> *mut HudiFfiStringList {
    guard("hudi_ffi_table_pending_commits", || {
        let table = unsafe { as_table_ref(table) }?;
        let instants = runtime()?
            .block_on(table.inner.pending_commits())
            .map_err(|e| format!("failed to list pending commits: {e}"))?;
        let len = instants.len();
        let values = into_c_strings(instants)?;
        Ok(Box::into_raw(Box::new(HudiFfiStringList { values, len })))
    })
}

/// The table's resolved Hudi options, sorted by key, to pass to
/// [`hudi_ffi_write_context_new`] (Rust `Table::hudi_options`).
///
/// Returns options owned by the caller and released with
/// [`hudi_ffi_free_options`], or null on failure.
///
/// # Safety
/// `table` must come from [`crate::hudi_ffi_table_open`] and not yet be freed,
/// with no commit-API call on it running.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_table_hudi_options(
    table: *const HudiFfiTable,
) -> *mut HudiFfiOptions {
    guard("hudi_ffi_table_hudi_options", || {
        let table = unsafe { as_table_ref(table) }?;
        let mut options: Vec<(String, String)> = table.inner.hudi_options().into_iter().collect();
        options.sort();
        let len = options.len();
        let (keys, values): (Vec<String>, Vec<String>) = options.into_iter().unzip();
        let keys = into_c_strings(keys)?;
        let values = match into_c_strings(values) {
            Ok(values) => values,
            Err(e) => {
                unsafe { free_c_strings(keys, len) };
                return Err(e.into());
            }
        };
        Ok(Box::into_raw(Box::new(HudiFfiOptions {
            keys,
            values,
            len,
        })))
    })
}

/// Build the context the handles of `instant` are opened from.
///
/// `option_*` are the table's resolved options, as
/// [`hudi_ffi_table_hudi_options`] returns them, and `storage_option_*` the
/// options of the one object store every handle of the context shares, each
/// as parallel arrays of their count's entries. `data_schema` is the table
/// data schema without Hudi's metadata columns, and `instant` comes from
/// [`hudi_ffi_table_start_commit`].
///
/// Returns a context owned by the caller and released with
/// [`hudi_ffi_free_write_context`], or null on failure.
///
/// # Safety
/// Strings must be null-terminated, the option arrays must hold their counts'
/// entries, and `data_schema` must be a valid Arrow C schema, which stays
/// owned by the caller.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_write_context_new(
    base_uri: *const c_char,
    option_keys: *const *const c_char,
    option_values: *const *const c_char,
    option_count: usize,
    storage_option_keys: *const *const c_char,
    storage_option_values: *const *const c_char,
    storage_option_count: usize,
    data_schema: *const FFI_ArrowSchema,
    instant: *const c_char,
) -> *mut HudiFfiWriteContext {
    guard("hudi_ffi_write_context_new", || {
        let base_uri = unsafe { as_str(base_uri, "base_uri") }?;
        let options = unsafe { as_pairs(option_keys, option_values, option_count, "option") }?;
        let storage_options = unsafe {
            as_pairs(
                storage_option_keys,
                storage_option_values,
                storage_option_count,
                "storage_option",
            )
        }?;
        let mut storage_options: HashMap<String, String> = storage_options
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        resolve_storage_env_vars(&mut storage_options);
        let options = options
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Ok(new_context(
            base_uri,
            options,
            storage_options,
            data_schema,
            instant,
        )?)
    })
}

/// Build the context the handles of `instant` are opened from, with the
/// table's base URI, resolved options and storage options: the
/// [`hudi_ffi_write_context_new`] arguments a coordinator holding the table
/// would pass.
///
/// Returns a context owned by the caller and released with
/// [`hudi_ffi_free_write_context`], or null on failure. The context does not
/// borrow the table.
///
/// # Safety
/// `table` must come from [`crate::hudi_ffi_table_open`] and not yet be freed,
/// with no commit-API call on it running. `data_schema` must be a valid Arrow
/// C schema, which stays owned by the caller, and `instant` a null-terminated
/// C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_write_context_new_from_table(
    table: *const HudiFfiTable,
    data_schema: *const FFI_ArrowSchema,
    instant: *const c_char,
) -> *mut HudiFfiWriteContext {
    guard("hudi_ffi_write_context_new_from_table", || {
        let table = &unsafe { as_table_ref(table) }?.inner;
        Ok(new_context(
            table.base_url().as_str(),
            table.hudi_options(),
            table.storage_options(),
            data_schema,
            instant,
        )?)
    })
}

fn new_context(
    base_uri: &str,
    options: HashMap<String, String>,
    storage_options: HashMap<String, String>,
    data_schema: *const FFI_ArrowSchema,
    instant: *const c_char,
) -> Result<*mut HudiFfiWriteContext, String> {
    let schema = unsafe { import_schema(data_schema, "data_schema") }?;
    let instant = unsafe { as_str(instant, "instant") }?;
    let url = parse_uri(base_uri).map_err(|e| format!("invalid base_uri: {e}"))?;
    let (store, _) = parse_url_opts(&url, &storage_options)
        .map_err(|e| format!("failed to create the object store: {e}"))?;
    Ok(Box::into_raw(Box::new(HudiFfiWriteContext {
        base_uri: url.to_string(),
        options,
        storage_options,
        store: Arc::from(store),
        schema: Arc::new(schema),
        instant: instant.to_string(),
    })))
}

/// Release a write context. Handles opened from it stay usable. Null is
/// accepted and ignored.
///
/// # Safety
/// `context` must come from [`hudi_ffi_write_context_new`] and be released
/// once only, with no other call on it running.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_write_context(context: *mut HudiFfiWriteContext) {
    unsafe { release_box("hudi_ffi_free_write_context", context) }
}

/// A builder from `context` with the arguments every handle open call takes.
unsafe fn builder<H>(
    new: impl FnOnce(String) -> WriteHandleBuilder<H>,
    context: *const HudiFfiWriteContext,
    partition_path: *const c_char,
    file_id: *const c_char,
    write_token: *const c_char,
    task_partition_id: u32,
) -> Result<WriteHandleBuilder<H>, String> {
    let context = unsafe { context.as_ref() }.ok_or("context is null")?;
    Ok(new(context.base_uri.clone())
        .with_resolved_options(context.options.iter().map(|(k, v)| (k, v.clone())))
        .with_object_store(context.store.clone())
        .with_data_schema(context.schema.clone())
        .with_instant_time(&context.instant)
        .with_partition_path(unsafe { as_str(partition_path, "partition_path") }?)
        .with_file_id(unsafe { as_str(file_id, "file_id") }?)
        .with_write_token(unsafe { as_str(write_token, "write_token") }?)
        .with_task_partition_id(task_partition_id))
}

fn open(staged: Staged) -> *mut HudiFfiWriteHandle {
    Box::into_raw(Box::new(HudiFfiWriteHandle {
        inner: Some(staged),
    }))
}

/// Open a handle that stages a new base file for the file group `file_id`
/// (Rust `CreateHandle`).
///
/// `partition_path` is relative to the table root, empty for an unpartitioned
/// table; `write_token` is the Java-compatible token of this task attempt;
/// `task_partition_id` feeds `_hoodie_commit_seqno`. Opening stores nothing;
/// the marker is stored by [`hudi_ffi_write_handle_create_marker`] or, before
/// the file, by [`hudi_ffi_write_handle_close`].
///
/// Returns a handle owned by the caller and released with
/// [`hudi_ffi_free_write_handle`], or null on failure.
///
/// # Safety
/// `context` must come from [`hudi_ffi_write_context_new`] and not yet be
/// freed; strings must be null-terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_create_handle_open(
    context: *const HudiFfiWriteContext,
    partition_path: *const c_char,
    file_id: *const c_char,
    write_token: *const c_char,
    task_partition_id: u32,
) -> *mut HudiFfiWriteHandle {
    guard("hudi_ffi_create_handle_open", || {
        let builder = unsafe {
            builder(
                CreateHandle::builder,
                context,
                partition_path,
                file_id,
                write_token,
                task_partition_id,
            )
        }?;
        let handle = builder
            .build()
            .map_err(|e| format!("failed to open a create handle: {e}"))?;
        Ok(open(Staged::Create(Box::new(handle))))
    })
}

/// Open a handle that stages a rewrite of the copy-on-write base file
/// `base_file_path`, relative to the table root (Rust `MergeHandle`). The
/// other arguments are as for [`hudi_ffi_create_handle_open`].
///
/// Returns a handle owned by the caller and released with
/// [`hudi_ffi_free_write_handle`], or null on failure.
///
/// # Safety
/// As for [`hudi_ffi_create_handle_open`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_merge_handle_open(
    context: *const HudiFfiWriteContext,
    partition_path: *const c_char,
    file_id: *const c_char,
    write_token: *const c_char,
    task_partition_id: u32,
    base_file_path: *const c_char,
) -> *mut HudiFfiWriteHandle {
    guard("hudi_ffi_merge_handle_open", || {
        let builder = unsafe {
            builder(
                MergeHandle::builder,
                context,
                partition_path,
                file_id,
                write_token,
                task_partition_id,
            )
        }?;
        let base = unsafe { as_str(base_file_path, "base_file_path") }?;
        let handle = builder
            .with_file_slice(Some(base), &[])
            .build()
            .map_err(|e| format!("failed to open a merge handle: {e}"))?;
        Ok(open(Staged::Merge(handle)))
    })
}

/// Open a handle that stages log file version `log_version` of a
/// merge-on-read file group (Rust `AppendHandle`), on the slice of
/// `base_file_path` (null for none) and `log_file_paths`, relative to the
/// table root; a new file group has neither. The other arguments are as for
/// [`hudi_ffi_create_handle_open`].
///
/// Committing append statuses through [`hudi_ffi_table_commit`] is not yet
/// implemented: staged commits support copy-on-write tables.
///
/// Returns a handle owned by the caller and released with
/// [`hudi_ffi_free_write_handle`], or null on failure.
///
/// # Safety
/// As for [`hudi_ffi_create_handle_open`]; `log_file_paths` must hold
/// `log_file_count` strings.
#[allow(clippy::too_many_arguments)]
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_append_handle_open(
    context: *const HudiFfiWriteContext,
    partition_path: *const c_char,
    file_id: *const c_char,
    write_token: *const c_char,
    task_partition_id: u32,
    base_file_path: *const c_char,
    log_file_paths: *const *const c_char,
    log_file_count: usize,
    log_version: i32,
) -> *mut HudiFfiWriteHandle {
    guard("hudi_ffi_append_handle_open", || {
        let builder = unsafe {
            builder(
                AppendHandle::builder,
                context,
                partition_path,
                file_id,
                write_token,
                task_partition_id,
            )
        }?;
        let base = if base_file_path.is_null() {
            None
        } else {
            Some(unsafe { as_str(base_file_path, "base_file_path") }?)
        };
        let logs = unsafe { as_strs(log_file_paths, log_file_count, "log_file_paths") }?;
        let handle = builder
            .with_file_slice(base, &logs)
            .with_log_version(log_version)
            .build()
            .map_err(|e| format!("failed to open an append handle: {e}"))?;
        Ok(open(Staged::Append(handle)))
    })
}

/// The path of the file the handle stages, relative to the table root.
///
/// Returns a string owned by the caller and released with
/// [`hudi_ffi_free_string`], or null on failure, including on a closed handle.
///
/// # Safety
/// `handle` must come from a handle open call and not yet be freed, with no
/// other call on it running.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_write_handle_path(
    handle: *mut HudiFfiWriteHandle,
) -> *mut c_char {
    guard("hudi_ffi_write_handle_path", || {
        let path = match unsafe { as_handle(handle) }?.staged()? {
            Staged::Create(handle) => handle.path(),
            Staged::Merge(handle) => handle.path(),
            Staged::Append(handle) => handle.path(),
        };
        Ok(into_c_string(path.to_string())?)
    })
}

/// Store the handle's marker now, so a failure surfaces before any rows are
/// encoded. Optional: [`hudi_ffi_write_handle_close`] stores it before the
/// file unless this call already did.
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// As for [`hudi_ffi_write_handle_path`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_write_handle_create_marker(
    handle: *mut HudiFfiWriteHandle,
) -> c_int {
    guard_status("hudi_ffi_write_handle_create_marker", || {
        let marker = match unsafe { as_handle(handle) }?.staged()? {
            Staged::Create(staged) => runtime()?.block_on(staged.create_marker()),
            Staged::Merge(staged) => runtime()?.block_on(staged.create_marker()),
            Staged::Append(staged) => runtime()?.block_on(staged.create_marker()),
        };
        marker.map_err(|e| Failure::core("failed to create the marker", e))
    })
}

/// Set `*can_write` to false, then to whether a create or append handle's
/// file is below its size limit, so the caller rolls over to a new handle
/// when it is not. A merge handle does not roll over, so asking one fails.
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// As for [`hudi_ffi_write_handle_path`]; `can_write` must be writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_write_handle_can_write(
    handle: *mut HudiFfiWriteHandle,
    can_write: *mut bool,
) -> c_int {
    guard_status("hudi_ffi_write_handle_can_write", || {
        if can_write.is_null() {
            return Err("can_write is null".to_string().into());
        }
        unsafe { *can_write = false };
        let below_limit = match unsafe { as_handle(handle) }?.staged()? {
            Staged::Create(handle) => handle.can_write(),
            Staged::Append(handle) => handle.can_write(),
            Staged::Merge(_) => return Err("a merge handle has no size limit".to_string().into()),
        };
        unsafe { *can_write = below_limit };
        Ok(())
    })
}

/// Add a batch of rows routed to the handle's file group: a struct array with
/// a UTF-8 `_hoodie_record_key` column, and optionally a Boolean
/// `_hoodie_is_deleted` column marking deletes.
///
/// `array` is moved into the call whether it succeeds or fails; on return the
/// caller's struct is marked released and must not be released again. The
/// handle may keep the imported buffers until it is closed or freed, so the
/// producer's release callback can run later, on another thread. `schema`
/// describes `array` and stays owned by the caller.
///
/// The batch is validated in full before the handle sees it, and a batch that
/// fails to import leaves the handle as it was. A failed write of a valid
/// batch invalidates the handle.
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// As for [`hudi_ffi_write_handle_path`]; `array` and `schema` must be Arrow
/// C Data Interface structs, and every buffer must be readable for the
/// lengths and offsets the array declares. Validation then refuses offsets
/// that are inconsistent with those lengths, and invalid UTF-8.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_write_handle_write(
    handle: *mut HudiFfiWriteHandle,
    array: *mut FFI_ArrowArray,
    schema: *const FFI_ArrowSchema,
) -> c_int {
    guard_status("hudi_ffi_write_handle_write", || {
        let batch = unsafe { import_batch(array, schema) }?;
        let result = match unsafe { as_handle(handle) }?.staged()? {
            Staged::Create(staged) => runtime()?.block_on(staged.write(&batch)),
            Staged::Merge(staged) => runtime()?.block_on(staged.write(&batch)),
            Staged::Append(staged) => runtime()?.block_on(staged.write(&batch)),
        };
        result.map_err(|e| Failure::core("failed to write", e))
    })
}

/// Finish the handle's file and set `*status_json` to its write status as
/// JSON, which [`hudi_ffi_table_commit`] and [`hudi_ffi_table_recommit`]
/// take and which a caller can checkpoint. A merge that changed nothing
/// stages no file and leaves `*status_json` null.
///
/// Unless `handle` or `status_json` is null, the handle is closed afterwards
/// whether or not this succeeds, and any later call on it but the free fails.
/// The returned string is owned by the caller and released with
/// [`hudi_ffi_free_string`].
///
/// Returns [`crate::HUDI_FFI_OK`] or [`crate::HUDI_FFI_ERROR`].
///
/// # Safety
/// As for [`hudi_ffi_write_handle_path`]; `status_json` must be writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_write_handle_close(
    handle: *mut HudiFfiWriteHandle,
    status_json: *mut *mut c_char,
) -> c_int {
    guard_status("hudi_ffi_write_handle_close", || {
        if status_json.is_null() {
            return Err("status_json is null".to_string().into());
        }
        unsafe { *status_json = std::ptr::null_mut() };
        let staged = unsafe { as_handle(handle) }?
            .inner
            .take()
            .ok_or_else(closed)?;
        let runtime = runtime()?;
        let status = match staged {
            Staged::Create(staged) => runtime.block_on(staged.close()).map(Some),
            Staged::Merge(staged) => runtime.block_on(staged.close()),
            Staged::Append(staged) => runtime.block_on(staged.close()).map(Some),
        }
        .map_err(|e| format!("failed to close: {e}"))?;
        if let Some(status) = status {
            let json = serde_json::to_string(&status)
                .map_err(|e| format!("failed to serialize the write status: {e}"))?;
            unsafe { *status_json = into_c_string(json)? };
        }
        Ok(())
    })
}

/// Release a write handle, closed or not. Freeing a handle without closing it
/// abandons its file: nothing is staged but its marker, if it created one, and
/// the instant must still be committed without it or rolled back. Null is
/// accepted and ignored.
///
/// # Safety
/// `handle` must come from a handle open call and be released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_write_handle(handle: *mut HudiFfiWriteHandle) {
    unsafe { release_box("hudi_ffi_free_write_handle", handle) }
}

/// Release a string this library returned. Null is accepted and ignored.
///
/// # Safety
/// `value` must come from this library and be released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_string(value: *mut c_char) {
    if !value.is_null() {
        release("hudi_ffi_free_string", || {
            drop(unsafe { CString::from_raw(value) })
        });
    }
}

/// Release a string list and its strings. Null is accepted and ignored.
///
/// # Safety
/// `list` must come from [`hudi_ffi_table_pending_commits`], unmodified, and
/// be released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_string_list(list: *mut HudiFfiStringList) {
    if !list.is_null() {
        release("hudi_ffi_free_string_list", || {
            let list = unsafe { Box::from_raw(list) };
            unsafe { free_c_strings(list.values, list.len) };
        });
    }
}

/// Release options and their strings. Null is accepted and ignored.
///
/// # Safety
/// `options` must come from [`hudi_ffi_table_hudi_options`], unmodified, and
/// be released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_options(options: *mut HudiFfiOptions) {
    if !options.is_null() {
        release("hudi_ffi_free_options", || {
            let options = unsafe { Box::from_raw(options) };
            unsafe {
                free_c_strings(options.keys, options.len);
                free_c_strings(options.values, options.len);
            }
        });
    }
}

#[cfg(test)]
mod tests;

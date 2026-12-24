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
//! A plain C ABI over hudi-rs, so a JVM or a C++ engine can read a file slice
//! and stage and commit writes.
//!
//! The `cpp` crate already exposes the same reads, but `cxx` generates
//! C++-mangled symbols and `CxxString`/`CxxVector` arguments, which a JVM cannot
//! bind to and which tie a C++ caller to the bridge's generated code and
//! toolchain. This crate restates those calls in C: null-terminated
//! strings in, opaque handles and an `ArrowArrayStream` out. It holds no reading
//! logic of its own.
//!
//! # Ownership
//!
//! Every non-null pointer returned here is owned by the caller and must be
//! released exactly once, with the matching `hudi_ffi_free_*`. Releasing twice
//! is a double free; not releasing leaks the reader or the Arrow buffers behind
//! the stream.
//!
//! # Errors and panics
//!
//! A failing call returns null, or [`HUDI_FFI_ERROR`] (`-1`) when it returns a
//! status, where success is [`HUDI_FFI_OK`] (`0`). It leaves a message
//! retrievable with [`hudi_ffi_last_error`] until the next call on the same
//! thread; the free functions leave that message in place. A call that failed
//! because another writer conflicts with it also leaves a code from
//! [`hudi_ffi_last_write_conflict`] saying whether the write's instant is still
//! the caller's. Panics are caught at
//! every boundary and turned into that same failure plus message, because a
//! panic unwinding into the caller aborts the process.
//!
//! # Runtime
//!
//! Calls block the calling thread on one multi-thread Tokio runtime the crate
//! creates on first use, whose workers also run background tasks between
//! calls. A failure to create it is returned and retried on the next call. A
//! Rust caller that links this crate as an rlib must not call it from inside a
//! Tokio runtime of the same Tokio copy: the call then fails rather than
//! blocking a runtime thread.
//!
//! Once a call has created the runtime, the process must not `fork` and keep
//! using the library in the child, and the library must not be unloaded
//! (`dlclose`, or closing the Java arena it was loaded in): the runtime's
//! threads keep running its code.

use std::cell::{Cell, RefCell};
use std::ffi::{CStr, CString, c_char, c_int};
use std::fmt::Display;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::OnceLock;

use arrow::array::RecordBatchIterator;
use arrow::ffi_stream::FFI_ArrowArrayStream;
use hudi::error::{CoreError, WriteConflictReason};
use hudi::file_group::reader::FileGroupReader;
use hudi::table::{ReadOptions, Table};

/// [`hudi_ffi_last_write_conflict`] when the last call did not fail with a
/// write conflict.
pub const HUDI_FFI_NO_WRITE_CONFLICT: c_int = 0;
/// [`hudi_ffi_last_write_conflict`] when the write's instant is not the
/// caller's: another writer started, completed or rolled it back, or a pending
/// rollback targets it. The caller does not recommit it, finishes a pending
/// rollback with a rollback, and writes again under a new instant.
pub const HUDI_FFI_WRITE_CONFLICT_INSTANT_LOST: c_int = 1;
/// [`hudi_ffi_last_write_conflict`] when the write's instant is still the
/// caller's, but another writer's commit changed a file group it writes. The
/// caller rolls the instant back and writes again, or gives up.
pub const HUDI_FFI_WRITE_CONFLICT_CONFLICTING_WRITE: c_int = 2;

mod write;
pub use write::*;

/// Returned by a call that reports a status when it succeeds.
pub const HUDI_FFI_OK: c_int = 0;
/// Returned by a call that reports a status when it fails; see [`hudi_ffi_last_error`].
pub const HUDI_FFI_ERROR: c_int = -1;

thread_local! {
    static LAST_ERROR: RefCell<Option<CString>> = const { RefCell::new(None) };
    static LAST_WRITE_CONFLICT: Cell<c_int> = const { Cell::new(HUDI_FFI_NO_WRITE_CONFLICT) };
}

/// Why a guarded call failed: its message and its write conflict code.
struct Failure {
    message: String,
    write_conflict: c_int,
}

impl From<&str> for Failure {
    fn from(message: &str) -> Self {
        message.to_string().into()
    }
}

impl From<String> for Failure {
    fn from(message: String) -> Self {
        Self {
            message,
            write_conflict: HUDI_FFI_NO_WRITE_CONFLICT,
        }
    }
}

impl Failure {
    /// `error` after `context`, keeping its write conflict reason as a code.
    fn core(context: impl Display, error: CoreError) -> Self {
        let write_conflict = match &error {
            CoreError::WriteConflict {
                reason: WriteConflictReason::ConflictingWrite,
                ..
            } => HUDI_FFI_WRITE_CONFLICT_CONFLICTING_WRITE,
            // A reason added later reads as lost, so a caller leaves the
            // instant alone rather than rolling back one that may not be its own.
            CoreError::WriteConflict { .. } => HUDI_FFI_WRITE_CONFLICT_INSTANT_LOST,
            _ => HUDI_FFI_NO_WRITE_CONFLICT,
        };
        Self {
            message: format!("{context}: {error}"),
            write_conflict,
        }
    }
}

fn set_error(message: impl Into<String>) {
    let text = message.into();
    let encoded = CString::new(text).unwrap_or_else(|_| {
        CString::new("hudi-rs error message contained an interior nul byte")
            .expect("this literal has no nul")
    });
    LAST_ERROR.with(|slot| *slot.borrow_mut() = Some(encoded));
}

/// Run `body`, turning any error or panic into a null return plus a message.
///
/// Every exported function goes through this. A panic that unwinds across the C
/// ABI aborts the process, so catching it here is what keeps a Rust bug from
/// killing the process that called us.
fn guard<T>(what: &str, body: impl FnOnce() -> Result<*mut T, Failure>) -> *mut T {
    guard_or(what, std::ptr::null_mut(), body)
}

/// [`guard`] for a call that reports [`HUDI_FFI_OK`] or [`HUDI_FFI_ERROR`].
fn guard_status(what: &str, body: impl FnOnce() -> Result<(), Failure>) -> c_int {
    guard_or(what, HUDI_FFI_ERROR, || body().map(|()| HUDI_FFI_OK))
}

fn guard_or<R>(what: &str, failed: R, body: impl FnOnce() -> Result<R, Failure>) -> R {
    // The previous call's message dies here, so `hudi_ffi_last_error` means
    // "the last call failed", not "some call once failed" — a binding that
    // checks the message rather than the return value must not see a stale one.
    LAST_ERROR.with(|slot| *slot.borrow_mut() = None);
    LAST_WRITE_CONFLICT.set(HUDI_FFI_NO_WRITE_CONFLICT);
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(Ok(value)) => value,
        Ok(Err(failure)) => {
            set_error(format!("{what}: {}", failure.message));
            LAST_WRITE_CONFLICT.set(failure.write_conflict);
            failed
        }
        Err(payload) => {
            let detail = payload
                .downcast_ref::<&str>()
                .map(|s| (*s).to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "non-string panic payload".to_string());
            set_error(format!("{what} panicked: {detail}"));
            failed
        }
    }
}

/// The crate's runtime, created on first use. A failed build is not kept, so
/// the next call tries again.
fn runtime() -> Result<&'static tokio::runtime::Runtime, String> {
    static RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    if let Some(runtime) = RUNTIME.get() {
        return Ok(runtime);
    }
    let built = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("failed to build a tokio runtime: {e}"))?;
    // A thread that lost the race drops its runtime and uses the winner's.
    Ok(RUNTIME.get_or_init(|| built))
}

/// Run `free`, keeping a panic in a destructor on this side of the ABI.
///
/// Unlike [`guard`], this leaves the last error in place unless `free`
/// panics, so a caller can free a handle before it reads why a call on it
/// failed.
fn release(what: &str, free: impl FnOnce()) {
    if catch_unwind(AssertUnwindSafe(free)).is_err() {
        set_error(format!("{what} panicked"));
    }
}

/// Drop a box this library handed out. Null is ignored.
unsafe fn release_box<T>(what: &str, ptr: *mut T) {
    if !ptr.is_null() {
        release(what, || drop(unsafe { Box::from_raw(ptr) }));
    }
}

/// Borrow a C string, naming the argument in any error.
unsafe fn as_str<'a>(ptr: *const c_char, name: &str) -> Result<&'a str, String> {
    if ptr.is_null() {
        return Err(format!("{name} is null"));
    }
    unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|e| format!("{name} is not valid UTF-8: {e}"))
}

/// Borrow `len` C strings from an array.
unsafe fn as_strs<'a>(
    ptr: *const *const c_char,
    len: usize,
    name: &str,
) -> Result<Vec<&'a str>, String> {
    if len == 0 {
        return Ok(Vec::new());
    }
    if ptr.is_null() {
        return Err(format!("{name} is null but len is {len}"));
    }
    let slice = unsafe { std::slice::from_raw_parts(ptr, len) };
    slice
        .iter()
        .enumerate()
        .map(|(i, p)| unsafe { as_str(*p, &format!("{name}[{i}]")) })
        .collect()
}

/// Borrow `count` key-value pairs from parallel arrays named `{name}_keys`
/// and `{name}_values`.
unsafe fn as_pairs<'a>(
    keys: *const *const c_char,
    values: *const *const c_char,
    count: usize,
    name: &str,
) -> Result<Vec<(&'a str, &'a str)>, String> {
    let keys = unsafe { as_strs(keys, count, &format!("{name}_keys")) }?;
    let values = unsafe { as_strs(values, count, &format!("{name}_values")) }?;
    Ok(keys.into_iter().zip(values).collect())
}

/// A file group reader. It holds object-store clients whose connection pools
/// outlive one read.
pub struct HudiFfiReader {
    inner: FileGroupReader,
}

/// A table handle, for the metadata read and the commit API.
///
/// Separate from [`HudiFfiReader`] because the two wrap different things: a file
/// group reader is handed a slice, while a metadata read resolves its own.
pub struct HudiFfiTable {
    inner: Table,
}

/// Open the table at `base_uri` for a metadata read or for commits.
///
/// # Safety
/// Pointers must be null-terminated C strings valid for the call, and the two
/// option arrays must each hold `option_count` entries.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_table_open(
    base_uri: *const c_char,
    option_keys: *const *const c_char,
    option_values: *const *const c_char,
    option_count: usize,
) -> *mut HudiFfiTable {
    guard("hudi_ffi_table_open", || {
        let base_uri = unsafe { as_str(base_uri, "base_uri") }?;
        let options = unsafe { as_pairs(option_keys, option_values, option_count, "option") }?;

        let inner = runtime()?
            .block_on(Table::new_with_options(base_uri, options))
            .map_err(|e| Failure::core(format_args!("failed to open {base_uri}"), e))?;
        Ok(Box::into_raw(Box::new(HudiFfiTable { inner })))
    })
}

/// Read the metadata table's `files` partition as an Arrow stream.
///
/// `keys` may be null when `key_count` is zero, which reads every record.
/// Keys are matched as stored, so a non-partitioned table's record is asked for
/// as `"."`.
///
/// # Safety
/// `table` must come from [`hudi_ffi_table_open`] and not yet be freed. The
/// returned stream must be released with [`hudi_ffi_free_stream`] exactly once,
/// including on paths where the caller stops reading partway.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_read_metadata_files_partition(
    table: *mut HudiFfiTable,
    keys: *const *const c_char,
    key_count: usize,
) -> *mut FFI_ArrowArrayStream {
    guard("hudi_ffi_read_metadata_files_partition", || {
        if table.is_null() {
            return Err("table is null".to_string().into());
        }
        let table = unsafe { &*table };
        let keys = unsafe { as_strs(keys, key_count, "keys") }?;

        let batch = runtime()?
            .block_on(table.inner.read_metadata_table_files_partition_arrow(&keys))
            .map_err(|e| Failure::core("failed to read the metadata table", e))?;

        let schema = batch.schema();
        let iterator = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        Ok(Box::into_raw(Box::new(FFI_ArrowArrayStream::new(
            Box::new(iterator),
        ))))
    })
}

/// Release a table handle. Null is accepted and ignored.
///
/// # Safety
/// `table` must come from [`hudi_ffi_table_open`] and be released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_table(table: *mut HudiFfiTable) {
    unsafe { release_box("hudi_ffi_free_table", table) }
}

/// Open a reader for the table at `base_uri`.
///
/// `option_keys` and `option_values` are parallel arrays of `option_count`
/// entries. Returns null on failure; see [`hudi_ffi_last_error`].
///
/// # Safety
/// All pointers must be null-terminated C strings valid for the call, and the
/// two option arrays must each hold `option_count` entries.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_reader_open(
    base_uri: *const c_char,
    option_keys: *const *const c_char,
    option_values: *const *const c_char,
    option_count: usize,
) -> *mut HudiFfiReader {
    guard("hudi_ffi_reader_open", || {
        let base_uri = unsafe { as_str(base_uri, "base_uri") }?;
        let options = unsafe { as_pairs(option_keys, option_values, option_count, "option") }?;

        let inner = runtime()?
            .block_on(FileGroupReader::new_with_options(base_uri, options))
            .map_err(|e| Failure::core(format_args!("failed to open {base_uri}"), e))?;
        Ok(Box::into_raw(Box::new(HudiFfiReader { inner })))
    })
}

/// Read one file slice, named by its base file and log files, into a stream.
///
/// `log_file_paths` may be null when `log_file_count` is zero, which reads a
/// base file on its own. Returns null on failure. Reads on one reader may
/// run concurrently, and the stream stays readable after the reader is freed.
///
/// # Safety
/// `reader` must come from [`hudi_ffi_reader_open`] and not yet be freed. The
/// returned stream must be released with [`hudi_ffi_free_stream`] exactly once,
/// including on paths where the caller aborts partway through reading it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_read_slice(
    reader: *mut HudiFfiReader,
    base_file_path: *const c_char,
    log_file_paths: *const *const c_char,
    log_file_count: usize,
) -> *mut FFI_ArrowArrayStream {
    guard("hudi_ffi_read_slice", || {
        if reader.is_null() {
            return Err("reader is null".to_string().into());
        }
        let reader = unsafe { &*reader };
        let base_file_path = unsafe { as_str(base_file_path, "base_file_path") }?;
        let logs = unsafe { as_strs(log_file_paths, log_file_count, "log_file_paths") }?;

        let batch = runtime()?
            .block_on(reader.inner.read_file_slice_from_paths(
                base_file_path,
                logs,
                &ReadOptions::new(),
            ))
            .map_err(|e| Failure::core(format_args!("failed to read {base_file_path}"), e))?;

        // Eager, matching what the cxx bridge does today: one batch wrapped as a
        // stream. `read_file_slice_from_paths_stream` exists and would avoid
        // materialising the slice, but driving an async stream from inside the
        // stream's synchronous `get_next` callback needs care that belongs in its
        // own change.
        let schema = batch.schema();
        let iterator = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        Ok(Box::into_raw(Box::new(FFI_ArrowArrayStream::new(
            Box::new(iterator),
        ))))
    })
}

/// Release a reader. Null is accepted and ignored.
///
/// # Safety
/// `reader` must come from [`hudi_ffi_reader_open`] and be released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_reader(reader: *mut HudiFfiReader) {
    unsafe { release_box("hudi_ffi_free_reader", reader) }
}

/// Release a stream. Null is accepted and ignored.
///
/// # Safety
/// `stream` must come from [`hudi_ffi_read_slice`] and be released once only.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn hudi_ffi_free_stream(stream: *mut FFI_ArrowArrayStream) {
    unsafe { release_box("hudi_ffi_free_stream", stream) }
}

/// The last error on this thread, or null if the last call succeeded.
///
/// The returned string is owned by this library and stays valid until the next
/// call on the same thread.
#[unsafe(no_mangle)]
pub extern "C" fn hudi_ffi_last_error() -> *const c_char {
    LAST_ERROR.with(|slot| match slot.borrow().as_ref() {
        Some(message) => message.as_ptr(),
        None => std::ptr::null(),
    })
}

/// Whether the last call on this thread failed because another writer
/// conflicts with it, and if so whether the write's instant is still the
/// caller's: [`HUDI_FFI_NO_WRITE_CONFLICT`],
/// [`HUDI_FFI_WRITE_CONFLICT_INSTANT_LOST`] or
/// [`HUDI_FFI_WRITE_CONFLICT_CONFLICTING_WRITE`]. The instant's state on the
/// timeline cannot tell the two apart after a restart.
#[unsafe(no_mangle)]
pub extern "C" fn hudi_ffi_last_write_conflict() -> c_int {
    LAST_WRITE_CONFLICT.get()
}

/// Panic on purpose, so a caller can prove a panic does not cross the boundary.
///
/// Behind a feature that is off by default, so it is absent from a shipped
/// library. A test that needs it builds with `--features ffi-test-hooks`; the
/// point is to exercise [`guard`]'s `catch_unwind` from the far side of the C
/// ABI, which a Rust unit test cannot do because it never crosses it.
#[cfg(feature = "ffi-test-hooks")]
#[unsafe(no_mangle)]
pub extern "C" fn hudi_ffi_panic_for_test() -> *mut FFI_ArrowArrayStream {
    guard("hudi_ffi_panic_for_test", || {
        panic!("deliberate panic, to prove it is caught at the boundary")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A panic inside a guarded body becomes null plus a message, not an abort.
    ///
    /// This is the whole of the panic-safety contract on the Rust side: a panic
    /// unwinding across `extern "C"` aborts the process, so every export routes
    /// through `guard`. Removing the `catch_unwind` fails this test by aborting
    /// the test binary, which is the loudest possible failure.
    #[test]
    fn a_panic_becomes_a_null_and_a_message() {
        let ptr = guard::<u8>("boom", || panic!("deliberate"));
        assert!(ptr.is_null(), "a panicking body must return null");
        let message = unsafe { CStr::from_ptr(hudi_ffi_last_error()) }
            .to_str()
            .unwrap();
        assert!(
            message.contains("boom panicked") && message.contains("deliberate"),
            "the message must name the call and the payload, got {message:?}"
        );
    }

    /// An error becomes null plus a message that names the call.
    #[test]
    fn an_error_becomes_a_null_and_a_message() {
        let ptr = guard::<u8>("open", || Err("no such table".to_string().into()));
        assert!(ptr.is_null());
        let message = unsafe { CStr::from_ptr(hudi_ffi_last_error()) }
            .to_str()
            .unwrap();
        assert_eq!(message, "open: no such table");
    }

    /// A failed call reports a write conflict's reason as its code, the
    /// message keeps the error's text, and the next call clears the code.
    #[test]
    fn a_write_conflict_reports_its_reason() {
        for (error, code) in [
            (
                CoreError::WriteConflict {
                    reason: WriteConflictReason::InstantLost,
                    message: "lost".to_string(),
                },
                HUDI_FFI_WRITE_CONFLICT_INSTANT_LOST,
            ),
            (
                CoreError::WriteConflict {
                    reason: WriteConflictReason::ConflictingWrite,
                    message: "conflicting".to_string(),
                },
                HUDI_FFI_WRITE_CONFLICT_CONFLICTING_WRITE,
            ),
            (
                CoreError::Write("failed".to_string()),
                HUDI_FFI_NO_WRITE_CONFLICT,
            ),
        ] {
            let text = error.to_string();
            let ptr = guard::<u8>("commit", || Err(Failure::core("failed to commit", error)));
            assert!(ptr.is_null());
            assert_eq!(hudi_ffi_last_write_conflict(), code, "{text}");
            let message = unsafe { CStr::from_ptr(hudi_ffi_last_error()) }
                .to_str()
                .unwrap();
            assert_eq!(message, format!("commit: failed to commit: {text}"));

            let _ = guard::<u8>("next", || Err("other failure".to_string().into()));
            assert_eq!(hudi_ffi_last_write_conflict(), HUDI_FFI_NO_WRITE_CONFLICT);
        }
    }

    /// A successful call clears the previous failure's message.
    ///
    /// `hudi_ffi_last_error` documents "null if the last call succeeded", and a
    /// binding that checks the message rather than the return value relies
    /// on it: without the clear, one failure makes every later success look
    /// like that same failure.
    #[test]
    fn a_success_clears_the_previous_failure() {
        let _ = guard::<u8>("first", || Err("first failed".to_string().into()));
        assert!(
            !hudi_ffi_last_error().is_null(),
            "the failure must set a message, or the clearing below is unproven"
        );

        let ptr = guard::<u8>("second", || Ok(Box::into_raw(Box::new(7u8))));
        assert!(!ptr.is_null());
        drop(unsafe { Box::from_raw(ptr) });
        assert!(
            hudi_ffi_last_error().is_null(),
            "a successful call must leave no error to read"
        );
    }

    /// Freeing null is a no-op, on every free.
    ///
    /// A caller's cleanup (a JVM `finally`, a C++ destructor) runs whether or
    /// not the call succeeded, so it will free a null handle on the failure path.
    /// That has to be safe or the error path becomes a crash.
    #[test]
    fn freeing_null_is_a_no_op() {
        unsafe {
            hudi_ffi_free_reader(std::ptr::null_mut());
            hudi_ffi_free_stream(std::ptr::null_mut());
            hudi_ffi_free_table(std::ptr::null_mut());
        }
    }

    /// A null argument is refused rather than dereferenced.
    #[test]
    fn null_arguments_are_refused() {
        let reader = unsafe {
            hudi_ffi_reader_open(std::ptr::null(), std::ptr::null(), std::ptr::null(), 0)
        };
        assert!(reader.is_null(), "a null base_uri must not open a reader");

        let stream = unsafe {
            hudi_ffi_read_metadata_files_partition(std::ptr::null_mut(), std::ptr::null(), 0)
        };
        assert!(stream.is_null(), "a null table must not produce a stream");
    }

    /// A non-UTF-8 argument is refused with a message rather than panicking.
    #[test]
    fn invalid_utf8_is_refused() {
        let bad = [0xffu8, 0xfe, 0x00];
        let ptr = unsafe {
            hudi_ffi_reader_open(
                bad.as_ptr() as *const c_char,
                std::ptr::null(),
                std::ptr::null(),
                0,
            )
        };
        assert!(ptr.is_null());
        let message = unsafe { CStr::from_ptr(hudi_ffi_last_error()) }
            .to_str()
            .unwrap();
        assert!(message.contains("not valid UTF-8"), "got {message:?}");
    }

    /// The error slot is per thread, so one thread's failure is not another's.
    #[test]
    fn the_error_slot_is_per_thread() {
        let _ = guard::<u8>("outer", || Err("outer failed".to_string().into()));
        std::thread::spawn(|| {
            assert!(
                hudi_ffi_last_error().is_null(),
                "a fresh thread must start with no error"
            );
        })
        .join()
        .unwrap();
        let message = unsafe { CStr::from_ptr(hudi_ffi_last_error()) }
            .to_str()
            .unwrap();
        assert_eq!(
            message, "outer: outer failed",
            "the outer thread keeps its own"
        );
    }
}

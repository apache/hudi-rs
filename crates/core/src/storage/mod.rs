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
//! This module is responsible for interacting with the storage layer.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_recursion::async_recursion;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path as ObjPath;
use object_store::{
    MultipartUpload, ObjectStore, ObjectStoreExt, ObjectStoreScheme, PutMode, PutOptions,
    PutPayload, parse_url_opts,
};
use url::{Position, Url};

use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig;

use crate::storage::error::Result;
use crate::storage::error::StorageError::{self, Creation, InvalidPath};
use crate::storage::file_metadata::FileMetadata;
use crate::storage::reader::StorageReader;
use crate::storage::util::{join_path_segments, join_url_segments};

#[cfg(test)]
pub(crate) mod counting;
pub mod error;
#[cfg(test)]
pub(crate) mod fault;
pub mod file_metadata;
pub mod reader;
#[cfg(test)]
pub(crate) mod recording;
pub mod util;

/// Builds a parquet `RowFilter` for a read, given the file's parquet schema and
/// the Arrow schema it maps to. Returning `None` means no filter is pushed.
///
/// `Arc` rather than `Box` so options holding it stay `Clone`. The captured
/// state must be `Send + Sync` because the parquet stream may evaluate the
/// filter on any worker thread.
pub type RowFilterBuilder = Arc<
    dyn Fn(
            &parquet::schema::types::SchemaDescriptor,
            &arrow_schema::Schema,
        ) -> Option<parquet::arrow::arrow_reader::RowFilter>
        + Send
        + Sync,
>;

/// Chooses which row groups a read fetches, from the file's parsed footer.
/// Returning `None` means "no opinion, read them all".
///
/// This is the only mechanism on the read path that can avoid reading bytes: a
/// [`RowFilterBuilder`] decides per row after the predicate columns are decoded,
/// so it saves decode, never IO, while a row group excluded here is never
/// fetched.
///
/// The selector must be CONSERVATIVE. Keeping a row group that cannot match
/// costs only time; dropping one that can match silently loses rows, and nothing
/// downstream can restore them.
///
/// `Arc` for the same reason as [`RowFilterBuilder`]: options holding it stay
/// `Clone`, and it may run on any worker thread.
pub type RowGroupSelector =
    Arc<dyn Fn(&parquet::file::metadata::ParquetMetaData) -> Option<Vec<usize>> + Send + Sync>;

/// Chooses which rows of the row groups a read keeps, from the file's page
/// index. Given the footer with its page index loaded and the row groups the
/// read will scan, in order, it returns a selection over the rows of those row
/// groups. Returning `None` means "no opinion, read every row of them".
///
/// It saves IO the way a [`RowGroupSelector`] does, one level down: a page
/// holding only deselected rows is never fetched. It carries the same
/// obligation to be CONSERVATIVE, and the parquet reader honours it only on a
/// read that also has a row-group selector, and only when that selector
/// returns `Some`.
pub(crate) type PageSelector = Arc<
    dyn Fn(
            &parquet::file::metadata::ParquetMetaData,
            &[usize],
        ) -> Option<parquet::arrow::arrow_reader::RowSelection>
        + Send
        + Sync,
>;

#[derive(Clone, Debug)]
pub struct Storage {
    pub(crate) base_url: Arc<Url>,
    pub(crate) object_store: Arc<dyn ObjectStore>,
    pub(crate) options: Arc<HashMap<String, String>>,
    pub(crate) hudi_configs: Arc<HudiConfigs>,
    /// Read-volume counters for the base-file reads made through this
    /// `Storage`.
    ///
    /// Here rather than on a read parameter so no read signature changes. The
    /// scope is this `Storage`'s lifetime, which is as narrow as the caller
    /// makes it: a per-read `Storage` yields per-read counters, while a
    /// `FileGroupReader` builds one `Storage` in its constructor and reuses
    /// it, so every slice read through that reader accumulates into the same
    /// counters. The `object_store` inside could not carry them: it is shared
    /// even wider, so its counts would be everyone's.
    pub(crate) read_volume: Arc<ReadVolume>,
    /// Whether `object_store` was supplied by the caller rather than built from
    /// `options`, in which case `options` say nothing about the store.
    pub(crate) object_store_injected: bool,
}

/// Read-volume counters for one [`Storage`]'s lifetime.
///
/// Whether a predicate was pushed is not the same question as what a push
/// bought: a parquet `RowFilter` can be installed on every file and still read
/// every byte, because it decides per row after the predicate columns are
/// decoded. Only pruning avoids IO. These counters separate the two.
///
/// `bytes_read` and `io_calls` are counted at the `AsyncFileReader` boundary,
/// which makes them exact and independent of the OS page cache: a warm re-read
/// reports the same bytes as a cold one. Wall-clock does not have that property,
/// which is what makes these the transferable numbers when comparing read paths.
/// The boundary also bounds the scope: footer fetches take an uncounted path
/// inside that reader and log-file IO never crosses it, so these two count
/// base-file column-chunk reads only.
///
/// All fields are `AtomicU64` under an `Arc` because the parquet stream is
/// polled on whichever worker thread drives it, while a consumer may read the
/// counters from another. `Relaxed` throughout: these are advisory counters, and
/// the happens-before that makes them visible is the consumer draining the
/// stream.
#[derive(Debug, Default)]
pub struct ReadVolume {
    /// Bytes actually fetched from the object store, summed over every range read.
    pub bytes_read: AtomicU64,
    /// Number of `get_bytes` / `get_byte_ranges` calls — round trips, not ranges.
    /// A two-pass read (predicate columns, then the selected rows) shows up here
    /// as roughly double the calls of a single-pass read over the same file.
    /// A call the store serves with several concurrent requests (ranges too far
    /// apart to coalesce, or a large range split into parts) still counts once.
    pub io_calls: AtomicU64,
    /// Row groups the reader was configured to scan. Equal to `file_row_groups`
    /// until something prunes; the gap between the two is what pruning bought.
    pub row_groups_read: AtomicU64,
    /// Row groups the file contains. Denominator for the line above.
    pub file_row_groups: AtomicU64,
    /// Times the row-group selector closure actually RAN.
    ///
    /// Separate from its outcome on purpose. A selector returns `None` when it
    /// cannot prune anything, so `row_groups_read == file_row_groups` reads the
    /// same whether the selector ran and found nothing or was never installed.
    /// Only this counter separates them.
    pub row_group_selector_calls: AtomicU64,
    /// Times a selector WAS installed by the caller but a gate refused to pass it
    /// down — either the merge-safety gate or a value-reinterpreting logical-type
    /// repair on the file.
    ///
    /// Without this a gate silently defeats the counter above: a suppressed
    /// selector is a third state that also reads zero calls.
    ///
    /// Counted regardless of cause, so it stays a faithful answer to "was one
    /// installed but not passed down"; [`Self::pushdown_suppressed_by_repair`]
    /// says which cause. Read them together:
    ///   calls > 0                   the selector ran
    ///   calls == 0, suppressed > 0  a gate refused it; by_repair == 0 means the
    ///                               merge-safety gate (the read merges, and the
    ///                               predicate is not primary-key-safe),
    ///                               by_repair > 0 means a repair conflict
    ///   calls == 0, suppressed == 0 no caller ever installed one
    pub row_group_selector_suppressed: AtomicU64,
    /// Base files where a pushed predicate read a column THIS file mislabels, so
    /// every pushdown mechanism was withdrawn for it.
    ///
    /// Counted once per such file whether or not a selector was installed, so
    /// unlike [`Self::row_group_selector_suppressed`] it also covers the
    /// row-filter side.
    ///
    /// Non-zero is expected on a table with legacy `parquet-mr` base files and a
    /// predicate over a tz-aware millis column: those files fell back to the
    /// post-scan filter, they did not lose rows. Rising on a table that should be
    /// all-micros is the signal worth chasing.
    pub pushdown_suppressed_by_repair: AtomicU64,
    /// Rows of the row groups read that the page selector ruled out, so the
    /// pages holding only them were never fetched. Zero when no page selector
    /// ran or it kept every row.
    pub rows_skipped_by_page_index: AtomicU64,
    /// Rows the file contains, from parquet metadata.
    pub file_rows: AtomicU64,
    /// Rows the stream actually yielded, after any row filter. `file_rows -
    /// rows_out` is what filtering removed; `bytes_read` says what it cost to
    /// remove it.
    pub rows_out: AtomicU64,
}

impl ReadVolume {
    /// One completed fetch: its bytes, and the round trip that carried them.
    pub(crate) fn add_bytes(&self, n: u64) {
        self.bytes_read.fetch_add(n, Ordering::Relaxed);
        self.io_calls.fetch_add(1, Ordering::Relaxed);
    }

    /// What the file holds, read off the footer the reader has already fetched.
    pub(crate) fn record_file_shape(&self, row_groups: u64, rows: u64) {
        self.file_row_groups
            .fetch_add(row_groups, Ordering::Relaxed);
        self.file_rows.fetch_add(rows, Ordering::Relaxed);
    }

    pub(crate) fn add_row_groups_read(&self, n: u64) {
        self.row_groups_read.fetch_add(n, Ordering::Relaxed);
    }

    /// The selector ran. Counted whether or not it managed to prune.
    pub(crate) fn record_selector_call(&self) {
        self.row_group_selector_calls
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A caller installed a selector and the safety gate declined to pass it on.
    pub(crate) fn record_selector_suppressed(&self) {
        self.row_group_selector_suppressed
            .fetch_add(1, Ordering::Relaxed);
    }

    /// This base file mislabels a column the pushed predicate reads, so every
    /// pushdown mechanism was withdrawn for it. Counted separately from
    /// `record_selector_suppressed` because it fires with no selector installed
    /// too, and because the two causes must stay distinguishable.
    pub(crate) fn record_pushdown_suppressed_by_repair(&self) {
        self.pushdown_suppressed_by_repair
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn add_rows_skipped_by_page_index(&self, n: u64) {
        self.rows_skipped_by_page_index
            .fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn add_rows_out(&self, n: u64) {
        self.rows_out.fetch_add(n, Ordering::Relaxed);
    }
}

/// The size from which [`Storage::put_file`] uploads a file in parts. Below
/// it the two extra requests of a multipart upload, to start and to complete
/// it, cost more than the parts save.
const MULTIPART_PUT_MIN_SIZE: usize = 32 * 1024 * 1024;

/// The part size of a multipart [`Storage::put_file`], above the 5 MiB
/// minimum object stores accept.
const MULTIPART_PUT_PART_SIZE: usize = 8 * 1024 * 1024;

/// How many parts of one file [`Storage::put_file`] uploads at once.
const MULTIPART_PUT_CONCURRENCY: usize = 16;

/// The parts every [`Storage::put_file`] of the process has in flight at
/// once, however many files are uploading: four files' worth.
static MULTIPART_PARTS_IN_FLIGHT: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(4 * MULTIPART_PUT_CONCURRENCY);

/// The largest file [`Storage::put_file`] sends in one request when a store
/// refuses a multipart upload: the smallest single-request limit of the
/// supported stores, Azure's 5000 MiB.
const SINGLE_PUT_MAX_SIZE: u64 = 5000 * 1024 * 1024;

/// A multipart upload that is aborted unless it completes, since a store keeps
/// the parts of an upload that is neither completed nor aborted. The future
/// driving it can be dropped at any await, so dropping it unfinished spawns the
/// abort on the runtime.
struct PendingUpload(Option<Box<dyn MultipartUpload>>);

impl PendingUpload {
    /// Upload `bytes` in parts and complete the upload, or abort it when a part
    /// or the completion fails.
    async fn upload_in_parts(mut self, bytes: Bytes) -> object_store::Result<()> {
        use futures::StreamExt;

        let Some(upload) = self.0.as_mut() else {
            // Only `drop` takes the upload out.
            unreachable!("a pending upload holds its upload until dropped")
        };
        // Parts are numbered in the order they are handed over, and share the
        // file's buffer.
        let parts: Vec<_> = (0..bytes.len())
            .step_by(MULTIPART_PUT_PART_SIZE)
            .map(|start| {
                let end = (start + MULTIPART_PUT_PART_SIZE).min(bytes.len());
                let part = upload.put_part(PutPayload::from(bytes.slice(start..end)));
                async move {
                    let _in_flight = MULTIPART_PARTS_IN_FLIGHT.acquire().await;
                    part.await
                }
            })
            .collect();
        // Every part is awaited before a failure is reported, so none is
        // still in flight when the upload is aborted.
        let uploaded: Vec<object_store::Result<()>> = futures::stream::iter(parts)
            .buffer_unordered(MULTIPART_PUT_CONCURRENCY)
            .collect()
            .await;
        let completed = match uploaded.into_iter().find_map(|part| part.err()) {
            Some(error) => Err(error),
            None => upload.complete().await.map(|_| ()),
        };
        if completed.is_err() {
            // Best effort, as on drop.
            let _ = upload.abort().await;
        }
        self.0 = None;
        completed
    }
}

impl Drop for PendingUpload {
    fn drop(&mut self) {
        if let Some(mut upload) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                let _ = upload.abort().await;
            });
        }
    }
}

#[cfg(test)]
thread_local! {
    static OBJECT_STORES_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn object_stores_built() -> usize {
    OBJECT_STORES_BUILT.with(|n| n.get())
}

impl Storage {
    pub const CLOUD_STORAGE_PREFIXES: [&'static str; 3] = ["AWS_", "AZURE_", "GOOGLE_"];

    pub fn new(
        options: Arc<HashMap<String, String>>,
        hudi_configs: Arc<HudiConfigs>,
    ) -> Result<Arc<Storage>> {
        let base_url = Self::base_url_of(&hudi_configs)?;
        let object_store = Self::build_object_store(&base_url, &options)?;
        Ok(Self::from_parts(
            base_url,
            object_store,
            false,
            options,
            hudi_configs,
        ))
    }

    /// A `Storage` for `hudi_configs`' base path and `options` that reuses this
    /// one's object store when [`Self::new`] would build the same store.
    ///
    /// The store holds the resolved credentials and the connection pool, so
    /// deriving every `Storage` of a table from one builds them once per table.
    /// It is reused when the base path has the same store root and either the
    /// store was injected or `options` are equal; otherwise a new store is built
    /// from `options`.
    pub(crate) fn derive(
        &self,
        options: Arc<HashMap<String, String>>,
        hudi_configs: Arc<HudiConfigs>,
    ) -> Result<Arc<Storage>> {
        let base_url = Self::base_url_of(&hudi_configs)?;
        let same_store = if self.object_store_injected {
            injected_store_root(&self.base_url) == injected_store_root(&base_url)
        } else {
            self.options == options
                && store_root(&self.base_url)
                    .is_some_and(|root| store_root(&base_url) == Some(root))
        };
        let (object_store, injected) = if same_store {
            (self.object_store.clone(), self.object_store_injected)
        } else {
            (Self::build_object_store(&base_url, &options)?, false)
        };
        Ok(Self::from_parts(
            base_url,
            object_store,
            injected,
            options,
            hudi_configs,
        ))
    }

    pub(crate) fn base_url_of(hudi_configs: &HudiConfigs) -> Result<Url> {
        match hudi_configs
            .try_get(HudiTableConfig::BasePath)
            .map_err(|e| Creation(format!("{e}")))?
        {
            Some(v) => Ok(v.to_url()?),
            None => Err(Creation(format!(
                "{} is required.",
                HudiTableConfig::BasePath.as_ref()
            ))),
        }
    }

    fn build_object_store(
        base_url: &Url,
        options: &HashMap<String, String>,
    ) -> Result<Arc<dyn ObjectStore>> {
        #[cfg(test)]
        OBJECT_STORES_BUILT.with(|n| n.set(n.get() + 1));
        match parse_url_opts(base_url, options) {
            Ok((object_store, _)) => {
                let object_store: Arc<dyn ObjectStore> = Arc::from(object_store);
                #[cfg(test)]
                let object_store = recording::wrap_if_recording(object_store);
                Ok(object_store)
            }
            Err(e) => Err(Creation(format!("Failed to create storage: {e}"))),
        }
    }

    fn from_parts(
        base_url: Url,
        object_store: Arc<dyn ObjectStore>,
        object_store_injected: bool,
        options: Arc<HashMap<String, String>>,
        hudi_configs: Arc<HudiConfigs>,
    ) -> Arc<Storage> {
        Arc::new(Storage {
            base_url: Arc::new(base_url),
            object_store,
            options,
            hudi_configs,
            read_volume: Arc::new(ReadVolume::default()),
            object_store_injected,
        })
    }

    /// Clone of this `Storage`'s read-volume counters, for a consumer that
    /// outlives the read and reports them once the stream has drained.
    pub fn read_volume(&self) -> Arc<ReadVolume> {
        self.read_volume.clone()
    }

    /// Build storage over a caller-supplied object store, which [`Self::derive`]
    /// then reuses for every base path under the same store root.
    ///
    /// Tests use it to wrap the real store and observe the requests a reader
    /// makes. Note that a wrapper takes the trait's default `get_ranges`, which
    /// coalesces, where `LocalFileSystem` overrides it and does not: the counts a
    /// test sees are therefore the ones an object store would serve, not the ones
    /// the local filesystem would.
    pub(crate) fn new_with_object_store(
        base_url: Url,
        object_store: Arc<dyn ObjectStore>,
        hudi_configs: Arc<HudiConfigs>,
    ) -> Arc<Storage> {
        Self::from_parts(
            base_url,
            object_store,
            true,
            Arc::new(HashMap::new()),
            hudi_configs,
        )
    }

    #[cfg(test)]
    pub fn new_with_base_url(base_url: Url) -> Result<Arc<Storage>> {
        let mut hudi_options = HashMap::new();
        hudi_options.insert(
            HudiTableConfig::BasePath.as_ref().to_string(),
            base_url.as_str().to_string(),
        );
        Self::new(
            Arc::new(HashMap::new()),
            Arc::new(HudiConfigs::new(hudi_options)),
        )
    }

    #[cfg(feature = "datafusion")]
    pub fn register_object_store(
        &self,
        runtime_env: Arc<datafusion::execution::runtime_env::RuntimeEnv>,
    ) {
        runtime_env.register_object_store(self.base_url.as_ref(), self.object_store.clone());
    }

    #[cfg(test)]
    /// Get basic file metadata (name, size) without loading the file content.
    async fn get_file_metadata_not_populated(&self, relative_path: &str) -> Result<FileMetadata> {
        let obj_url = join_url_segments(&self.base_url, &[relative_path])?;
        let obj_path = ObjPath::from_url_path(obj_url.path())?;
        let meta = self.object_store.head(&obj_path).await?;
        let name = meta.location.filename().ok_or_else(|| {
            InvalidPath(format!("Failed to get file name from: {:?}", meta.location))
        })?;
        Ok(FileMetadata::new(name.to_string(), meta.size))
    }

    pub async fn get_file_data(&self, relative_path: &str) -> Result<Bytes> {
        let (bytes, _) = self.get_file_data_and_last_modified(relative_path).await?;
        Ok(bytes)
    }

    /// The file's bytes and the store's last-modified time for them, from one
    /// GET.
    pub(crate) async fn get_file_data_and_last_modified(
        &self,
        relative_path: &str,
    ) -> Result<(Bytes, DateTime<Utc>)> {
        let obj_url = join_url_segments(&self.base_url, &[relative_path])?;
        let obj_path = ObjPath::from_url_path(obj_url.path())?;
        let result = self.object_store.get(&obj_path).await?;
        let last_modified = result.meta.last_modified;
        let bytes = result.bytes().await?;
        Ok((bytes, last_modified))
    }

    pub async fn get_file_data_from_absolute_path(&self, absolute_path: &str) -> Result<Bytes> {
        let obj_path = ObjPath::from_absolute_path(PathBuf::from(absolute_path))?;
        let result = self.object_store.get(&obj_path).await?;
        let bytes = result.bytes().await?;
        Ok(bytes)
    }

    /// Whether a large read is split into concurrent ranged parts. Not on the
    /// local filesystem: it has no per-connection throughput to spread a read
    /// over, its streamed body reads in small chunks that make a split read
    /// slower than one buffered range, and that body does not end early on a
    /// file truncated mid-read.
    pub(crate) fn splits_large_reads(&self) -> bool {
        self.base_url.scheme() != "file"
    }

    pub async fn get_storage_reader(&self, relative_path: &str) -> Result<StorageReader> {
        let obj_url = join_url_segments(&self.base_url, &[relative_path])?;
        let obj_path = ObjPath::from_url_path(obj_url.path())?;
        let obj_store = self.object_store.clone();
        let get_result = obj_store.get(&obj_path).await?;
        StorageReader::from_get_result(obj_store, get_result)
            .await
            .map_err(StorageError::ReaderError)
    }

    /// A reader that fetches bounded windows instead of the whole file.
    ///
    /// Only the object metadata is fetched here; no file bytes are read until
    /// the caller reads.
    pub async fn get_streaming_storage_reader(&self, relative_path: &str) -> Result<StorageReader> {
        let window_size =
            crate::storage::reader::stream_window_size(&self.hudi_configs).map_err(|e| {
                StorageError::ReaderError(std::io::Error::new(std::io::ErrorKind::InvalidInput, e))
            })?;
        let obj_url = join_url_segments(&self.base_url, &[relative_path])?;
        let obj_path = ObjPath::from_url_path(obj_url.path())?;
        let obj_store = self.object_store.clone();
        let obj_meta = obj_store.head(&obj_path).await?;
        Ok(
            StorageReader::new_streaming(obj_store, obj_meta, window_size)
                .with_split_reads(self.splits_large_reads()),
        )
    }

    /// [`Self::get_streaming_storage_reader`] for a caller that reads the file
    /// from its start, such as a log file's block walk.
    ///
    /// The first window is fetched here, by range, and the response also says
    /// how large the file is, which saves the size lookup the other open starts
    /// with. A missing file fails here as it would there. Any other refusal (an
    /// empty file has no byte 0), a response that is not the window asked for,
    /// or a reported size equal to the window, falls back to that lookup. A caller that starts elsewhere, such as
    /// an HFile's trailer, would pay for a window it does not read, and uses the
    /// other open.
    pub(crate) async fn get_streaming_storage_reader_from_start(
        &self,
        relative_path: &str,
    ) -> Result<StorageReader> {
        let obj_url = join_url_segments(&self.base_url, &[relative_path])?;
        let obj_path = ObjPath::from_url_path(obj_url.path())?;
        let obj_store = self.object_store.clone();
        let window_size =
            crate::storage::reader::stream_window_size(&self.hudi_configs).map_err(|e| {
                StorageError::ReaderError(std::io::Error::new(std::io::ErrorKind::InvalidInput, e))
            })?;
        let first = object_store::GetOptions {
            range: Some(object_store::GetRange::Bounded(0..window_size)),
            ..Default::default()
        };
        match obj_store.get_opts(&obj_path, first).await {
            Ok(result) => {
                // The window is trusted only when it is the start of the file
                // and the file's size came with it. A size equal to the window
                // is also what a store that reports the range's length as the
                // file's returns, so that size is looked up instead.
                let obj_meta = result.meta.clone();
                let expected = 0..window_size.min(obj_meta.size);
                if result.range == expected && obj_meta.size != window_size {
                    match result.bytes().await {
                        Ok(window) if window.len() as u64 == expected.end => {
                            return Ok(StorageReader::new_streaming_with_first_window(
                                obj_store,
                                obj_meta,
                                window_size,
                                window,
                            )
                            .with_split_reads(self.splits_large_reads()));
                        }
                        Ok(window) => log::debug!(
                            "'{relative_path}' returned {} bytes for its first window \
                             of {expected:?}; looking its size up instead",
                            window.len()
                        ),
                        Err(e) => log::debug!(
                            "reading the first window of '{relative_path}' failed ({e}); \
                             looking its size up instead"
                        ),
                    }
                } else {
                    log::debug!(
                        "'{relative_path}' answered {:?} of size {} for its first \
                         window of {expected:?}; looking its size up instead",
                        result.range,
                        obj_meta.size
                    );
                }
            }
            Err(e @ object_store::Error::NotFound { .. }) => return Err(e.into()),
            Err(e) => log::debug!(
                "fetching the first window of '{relative_path}' failed ({e}); \
                 looking its size up instead"
            ),
        }
        self.get_streaming_storage_reader(relative_path).await
    }

    pub async fn list_dirs(&self, subdir: Option<&str>) -> Result<Vec<String>> {
        let dir_paths = self.list_dirs_as_obj_paths(subdir).await?;
        let mut dirs = Vec::new();
        for dir in dir_paths {
            dirs.push(
                dir.filename()
                    .ok_or_else(|| InvalidPath(format!("Failed to get file name from: {dir:?}")))?
                    .to_string(),
            )
        }
        Ok(dirs)
    }

    async fn list_dirs_as_obj_paths(&self, subdir: Option<&str>) -> Result<Vec<ObjPath>> {
        let prefix_url = join_url_segments(&self.base_url, &[subdir.unwrap_or_default()])?;
        let prefix_path = ObjPath::from_url_path(prefix_url.path())?;
        let list_res = self
            .object_store
            .list_with_delimiter(Some(&prefix_path))
            .await?;
        Ok(list_res.common_prefixes)
    }

    /// The names of the directories and of the files under `subdir`, from one
    /// listing.
    pub(crate) async fn list_dir_and_file_names(
        &self,
        subdir: &str,
    ) -> Result<(Vec<String>, Vec<String>)> {
        let prefix_url = join_url_segments(&self.base_url, &[subdir])?;
        let prefix_path = ObjPath::from_url_path(prefix_url.path())?;
        let listed = self
            .object_store
            .list_with_delimiter(Some(&prefix_path))
            .await?;
        let name = |path: &ObjPath| {
            path.filename()
                .map(str::to_string)
                .ok_or_else(|| InvalidPath(format!("Failed to get file name from: {path:?}")))
        };
        let dirs = listed
            .common_prefixes
            .iter()
            .map(name)
            .collect::<Result<_>>()?;
        let files = listed.objects.iter().map(|object| name(&object.location));
        Ok((dirs, files.collect::<Result<_>>()?))
    }

    pub async fn list_files(&self, subdir: Option<&str>) -> Result<Vec<FileMetadata>> {
        let (file_metadata, _) = self.list_files_with_latest_modified(subdir).await?;
        Ok(file_metadata)
    }

    /// [`Self::list_files`], with the store's latest last-modified time among
    /// the listed files, or `None` when none is listed.
    pub(crate) async fn list_files_with_latest_modified(
        &self,
        subdir: Option<&str>,
    ) -> Result<(Vec<FileMetadata>, Option<DateTime<Utc>>)> {
        let prefix_url = join_url_segments(&self.base_url, &[subdir.unwrap_or_default()])?;
        let prefix_path = ObjPath::from_url_path(prefix_url.path())?;
        let list_res = self
            .object_store
            .list_with_delimiter(Some(&prefix_path))
            .await?;
        let mut file_metadata = Vec::new();
        let mut latest_modified = None;
        for obj_meta in list_res.objects {
            let location = obj_meta.location;
            let name = location
                .filename()
                .ok_or_else(|| InvalidPath(format!("Failed to get file name from {location:?}")))?;

            if name.ends_with(".crc") {
                continue;
            }

            latest_modified = latest_modified.max(Some(obj_meta.last_modified));
            file_metadata.push(FileMetadata::new(name.to_string(), obj_meta.size));
        }
        Ok((file_metadata, latest_modified))
    }

    /// Recursively stream files below a table subdirectory.
    ///
    /// Each item is a table-relative object path. Cloud object stores paginate
    /// this stream internally, while local storage walks directory entries
    /// incrementally. Unlike [`Self::list_files`], this does not materialize a
    /// delimiter result containing every sibling prefix.
    pub(crate) fn list_relative_paths_stream(
        &self,
        subdir: Option<&str>,
    ) -> Result<BoxStream<'static, Result<String>>> {
        let prefix_url = join_url_segments(&self.base_url, &[subdir.unwrap_or_default()])?;
        let prefix_path = ObjPath::from_url_path(prefix_url.path())?;
        let base_path = ObjPath::from_url_path(self.base_url.path())?;
        let prefix = base_path.as_ref().trim_end_matches('/').to_string();

        Ok(self
            .object_store
            .list(Some(&prefix_path))
            .map(move |result| {
                let object = result?;
                let location = object.location.as_ref();
                let suffix = location.strip_prefix(&prefix).ok_or_else(|| {
                    InvalidPath(format!(
                        "Object path '{location}' is not below table prefix '{prefix}'"
                    ))
                })?;
                let relative_path = if prefix.is_empty() {
                    suffix
                } else {
                    suffix.strip_prefix('/').ok_or_else(|| {
                        InvalidPath(format!(
                            "Object path '{location}' is not below table prefix '{prefix}'"
                        ))
                    })?
                };
                if relative_path.is_empty() {
                    return Err(InvalidPath(format!(
                        "Object path '{location}' has no path below table prefix '{prefix}'"
                    )));
                }
                Ok(relative_path.to_string())
            })
            .boxed())
    }

    /// Resolve a relative path to an [`ObjPath`] under this storage's base URL.
    fn relative_obj_path(&self, relative_path: &str) -> Result<ObjPath> {
        let obj_url = join_url_segments(&self.base_url, &[relative_path])?;
        Ok(ObjPath::from_url_path(obj_url.path())?)
    }

    /// Write bytes to a path relative to the table base path.
    ///
    /// On a cloud store, a file of [`MULTIPART_PUT_MIN_SIZE`] or more is
    /// uploaded in parts of [`MULTIPART_PUT_PART_SIZE`], up to
    /// [`MULTIPART_PUT_CONCURRENCY`] at once: an object store takes one
    /// request's body at the rate of one connection, so a large file goes up
    /// several times faster in parts. A store that refuses a multipart upload,
    /// for want of support or of permission, at its start or at its parts,
    /// takes the file in one request. Either way the object appears whole or
    /// not at all.
    pub async fn put_file(&self, relative_path: &str, bytes: impl Into<Bytes>) -> Result<()> {
        let obj_path = self.relative_obj_path(relative_path)?;
        let bytes: Bytes = bytes.into();
        // A local file system stages a multipart upload in a file that a
        // failed completion leaves behind; one put cleans up after itself.
        if bytes.len() < MULTIPART_PUT_MIN_SIZE || self.base_url.scheme() == "file" {
            self.object_store
                .put(&obj_path, PutPayload::from(bytes))
                .await?;
            return Ok(());
        }
        // A writer allowed to create objects but not multipart uploads still
        // writes the file in one request. A GCS role without
        // `storage.multipartUploads.create` is refused at the start; Azure
        // starts an upload without a request, so a SAS that may put a blob
        // but not a block is refused at the parts, and the upload is aborted
        // before the put.
        let refused = match self.object_store.put_multipart(&obj_path).await {
            Ok(upload) => match PendingUpload(Some(upload))
                .upload_in_parts(bytes.clone())
                .await
            {
                Err(error @ object_store::Error::PermissionDenied { .. }) => error,
                uploaded => return Ok(uploaded?),
            },
            Err(
                error @ (object_store::Error::NotImplemented { .. }
                | object_store::Error::NotSupported { .. }
                | object_store::Error::PermissionDenied { .. }),
            ) => error,
            Err(error) => return Err(error.into()),
        };
        if bytes.len() as u64 > SINGLE_PUT_MAX_SIZE {
            return Err(refused.into());
        }
        self.object_store
            .put(&obj_path, PutPayload::from(bytes))
            .await?;
        Ok(())
    }

    /// Write a file only if nothing exists at the path (`PutMode::Create`).
    ///
    /// Timeline files must never silently replace one another: two writers
    /// minting the same instant otherwise clobber each other's commit with no
    /// error. An existing object surfaces as
    /// [`StorageError::AlreadyExists`](error::StorageError) so callers can
    /// report the conflict.
    pub async fn put_file_if_absent(
        &self,
        relative_path: &str,
        bytes: impl Into<Bytes>,
    ) -> Result<()> {
        let obj_path = self.relative_obj_path(relative_path)?;
        let options = PutOptions::from(PutMode::Create);
        match self
            .object_store
            .put_opts(&obj_path, PutPayload::from(bytes.into()), options)
            .await
        {
            Ok(_) => Ok(()),
            Err(object_store::Error::AlreadyExists { path, source }) => {
                Err(error::StorageError::AlreadyExists(path, source))
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Delete a file at a path relative to the table base path.
    ///
    /// Missing objects are treated as success (idempotent cleanup).
    pub async fn delete_file(&self, relative_path: &str) -> Result<()> {
        let obj_path = self.relative_obj_path(relative_path)?;
        match self.object_store.delete(&obj_path).await {
            Ok(()) => Ok(()),
            Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }

    /// Delete files at paths relative to the table base path, as the store's
    /// bulk delete where it has one (S3, Azure), in one stream.
    ///
    /// Every path is attempted whatever another one does. Returns the first
    /// failure. A missing object counts as deleted, except on S3: its
    /// `DeleteObjects` reports a missing key as deleted, so a not-found error
    /// there means the request as a whole failed (a missing bucket, or an
    /// endpoint without bulk delete) and deleted nothing, even for one key. The
    /// other stores delete one object at a time, or report a failed batch as
    /// another error, so their not-found names an object that is already gone.
    pub(crate) async fn delete_files(&self, relative_paths: Vec<String>) -> Result<()> {
        let mut first_error = None;
        let mut locations = Vec::with_capacity(relative_paths.len());
        // `s3://`, `s3a://` and the HTTPS URLs object_store routes to S3.
        let s3 = matches!(
            ObjectStoreScheme::parse(&self.base_url),
            Ok((ObjectStoreScheme::AmazonS3, _))
        );
        for relative_path in &relative_paths {
            match self.relative_obj_path(relative_path) {
                Ok(location) => locations.push(Ok(location)),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        if !locations.is_empty() {
            let mut deleted = self
                .object_store
                .delete_stream(futures::stream::iter(locations).boxed());
            while let Some(result) = deleted.next().await {
                match result {
                    Ok(_) => {}
                    Err(object_store::Error::NotFound { .. }) if !s3 => {}
                    Err(error) => {
                        first_error.get_or_insert(error.into());
                    }
                }
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// Delete every object under the directory at a path relative to the
    /// table base path, as Java's recursive `deleteDirectory` does. A missing
    /// directory counts as deleted. On a local file system the emptied
    /// directories go too, since an object store's directories exist only
    /// through the objects under them.
    pub(crate) async fn delete_dir(&self, relative_path: &str) -> Result<()> {
        let prefix = self.relative_obj_path(relative_path)?;
        let locations: Vec<ObjPath> = self
            .object_store
            .list(Some(&prefix))
            .map(|meta| meta.map(|meta| meta.location))
            .filter_map(|location| async move {
                match location {
                    Err(object_store::Error::NotFound { .. }) => None,
                    other => Some(other),
                }
            })
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<std::result::Result<_, _>>()?;
        let dir = relative_path.trim_end_matches('/');
        let relative: Vec<String> = locations
            .iter()
            .filter_map(|location| location.prefix_match(&prefix))
            .map(|parts| {
                let rest: Vec<String> = parts.map(|part| part.as_ref().to_string()).collect();
                format!("{dir}/{}", rest.join("/"))
            })
            .collect();
        self.delete_files(relative).await?;
        if self.base_url.scheme() == "file"
            && let Ok(dir) = join_url_segments(&self.base_url, &[relative_path])?.to_file_path()
        {
            match tokio::fs::remove_dir_all(&dir).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Return true if an object exists at the relative path.
    pub async fn exists(&self, relative_path: &str) -> Result<bool> {
        let obj_path = self.relative_obj_path(relative_path)?;
        match self.object_store.head(&obj_path).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    /// The store's last-modified time of the object at the relative path, or
    /// `None` when there is no object.
    pub(crate) async fn last_modified(&self, relative_path: &str) -> Result<Option<DateTime<Utc>>> {
        let obj_path = self.relative_obj_path(relative_path)?;
        match self.object_store.head(&obj_path).await {
            Ok(meta) => Ok(Some(meta.last_modified)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Rename/move an object from `from_relative` to `to_relative`.
    pub async fn rename(&self, from_relative: &str, to_relative: &str) -> Result<()> {
        let from_path = self.relative_obj_path(from_relative)?;
        let to_path = self.relative_obj_path(to_relative)?;
        self.object_store.rename(&from_path, &to_path).await?;
        Ok(())
    }
}

/// The key [`Storage::derive`] compares to decide whether two base URLs may
/// share an object store: scheme and authority, plus the first path segment
/// when `object_store` takes the bucket or container from the path. Two URLs
/// with equal keys get the same store from `parse_url_opts` given the same
/// options. `None` when `object_store` does not recognize the URL, which never
/// shares.
fn store_root(url: &Url) -> Option<String> {
    let (_, store_path) = ObjectStoreScheme::parse(url).ok()?;
    let full_path = ObjPath::from_url_path(url.path()).ok()?;
    let authority = &url[..Position::BeforePath];
    if store_path == full_path {
        return Some(authority.to_string());
    }
    let bucket = full_path.parts().next()?;
    Some(format!("{authority}/{}", bucket.as_ref()))
}

/// [`store_root`] for a `Storage` over an injected store, falling back to the
/// scheme and authority for a URL `object_store` does not recognise: the caller
/// chose the scheme, and nothing is built from it.
fn injected_store_root(url: &Url) -> String {
    store_root(url).unwrap_or_else(|| url[..Position::BeforePath].to_string())
}

/// Get relative paths of leaf directories under a given directory.
///
/// **Example**
/// - /usr/hudi/table_name
/// - /usr/hudi/table_name/.hoodie
/// - /usr/hudi/table_name/dt=2024/month=01/day=01
/// - /usr/hudi/table_name/dt=2025/month=02
///
/// the result is \[".hoodie", "dt=2024/mont=01/day=01", "dt=2025/month=02"\]
#[async_recursion]
pub async fn get_leaf_dirs(storage: &Storage, subdir: Option<&str>) -> Result<Vec<String>> {
    let mut leaf_dirs = Vec::new();
    let child_dirs = storage.list_dirs(subdir).await?;
    if child_dirs.is_empty() {
        leaf_dirs.push(subdir.unwrap_or_default().to_owned());
    } else {
        for child_dir in child_dirs {
            let next_subdir = join_path_segments(subdir.unwrap_or_default(), &child_dir);
            let curr_leaf_dir = get_leaf_dirs(storage, Some(&next_subdir)).await?;
            leaf_dirs.extend(curr_leaf_dir);
        }
    }
    Ok(leaf_dirs)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashSet;
    use std::fs::canonicalize;
    use std::path::Path;

    /// A missing file counts as deleted, but on S3 a batch answered as not
    /// found as a whole deleted nothing and fails, also for one key, since S3
    /// reports a missing key as deleted.
    #[tokio::test]
    async fn delete_files_fails_when_the_whole_batch_is_not_found() {
        let names = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        for s3_url in [
            "s3://bucket/table/",
            "https://bucket.s3.us-west-2.amazonaws.com/table/",
        ] {
            let s3_url = Url::parse(s3_url).unwrap();
            let memory: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
            for name in ["a", "b"] {
                memory
                    .put(
                        &ObjPath::from(format!("table/{name}")),
                        b"x".to_vec().into(),
                    )
                    .await
                    .unwrap();
            }
            let s3 = Storage::new_with_object_store(
                s3_url.clone(),
                Arc::new(crate::storage::fault::BatchNotFound(memory.clone())),
                Arc::new(HudiConfigs::new([(
                    HudiTableConfig::BasePath.as_ref(),
                    s3_url.as_str(),
                )])),
            );
            for batch in [names(&["a", "b"]), names(&["a"])] {
                let error = s3.delete_files(batch).await.unwrap_err();
                assert!(error.to_string().contains("not found"), "{s3_url}: {error}");
            }
            for name in ["a", "b"] {
                assert!(
                    memory
                        .head(&ObjPath::from(format!("table/{name}")))
                        .await
                        .is_ok(),
                    "{s3_url}"
                );
            }
        }

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), b"x").unwrap();
        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let local = Storage::new_with_object_store(
            base_url.clone(),
            Arc::new(object_store::local::LocalFileSystem::new()),
            Arc::new(HudiConfigs::new([(
                HudiTableConfig::BasePath.as_ref(),
                base_url.as_str(),
            )])),
        );
        local.delete_files(names(&["a", "missing"])).await.unwrap();
        assert!(!dir.path().join("a").exists());
    }

    /// Opening a file from its start costs one ranged GET and no HEAD, and the
    /// reader then holds the file's whole size and bytes; an empty file falls
    /// back to the size lookup, and a missing one fails without it.
    #[tokio::test]
    async fn opening_a_file_from_its_start_reads_its_first_window_for_its_size() {
        use crate::storage::counting::CountingObjectStore;

        let dir = tempfile::tempdir().unwrap();
        let content: Vec<u8> = (0..200u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(dir.path().join("log"), &content).unwrap();
        std::fs::write(dir.path().join("empty"), b"").unwrap();
        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let open = |window: &str| {
            let configs = Arc::new(HudiConfigs::new([
                (HudiTableConfig::BasePath.as_ref(), base_url.as_str()),
                (crate::storage::reader::CONFIG_DFS_BUFFER_MAX_SIZE, window),
            ]));
            let (store, counts) =
                CountingObjectStore::new(Arc::new(object_store::local::LocalFileSystem::new()));
            (
                Storage::new_with_object_store(base_url.clone(), store, configs),
                counts,
            )
        };

        // A window larger than the file, then one smaller, which refills.
        for window in ["4096", "64"] {
            let (storage, counts) = open(window);
            let mut reader = storage
                .get_streaming_storage_reader_from_start("log")
                .await
                .unwrap();
            assert_eq!((counts.gets(), counts.heads()), (1, 0), "window {window}");
            assert_eq!(reader.file_len(), content.len() as u64, "window {window}");
            let read = reader.read_bytes(content.len() as u64).await.unwrap();
            assert_eq!(read.as_ref(), content.as_slice(), "window {window}");
        }

        // A store that reports the range's length as the file's size: the
        // reader looks the size up rather than stop at the first window.
        let (store, counts) =
            CountingObjectStore::new(Arc::new(object_store::local::LocalFileSystem::new()));
        store.report_range_len_as_size();
        let configs = Arc::new(HudiConfigs::new([
            (HudiTableConfig::BasePath.as_ref(), base_url.as_str()),
            (crate::storage::reader::CONFIG_DFS_BUFFER_MAX_SIZE, "64"),
        ]));
        let storage = Storage::new_with_object_store(base_url.clone(), store, configs);
        let mut reader = storage
            .get_streaming_storage_reader_from_start("log")
            .await
            .unwrap();
        assert_eq!(reader.file_len(), content.len() as u64);
        assert_eq!(counts.heads(), 1);
        let read = reader.read_bytes(content.len() as u64).await.unwrap();
        assert_eq!(read.as_ref(), content.as_slice());

        let (storage, counts) = open("4096");
        let reader = storage
            .get_streaming_storage_reader_from_start("empty")
            .await
            .unwrap();
        assert_eq!(reader.file_len(), 0);
        assert_eq!(
            (counts.gets(), counts.heads()),
            (1, 1),
            "an empty file has no first byte to range over, so its size is looked up"
        );

        let (storage, counts) = open("4096");
        let missing = storage
            .get_streaming_storage_reader_from_start("missing")
            .await
            .expect_err("a missing file fails to open");
        assert!(
            matches!(
                missing,
                StorageError::ObjectStoreError(object_store::Error::NotFound { .. })
            ),
            "got {missing:?}"
        );
        assert_eq!(
            (counts.gets(), counts.heads()),
            (1, 0),
            "a missing file fails on the first request"
        );
    }

    #[test]
    fn test_storage_new_error_no_base_path() {
        let options = Arc::new(HashMap::new());
        let hudi_configs = Arc::new(HudiConfigs::empty());
        let result = Storage::new(options, hudi_configs);

        assert!(
            result.is_err(),
            "Should return error when no base path is provided."
        );
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Failed to create storage")
        );
    }

    #[test]
    fn test_storage_new_error_invalid_url() {
        let options = Arc::new(HashMap::new());
        let hudi_configs = Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath,
            "http://invalid_url",
        )]));
        let result = Storage::new(options, hudi_configs);

        assert!(
            result.is_err(),
            "Should return error when no base path is invalid."
        );
        assert!(matches!(result.unwrap_err(), Creation(_)));
    }

    fn configs_at(base_path: &str) -> Arc<HudiConfigs> {
        Arc::new(HudiConfigs::new([(HudiTableConfig::BasePath, base_path)]))
    }

    fn options(pairs: &[(&str, &str)]) -> Arc<HashMap<String, String>> {
        Arc::new(
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        )
    }

    #[test]
    fn derive_shares_the_store_under_the_same_root_and_options() {
        let opts = options(&[("aws_region", "us-west-2")]);
        let table = Storage::new(opts.clone(), configs_at("s3://bucket-a/warehouse/t1")).unwrap();
        let before = object_stores_built();

        let same_path = table
            .derive(opts.clone(), configs_at("s3://bucket-a/warehouse/t1"))
            .unwrap();
        let metadata_table = table
            .derive(
                options(&[("aws_region", "us-west-2")]),
                configs_at("s3://bucket-a/warehouse/t1/.hoodie/metadata"),
            )
            .unwrap();

        assert!(Arc::ptr_eq(&table.object_store, &same_path.object_store));
        assert!(Arc::ptr_eq(
            &table.object_store,
            &metadata_table.object_store
        ));
        assert_eq!(object_stores_built(), before, "no store is built to share");
        assert_eq!(
            metadata_table.base_url.as_str(),
            "s3://bucket-a/warehouse/t1/.hoodie/metadata",
            "the derived storage keeps its own base path"
        );
    }

    #[test]
    fn derive_builds_a_new_store_for_another_bucket_or_options() {
        let opts = options(&[("aws_region", "us-west-2")]);
        let table = Storage::new(opts.clone(), configs_at("s3://bucket-a/t1")).unwrap();

        let other_bucket = table
            .derive(opts.clone(), configs_at("s3://bucket-b/t1"))
            .unwrap();
        let other_options = table
            .derive(
                options(&[("aws_region", "eu-west-1")]),
                configs_at("s3://bucket-a/t1"),
            )
            .unwrap();
        let other_scheme = table
            .derive(opts.clone(), configs_at("gs://bucket-a/t1"))
            .unwrap();

        for derived in [&other_bucket, &other_options, &other_scheme] {
            assert!(
                !Arc::ptr_eq(&table.object_store, &derived.object_store),
                "{} must not share the store of {}",
                derived.base_url,
                table.base_url
            );
        }
    }

    #[test]
    fn derive_reuses_an_injected_store_under_the_same_root_whatever_the_options() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let table = Storage::new_with_object_store(
            Url::parse("s3://bucket-a/warehouse/t1").unwrap(),
            store.clone(),
            configs_at("s3://bucket-a/warehouse/t1"),
        );
        let before = object_stores_built();

        let metadata_table = table
            .derive(
                options(&[("aws_region", "us-west-2")]),
                configs_at("s3://bucket-a/warehouse/t1/.hoodie/metadata"),
            )
            .unwrap();
        let from_metadata_table = metadata_table
            .derive(
                options(&[("aws_region", "eu-west-1")]),
                configs_at("s3://bucket-a/warehouse/t1/.hoodie/metadata"),
            )
            .unwrap();
        assert!(Arc::ptr_eq(&store, &metadata_table.object_store));
        assert!(
            Arc::ptr_eq(&store, &from_metadata_table.object_store),
            "a storage derived from a reused injected store reuses it too"
        );
        assert_eq!(object_stores_built(), before);

        let other_bucket = table
            .derive(
                options(&[("aws_region", "us-west-2")]),
                configs_at("s3://bucket-b/t1"),
            )
            .unwrap();
        assert!(!Arc::ptr_eq(&store, &other_bucket.object_store));
        assert!(!other_bucket.object_store_injected);
        assert_eq!(object_stores_built(), before + 1);
    }

    #[tokio::test]
    async fn derive_reads_through_the_shared_store_at_its_own_base_path() {
        let root = canonicalize(Path::new("tests/data")).unwrap();
        let table = Storage::new_with_base_url(Url::from_directory_path(&root).unwrap()).unwrap();
        let sub_dir = root.join("timeline/commits_stub");
        let derived = table
            .derive(
                table.options.clone(),
                configs_at(Url::from_directory_path(&sub_dir).unwrap().as_str()),
            )
            .unwrap();
        assert!(Arc::ptr_eq(&table.object_store, &derived.object_store));

        let via_derived: HashSet<String> =
            derived.list_dirs(None).await.unwrap().into_iter().collect();
        let via_root: HashSet<String> = table
            .list_dirs(Some("timeline/commits_stub"))
            .await
            .unwrap()
            .into_iter()
            .collect();
        assert!(!via_derived.is_empty());
        assert_eq!(via_derived, via_root);
    }

    #[test]
    fn store_root_includes_a_bucket_carried_in_the_path() {
        let root = |s: &str| store_root(&Url::parse(s).unwrap());
        assert_eq!(root("s3://bucket/a/b").as_deref(), Some("s3://bucket"));
        assert_eq!(root("file:///tmp/a").as_deref(), Some("file://"));
        assert_eq!(
            root("https://acct.blob.core.windows.net/container/a/b").as_deref(),
            Some("https://acct.blob.core.windows.net/container")
        );
        assert_ne!(
            root("https://acct.blob.core.windows.net/c1/t"),
            root("https://acct.blob.core.windows.net/c2/t")
        );
        assert_eq!(root("unknown://host/a"), None);
    }

    /// A local file takes a single put at any size; a cloud store takes a
    /// file at the multipart threshold in parts, and a smaller one in a single
    /// put. Every file reads back whole.
    #[tokio::test]
    async fn put_file_uploads_a_large_cloud_file_in_parts() {
        use crate::storage::recording::{RequestKind, record_all_storage_requests};
        let recording = record_all_storage_requests(std::time::Duration::ZERO);
        let puts = || {
            recording
                .log
                .all_requests()
                .iter()
                .filter(|r| r.kind == RequestKind::Put)
                .count()
        };
        let small: Vec<u8> = (0..MULTIPART_PUT_MIN_SIZE - 1).map(|i| i as u8).collect();
        // Two and a half parts over the threshold, so the last part is short.
        let large: Vec<u8> = (0..MULTIPART_PUT_MIN_SIZE + MULTIPART_PUT_PART_SIZE / 2)
            .map(|i| (i % 251) as u8)
            .collect();

        let dir = tempfile::tempdir().unwrap();
        let local =
            Storage::new_with_base_url(Url::from_directory_path(dir.path()).unwrap()).unwrap();
        local.put_file("large.bin", large.clone()).await.unwrap();
        assert_eq!(puts(), 1, "a local file takes a single put");
        assert_eq!(local.get_file_data("large.bin").await.unwrap(), large);
        let names: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(names, ["large.bin"]);

        let cloud = Storage::new_with_object_store(
            Url::parse("s3://bucket/t").unwrap(),
            crate::storage::recording::wrap_if_recording(Arc::new(
                object_store::memory::InMemory::new(),
            )),
            configs_at("s3://bucket/t"),
        );
        cloud.put_file("small.bin", small.clone()).await.unwrap();
        assert_eq!(puts(), 2);
        assert_eq!(cloud.get_file_data("small.bin").await.unwrap(), small);
        cloud.put_file("large.bin", large.clone()).await.unwrap();
        assert_eq!(puts(), 2, "a multipart upload is not a single put");
        assert_eq!(cloud.get_file_data("large.bin").await.unwrap(), large);
    }

    fn faulted_cloud_storage(
        fault: crate::storage::fault::MultipartFault,
    ) -> (Arc<Storage>, Arc<crate::storage::fault::MultipartFaults>) {
        let store = crate::storage::fault::MultipartFaults::new(
            Arc::new(object_store::memory::InMemory::new()),
            fault,
        );
        let storage = Storage::new_with_object_store(
            Url::parse("gs://bucket/t").unwrap(),
            store.clone(),
            configs_at("gs://bucket/t"),
        );
        (storage, store)
    }

    fn multipart_sized_file() -> Vec<u8> {
        (0..MULTIPART_PUT_MIN_SIZE)
            .map(|i| (i % 251) as u8)
            .collect()
    }

    /// A writer that may create objects but not start a multipart upload
    /// still writes a large file, in one put.
    #[tokio::test]
    async fn put_file_takes_one_put_when_a_multipart_upload_is_refused() {
        use crate::storage::fault::MultipartFault;
        let (storage, _) = faulted_cloud_storage(MultipartFault::StartRefused);
        let file = multipart_sized_file();
        storage.put_file("large.bin", file.clone()).await.unwrap();
        assert_eq!(storage.get_file_data("large.bin").await.unwrap(), file);
    }

    /// A writer that may create objects but not stage parts still writes a
    /// large file, in one put after the refused upload is aborted.
    #[tokio::test]
    async fn put_file_takes_one_put_when_the_parts_are_refused() {
        use crate::storage::fault::MultipartFault;
        let (storage, store) = faulted_cloud_storage(MultipartFault::PartsRefused);
        let file = multipart_sized_file();
        storage.put_file("large.bin", file.clone()).await.unwrap();
        assert_eq!(store.aborts(), 1);
        assert_eq!(storage.get_file_data("large.bin").await.unwrap(), file);
    }

    /// A multipart upload whose completion fails is aborted, and no object
    /// appears.
    #[tokio::test]
    async fn put_file_aborts_an_upload_whose_completion_fails() {
        use crate::storage::fault::MultipartFault;
        let (storage, store) = faulted_cloud_storage(MultipartFault::CompletionFails);
        let err = storage
            .put_file("large.bin", multipart_sized_file())
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("injected completion failure"),
            "{err}"
        );
        assert_eq!(store.aborts(), 1);
        assert!(storage.get_file_data("large.bin").await.is_err());
    }

    /// Dropping a write in the middle of a multipart upload aborts the
    /// upload on the runtime.
    #[tokio::test]
    async fn put_file_aborts_an_upload_whose_write_is_dropped() {
        use crate::storage::fault::MultipartFault;
        let (storage, store) = faulted_cloud_storage(MultipartFault::PartsHang);
        let put = storage.put_file("large.bin", multipart_sized_file());
        let dropped = tokio::time::timeout(std::time::Duration::from_millis(50), put).await;
        assert!(dropped.is_err(), "the parts never finish");
        // The abort runs on its own task.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!(store.aborts(), 1);
    }

    #[tokio::test]
    async fn storage_list_dirs() {
        let base_url = Url::from_directory_path(
            canonicalize(Path::new("tests/data/timeline/commits_stub")).unwrap(),
        )
        .unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let first_level_dirs: HashSet<String> =
            storage.list_dirs(None).await.unwrap().into_iter().collect();
        assert_eq!(
            first_level_dirs,
            vec![".hoodie", "part1", "part2", "part3"]
                .into_iter()
                .map(String::from)
                .collect()
        );
        let second_level_dirs: Vec<String> = storage.list_dirs(Some("part2")).await.unwrap();
        assert_eq!(second_level_dirs, vec!["part22"]);
        let no_dirs = storage.list_dirs(Some("part1")).await.unwrap();
        assert!(no_dirs.is_empty());
    }

    #[tokio::test]
    async fn storage_list_dirs_as_paths() {
        let base_url = Url::from_directory_path(
            canonicalize(Path::new("tests/data/timeline/commits_stub")).unwrap(),
        )
        .unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let first_level_dirs: HashSet<ObjPath> = storage
            .list_dirs_as_obj_paths(None)
            .await
            .unwrap()
            .into_iter()
            .collect();
        let expected_paths: HashSet<ObjPath> = vec![".hoodie", "part1", "part2", "part3"]
            .into_iter()
            .map(|dir| {
                ObjPath::from_url_path(join_url_segments(&storage.base_url, &[dir]).unwrap().path())
                    .unwrap()
            })
            .collect();
        assert_eq!(first_level_dirs, expected_paths);
    }

    #[tokio::test]
    async fn storage_list_files() {
        let base_url = Url::from_directory_path(
            canonicalize(Path::new("tests/data/timeline/commits_stub")).unwrap(),
        )
        .unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let file_info_1: Vec<FileMetadata> = storage
            .list_files(None)
            .await
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(file_info_1, vec![FileMetadata::new("a.parquet", 0)]);
        let file_info_2: Vec<FileMetadata> = storage
            .list_files(Some("part1"))
            .await
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(file_info_2, vec![FileMetadata::new("b.parquet", 0)],);
        let file_info_3: Vec<FileMetadata> = storage
            .list_files(Some("part2/part22"))
            .await
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(file_info_3, vec![FileMetadata::new("c.parquet", 0)],);
    }

    #[tokio::test]
    async fn storage_list_files_excludes_crc_files() {
        let base_url = Url::from_directory_path(
            canonicalize(Path::new("tests/data/timeline/commits_stub")).unwrap(),
        )
        .unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();

        let files = storage.list_files(None).await.unwrap();

        assert!(!files.iter().any(|f| f.name.ends_with(".crc")));
        assert_eq!(files, vec![FileMetadata::new("a.parquet", 0)]);
    }

    #[tokio::test]
    async fn storage_streams_table_relative_paths_recursively() {
        use futures::TryStreamExt;

        let base_url = Url::from_directory_path(
            canonicalize(Path::new("tests/data/timeline/commits_stub")).unwrap(),
        )
        .unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let paths: HashSet<String> = storage
            .list_relative_paths_stream(None)
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert!(paths.contains("a.parquet"));
        assert!(paths.contains("part1/b.parquet"));
        assert!(paths.contains("part2/part22/c.parquet"));
        assert!(paths.contains("part3/part32/part33/d.parquet"));
        assert!(paths.iter().all(|path| !path.starts_with('/')));

        let subtree_paths: Vec<_> = storage
            .list_relative_paths_stream(Some("part2"))
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(subtree_paths, ["part2/part22/c.parquet"]);
    }

    #[tokio::test]
    async fn storage_recursive_stream_respects_non_empty_prefix_boundary() {
        use futures::TryStreamExt;

        let temp_dir = tempfile::tempdir().unwrap();
        let table_dir = temp_dir.path().join("table");
        let sibling_dir = temp_dir.path().join("table-sibling");
        std::fs::create_dir_all(table_dir.join("partition")).unwrap();
        std::fs::create_dir_all(&sibling_dir).unwrap();
        std::fs::write(table_dir.join("partition/inside.parquet"), []).unwrap();
        std::fs::write(sibling_dir.join("outside.parquet"), []).unwrap();

        let base_url = Url::from_directory_path(&table_dir).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let paths = storage
            .list_relative_paths_stream(None)
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        assert_eq!(paths, vec!["partition/inside.parquet"]);
    }

    #[tokio::test]
    async fn use_storage_to_get_leaf_dirs() {
        let base_url = Url::from_directory_path(
            canonicalize(Path::new("tests/data/timeline/commits_stub")).unwrap(),
        )
        .unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let leaf_dirs = get_leaf_dirs(&storage, None).await.unwrap();
        assert_eq!(
            leaf_dirs,
            vec![".hoodie", "part1", "part2/part22", "part3/part32/part33"]
        );
    }

    #[tokio::test]
    async fn use_storage_to_get_leaf_dirs_for_leaf_dir() {
        let base_url =
            Url::from_directory_path(canonicalize(Path::new("tests/data/leaf_dir")).unwrap())
                .unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let leaf_dirs = get_leaf_dirs(&storage, None).await.unwrap();
        assert_eq!(
            leaf_dirs,
            vec![""],
            "Listing a leaf dir should get the relative path to itself."
        );
    }

    #[tokio::test]
    async fn storage_get_file_info() {
        let base_url =
            Url::from_directory_path(canonicalize(Path::new("tests/data")).unwrap()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();
        let file_metadata = storage
            .get_file_metadata_not_populated("a.parquet")
            .await
            .unwrap();
        assert_eq!(file_metadata.name, "a.parquet");
        assert_eq!(file_metadata.size, 866);
    }

    #[tokio::test]
    async fn storage_put_exists_delete() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();

        assert!(!storage.exists("nested/file.txt").await.unwrap());
        storage
            .put_file("nested/file.txt", b"hello".as_slice())
            .await
            .unwrap();
        assert!(storage.exists("nested/file.txt").await.unwrap());
        let data = storage.get_file_data("nested/file.txt").await.unwrap();
        assert_eq!(data.as_ref(), b"hello");

        storage
            .rename("nested/file.txt", "nested/renamed.txt")
            .await
            .unwrap();
        assert!(!storage.exists("nested/file.txt").await.unwrap());
        assert!(storage.exists("nested/renamed.txt").await.unwrap());

        storage.delete_file("nested/renamed.txt").await.unwrap();
        assert!(!storage.exists("nested/renamed.txt").await.unwrap());
        // Idempotent delete of missing object
        storage.delete_file("nested/renamed.txt").await.unwrap();
    }

    /// Timeline files rely on create-if-absent: a second write to the same
    /// path must error rather than replace, and must leave the original
    /// contents untouched.
    #[tokio::test]
    async fn storage_put_file_if_absent_rejects_existing() {
        let dir = tempfile::tempdir().unwrap();
        let base_url = Url::from_directory_path(dir.path()).unwrap();
        let storage = Storage::new_with_base_url(base_url).unwrap();

        storage
            .put_file_if_absent("timeline/0001.commit", b"first".as_slice())
            .await
            .unwrap();

        let err = storage
            .put_file_if_absent("timeline/0001.commit", b"second".as_slice())
            .await
            .unwrap_err();
        assert!(
            matches!(err, error::StorageError::AlreadyExists(_, _)),
            "expected AlreadyExists, got: {err:?}"
        );

        let data = storage.get_file_data("timeline/0001.commit").await.unwrap();
        assert_eq!(data.as_ref(), b"first", "loser must not clobber the winner");
    }
}

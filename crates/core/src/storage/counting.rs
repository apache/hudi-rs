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

//! An object store that counts the requests made through it.
//!
//! Test-only. It exists so a test can assert which read strategy a reader took
//! by the requests it issued, rather than by the rows it returned: two
//! strategies over the same file return the same rows, so a row assertion
//! cannot tell them apart.

use std::fmt::{Display, Formatter};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// Request counts, shared with the store that increments them.
#[derive(Debug, Default)]
pub(crate) struct RequestCounts {
    /// Byte-range and whole-object reads.
    gets: AtomicUsize,
    /// Metadata-only lookups.
    heads: AtomicUsize,
    recursive_prefixes: Mutex<Vec<Option<Path>>>,
    delimiter_lists: AtomicUsize,
    /// Reads in flight now, and the most that ever were at once.
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
    /// Prefixes listed with a delimiter, in request order.
    listed_prefixes: Mutex<Vec<String>>,
    /// Listings, with or without a delimiter.
    lists: AtomicUsize,
    /// Whole-object and multipart writes.
    puts: AtomicUsize,
    /// Objects passed to a delete, one at a time or in a stream.
    deletes: AtomicUsize,
    /// Delete streams, each carrying one or more objects; a single-object
    /// delete reaches the store as a stream of one.
    delete_streams: AtomicUsize,
    /// Bytes returned by reads.
    bytes_read: AtomicUsize,
    /// Metadata lookups and reads per object, keyed by its path.
    by_path: std::sync::Mutex<std::collections::HashMap<String, (usize, usize)>>,
}

impl RequestCounts {
    pub(crate) fn gets(&self) -> usize {
        self.gets.load(Ordering::Relaxed)
    }

    /// Metadata lookups and reads made against the one object whose path ends
    /// with `suffix`, as `(heads, gets)`.
    pub(crate) fn requests_to(&self, suffix: &str) -> (usize, usize) {
        let by_path = self.by_path.lock().unwrap_or_else(|p| p.into_inner());
        by_path
            .iter()
            .filter(|(path, _)| path.ends_with(suffix))
            .fold((0, 0), |(h, g), (_, (ph, pg))| (h + ph, g + pg))
    }

    pub(crate) fn heads(&self) -> usize {
        self.heads.load(Ordering::Relaxed)
    }

    pub(crate) fn recursive_prefixes(&self) -> Vec<Option<Path>> {
        self.recursive_prefixes.lock().unwrap().clone()
    }

    pub(crate) fn delimiter_lists(&self) -> usize {
        self.delimiter_lists.load(Ordering::Relaxed)
    }

    /// The most reads (of either kind) that were in flight at once.
    pub(crate) fn max_in_flight(&self) -> usize {
        self.max_in_flight.load(Ordering::Relaxed)
    }

    pub(crate) fn listed_prefixes(&self) -> Vec<String> {
        self.listed_prefixes
            .lock()
            .map(|prefixes| prefixes.clone())
            .unwrap_or_default()
    }

    pub(crate) fn lists(&self) -> usize {
        self.lists.load(Ordering::Relaxed)
    }

    pub(crate) fn puts(&self) -> usize {
        self.puts.load(Ordering::Relaxed)
    }

    pub(crate) fn deletes(&self) -> usize {
        self.deletes.load(Ordering::Relaxed)
    }

    pub(crate) fn delete_streams(&self) -> usize {
        self.delete_streams.load(Ordering::Relaxed)
    }

    pub(crate) fn bytes_read(&self) -> usize {
        self.bytes_read.load(Ordering::Relaxed)
    }
}

/// Wraps a store and counts what passes through it.
#[derive(Debug)]
pub(crate) struct CountingObjectStore {
    inner: Arc<dyn ObjectStore>,
    counts: Arc<RequestCounts>,
    /// Reads of a path ending in the first part wait the second before they
    /// start, so a test can make one request finish after a later one.
    delays: std::sync::Mutex<Vec<(String, std::time::Duration)>>,
    /// Report a ranged read's length as the object's size, as a store that
    /// does not parse the response's total size would.
    range_len_as_size: AtomicBool,
}

impl CountingObjectStore {
    pub(crate) fn new(inner: Arc<dyn ObjectStore>) -> (Arc<Self>, Arc<RequestCounts>) {
        let counts = Arc::new(RequestCounts::default());
        (
            Arc::new(Self {
                inner,
                counts: counts.clone(),
                delays: std::sync::Mutex::new(Vec::new()),
                range_len_as_size: AtomicBool::new(false),
            }),
            counts,
        )
    }

    /// Storage at `base_url` over the local filesystem, with no configs, that
    /// counts its requests.
    pub(crate) fn local_storage(
        base_url: url::Url,
    ) -> (Arc<crate::storage::Storage>, Arc<RequestCounts>) {
        let (store, counts) = Self::new(Arc::new(object_store::local::LocalFileSystem::new()));
        let storage = crate::storage::Storage::new_with_object_store(
            base_url,
            store,
            Arc::new(crate::config::HudiConfigs::empty()),
        );
        (storage, counts)
    }

    /// Delay every read of a path ending in `suffix` by `delay`.
    pub(crate) fn delay_reads(&self, suffix: &str, delay: std::time::Duration) {
        self.delays
            .lock()
            .unwrap()
            .push((suffix.to_string(), delay));
    }

    /// From now on, report each ranged read's length as the object's size.
    pub(crate) fn report_range_len_as_size(&self) {
        self.range_len_as_size.store(true, Ordering::Relaxed);
    }
}

impl Display for CountingObjectStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingObjectStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for CountingObjectStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.counts.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.counts.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        // A metadata-only lookup reaches the store as a `get_opts` carrying
        // `head`, not as its own trait method, so the two request kinds are
        // told apart here.
        if options.head {
            self.counts.heads.fetch_add(1, Ordering::Relaxed);
        } else {
            self.counts.gets.fetch_add(1, Ordering::Relaxed);
        }
        let delay = self
            .delays
            .lock()
            .unwrap()
            .iter()
            .find(|(suffix, _)| location.as_ref().ends_with(suffix.as_str()))
            .map(|(_, d)| *d);
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        {
            let mut by_path = self
                .counts
                .by_path
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let entry = by_path.entry(location.to_string()).or_default();
            if options.head {
                entry.0 += 1;
            } else {
                entry.1 += 1;
            }
        }
        let head = options.head;
        let now = self.counts.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        self.counts.max_in_flight.fetch_max(now, Ordering::Relaxed);
        let result = self.inner.get_opts(location, options).await;
        self.counts.in_flight.fetch_sub(1, Ordering::Relaxed);
        let mut result = result?;
        if !head {
            let read = (result.range.end - result.range.start) as usize;
            self.counts.bytes_read.fetch_add(read, Ordering::Relaxed);
            if self.range_len_as_size.load(Ordering::Relaxed) {
                result.meta.size = read as u64;
            }
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.counts.delete_streams.fetch_add(1, Ordering::Relaxed);
        let counts = self.counts.clone();
        let locations = locations
            .inspect(move |_| {
                counts.deletes.fetch_add(1, Ordering::Relaxed);
            })
            .boxed();
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.counts
            .recursive_prefixes
            .lock()
            .unwrap()
            .push(prefix.cloned());
        self.counts.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.counts.delimiter_lists.fetch_add(1, Ordering::Relaxed);
        self.counts.lists.fetch_add(1, Ordering::Relaxed);
        if let Ok(mut prefixes) = self.counts.listed_prefixes.lock() {
            prefixes.push(prefix.map(Path::to_string).unwrap_or_default());
        }
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

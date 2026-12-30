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
//! Parquet implementation of [`BaseFileReader`].

use std::collections::BTreeSet;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryFutureExt, TryStreamExt};
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjPath;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, RowSelection, RowSelector,
};
use parquet::arrow::async_reader::{AsyncFileReader, MetadataFetch};
use parquet::arrow::{ParquetRecordBatchStreamBuilder, RowNumber, parquet_to_arrow_schema};
use parquet::file::metadata::{
    ColumnChunkMetaData, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};

use super::reader::{
    BaseFileReadOptions, BaseFileReader, BaseFileStream, ChooseReadOptions, FooterSchemas,
};
use crate::schema::parquet_list_norm::normalize_parquet_metadata;
use crate::statistics::StatisticsContainer;
use crate::storage::ReadVolume;
use crate::storage::error::{Result, StorageError};
use crate::storage::file_metadata::FileMetadata;
use crate::storage::reader::{MAX_PARTS_IN_FLIGHT, PART_SIZE, fill_range, split_range};
use crate::storage::util::join_url_segments;
use crate::storage::{PageSelector, Storage};
use crate::util::concurrency::AbortOnDrop;

fn to_parquet_err(e: object_store::Error) -> parquet::errors::ParquetError {
    parquet::errors::ParquetError::External(Box::new(e))
}

/// Whether a footer read failed because the file does not exist.
fn is_not_found(e: &StorageError) -> bool {
    matches!(
        e,
        StorageError::ParquetError(parquet::errors::ParquetError::External(inner))
            if matches!(
                inner.downcast_ref::<object_store::Error>(),
                Some(object_store::Error::NotFound { .. })
            )
    )
}

/// Footer fetch that does not touch [`ReadVolume`].
///
/// Column-chunk counters intentionally exclude the footer: they measure what a
/// data read costs, and footer bytes are not part of that cost.
struct UncountedStoreFetch<'a> {
    store: &'a Arc<dyn ObjectStore>,
    path: &'a ObjPath,
}

impl MetadataFetch for UncountedStoreFetch<'_> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.store
            .get_range(self.path, range)
            .map_err(to_parquet_err)
            .boxed()
    }
}

/// [`AsyncFileReader`] over `object_store`, with legacy-list metadata
/// normalization folded in.
///
/// Range I/O goes straight to `get_range` / `get_ranges`; the footer is loaded
/// with the known file size and normalized. Nothing here is counted:
/// [`CountingReader`] wraps the reads above the split.
#[derive(Clone)]
pub(crate) struct ObjectStoreReader {
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
    file_size: u64,
    footer_size_hint: Option<usize>,
}

impl ObjectStoreReader {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, path: ObjPath, file_size: u64) -> Self {
        Self {
            store,
            path,
            file_size,
            footer_size_hint: None,
        }
    }

    /// Fetch the last `hint` bytes for the footer in one request rather than
    /// reading its length first.
    pub(crate) fn with_footer_size_hint(mut self, hint: usize) -> Self {
        self.footer_size_hint = Some(hint);
        self
    }
}

impl AsyncFileReader for ObjectStoreReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        self.store
            .get_range(&self.path, range)
            .map_err(to_parquet_err)
            .boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move {
            self.store
                .get_ranges(&self.path, &ranges)
                .await
                .map_err(to_parquet_err)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        Box::pin(async move {
            // A parquet-avro writer with `write-old-list-structure=true` encodes
            // an `array<map>` as a legacy 2-level list whose element is a
            // REPEATED map group, which parquet-rs rejects when building the
            // Arrow schema — "Map cannot be repeated". The footer parse itself
            // does not, so the schema is rewritten here and every reader built
            // from this metadata accepts the file. Column chunks are untouched.
            let raw = ParquetMetaDataReader::new()
                .with_arrow_reader_options(options)
                .with_prefetch_hint(self.footer_size_hint)
                .load_and_finish(
                    UncountedStoreFetch {
                        store: &self.store,
                        path: &self.path,
                    },
                    self.file_size,
                )
                .await?;
            Ok(normalize_parquet_metadata(Arc::new(raw)))
        })
    }
}

/// Bytes fetched from the end of a file for its footer in one request.
///
/// Without a hint the reader asks for the 8-byte footer length first and then
/// for the footer, two round trips per file. A Hudi base file's footer carries
/// the record-key bloom filter as a key-value entry, which alone is about 860 KB
/// at the writer's default 60,000 entries and grows with the configured count,
/// so 1.5 MiB serves such a footer in one request with room to spare. A larger
/// footer costs one more request, as it would without the hint.
///
/// Used by the stream reads, which go on to read the file's data, and by the
/// row-count estimate's footer read at the size its commit recorded, and only on
/// a file at least [`FOOTER_HINT_MIN_FILE_SIZE`] long. Any other footer-only
/// open (a schema lookup) reads the footer by its length, and a smaller file
/// would be fetched whole by the hint and then again chunk by chunk.
const FOOTER_SIZE_HINT: usize = 1536 * 1024;

/// The smallest file the footer hint is used on: four times the hint, so the
/// bytes it fetches past the footer stay a small share of the file.
const FOOTER_HINT_MIN_FILE_SIZE: u64 = 4 * FOOTER_SIZE_HINT as u64;

/// `AsyncFileReader` wrapper that accumulates read volume into a shared
/// [`ReadVolume`].
///
/// Delegates everything and changes no behaviour. Counting happens here rather
/// than inside the object store because the store is shared between readers and
/// therefore cannot carry per-read counters.
#[derive(Clone)]
struct CountingReader<R: AsyncFileReader> {
    inner: R,
    volume: Arc<ReadVolume>,
}

impl<R: AsyncFileReader> AsyncFileReader for CountingReader<R> {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        let volume = self.volume.clone();
        let fut = self.inner.get_bytes(range);
        Box::pin(async move {
            let bytes = fut.await?;
            volume.add_bytes(bytes.len() as u64);
            Ok(bytes)
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        let volume = self.volume.clone();
        let fut = self.inner.get_byte_ranges(ranges);
        Box::pin(async move {
            let chunks = fut.await?;
            // One call, many ranges: count the call once and every byte it
            // returned, so `io_calls` stays a count of round trips.
            let total: u64 = chunks.iter().map(|b| b.len() as u64).sum();
            volume.add_bytes(total);
            Ok(chunks)
        })
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        self.inner.get_metadata(options)
    }
}

/// `AsyncFileReader` wrapper that fetches large reads as concurrent ranged
/// requests: one connection's throughput caps a single large GET, and a single
/// local read faults in and fills its whole buffer on one thread.
///
/// The requested ranges are coalesced, joining ranges at most `max_gap` apart;
/// a call where every coalesced range fits in one part reaches the inner reader
/// unchanged. Otherwise the call opens the file once through `parts`, and each
/// larger coalesced range is split into near-equal parts of at most
/// `part_size`, each read in any order straight into its own slice of one
/// buffer per coalesced range, at most [`MAX_PARTS_IN_FLIGHT`] at once. With
/// `batch_small`, the coalesced ranges that fit in one part are read together
/// from the same open beside the parts; without it they are parts of their own.
/// The requested ranges are sliced out of those buffers. Memory is thus the coalesced ranges,
/// the same retention as `object_store`'s coalesced read: a part in flight holds
/// no buffer of its own. Any read failing fails the call with its error.
#[derive(Clone)]
struct SplittingReader<R, P> {
    inner: R,
    parts: P,
    part_size: u64,
    /// The widest gap between two ranges that are read as one.
    max_gap: u64,
    /// Whether the coalesced ranges that fit in one part are read together by
    /// the inner reader rather than as parts.
    batch_small: bool,
}

/// Reads the parts of a split read: the file is opened once for the call's
/// `span`, and each part is then read into `dst`, the slice of the call's
/// buffer that the part covers, and handed back filled.
trait PartSource: Clone + Send + Sync + 'static {
    /// What a call's parts are read through.
    type Opened: Clone + Send + Sync + 'static;

    /// `None` when the call is better read whole by the inner reader.
    fn open(
        &self,
        span: Range<u64>,
    ) -> BoxFuture<'static, parquet::errors::Result<Option<Self::Opened>>>;

    fn fill(
        &self,
        opened: &Self::Opened,
        range: Range<u64>,
        dst: bytes::BytesMut,
    ) -> BoxFuture<'static, parquet::errors::Result<bytes::BytesMut>>;

    /// Read `ranges` whole, together, through `opened`.
    fn read_whole(
        &self,
        opened: &Self::Opened,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, parquet::errors::Result<Vec<Bytes>>>;
}

/// A part whose body is not the length of its range: written anyway, it would
/// land on the wrong bytes.
fn mis_sized_part(
    range: &Range<u64>,
    returned: impl std::fmt::Display,
) -> parquet::errors::ParquetError {
    parquet::errors::ParquetError::General(format!(
        "read of range {range:?} returned {returned} bytes"
    ))
}

/// The part size of a split local read: a local read has no request latency
/// for a larger part to amortize, and smaller parts spread one chunk over more
/// threads.
const LOCAL_PART_SIZE: u64 = 1024 * 1024;

/// The permits the local part reads of the whole process share, one per core,
/// so concurrent split reads share the blocking pool's threads.
fn local_part_permits() -> Arc<tokio::sync::Semaphore> {
    static PERMITS: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
    PERMITS
        .get_or_init(|| {
            Arc::new(tokio::sync::Semaphore::new(
                std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get),
            ))
        })
        .clone()
}

/// [`PartSource`] over an object store. On a remote store each part is its own
/// ranged request, its body copied into its slice chunk by chunk as it arrives.
/// On the local filesystem, whose streamed body [`fill_range`] cannot use, the
/// file is opened once per call and every part and small range is read from
/// that handle straight into place, each read holding one of `permits`.
#[derive(Clone)]
struct StoreParts {
    store: Arc<dyn object_store::ObjectStore>,
    path: ObjPath,
    local: bool,
    permits: Arc<tokio::sync::Semaphore>,
    /// The positioned reads of the local file and their bytes, for tests to
    /// count.
    #[cfg(test)]
    reads: Arc<[std::sync::atomic::AtomicUsize; 2]>,
}

impl StoreParts {
    /// Read `ranges` of `file` on the blocking pool, holding a permit, each
    /// into a buffer of its own unless `dst` is the one range's slice.
    fn read_file(
        &self,
        file: Arc<std::fs::File>,
        ranges: Vec<Range<u64>>,
        dst: Option<bytes::BytesMut>,
    ) -> BoxFuture<'static, parquet::errors::Result<Vec<bytes::BytesMut>>> {
        let permits = self.permits.clone();
        #[cfg(test)]
        let reads = self.reads.clone();
        Box::pin(async move {
            let permit = permits
                .acquire_owned()
                .await
                .map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?;
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let mut dst = dst;
                ranges
                    .into_iter()
                    .map(|range| {
                        let len = range.end.saturating_sub(range.start) as usize;
                        let mut buf = dst.take().unwrap_or_else(|| bytes::BytesMut::zeroed(len));
                        #[cfg(test)]
                        {
                            use std::sync::atomic::Ordering::Relaxed;
                            reads[0].fetch_add(1, Relaxed);
                            reads[1].fetch_add(len, Relaxed);
                        }
                        read_exact_at(&file, &mut buf, range.start)
                            .map(|()| buf)
                            .map_err(|e| {
                                parquet::errors::ParquetError::General(format!(
                                    "read of range {range:?} failed: {e}"
                                ))
                            })
                    })
                    .collect()
            })
            .await
            .map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?
        })
    }
}

/// A call's file as [`StoreParts`] opened it.
#[derive(Clone)]
enum OpenedRange {
    /// Each part is its own request.
    Remote,
    /// The local file the parts are read from.
    File(Arc<std::fs::File>),
}

impl PartSource for StoreParts {
    type Opened = OpenedRange;

    /// On the local filesystem, one request, for the span's first byte, whose
    /// answer is the file itself. A store that answers with a body instead, such
    /// as one a caller supplies for a `file://` table, has the call read whole by
    /// the inner reader, which requests only the call's ranges.
    fn open(
        &self,
        span: Range<u64>,
    ) -> BoxFuture<'static, parquet::errors::Result<Option<OpenedRange>>> {
        if !self.local {
            return Box::pin(futures::future::ready(Ok(Some(OpenedRange::Remote))));
        }
        let store = self.store.clone();
        let path = self.path.clone();
        Box::pin(async move {
            let options = object_store::GetOptions {
                range: Some(object_store::GetRange::Bounded(span.start..span.start + 1)),
                ..Default::default()
            };
            let result = store
                .get_opts(&path, options)
                .await
                .map_err(to_parquet_err)?;
            Ok(match result.payload {
                object_store::GetResultPayload::File(file, _) => {
                    Some(OpenedRange::File(Arc::new(file)))
                }
                object_store::GetResultPayload::Stream(_) => None,
            })
        })
    }

    fn fill(
        &self,
        opened: &OpenedRange,
        range: Range<u64>,
        dst: bytes::BytesMut,
    ) -> BoxFuture<'static, parquet::errors::Result<bytes::BytesMut>> {
        let opened = opened.clone();
        let store = self.store.clone();
        let path = self.path.clone();
        let parts = self.clone();
        Box::pin(async move {
            if dst.len() as u64 != range.end.saturating_sub(range.start) {
                return Err(mis_sized_part(&range, format!("a slice of {}", dst.len())));
            }
            match opened {
                OpenedRange::Remote => fill_range(&store, &path, range, dst)
                    .await
                    .map_err(|e| parquet::errors::ParquetError::External(Box::new(e))),
                OpenedRange::File(file) => parts
                    .read_file(file, vec![range], Some(dst))
                    .await?
                    .pop()
                    .ok_or_else(|| {
                        parquet::errors::ParquetError::General("read returned nothing".into())
                    }),
            }
        })
    }

    fn read_whole(
        &self,
        opened: &OpenedRange,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'static, parquet::errors::Result<Vec<Bytes>>> {
        let opened = opened.clone();
        let parts = self.clone();
        Box::pin(async move {
            match opened {
                OpenedRange::Remote => parts
                    .store
                    .get_ranges(&parts.path, &ranges)
                    .await
                    .map_err(to_parquet_err),
                OpenedRange::File(file) => Ok(parts
                    .read_file(file, ranges, None)
                    .await?
                    .into_iter()
                    .map(bytes::BytesMut::freeze)
                    .collect()),
            }
        })
    }
}

#[cfg(unix)]
fn read_exact_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

/// Windows has no positioned read that leaves the file cursor alone, and
/// `seek_read` calls on one handle are serialized, so parts there read one after
/// another and the split gains its parallelism from faulting in the buffer only.
#[cfg(windows)]
fn read_exact_at(file: &std::fs::File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::io::ErrorKind;
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn read_exact_at(_: &std::fs::File, _: &mut [u8], _: u64) -> std::io::Result<()> {
    Err(std::io::ErrorKind::Unsupported.into())
}

/// Merge `ranges`, sorted, joining ranges at most `max_gap` bytes apart.
fn coalesce(ranges: &[Range<u64>], max_gap: u64) -> Vec<Range<u64>> {
    let mut sorted = ranges.to_vec();
    sorted.sort_unstable_by_key(|r| r.start);
    let mut merged: Vec<Range<u64>> = Vec::with_capacity(sorted.len());
    for range in sorted {
        match merged.last_mut() {
            Some(last) if range.start.saturating_sub(last.end) <= max_gap => {
                last.end = last.end.max(range.end);
            }
            _ => merged.push(range),
        }
    }
    merged
}

impl<R: AsyncFileReader + Clone> SplittingReader<R, StoreParts> {
    /// Splits reads of `path` on `storage`. A remote store reads parts of
    /// [`PART_SIZE`], each its own request, and coalesces ranges as
    /// `object_store` does, so that a call costs what it cost before local reads
    /// were split. The local filesystem opens each coalesced range once and reads
    /// parts of [`LOCAL_PART_SIZE`] from it, one per core in flight across the
    /// process; it joins only ranges that touch, so it reads exactly the
    /// requested bytes, and reads the ranges that fit in a part in one call.
    ///
    /// On a target with no positioned file read, local reads are not split.
    fn for_storage(inner: R, storage: &Storage, path: ObjPath) -> Self {
        let local = !storage.streams_ranged_reads();
        let (part_size, max_gap) = match local {
            true if cfg!(any(unix, windows)) => (LOCAL_PART_SIZE, 0),
            true => (u64::MAX, 0),
            false => (PART_SIZE, object_store::OBJECT_STORE_COALESCE_DEFAULT),
        };
        Self {
            inner,
            parts: StoreParts {
                store: storage.object_store.clone(),
                path,
                local,
                permits: local_part_permits(),
                #[cfg(test)]
                reads: Default::default(),
            },
            part_size,
            max_gap,
            batch_small: local,
        }
    }
}

impl<R: AsyncFileReader + Clone, P: PartSource> SplittingReader<R, P> {
    async fn read_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> parquet::errors::Result<Vec<bytes::Bytes>> {
        let merged = coalesce(&ranges, self.max_gap);
        let part_size = self.part_size;
        let fits = |r: &Range<u64>| r.end.saturating_sub(r.start) <= part_size;
        if merged.iter().all(fits) {
            return self.inner.get_byte_ranges(ranges).await;
        }
        let batch_small = self.batch_small;
        let batched = move |r: &Range<u64>| batch_small && fits(r);
        let small: Vec<Range<u64>> = merged.iter().filter(|r| batched(r)).cloned().collect();
        let split_ranges: Vec<usize> = (0..merged.len())
            .filter(|&i| !batched(&merged[i]))
            .collect();
        let source = self.parts.clone();
        let span = merged.first().map_or(0, |r| r.start)..merged.last().map_or(0, |r| r.end);
        let Some(opened) = source.open(span).await? else {
            return self.inner.get_byte_ranges(ranges).await;
        };
        let opened_whole = opened.clone();
        let mut parts = Vec::new();
        for &i in &split_ranges {
            let range = &merged[i];
            let mut buffer =
                bytes::BytesMut::zeroed(range.end.saturating_sub(range.start) as usize);
            for (j, part) in split_range(range, part_size).enumerate() {
                let slice = buffer.split_to((part.end - part.start) as usize);
                parts.push((i, j, part, slice));
            }
        }
        let count = merged.len();
        let split = async move {
            let mut fetches = futures::stream::iter(parts)
                .map(|(i, j, part, slice)| {
                    let filling = source.fill(&opened, part.clone(), slice);
                    async move {
                        let slice = filling.await?;
                        // A slice handed back at another length would be sliced
                        // past its end below.
                        if slice.len() as u64 != part.end - part.start {
                            return Err(mis_sized_part(&part, slice.len()));
                        }
                        Ok((i, j, slice))
                    }
                })
                .buffer_unordered(MAX_PARTS_IN_FLIGHT);
            let mut filled: Vec<Vec<(usize, bytes::BytesMut)>> = vec![Vec::new(); count];
            while let Some((i, j, slice)) = fetches.try_next().await? {
                filled[i].push((j, slice));
            }
            Ok::<_, parquet::errors::ParquetError>(filled)
        };
        let whole = async {
            if small.is_empty() {
                return Ok(Vec::new());
            }
            let read = self.parts.read_whole(&opened_whole, small.clone()).await?;
            if read.len() != small.len() {
                return Err(parquet::errors::ParquetError::General(format!(
                    "read of {} ranges returned {}",
                    small.len(),
                    read.len()
                )));
            }
            for (range, bytes) in small.iter().zip(&read) {
                if bytes.len() as u64 != range.end - range.start {
                    return Err(mis_sized_part(range, bytes.len()));
                }
            }
            Ok(read)
        };
        let (filled, read) = futures::try_join!(split, whole)?;
        // The slices were split from one allocation in order, so rejoining them
        // in order copies nothing.
        let mut read = read.into_iter();
        let buffers: Vec<bytes::Bytes> = merged
            .iter()
            .zip(filled)
            .map(|(range, mut slices)| {
                if batched(range) {
                    return read.next().unwrap_or_default();
                }
                slices.sort_unstable_by_key(|(j, _)| *j);
                let mut slices = slices.into_iter().map(|(_, slice)| slice);
                let mut whole = slices.next().unwrap_or_default();
                for slice in slices {
                    whole.unsplit(slice);
                }
                whole.freeze()
            })
            .collect();
        ranges
            .iter()
            .map(|want| {
                merged
                    .partition_point(|m| m.start <= want.start)
                    .checked_sub(1)
                    .filter(|&i| want.start <= want.end && contains(&merged[i], want))
                    .map(|i| {
                        let base = merged[i].start;
                        buffers[i].slice((want.start - base) as usize..(want.end - base) as usize)
                    })
                    .ok_or_else(|| {
                        parquet::errors::ParquetError::General(format!(
                            "range {want:?} is not covered by the ranges read"
                        ))
                    })
            })
            .collect()
    }
}

impl<R: AsyncFileReader + Clone, P: PartSource> AsyncFileReader for SplittingReader<R, P> {
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, parquet::errors::Result<bytes::Bytes>> {
        if range.end.saturating_sub(range.start) <= self.part_size {
            return self.inner.get_bytes(range);
        }
        Box::pin(async move {
            self.read_ranges(vec![range]).await?.pop().ok_or_else(|| {
                parquet::errors::ParquetError::General("reader returned no bytes".to_string())
            })
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<bytes::Bytes>>> {
        Box::pin(self.read_ranges(ranges))
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        self.inner.get_metadata(options)
    }
}

/// What the prefetch needs to know about a read, set once its options are
/// applied; until then no prefetch is issued.
struct ReadPlan {
    /// The row groups the stream will read, in its read order.
    row_groups: Vec<usize>,
    /// Whether a row filter is installed.
    filtered: bool,
    /// Row groups a page selection reads only part of, which are not
    /// prefetched: the prefetch fetches whole column chunks, which are exactly
    /// the bytes skipping pages saves. Row groups the selection keeps whole
    /// are prefetched as without one.
    partly_selected: BTreeSet<usize>,
}

impl ReadPlan {
    /// The plan of a read of `row_groups` of the file `metadata` describes, in
    /// that order, with the page selection `rows` over them if any.
    ///
    /// The stream skips a row group the selection keeps no row of, so it is
    /// left out of the read order and the prefetch moves on to the next one
    /// the stream reads.
    fn new(
        metadata: &ParquetMetaData,
        row_groups: Vec<usize>,
        filtered: bool,
        rows: Option<&RowSelection>,
    ) -> Self {
        let Some(rows) = rows else {
            return Self {
                row_groups,
                filtered,
                partly_selected: BTreeSet::new(),
            };
        };
        let selected = rows_selected_per_row_group(
            rows,
            row_groups.iter().map(|&rg| {
                metadata
                    .row_groups()
                    .get(rg)
                    .map_or(0, |group| group.num_rows().max(0) as usize)
            }),
        );
        let mut order = Vec::with_capacity(row_groups.len());
        let mut partly_selected = BTreeSet::new();
        for (rg, (selected, total)) in row_groups.into_iter().zip(selected) {
            if selected == 0 {
                continue;
            }
            if selected < total {
                partly_selected.insert(rg);
            }
            order.push(rg);
        }
        Self {
            row_groups: order,
            filtered,
            partly_selected,
        }
    }
}

type ReadPlanCell = Arc<OnceLock<ReadPlan>>;

/// How many rows `selection` keeps of each row group, as `(selected, total)`,
/// for row groups of `row_counts` rows read in that order. Rows past the end of
/// the selection count as not selected.
fn rows_selected_per_row_group(
    selection: &RowSelection,
    row_counts: impl IntoIterator<Item = usize>,
) -> Vec<(usize, usize)> {
    let mut selectors = selection.iter().copied();
    let mut carried: Option<RowSelector> = None;
    row_counts
        .into_iter()
        .map(|total| {
            let (mut left, mut selected) = (total, 0);
            while left > 0 {
                let Some(selector) = carried.take().or_else(|| selectors.next()) else {
                    break;
                };
                let taken = selector.row_count.min(left);
                if !selector.skip {
                    selected += taken;
                }
                left -= taken;
                if taken < selector.row_count {
                    carried = Some(RowSelector {
                        row_count: selector.row_count - taken,
                        skip: selector.skip,
                    });
                }
            }
            (selected, total)
        })
        .collect()
}

/// `AsyncFileReader` wrapper that fetches the next row group's column chunks
/// while the current one decodes.
///
/// The parquet stream asks for a row group's chunks only once it is done with
/// the previous one, so on its own it never overlaps a fetch with decoding.
/// Here, each request is mapped to the row group and leaf columns it falls in,
/// and the full chunks of the leaf columns requested so far are fetched in a
/// spawned task for the next row group in the [`ReadPlan`]. Learning the
/// columns from the requests themselves covers both the row-filter and the
/// projection columns without having to resolve either mask.
///
/// With a row filter, only the columns of each row group's first request are
/// learned: that is the filter stage, which every group fetches. The stream
/// fetches the later stages only for groups where some row survives, so
/// prefetching them would read data the stream skips.
///
/// A request is served from a prefetched chunk only when the chunk holds the
/// whole range, so sub-chunk (page-level) requests stay correct. A prefetch
/// that fails is dropped and the range is fetched normally, so its error can
/// only surface through the real fetch. Buffers are kept for the current and
/// the next row group only, and dropping the reader aborts any task still in
/// flight.
struct PrefetchingReader<R> {
    inner: R,
    metadata: Arc<ParquetMetaData>,
    plan: ReadPlanCell,
    /// Leaf columns to prefetch, learned from the stream's requests.
    columns: BTreeSet<usize>,
    /// Position in the read order of the row group the stream is on, once it
    /// has asked for one.
    current: Option<usize>,
    prefetched: Vec<PrefetchPart>,
    /// Chunks fetched before the stream was built; served until the stream
    /// asks for bytes outside their row group.
    seed: Option<SeededRowGroup>,
}

/// One background fetch: full column chunks of one row group.
struct PrefetchPart {
    position: usize,
    /// Leaf column and its chunk's byte range, in fetch order.
    chunks: Vec<(usize, Range<u64>)>,
    state: PrefetchState,
}

enum PrefetchState {
    InFlight(AbortOnDrop<parquet::errors::Result<Vec<bytes::Bytes>>>),
    Ready(Vec<bytes::Bytes>),
    Failed,
}

/// Column chunks of one row group fetched before the stream over the file is
/// built, so that a read opened after other work finds its first row group's
/// bytes already here. See [`ParquetBaseFileReader::seed_row_group`].
pub(crate) struct SeededRowGroup {
    /// The size of the file the chunks were cut from. A stream over a file of
    /// another size (one reopened after its listed size proved stale) was
    /// opened from another footer and takes no seed.
    file_size: u64,
    /// The byte span of the whole row group; a request outside it means the
    /// stream has moved on and the seed is dropped.
    span: Range<u64>,
    /// The fetched chunks' byte ranges, with their bytes.
    chunks: Vec<(Range<u64>, bytes::Bytes)>,
}

impl SeededRowGroup {
    fn slice(&self, range: &Range<u64>) -> Option<bytes::Bytes> {
        self.chunks
            .iter()
            .find(|(chunk, _)| contains(chunk, range))
            .map(|(chunk, bytes)| {
                bytes
                    .slice((range.start - chunk.start) as usize..(range.end - chunk.start) as usize)
            })
    }
}

/// The byte range of a column chunk, or `None` for metadata that does not
/// describe one.
fn chunk_range(column: &ColumnChunkMetaData) -> Option<Range<u64>> {
    let start = column
        .dictionary_page_offset()
        .unwrap_or_else(|| column.data_page_offset());
    let start = u64::try_from(start).ok()?;
    let len = u64::try_from(column.compressed_size()).ok()?;
    (len > 0).then(|| start..start + len)
}

fn contains(outer: &Range<u64>, inner: &Range<u64>) -> bool {
    outer.start <= inner.start && inner.end <= outer.end
}

impl PrefetchPart {
    fn covers(&self, range: &Range<u64>) -> bool {
        self.chunks.iter().any(|(_, chunk)| contains(chunk, range))
    }

    async fn resolve(&mut self) {
        if let PrefetchState::InFlight(task) = &mut self.state {
            let result = task.await;
            // A short or mis-sized answer is treated as a failure, so that the
            // slicing below can never go out of bounds.
            self.state = match result {
                Ok(Ok(buffers))
                    if buffers.len() == self.chunks.len()
                        && self
                            .chunks
                            .iter()
                            .zip(&buffers)
                            .all(|((_, r), b)| b.len() as u64 == r.end - r.start) =>
                {
                    PrefetchState::Ready(buffers)
                }
                _ => PrefetchState::Failed,
            };
        }
    }

    fn slice(&self, range: &Range<u64>) -> Option<bytes::Bytes> {
        let PrefetchState::Ready(buffers) = &self.state else {
            return None;
        };
        self.chunks
            .iter()
            .zip(buffers)
            .find(|((_, chunk), _)| contains(chunk, range))
            .map(|((_, chunk), buffer)| {
                buffer
                    .slice((range.start - chunk.start) as usize..(range.end - chunk.start) as usize)
            })
    }
}

impl<R> PrefetchingReader<R>
where
    R: AsyncFileReader + Clone + 'static,
{
    fn new(inner: R, metadata: Arc<ParquetMetaData>, plan: ReadPlanCell) -> Self {
        Self {
            inner,
            metadata,
            plan,
            columns: BTreeSet::new(),
            current: None,
            prefetched: Vec::new(),
            seed: None,
        }
    }

    fn with_seed(mut self, seed: Option<SeededRowGroup>) -> Self {
        self.seed = seed;
        self
    }

    /// Position in `order` and leaf column of the chunk holding `range`,
    /// searched from position `from` onward first since the stream moves
    /// forward.
    fn locate(&self, order: &[usize], from: usize, range: &Range<u64>) -> Option<(usize, usize)> {
        let from = from.min(order.len());
        (from..order.len()).chain(0..from).find_map(|position| {
            let row_group = self.metadata.row_groups().get(order[position])?;
            row_group
                .columns()
                .iter()
                .position(|c| chunk_range(c).is_some_and(|chunk| contains(&chunk, range)))
                .map(|column| (position, column))
        })
    }

    /// Track where the stream is and which columns it reads, drop buffers it
    /// has moved past, and start fetching what the next row group will need.
    fn observe(&mut self, ranges: &[Range<u64>]) {
        let plan = self.plan.clone();
        let Some(ReadPlan {
            row_groups: order,
            filtered,
            partly_selected,
        }) = plan.get()
        else {
            return;
        };
        let mut position = None;
        let mut requested = BTreeSet::new();
        for range in ranges {
            let from = position.or(self.current).unwrap_or(0);
            if let Some((p, column)) = self.locate(order, from, range) {
                position.get_or_insert(p);
                requested.insert(column);
            }
        }
        let Some(position) = position else {
            return;
        };
        if !filtered || self.current != Some(position) {
            self.columns.extend(requested);
        }
        self.current = Some(position);
        self.prefetched.retain(|part| part.position >= position);

        let next = position + 1;
        let Some(row_group) = order
            .get(next)
            .filter(|rg| !partly_selected.contains(rg))
            .and_then(|&rg| self.metadata.row_groups().get(rg))
        else {
            return;
        };
        let covered: BTreeSet<usize> = self
            .prefetched
            .iter()
            .filter(|part| part.position == next)
            .flat_map(|part| part.chunks.iter().map(|(column, _)| *column))
            .collect();
        let chunks: Vec<(usize, Range<u64>)> = self
            .columns
            .difference(&covered)
            .filter_map(|&column| Some((column, chunk_range(row_group.columns().get(column)?)?)))
            .collect();
        if chunks.is_empty() {
            return;
        }
        // Spawned rather than stored so that it makes progress while the stream
        // decodes; on a current-thread runtime that is only while the consumer
        // yields, which limits the overlap there. Without a runtime the read
        // proceeds unprefetched.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut reader = self.inner.clone();
        let ranges = chunks.iter().map(|(_, r)| r.clone()).collect();
        let task = runtime.spawn(async move { reader.get_byte_ranges(ranges).await });
        self.prefetched.push(PrefetchPart {
            position: next,
            chunks,
            state: PrefetchState::InFlight(AbortOnDrop(task)),
        });
    }

    async fn read_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> parquet::errors::Result<Vec<bytes::Bytes>> {
        self.observe(&ranges);

        let mut out: Vec<Option<bytes::Bytes>> = vec![None; ranges.len()];
        if let Some(seed) = &self.seed {
            for (slot, range) in out.iter_mut().zip(&ranges) {
                *slot = seed.slice(range);
            }
            if ranges.iter().any(|r| !contains(&seed.span, r)) {
                self.seed = None;
            }
        }
        for part in &mut self.prefetched {
            if ranges.iter().any(|r| part.covers(r)) {
                part.resolve().await;
                for (slot, range) in out.iter_mut().zip(&ranges) {
                    if slot.is_none() {
                        *slot = part.slice(range);
                    }
                }
            }
        }

        let misses: Vec<Range<u64>> = out
            .iter()
            .zip(&ranges)
            .filter(|(slot, _)| slot.is_none())
            .map(|(_, r)| r.clone())
            .collect();
        if misses.is_empty() {
            return Ok(out.into_iter().flatten().collect());
        }
        let mut fetched = self.inner.get_byte_ranges(misses).await?.into_iter();
        out.into_iter()
            .map(|slot| {
                slot.or_else(|| fetched.next()).ok_or_else(|| {
                    parquet::errors::ParquetError::General(
                        "reader returned fewer byte ranges than requested".to_string(),
                    )
                })
            })
            .collect()
    }
}

impl<R> AsyncFileReader for PrefetchingReader<R>
where
    R: AsyncFileReader + Clone + 'static,
{
    fn get_bytes(
        &mut self,
        range: Range<u64>,
    ) -> BoxFuture<'_, parquet::errors::Result<bytes::Bytes>> {
        Box::pin(async move {
            self.read_ranges(vec![range]).await?.pop().ok_or_else(|| {
                parquet::errors::ParquetError::General("reader returned no bytes".to_string())
            })
        })
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<bytes::Bytes>>> {
        Box::pin(self.read_ranges(ranges))
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        self.inner.get_metadata(options)
    }
}

/// How [`ParquetBaseFileReader::open_file`] fetches a footer: with the size
/// hint, and with the page index alongside.
#[derive(Clone, Copy)]
struct FooterFetch {
    hint: bool,
    page_index: bool,
}

/// A file whose footer is open, before a stream is built over it.
struct OpenedFile {
    reader: ObjectStoreReader,
    metadata: ArrowReaderMetadata,
    seed: Option<SeededRowGroup>,
}

/// The builder every read here is driven from: an object-store reader that
/// splits large remote reads, with the read-volume counters and the row-group
/// prefetch wrapped around it.
type CountedBuilder = ParquetRecordBatchStreamBuilder<
    PrefetchingReader<CountingReader<SplittingReader<ObjectStoreReader, StoreParts>>>,
>;

/// Parquet implementation of [`BaseFileReader`].
///
/// Reads Parquet files directly via `object_store` and the `parquet` crate.
pub struct ParquetBaseFileReader {
    storage: Arc<Storage>,
    /// Picks the rows of the surviving row groups to read from the page index.
    ///
    /// On the reader rather than on [`BaseFileReadOptions`], whose fields are
    /// all public, so the options struct stays as released. A read honours it
    /// only when its options carry a row-group selector: it carries the same
    /// safety obligation, so every gate that withdraws row-group pruning from a
    /// read withdraws page pruning with it.
    page_selector: Option<PageSelector>,
}

impl ParquetBaseFileReader {
    pub fn new(storage: Arc<Storage>) -> Self {
        Self {
            storage,
            page_selector: None,
        }
    }

    /// Prune the pages of the row groups a read keeps with `selector`. See
    /// [`Self::page_selector`].
    pub(crate) fn with_page_selector(mut self, selector: PageSelector) -> Self {
        self.page_selector = Some(selector);
        self
    }

    /// Whether a read with `options` selects pages: see [`Self::page_selector`].
    fn selects_pages(&self, options: &BaseFileReadOptions) -> bool {
        self.page_selector.is_some() && options.row_group_selector.is_some()
    }

    async fn object_path_and_size(&self, relative_path: &str) -> Result<(ObjPath, u64)> {
        let obj_url = join_url_segments(&self.storage.base_url, &[relative_path])?;
        let obj_path = ObjPath::from_url_path(obj_url.path())?;
        let meta = self.storage.object_store.head(&obj_path).await?;
        Ok((obj_path, meta.size))
    }

    /// Reader options carrying the caller's request for a row-position column.
    ///
    /// The column is a parquet-rs *virtual* column: it is not in the file, so
    /// parquet-rs materializes it from each row's physical index while decoding.
    /// That is why it stays correct under row-group and page pruning, where
    /// counting emitted rows would not.
    fn arrow_reader_options(row_index_column: Option<&str>) -> Result<ArrowReaderOptions> {
        let options = ArrowReaderOptions::new();
        let Some(name) = row_index_column else {
            return Ok(options);
        };
        let row_number = Arc::new(
            arrow_schema::Field::new(name, arrow_schema::DataType::Int64, false)
                .with_extension_type(RowNumber),
        );
        Ok(options.with_virtual_columns(vec![row_number])?)
    }

    /// Fetch a file's footer, and its size, to open it later with
    /// [`Self::read_stream_with_footer`] and
    /// [`BaseFileReadOptions::with_known_file_size`].
    ///
    /// A merging read opens its base file only once the log scan has said which
    /// columns the merge needs, and the footer it then fetches is one more round
    /// trip after the scan's. Fetched alongside the scan instead, the open
    /// starts from it. A reader with a page selector fetches the page index
    /// with it, as [`Self::load_footer`] does for an open.
    pub(crate) async fn fetch_metadata(
        &self,
        relative_path: &str,
        known_file_size: Option<u64>,
    ) -> Result<(Arc<ParquetMetaData>, u64)> {
        let (obj_path, file_size) = self
            .object_path_knowing(relative_path, known_file_size)
            .await?;
        let mut reader = Self::object_reader(&self.storage, obj_path, file_size, true);
        let metadata = Self::load_footer(&mut reader, self.page_selector.is_some()).await?;
        Ok((metadata, file_size))
    }

    /// Fetches the column chunks of `columns` in the first row group of the file
    /// `metadata` describes, for a read that will certainly decode them, so the
    /// fetch can run alongside other work (a merge's log scan) instead of after
    /// it. Columns are matched by top-level field name; a nested field brings
    /// all its leaves. `None` when the file has no rows, no column matches, or
    /// the fetch fails: the read then fetches the chunks itself as without a
    /// seed, so a failure here only costs the overlap.
    ///
    /// Fetched through the same splitting and counting readers as the stream,
    /// so its bytes count as data read and large chunks still go out as
    /// concurrent ranged requests.
    pub(crate) async fn seed_row_group(
        &self,
        relative_path: &str,
        file_size: u64,
        metadata: &ParquetMetaData,
        columns: &[String],
    ) -> Option<SeededRowGroup> {
        let row_group = metadata
            .row_groups()
            .first()
            .filter(|rg| rg.num_rows() > 0)?;
        let span_start = row_group
            .columns()
            .iter()
            .filter_map(chunk_range)
            .map(|r| r.start)
            .min()?;
        let span_end = row_group
            .columns()
            .iter()
            .filter_map(chunk_range)
            .map(|r| r.end)
            .max()?;
        let ranges: Vec<Range<u64>> = row_group
            .columns()
            .iter()
            .filter(|c| {
                c.column_path()
                    .parts()
                    .first()
                    .is_some_and(|top| columns.iter().any(|name| name == top))
            })
            .filter_map(chunk_range)
            .collect();
        if ranges.is_empty() {
            return None;
        }
        let (obj_path, file_size) = self
            .object_path_knowing(relative_path, Some(file_size))
            .await
            .ok()?;
        let mut reader = CountingReader {
            inner: SplittingReader::for_storage(
                Self::object_reader(&self.storage, obj_path.clone(), file_size, false),
                &self.storage,
                obj_path,
            ),
            volume: self.storage.read_volume.clone(),
        };
        match reader.get_byte_ranges(ranges.clone()).await {
            // A short or mis-sized answer is dropped, as a prefetch part's is,
            // so that slicing a seeded chunk can never go out of bounds.
            Ok(buffers)
                if buffers.len() == ranges.len()
                    && ranges
                        .iter()
                        .zip(&buffers)
                        .all(|(r, b)| b.len() as u64 == r.end - r.start) =>
            {
                Some(SeededRowGroup {
                    file_size,
                    span: span_start..span_end,
                    chunks: ranges.into_iter().zip(buffers).collect(),
                })
            }
            Ok(_) => None,
            Err(e) => {
                log::debug!("seeding the first row group of '{relative_path}' failed: {e}");
                None
            }
        }
    }

    /// The footer `reader` reads, with the page index when `page_index` is set
    /// and the footer comes in one hinted fetch of the file's tail.
    ///
    /// Writers put the page index just before the footer, so it usually lies in
    /// the bytes that fetch has already brought, and parsing it from there
    /// costs no request of its own. A footer read by its length brings no such
    /// bytes, and its page index is left to [`Self::with_page_index`], which
    /// loads it only once the row-group selector has kept some row group. A
    /// page index that does not load leaves the footer to be read without it,
    /// so the read goes unpruned rather than failing.
    async fn load_footer(
        reader: &mut ObjectStoreReader,
        page_index: bool,
    ) -> Result<Arc<ParquetMetaData>> {
        if !page_index || reader.footer_size_hint.is_none() {
            return Ok(reader.get_metadata(None).await?);
        }
        let with_index =
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional);
        match reader.get_metadata(Some(&with_index)).await {
            Ok(metadata) => Ok(metadata),
            Err(e) => {
                log::debug!(
                    "loading the footer of '{}' with its page index failed ({e}); \
                     loading it without",
                    reader.path
                );
                Ok(reader.get_metadata(None).await?)
            }
        }
    }

    fn object_reader(
        storage: &Storage,
        obj_path: ObjPath,
        file_size: u64,
        footer_hint: bool,
    ) -> ObjectStoreReader {
        let reader = ObjectStoreReader::new(storage.object_store.clone(), obj_path, file_size);
        if footer_hint && file_size >= FOOTER_HINT_MIN_FILE_SIZE {
            reader.with_footer_size_hint(FOOTER_SIZE_HINT)
        } else {
            reader
        }
    }

    async fn object_path_knowing(
        &self,
        relative_path: &str,
        known_file_size: Option<u64>,
    ) -> Result<(ObjPath, u64)> {
        match known_file_size {
            Some(size) => {
                let obj_url = join_url_segments(&self.storage.base_url, &[relative_path])?;
                Ok((ObjPath::from_url_path(obj_url.path())?, size))
            }
            None => self.object_path_and_size(relative_path).await,
        }
    }

    async fn open_builder_with_size(
        &self,
        obj_path: ObjPath,
        file_size: u64,
        row_index_column: Option<&str>,
        footer_hint: bool,
        prefetched: Option<Arc<ParquetMetaData>>,
    ) -> Result<(CountedBuilder, ReadPlanCell)> {
        let file = self
            .open_file(
                obj_path,
                file_size,
                row_index_column,
                FooterFetch {
                    hint: footer_hint,
                    page_index: false,
                },
                prefetched,
            )
            .await?;
        Ok(self.builder_for(file))
    }

    async fn open_file(
        &self,
        obj_path: ObjPath,
        file_size: u64,
        row_index_column: Option<&str>,
        footer: FooterFetch,
        prefetched: Option<Arc<ParquetMetaData>>,
    ) -> Result<OpenedFile> {
        let mut reader = Self::object_reader(&self.storage, obj_path, file_size, footer.hint);

        // Load and normalize the footer once; `ArrowReaderMetadata` then holds
        // it for the stream builder so column-chunk reads do not re-parse. A
        // footer handed in is normalized here too; one that already is comes
        // back unchanged.
        let normalized = match prefetched {
            Some(metadata) => normalize_parquet_metadata(metadata),
            None => Self::load_footer(&mut reader, footer.page_index).await?,
        };
        let metadata = ArrowReaderMetadata::try_new(
            normalized,
            Self::arrow_reader_options(row_index_column)?,
        )?;
        Ok(OpenedFile {
            reader,
            metadata,
            seed: None,
        })
    }

    /// The stream builder over an open file, with the read-volume counters
    /// and the row-group prefetch wrapped around its reader.
    fn builder_for(&self, file: OpenedFile) -> (CountedBuilder, ReadPlanCell) {
        let path = file.reader.path.clone();
        let reader = CountingReader {
            inner: SplittingReader::for_storage(file.reader, &self.storage, path),
            volume: self.storage.read_volume.clone(),
        };
        let plan = ReadPlanCell::default();
        let reader = PrefetchingReader::new(reader, file.metadata.metadata().clone(), plan.clone())
            .with_seed(file.seed);
        (
            ParquetRecordBatchStreamBuilder::new_with_metadata(reader, file.metadata),
            plan,
        )
    }

    /// The footer of `file` with its page index loaded, when the file has one
    /// and the footer does not carry it already.
    ///
    /// A footer fetched with the hint carries its page index already (see
    /// [`Self::load_footer`]) and costs nothing here. One read by its length,
    /// or one whose page index failed to load with it, fetches the page index
    /// here, once the row-group selector has kept some row group. Fetched like
    /// the footer, outside the read-volume counters, which count data pages
    /// only.
    async fn with_page_index(
        &self,
        file: &OpenedFile,
        row_index_column: Option<&str>,
    ) -> Result<ArrowReaderMetadata> {
        let footer = file.metadata.metadata();
        if footer.column_index().is_some() && footer.offset_index().is_some() {
            return Ok(file.metadata.clone());
        }
        let mut loader = ParquetMetaDataReader::new_with_metadata(footer.as_ref().clone())
            .with_page_index_policy(PageIndexPolicy::Optional);
        loader
            .load_page_index(UncountedStoreFetch {
                store: &file.reader.store,
                path: &file.reader.path,
            })
            .await?;
        Ok(ArrowReaderMetadata::try_new(
            Arc::new(loader.finish()?),
            Self::arrow_reader_options(row_index_column)?,
        )?)
    }

    async fn open_builder(
        &self,
        relative_path: &str,
        row_index_column: Option<&str>,
    ) -> Result<(CountedBuilder, ReadPlanCell)> {
        let (obj_path, file_size) = self.object_path_and_size(relative_path).await?;
        self.open_builder_with_size(obj_path, file_size, row_index_column, false, None)
            .await
    }

    /// Use the listed size when available and retry a failed open once with
    /// the current object size.
    async fn open_with_known_size(
        &self,
        relative_path: &str,
        row_index_column: Option<&str>,
        known_file_size: Option<u64>,
        footer: FooterFetch,
        prefetched: Option<Arc<ParquetMetaData>>,
    ) -> Result<OpenedFile> {
        let (obj_path, file_size) = self
            .object_path_knowing(relative_path, known_file_size)
            .await?;
        match self
            .open_file(obj_path, file_size, row_index_column, footer, prefetched)
            .await
        {
            Err(e) if known_file_size.is_some() => {
                log::debug!(
                    "opening '{relative_path}' at its known size {file_size} failed ({e}); \
                     looking the size up and retrying"
                );
                let (obj_path, file_size) = self.object_path_and_size(relative_path).await?;
                self.open_file(obj_path, file_size, row_index_column, footer, None)
                    .await
            }
            result => result,
        }
    }

    /// The schema the stream built from this footer will yield, less the
    /// virtual row-position column, which is the reader's and not the file's.
    ///
    /// The arrow reader's schema rather than a bare parquet-to-arrow
    /// conversion: the two differ on a file with an embedded Arrow schema, and
    /// a caller comparing this against a table schema to decide whether each
    /// batch needs reconciling must see the types the batches will carry.
    fn stream_schema(file: &OpenedFile, row_index_column: Option<&str>) -> arrow_schema::SchemaRef {
        let schema = file.metadata.schema();
        let Some(name) = row_index_column else {
            return schema.clone();
        };
        let fields: Vec<arrow_schema::FieldRef> = schema
            .fields()
            .iter()
            .filter(|f| f.name() != name)
            .cloned()
            .collect();
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        ))
    }

    /// Build the stream from an open file; shared by both stream entry points
    /// so they cannot wire the row-position column or the volume counters
    /// differently.
    async fn stream_from_file(
        &self,
        file: OpenedFile,
        options: &BaseFileReadOptions,
    ) -> Result<BaseFileStream> {
        let row_groups = self.select_row_groups(file.metadata.metadata(), options);
        let (file, rows) = self
            .select_pages(file, row_groups.as_deref(), options)
            .await;
        let (builder, plan) = self.builder_for(file);
        let builder = self.apply_options(builder, options, &plan, row_groups, rows)?;
        let full_schema = builder.schema().clone();
        let stream = builder.build()?;
        let schema = Self::schema_with_row_index(
            stream.schema(),
            &full_schema,
            options.row_index_column.as_deref(),
        )?;
        // Rows the stream actually yields — after any row filter. Against
        // `file_rows` this is the read's selectivity; against `bytes_read`,
        // what that selectivity cost.
        let volume = self.storage.read_volume.clone();
        let mapped_stream = stream
            .map(move |result| {
                let batch = result.map_err(StorageError::from)?;
                volume.add_rows_out(batch.num_rows() as u64);
                Ok(batch)
            })
            .boxed();

        Ok(BaseFileStream::new(schema, mapped_stream))
    }

    /// The row groups the read keeps, from the selector over the footer
    /// statistics, or `None` to read them all.
    ///
    /// Run before the stream is built, and so before the row filter is
    /// installed: a group excluded here is never fetched, so the filter only
    /// ever sees groups that survived.
    fn select_row_groups(
        &self,
        metadata: &ParquetMetaData,
        options: &BaseFileReadOptions,
    ) -> Option<Vec<usize>> {
        let volume = &self.storage.read_volume;
        let total_row_groups = metadata.num_row_groups();
        let keep = options.row_group_selector.as_ref().and_then(|select| {
            // Count the CALL, not just a successful prune, so "ran and found
            // nothing" stays distinguishable from "never installed".
            volume.record_selector_call();
            select(metadata)
        });
        if let Some(keep) = &keep {
            // A selector that names a row group the file does not have is a bug
            // in the selector. parquet-rs does not validate the indices; the
            // read panics when the stream reaches the bad index, release builds
            // included. The `debug_assert!` surfaces the bug at this choke
            // point with a clear message in tests; no release check is added
            // because the failure is already loud, a panic rather than lost
            // rows.
            debug_assert!(
                keep.iter().all(|&i| i < total_row_groups),
                "selector returned an out-of-range row-group index"
            );
        }
        volume.add_row_groups_read(keep.as_ref().map_or(total_row_groups, Vec::len) as u64);
        keep
    }

    /// The file, with its page index if one was loaded, and the rows of the
    /// kept row groups the page selector keeps, or `None` to read them all.
    ///
    /// Pages are selected only when the row-group selector gave an opinion. One
    /// without (a filter column the file lacks, or stores as another type)
    /// leaves the page selector without one for the same reason, so the page
    /// index is not fetched for it. Nor is it fetched when no row group
    /// survived, and a page index that cannot be loaded leaves the read
    /// unpruned rather than failing it.
    async fn select_pages(
        &self,
        file: OpenedFile,
        row_groups: Option<&[usize]>,
        options: &BaseFileReadOptions,
    ) -> (OpenedFile, Option<RowSelection>) {
        let Some(select) = self
            .page_selector
            .as_ref()
            .filter(|_| self.selects_pages(options))
        else {
            return (file, None);
        };
        let Some(row_groups) = row_groups.filter(|row_groups| !row_groups.is_empty()) else {
            return (file, None);
        };
        match self
            .with_page_index(&file, options.row_index_column.as_deref())
            .await
        {
            Ok(metadata) => {
                let rows = select(metadata.metadata(), row_groups);
                (OpenedFile { metadata, ..file }, rows)
            }
            Err(e) => {
                log::debug!(
                    "loading the page index of '{}' failed ({e}); reading its pages unpruned",
                    file.reader.path
                );
                (file, None)
            }
        }
    }

    fn apply_options(
        &self,
        mut builder: CountedBuilder,
        options: &BaseFileReadOptions,
        plan: &ReadPlanCell,
        row_groups: Option<Vec<usize>>,
        rows: Option<RowSelection>,
    ) -> Result<CountedBuilder> {
        // What the file holds, taken from the footer that has already been
        // fetched, so it costs no extra IO. Recorded here rather than at every
        // builder open so it counts once per read OF THE DATA: opening the same
        // file again for its schema alone would otherwise inflate the
        // denominator that `row_groups_read` and `rows_out` are read against.
        let metadata = builder.metadata();
        self.storage.read_volume.record_file_shape(
            metadata.num_row_groups() as u64,
            metadata.file_metadata().num_rows().max(0) as u64,
        );

        if let Some(batch_size) = options.batch_size {
            builder = builder.with_batch_size(batch_size);
        }

        // Handle projection: convert column names to indices using builder's schema.
        if let Some(ref column_names) = options.projection {
            let arrow_schema = builder.schema();
            let projection: Vec<usize> = column_names
                .iter()
                // The row-position column is virtual — it has no parquet column
                // to select, and it is emitted whatever the projection says. A
                // caller that names it alongside real columns gets it once, not
                // an out-of-range projection index.
                .filter(|name| Some(name.as_str()) != options.row_index_column.as_deref())
                .map(|name| {
                    arrow_schema.index_of(name).map_err(|_| {
                        let available = arrow_schema
                            .fields()
                            .iter()
                            .map(|f| f.name().as_str())
                            .collect::<Vec<_>>()
                            .join(", ");
                        StorageError::InvalidColumn(format!(
                            "Column '{name}' not found in parquet file schema. Available columns: [{available}]"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;

            let projection_mask = parquet::arrow::ProjectionMask::roots(
                builder.parquet_schema(),
                projection.iter().copied(),
            );
            builder = builder.with_projection(projection_mask);
        }

        let read_order: Vec<usize> = match row_groups {
            Some(keep) => {
                builder = builder.with_row_groups(keep.clone());
                keep
            }
            None => (0..builder.metadata().num_row_groups()).collect(),
        };
        if let Some(rows) = &rows {
            self.storage
                .read_volume
                .add_rows_skipped_by_page_index(rows.skipped_row_count() as u64);
        }

        // Built here rather than by the caller because the predicate has to be
        // resolved against the file's own schema, which only exists once the
        // footer is open. A builder that returns `None` — typically because the
        // file does not have a column the predicate names — means no filter,
        // which reads every row rather than guessing at the predicate.
        let row_filter = options
            .row_filter
            .as_ref()
            .and_then(|build| build(builder.parquet_schema(), builder.schema().as_ref()));
        let _ = plan.set(ReadPlan::new(
            builder.metadata(),
            read_order,
            row_filter.is_some(),
            rows.as_ref(),
        ));
        if let Some(rows) = rows {
            builder = builder.with_row_selection(rows);
        }
        if let Some(row_filter) = row_filter {
            builder = builder.with_row_filter(row_filter);
        }

        Ok(builder)
    }

    /// Put the virtual row-position column back into a projected stream's
    /// reported schema.
    ///
    /// parquet-rs 57.3.0 builds that schema by keeping the leaves the projection
    /// mask selects, and the mask only has entries for the file's own leaves —
    /// so a virtual column, whose leaf index sits past the end of the mask, is
    /// cut. The batches still carry it (the array-reader builder returns a
    /// virtual reader regardless of the mask), leaving the advertised schema one
    /// column short of the data. `full_schema` is the builder's own schema,
    /// which is where the field with its extension metadata comes from — a
    /// hand-built replacement would compare unequal to the batches'.
    fn schema_with_row_index(
        stream_schema: &arrow_schema::SchemaRef,
        full_schema: &arrow_schema::SchemaRef,
        row_index_column: Option<&str>,
    ) -> Result<arrow_schema::SchemaRef> {
        let Some(name) = row_index_column else {
            return Ok(stream_schema.clone());
        };
        if stream_schema.column_with_name(name).is_some() {
            return Ok(stream_schema.clone());
        }
        let field = full_schema.field_with_name(name).map_err(|_| {
            StorageError::InvalidColumn(format!(
                "Row-position column '{name}' was requested but the parquet reader did not \
                 produce it"
            ))
        })?;
        let mut fields = stream_schema.fields().to_vec();
        fields.push(Arc::new(field.clone()));
        Ok(Arc::new(arrow_schema::Schema::new(fields)))
    }

    /// Read the raw Parquet footer metadata.
    ///
    /// Exposed for callers that need format-specific details such as row group
    /// compressed sizes for statistics estimation.
    pub async fn get_parquet_metadata(&self, relative_path: &str) -> Result<ParquetMetaData> {
        let (metadata, _) = self.get_parquet_metadata_and_size(relative_path).await?;
        Ok(metadata)
    }

    /// Read the raw Parquet footer metadata together with the file's size in bytes.
    pub(crate) async fn get_parquet_metadata_and_size(
        &self,
        relative_path: &str,
    ) -> Result<(ParquetMetaData, u64)> {
        let (obj_path, file_size) = self.object_path_and_size(relative_path).await?;
        let (builder, _) = self
            .open_builder_with_size(obj_path, file_size, None, false, None)
            .await?;
        Ok((builder.metadata().as_ref().clone(), file_size))
    }

    /// Read the footer metadata and file size, using a recorded size when
    /// available to avoid first asking the store for the size.
    ///
    /// A recorded size that does not match the file falls back to asking.
    /// Some writers record more than the file's size (Flink writers that sum
    /// the sizes of a file's mini-batch writes), so on their tables the read at
    /// the recorded size always fails and the fallback is what reads the
    /// footer. A file that does not exist fails without the fallback, since its
    /// size cannot be asked either.
    pub(crate) async fn fetch_metadata_with_size_fallback(
        &self,
        relative_path: &str,
        recorded_size: Option<u64>,
    ) -> Result<(Arc<ParquetMetaData>, u64)> {
        if let Some(recorded_size) = recorded_size {
            match self
                .fetch_metadata(relative_path, Some(recorded_size))
                .await
            {
                Ok(metadata_and_size) => return Ok(metadata_and_size),
                Err(e) if is_not_found(&e) => return Err(e),
                Err(e) => {
                    log::debug!(
                        "Reading the footer of '{relative_path}' at its recorded size \
                         {recorded_size} failed, asking the store for its size: {e}"
                    );
                }
            }
        }
        let (parquet_meta, file_size) = self.get_parquet_metadata_and_size(relative_path).await?;
        Ok((Arc::new(parquet_meta), file_size))
    }

    /// Read file metadata and column statistics for pruning, reusing the
    /// listed size when available.
    pub(crate) async fn get_metadata_and_stats_with_size(
        &self,
        relative_path: &str,
        table_schema: &arrow_schema::Schema,
        known_file_size: Option<u64>,
    ) -> Result<(FileMetadata, StatisticsContainer)> {
        let opened = self
            .open_with_known_size(
                relative_path,
                None,
                known_file_size.filter(|&size| size > 0),
                FooterFetch {
                    hint: false,
                    page_index: false,
                },
                None,
            )
            .await?;
        let parquet_meta = opened.metadata.metadata().as_ref();
        let name = std::path::Path::new(relative_path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(relative_path)
            .to_string();
        let num_records = parquet_meta.file_metadata().num_rows().max(0);
        let byte_size = parquet_meta
            .row_groups()
            .iter()
            .map(|rg| rg.total_byte_size())
            .sum::<i64>()
            .max(0);
        let file_metadata = FileMetadata {
            name,
            size: opened.reader.file_size,
            byte_size,
            num_records,
        };
        let col_stats = StatisticsContainer::from_parquet_metadata(parquet_meta, table_schema);
        Ok((file_metadata, col_stats))
    }

    /// Get the Arrow schema from a Parquet file's footer.
    pub async fn get_schema(&self, relative_path: &str) -> Result<arrow_schema::Schema> {
        let (builder, _) = self.open_builder(relative_path, None).await?;
        let parquet_meta = builder.metadata();
        Ok(parquet_to_arrow_schema(
            parquet_meta.file_metadata().schema_descr(),
            None,
        )?)
    }
}

impl ParquetBaseFileReader {
    /// [`BaseFileReader::read_stream_with_schema`] over a footer fetched
    /// earlier with [`Self::fetch_metadata`], so the open reads none.
    ///
    /// `seed` holds column chunks already fetched by [`Self::seed_row_group`],
    /// which the stream reads instead of fetching them again.
    pub(crate) async fn read_stream_with_footer(
        &self,
        relative_path: &str,
        open_options: BaseFileReadOptions,
        choose: ChooseReadOptions<'_>,
        footer: Arc<ParquetMetaData>,
        seed: Option<SeededRowGroup>,
    ) -> Result<BaseFileStream> {
        self.open_and_choose(relative_path, open_options, choose, Some(footer), seed)
            .await
    }

    async fn open_and_choose(
        &self,
        relative_path: &str,
        open_options: BaseFileReadOptions,
        choose: ChooseReadOptions<'_>,
        prefetched: Option<Arc<ParquetMetaData>>,
        seed: Option<SeededRowGroup>,
    ) -> Result<BaseFileStream> {
        // The chosen options decide whether pages are selected, and they come
        // after the open, so a read with a page selector asks for the page
        // index whenever it may want it.
        let mut file = self
            .open_with_known_size(
                relative_path,
                open_options.row_index_column.as_deref(),
                open_options.known_file_size,
                FooterFetch {
                    hint: true,
                    page_index: self.page_selector.is_some(),
                },
                prefetched,
            )
            .await?;
        file.seed = seed.filter(|seed| seed.file_size == file.reader.file_size);
        let schemas = FooterSchemas {
            stream: Self::stream_schema(&file, open_options.row_index_column.as_deref()),
            file: Arc::new(parquet_to_arrow_schema(
                file.metadata.metadata().file_metadata().schema_descr(),
                None,
            )?),
        };
        let mut options = choose(&schemas)?;
        // The open already honoured these; the chosen options cannot change
        // how the file was opened, only what is read from it.
        options.row_index_column = open_options.row_index_column;
        options.known_file_size = open_options.known_file_size;
        self.stream_from_file(file, &options).await
    }
}

impl BaseFileReader for ParquetBaseFileReader {
    fn read_stream<'a>(
        &'a self,
        relative_path: &'a str,
        options: BaseFileReadOptions,
    ) -> BoxFuture<'a, Result<BaseFileStream>> {
        Box::pin(async move {
            let file = self
                .open_with_known_size(
                    relative_path,
                    options.row_index_column.as_deref(),
                    options.known_file_size,
                    FooterFetch {
                        hint: true,
                        page_index: self.selects_pages(&options),
                    },
                    None,
                )
                .await?;
            self.stream_from_file(file, &options).await
        })
    }

    /// One footer fetch serves both the schema the caller chooses by and the
    /// stream it then reads.
    fn read_stream_with_schema<'a>(
        &'a self,
        relative_path: &'a str,
        open_options: BaseFileReadOptions,
        choose: ChooseReadOptions<'a>,
    ) -> BoxFuture<'a, Result<BaseFileStream>> {
        Box::pin(self.open_and_choose(relative_path, open_options, choose, None, None))
    }

    /// Answered from the footer alone: no stream is built, and no read-volume
    /// counter moves for a call that reads no data.
    fn read_schema<'a>(
        &'a self,
        relative_path: &'a str,
    ) -> BoxFuture<'a, Result<arrow_schema::SchemaRef>> {
        Box::pin(async move { Ok(Arc::new(self.get_schema(relative_path).await?)) })
    }

    fn get_metadata_and_stats<'a>(
        &'a self,
        relative_path: &'a str,
        table_schema: &'a arrow_schema::Schema,
    ) -> BoxFuture<'a, Result<(FileMetadata, StatisticsContainer)>> {
        Box::pin(self.get_metadata_and_stats_with_size(relative_path, table_schema, None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch};
    use parquet::arrow::ArrowWriter;
    use parquet::variant::{
        Variant, VariantArray, VariantArrayBuilder, VariantBuilderExt, VariantType,
    };
    use std::fs::File;
    use std::fs::canonicalize;
    use std::path::Path;
    use tempfile::TempDir;
    use url::Url;

    fn test_storage() -> Arc<Storage> {
        let base_url =
            Url::from_directory_path(canonicalize(Path::new("tests/data")).unwrap()).unwrap();
        Storage::new_with_base_url(base_url).unwrap()
    }

    /// A base file written by parquet-avro with `write-old-list-structure=true`
    /// must read. Its `array<map>` column is encoded as a legacy 2-level list
    /// whose element is a REPEATED map group, which the parquet→arrow builder
    /// rejects with "Map cannot be repeated" unless the schema is normalized
    /// first. Without that step this read fails outright rather than returning
    /// wrong data, so the assertion is that it returns rows at all.
    #[tokio::test]
    async fn test_read_data_accepts_a_legacy_two_level_list() {
        let reader = ParquetBaseFileReader::new(test_storage());
        let batch = reader
            .read_data(
                "i3/legacy_2level_repeated_map.parquet",
                BaseFileReadOptions::default(),
            )
            .await
            .expect("a legacy 2-level list encoding must be readable");

        assert!(batch.num_rows() > 0);
        let field = batch
            .schema()
            .field_with_name("obj_ids")
            .expect("the array<map> column")
            .clone();
        assert!(
            matches!(field.data_type(), arrow_schema::DataType::List(_)),
            "obj_ids should surface as a List, got {:?}",
            field.data_type()
        );
    }

    fn temp_storage(temp_dir: &TempDir) -> Arc<Storage> {
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        Storage::new_with_base_url(base_url).unwrap()
    }

    fn write_variant_parquet(path: &Path) {
        let mut builder = VariantArrayBuilder::new(2);
        builder.append_value("iceberg");
        builder.append_value("hudi");
        let array = builder.build();
        let schema = arrow_schema::Schema::new(vec![array.field("var")]);
        let batch = RecordBatch::try_new(Arc::new(schema), vec![ArrayRef::from(array)]).unwrap();
        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    #[tokio::test]
    async fn test_read_data_returns_all_rows() {
        let reader = ParquetBaseFileReader::new(test_storage());
        let batch = reader
            .read_data("a.parquet", BaseFileReadOptions::default())
            .await
            .unwrap();
        assert_eq!(batch.num_rows(), 5);
        assert!(batch.num_columns() > 1);
    }

    #[tokio::test]
    async fn test_read_data_with_projection() {
        let reader = ParquetBaseFileReader::new(test_storage());

        let full = reader
            .read_data("a.parquet", BaseFileReadOptions::default())
            .await
            .unwrap();

        let first_col = full.schema().field(0).name().clone();
        let opts = BaseFileReadOptions::default().with_projection([&first_col]);
        let projected = reader.read_data("a.parquet", opts).await.unwrap();

        assert_eq!(projected.num_columns(), 1);
        assert_eq!(projected.schema().field(0).name(), &first_col);
        assert_eq!(projected.num_rows(), full.num_rows());
    }

    /// The filter reaches the reader and prunes. Asserted with an always-false
    /// predicate so the result is unambiguous whatever the fixture holds — a
    /// filter that was silently dropped would return every row instead.
    #[tokio::test]
    async fn test_read_data_applies_the_row_filter() {
        use arrow_array::BooleanArray;
        use parquet::arrow::ProjectionMask;
        use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter};

        let reader = ParquetBaseFileReader::new(test_storage());
        let opts = BaseFileReadOptions::default().with_row_filter(Arc::new(|descr, _| {
            let mask = ProjectionMask::roots(descr, [0]);
            Some(RowFilter::new(vec![Box::new(ArrowPredicateFn::new(
                mask,
                |batch| Ok(BooleanArray::from(vec![false; batch.num_rows()])),
            ))]))
        }));

        let batch = reader.read_data("a.parquet", opts).await.unwrap();
        assert_eq!(batch.num_rows(), 0, "the predicate rejected every row");
    }

    /// A page selector prunes only on a read whose row-group selector gave an
    /// opinion, and the rows it skips are counted. Without a row-group selector
    /// (the condition every pruning gate withdraws), or with one that has no
    /// opinion, the page index of a file below the footer hint is not fetched
    /// and the selector is not asked.
    #[tokio::test]
    async fn test_page_selector_prunes_only_beside_a_row_group_selection() {
        use crate::storage::counting::CountingObjectStore;
        use arrow_array::Int64Array;
        use parquet::arrow::arrow_reader::{RowSelection, RowSelector};
        use parquet::file::properties::WriterProperties;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering::Relaxed;

        let dir = TempDir::new().unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "v",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..40)) as ArrayRef],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(4)
            .set_write_batch_size(4)
            .build();
        let file = File::create(dir.path().join("paged.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();

        let (storage, counts) =
            CountingObjectStore::local_storage(Url::from_directory_path(dir.path()).unwrap());
        let volume = storage.read_volume();
        let asked = Arc::new(AtomicUsize::new(0));
        let asked_by_reader = asked.clone();
        let reader = ParquetBaseFileReader::new(storage).with_page_selector(Arc::new(
            move |footer: &ParquetMetaData, _: &[usize]| {
                asked_by_reader.fetch_add(1, Relaxed);
                // The reader loads the page index before asking.
                footer.offset_index().map(|_| {
                    RowSelection::from(vec![
                        RowSelector::skip(8),
                        RowSelector::select(4),
                        RowSelector::skip(28),
                    ])
                })
            },
        ));
        let gets = |options: BaseFileReadOptions| {
            let (reader, counts) = (&reader, &counts);
            async move {
                let before = counts.gets();
                let batch = reader.read_data("paged.parquet", options).await.unwrap();
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec();
                (values, counts.gets() - before)
            }
        };

        let (unpruned, plain_gets) = gets(BaseFileReadOptions::default()).await;
        assert_eq!(unpruned, (0..40).collect::<Vec<_>>());

        let no_opinion = BaseFileReadOptions::default().with_row_group_selector(Arc::new(|_| None));
        let (values, no_opinion_gets) = gets(no_opinion).await;
        assert_eq!(values, unpruned, "every row group, every row");
        assert_eq!(no_opinion_gets, plain_gets, "no page index fetched");
        assert_eq!(asked.load(Relaxed), 0);
        assert_eq!(volume.rows_skipped_by_page_index.load(Relaxed), 0);

        let kept =
            BaseFileReadOptions::default().with_row_group_selector(Arc::new(|_| Some(vec![0])));
        let (values, kept_gets) = gets(kept).await;
        assert_eq!(values, vec![8, 9, 10, 11]);
        assert_eq!(kept_gets, plain_gets + 1, "the page index, fetched once");
        assert_eq!(asked.load(Relaxed), 1);
        assert_eq!(volume.rows_skipped_by_page_index.load(Relaxed), 36);
    }

    /// Footer-only work (schema / metadata) must not move the column-chunk
    /// counters, which describe what a data read costs.
    #[tokio::test]
    async fn footer_fetch_is_not_counted_as_read_volume() {
        use std::sync::atomic::Ordering::Relaxed;

        let storage = test_storage();
        let volume = storage.read_volume();
        let reader = ParquetBaseFileReader::new(storage);

        let _ = reader.get_schema("a.parquet").await.unwrap();
        let _ = reader.get_parquet_metadata("a.parquet").await.unwrap();

        assert_eq!(
            volume.bytes_read.load(Relaxed),
            0,
            "footer IO stays outside bytes_read"
        );
        assert_eq!(
            volume.io_calls.load(Relaxed),
            0,
            "footer IO stays outside io_calls"
        );
    }

    /// The volume counters describe a real read: what the file held, what was
    /// fetched to read it, and what came back.
    #[tokio::test]
    async fn read_volume_counts_what_the_read_actually_moved() {
        use std::sync::atomic::Ordering::Relaxed;

        let storage = test_storage();
        let volume = storage.read_volume();
        let reader = ParquetBaseFileReader::new(storage);

        let batch = reader
            .read_data("a.parquet", BaseFileReadOptions::default())
            .await
            .unwrap();

        assert_eq!(batch.num_rows(), 5);
        assert_eq!(volume.file_rows.load(Relaxed), 5, "footer row count");
        assert_eq!(volume.rows_out.load(Relaxed), 5, "every row was yielded");
        let file_row_groups = volume.file_row_groups.load(Relaxed);
        assert!(file_row_groups >= 1, "the file has at least one row group");
        assert_eq!(
            volume.row_groups_read.load(Relaxed),
            file_row_groups,
            "nothing prunes, so every row group is scanned"
        );
        assert!(volume.bytes_read.load(Relaxed) > 0, "bytes were fetched");
        assert!(volume.io_calls.load(Relaxed) > 0, "round trips were made");
    }

    /// Why the counters exist. A `RowFilter` decides per row *after* the
    /// predicate columns are decoded, so a filter that rejects everything still
    /// reads the file: `rows_out` collapses to zero while `bytes_read` does not,
    /// and `row_groups_read` still covers the whole file. A disposition flag
    /// ("was a predicate pushed?") reports the same thing here as it would for a
    /// read that skipped the file entirely.
    #[tokio::test]
    async fn a_row_filter_that_rejects_everything_still_reads_the_file() {
        use arrow_array::BooleanArray;
        use parquet::arrow::ProjectionMask;
        use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter};
        use std::sync::atomic::Ordering::Relaxed;

        let storage = test_storage();
        let volume = storage.read_volume();
        let reader = ParquetBaseFileReader::new(storage);

        let opts = BaseFileReadOptions::default().with_row_filter(Arc::new(|descr, _| {
            let mask = ProjectionMask::roots(descr, [0]);
            Some(RowFilter::new(vec![Box::new(ArrowPredicateFn::new(
                mask,
                |batch| Ok(BooleanArray::from(vec![false; batch.num_rows()])),
            ))]))
        }));

        let batch = reader.read_data("a.parquet", opts).await.unwrap();

        assert_eq!(batch.num_rows(), 0);
        assert_eq!(volume.rows_out.load(Relaxed), 0, "no row survived");
        assert_eq!(volume.file_rows.load(Relaxed), 5, "the file still held 5");
        assert_eq!(
            volume.row_groups_read.load(Relaxed),
            volume.file_row_groups.load(Relaxed),
            "a row filter skips no row group"
        );
        assert!(
            volume.bytes_read.load(Relaxed) > 0,
            "rejecting every row still cost IO"
        );
    }

    /// A builder that declines — typically because the file has none of the
    /// columns the predicate names — reads every row. Returning no rows would
    /// silently drop data on a file the predicate cannot speak about.
    #[tokio::test]
    async fn test_row_filter_builder_that_declines_reads_every_row() {
        let reader = ParquetBaseFileReader::new(test_storage());
        let opts = BaseFileReadOptions::default().with_row_filter(Arc::new(|_, _| None));

        let batch = reader.read_data("a.parquet", opts).await.unwrap();
        assert_eq!(batch.num_rows(), 5);
    }

    /// The row-position column is appended after the file's own columns and
    /// numbers the rows from zero.
    #[tokio::test]
    async fn test_read_data_appends_the_row_index_column() {
        use arrow_array::Int64Array;

        let reader = ParquetBaseFileReader::new(test_storage());
        let opts = BaseFileReadOptions::default().with_row_index_column("_row_pos");
        let batch = reader.read_data("a.parquet", opts).await.unwrap();

        let idx = batch.schema().index_of("_row_pos").unwrap();
        assert_eq!(
            idx,
            batch.num_columns() - 1,
            "the row-position column goes after the file's own columns"
        );
        let positions = batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("row positions are Int64");
        assert_eq!(positions.values(), &[0, 1, 2, 3, 4]);
    }

    /// Positions are the row's index in the *file*, not in the result. A filter
    /// that skips rows must leave gaps: position-based merge matches log records
    /// against positions recorded over the unfiltered base file, so renumbering
    /// would silently pair a log record with the wrong row.
    #[tokio::test]
    async fn test_row_index_survives_the_row_filter_as_physical_positions() {
        use arrow_array::{BooleanArray, Int64Array};
        use parquet::arrow::ProjectionMask;
        use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter};

        let reader = ParquetBaseFileReader::new(test_storage());
        // Keep only odd rows, decided by position within the predicate's own
        // batch — the fixture's column values are irrelevant to the assertion.
        let opts = BaseFileReadOptions::default()
            .with_row_index_column("_row_pos")
            .with_row_filter(Arc::new(|descr, _| {
                let mask = ProjectionMask::roots(descr, [0]);
                Some(RowFilter::new(vec![Box::new(ArrowPredicateFn::new(
                    mask,
                    |batch| {
                        Ok(BooleanArray::from(
                            (0..batch.num_rows())
                                .map(|i| i % 2 == 1)
                                .collect::<Vec<_>>(),
                        ))
                    },
                ))]))
            }));

        let batch = reader.read_data("a.parquet", opts).await.unwrap();

        let positions = batch
            .column(batch.schema().index_of("_row_pos").unwrap())
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("row positions are Int64");
        assert_eq!(
            positions.values(),
            &[1, 3],
            "surviving rows keep their position in the file, not in the output"
        );
    }

    /// A projection selects the file's own columns; the row-position column is
    /// virtual and comes back regardless. Naming it in the projection is not an
    /// error and does not duplicate it.
    #[tokio::test]
    async fn test_row_index_column_is_returned_alongside_a_projection() {
        let reader = ParquetBaseFileReader::new(test_storage());

        let full = reader
            .read_data("a.parquet", BaseFileReadOptions::default())
            .await
            .unwrap();
        let first_col = full.schema().field(0).name().clone();

        let opts = BaseFileReadOptions::default()
            .with_row_index_column("_row_pos")
            .with_projection([first_col.as_str(), "_row_pos"]);
        let projected = reader.read_data("a.parquet", opts).await.unwrap();

        assert_eq!(
            projected
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            vec![first_col.as_str(), "_row_pos"]
        );
        assert_eq!(projected.num_rows(), full.num_rows());
    }

    #[tokio::test]
    async fn test_read_stream_matches_read_data() {
        let reader = ParquetBaseFileReader::new(test_storage());

        let eager = reader
            .read_data("a.parquet", BaseFileReadOptions::default())
            .await
            .unwrap();

        let opts = BaseFileReadOptions::default().with_batch_size(2);
        let mut stream = reader.read_stream("a.parquet", opts).await.unwrap();

        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            batches.push(batch.unwrap());
        }

        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(total_rows, eager.num_rows());
        assert_eq!(batches[0].schema(), eager.schema());
    }

    #[tokio::test]
    async fn test_get_metadata_and_stats() {
        let reader = ParquetBaseFileReader::new(test_storage());

        let schema = reader.get_schema("a.parquet").await.unwrap();
        let (metadata, stats) = reader
            .get_metadata_and_stats("a.parquet", &schema)
            .await
            .unwrap();

        assert_eq!(metadata.name, "a.parquet");
        assert!(metadata.size > 0);
        assert_eq!(metadata.num_records, 5);
        assert!(!stats.columns.is_empty());
    }

    #[tokio::test]
    async fn test_get_schema() {
        let reader = ParquetBaseFileReader::new(test_storage());
        let schema = reader.get_schema("a.parquet").await.unwrap();
        assert!(!schema.fields().is_empty());
    }

    /// The row-position column is re-added to a projected stream's schema from
    /// the builder's full schema; a full schema that lacks it is a loud error,
    /// not a schema that silently disagrees with the batches.
    #[test]
    fn test_schema_with_row_index_requires_the_column_in_the_full_schema() {
        use arrow_schema::{DataType, Field, Schema};
        let stream_schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let full_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("_row_pos", DataType::Int64, false),
        ]));

        // No column requested: the stream schema passes through.
        let out = ParquetBaseFileReader::schema_with_row_index(&stream_schema, &full_schema, None)
            .unwrap();
        assert_eq!(out, stream_schema);

        // Requested and present in the full schema: appended after the
        // stream's own columns.
        let out = ParquetBaseFileReader::schema_with_row_index(
            &stream_schema,
            &full_schema,
            Some("_row_pos"),
        )
        .unwrap();
        assert_eq!(out.fields().len(), 2);
        assert_eq!(out.field(1).name(), "_row_pos");

        // Requested but absent from the full schema: an error naming the column.
        let err = ParquetBaseFileReader::schema_with_row_index(
            &stream_schema,
            &stream_schema,
            Some("_row_pos"),
        )
        .unwrap_err();
        assert!(err.to_string().contains("_row_pos"), "got: {err}");
    }

    #[tokio::test]
    async fn test_get_parquet_metadata() {
        let reader = ParquetBaseFileReader::new(test_storage());
        let meta = reader.get_parquet_metadata("a.parquet").await.unwrap();
        assert_eq!(meta.file_metadata().num_rows(), 5);
        assert!(!meta.row_groups().is_empty());
    }

    /// Parquet has no key seek, so it ignores a key predicate and returns every
    /// row. That is the fallback Java takes when a reader reports no key-predicate
    /// support, and it is asserted rather than argued from the source: a silent
    /// change here would drop rows from every parquet read that carries one.
    #[tokio::test]
    async fn a_key_predicate_is_ignored_rather_than_applied() {
        use super::super::reader::KeyPredicate;
        let reader = ParquetBaseFileReader::new(test_storage());

        let all = reader
            .read_data("a.parquet", BaseFileReadOptions::default())
            .await
            .unwrap();
        assert!(all.num_rows() > 0, "the fixture must have rows");

        let with_predicate = reader
            .read_data(
                "a.parquet",
                BaseFileReadOptions {
                    key_predicate: Some(KeyPredicate::Keys(vec!["no-such-key".to_string()])),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(
            with_predicate.num_rows(),
            all.num_rows(),
            "a format that cannot seek by key must return every row, not fewer"
        );
    }

    #[tokio::test]
    async fn test_read_variant_parquet_column() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_variant_parquet(&temp_dir.path().join("variant.parquet"));
        let reader = ParquetBaseFileReader::new(temp_storage(&temp_dir));

        let batch = reader
            .read_data("variant.parquet", BaseFileReadOptions::default())
            .await
            .unwrap();
        let schema = batch.schema();
        let field = schema.field_with_name("var").unwrap();
        field.try_extension_type::<VariantType>().unwrap();

        let variant_array = VariantArray::try_new(batch.column_by_name("var").unwrap()).unwrap();
        assert_eq!(variant_array.value(0), Variant::from("iceberg"));
        assert_eq!(variant_array.value(1), Variant::from("hudi"));
    }

    #[tokio::test]
    async fn test_project_variant_parquet_column() {
        let temp_dir = tempfile::tempdir().unwrap();
        write_variant_parquet(&temp_dir.path().join("variant.parquet"));
        let reader = ParquetBaseFileReader::new(temp_storage(&temp_dir));

        let opts = BaseFileReadOptions::default().with_projection(["var"]);
        let batch = reader.read_data("variant.parquet", opts).await.unwrap();

        assert_eq!(batch.num_columns(), 1);
        batch
            .schema()
            .field_with_name("var")
            .unwrap()
            .try_extension_type::<VariantType>()
            .unwrap();
        assert!(VariantArray::try_new(batch.column_by_name("var").unwrap()).is_ok());
    }

    mod prefetch {
        use super::*;
        use arrow_array::{BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::{
            ArrowPredicateFn, RowFilter, RowSelection, RowSelector,
        };
        use parquet::arrow::{ArrowWriter, ProjectionMask};
        use parquet::file::properties::WriterProperties;
        use std::collections::HashMap;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicUsize, Ordering};

        const ROWS_PER_GROUP: usize = 10;

        /// `groups` row groups of three columns, in two-row data pages so that a
        /// row selection can skip pages once the page index is loaded.
        fn parquet_bytes(groups: usize) -> Bytes {
            use arrow_schema::{DataType, Field, Schema};
            let n = (groups * ROWS_PER_GROUP) as i64;
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, false),
                Field::new("value", DataType::Float64, false),
            ]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(0..n)),
                    Arc::new(StringArray::from_iter_values(
                        (0..n).map(|i| format!("name{i}")),
                    )),
                    Arc::new(Float64Array::from_iter_values(
                        (0..n).map(|i| i as f64 / 2.0),
                    )),
                ],
            )
            .unwrap();
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(ROWS_PER_GROUP))
                .set_data_page_row_count_limit(2)
                .set_write_batch_size(2)
                .build();
            let mut buf = Vec::new();
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            Bytes::from(buf)
        }

        fn metadata(data: &Bytes, page_index: bool) -> ArrowReaderMetadata {
            let options = ArrowReaderOptions::new()
                .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::from(page_index));
            ArrowReaderMetadata::load(data, options).unwrap()
        }

        fn chunk(meta: &ParquetMetaData, row_group: usize, column: usize) -> Range<u64> {
            chunk_range(meta.row_group(row_group).column(column)).unwrap()
        }

        #[derive(Debug, Clone)]
        enum Event {
            /// What the parquet stream asked the prefetching reader for.
            Ask(Vec<Range<u64>>),
            /// What reached the underlying file.
            Fetch(Vec<Range<u64>>),
        }

        type Log = Arc<Mutex<Vec<Event>>>;

        fn fetched(log: &Log) -> Vec<Range<u64>> {
            log.lock()
                .unwrap()
                .iter()
                .filter_map(|e| match e {
                    Event::Fetch(r) => Some(r.clone()),
                    Event::Ask(_) => None,
                })
                .flatten()
                .collect()
        }

        /// Decrements the live count when the stalled fetch holding it is dropped.
        struct StallGuard(Arc<AtomicUsize>);

        impl Drop for StallGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        /// An in-memory file that logs every fetch, and can fail or stall the
        /// fetches that include a range starting at a given offset.
        #[derive(Clone)]
        struct MemReader {
            data: Bytes,
            log: Log,
            fail_at: Option<u64>,
            failures_left: Arc<AtomicUsize>,
            stall_at: Option<u64>,
            stalled: Arc<AtomicUsize>,
        }

        impl MemReader {
            fn new(data: Bytes) -> Self {
                Self {
                    data,
                    log: Log::default(),
                    fail_at: None,
                    failures_left: Arc::new(AtomicUsize::new(0)),
                    stall_at: None,
                    stalled: Arc::new(AtomicUsize::new(0)),
                }
            }
        }

        impl AsyncFileReader for MemReader {
            fn get_bytes(
                &mut self,
                range: Range<u64>,
            ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
                Box::pin(async move { Ok(self.get_byte_ranges(vec![range]).await?.remove(0)) })
            }

            fn get_byte_ranges(
                &mut self,
                ranges: Vec<Range<u64>>,
            ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
                self.log.lock().unwrap().push(Event::Fetch(ranges.clone()));
                let hits =
                    |at: Option<u64>| at.is_some_and(|at| ranges.iter().any(|r| r.start == at));
                if hits(self.fail_at)
                    && self
                        .failures_left
                        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                        .is_ok()
                {
                    return Box::pin(futures::future::ready(Err(
                        parquet::errors::ParquetError::General("injected failure".to_string()),
                    )));
                }
                if hits(self.stall_at) {
                    self.stalled.fetch_add(1, Ordering::SeqCst);
                    let guard = StallGuard(self.stalled.clone());
                    return Box::pin(async move {
                        let _guard = guard;
                        futures::future::pending().await
                    });
                }
                let out = ranges
                    .iter()
                    .map(|r| self.data.slice(r.start as usize..r.end as usize))
                    .collect();
                Box::pin(futures::future::ready(Ok(out)))
            }

            fn get_metadata<'a>(
                &'a mut self,
                _options: Option<&'a ArrowReaderOptions>,
            ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
                Box::pin(futures::future::ready(Err(
                    parquet::errors::ParquetError::General("not used".to_string()),
                )))
            }
        }

        /// Logs what the stream asks for before passing it on.
        struct AskLog<R> {
            inner: R,
            log: Log,
        }

        impl<R: AsyncFileReader> AsyncFileReader for AskLog<R> {
            fn get_bytes(
                &mut self,
                range: Range<u64>,
            ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
                self.log
                    .lock()
                    .unwrap()
                    .push(Event::Ask(vec![range.clone()]));
                self.inner.get_bytes(range)
            }

            fn get_byte_ranges(
                &mut self,
                ranges: Vec<Range<u64>>,
            ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
                self.log.lock().unwrap().push(Event::Ask(ranges.clone()));
                self.inner.get_byte_ranges(ranges)
            }

            fn get_metadata<'a>(
                &'a mut self,
                options: Option<&'a ArrowReaderOptions>,
            ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
                self.inner.get_metadata(options)
            }
        }

        fn prefetching(
            inner: MemReader,
            meta: &ArrowReaderMetadata,
            row_groups: Vec<usize>,
            filtered: bool,
        ) -> AskLog<PrefetchingReader<MemReader>> {
            prefetching_with(
                inner,
                meta,
                ReadPlan {
                    row_groups,
                    filtered,
                    partly_selected: BTreeSet::new(),
                },
            )
        }

        fn prefetching_with(
            inner: MemReader,
            meta: &ArrowReaderMetadata,
            plan: ReadPlan,
        ) -> AskLog<PrefetchingReader<MemReader>> {
            let log = inner.log.clone();
            let plan = ReadPlanCell::new(OnceLock::from(plan));
            AskLog {
                inner: PrefetchingReader::new(inner, meta.metadata().clone(), plan),
                log,
            }
        }

        #[derive(Clone, Default)]
        struct Scan {
            projection: Option<Vec<usize>>,
            row_groups: Option<Vec<usize>>,
            /// Keeps the rows whose `id` passes.
            filter: Option<fn(i64) -> bool>,
            selection: Option<RowSelection>,
        }

        impl Scan {
            fn with_projection(mut self, projection: Vec<usize>) -> Self {
                self.projection = Some(projection);
                self
            }

            fn with_groups(mut self, row_groups: Vec<usize>) -> Self {
                self.row_groups = Some(row_groups);
                self
            }

            fn with_filter(mut self, keep: fn(i64) -> bool) -> Self {
                self.filter = Some(keep);
                self
            }

            fn with_selection(mut self, selection: RowSelection) -> Self {
                self.selection = Some(selection);
                self
            }

            fn read_order(&self, meta: &ArrowReaderMetadata) -> Vec<usize> {
                self.row_groups
                    .clone()
                    .unwrap_or_else(|| (0..meta.metadata().num_row_groups()).collect())
            }

            fn stream<R: AsyncFileReader + Unpin + Send + 'static>(
                &self,
                reader: R,
                meta: &ArrowReaderMetadata,
            ) -> parquet::arrow::async_reader::ParquetRecordBatchStream<R> {
                let mut builder =
                    ParquetRecordBatchStreamBuilder::new_with_metadata(reader, meta.clone());
                if let Some(projection) = &self.projection {
                    let mask =
                        ProjectionMask::roots(builder.parquet_schema(), projection.iter().copied());
                    builder = builder.with_projection(mask);
                }
                if let Some(row_groups) = &self.row_groups {
                    builder = builder.with_row_groups(row_groups.clone());
                }
                if let Some(selection) = &self.selection {
                    builder = builder.with_row_selection(selection.clone());
                }
                if let Some(keep) = self.filter {
                    let mask = ProjectionMask::roots(builder.parquet_schema(), [0]);
                    let predicate = ArrowPredicateFn::new(mask, move |batch| {
                        let ids = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .expect("id is Int64");
                        Ok(ids
                            .values()
                            .iter()
                            .map(|&id| Some(keep(id)))
                            .collect::<BooleanArray>())
                    });
                    builder = builder.with_row_filter(RowFilter::new(vec![Box::new(predicate)]));
                }
                builder.build().unwrap()
            }

            /// Yields between batches, standing in for a consumer's decode work,
            /// so that a spawned prefetch runs on a current-thread runtime.
            async fn collect<R: AsyncFileReader + Unpin + Send + 'static>(
                &self,
                reader: R,
                meta: &ArrowReaderMetadata,
            ) -> parquet::errors::Result<Vec<RecordBatch>> {
                let mut stream = self.stream(reader, meta);
                let mut out = Vec::new();
                while let Some(batch) = stream.next().await {
                    out.push(batch?);
                    yield_a_few().await;
                }
                Ok(out)
            }
        }

        async fn yield_a_few() {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }

        /// Reads `scan` with and without the prefetch and asserts the batches
        /// match, returning the prefetching read's log.
        async fn assert_same_batches(data: &Bytes, meta: &ArrowReaderMetadata, scan: &Scan) -> Log {
            let plain = scan
                .collect(MemReader::new(data.clone()), meta)
                .await
                .unwrap();
            let reader = MemReader::new(data.clone());
            let log = reader.log.clone();
            let prefetched = scan
                .collect(
                    prefetching(reader, meta, scan.read_order(meta), scan.filter.is_some()),
                    meta,
                )
                .await
                .unwrap();
            assert_eq!(prefetched, plain);
            log
        }

        #[tokio::test]
        async fn prefetched_reads_match_plain_reads() {
            let data = parquet_bytes(5);
            // Rows 13..17 and 37..40 only: groups 0, 2 and 4 select nothing.
            let selection = RowSelection::from(vec![
                RowSelector::skip(13),
                RowSelector::select(4),
                RowSelector::skip(20),
                RowSelector::select(3),
                RowSelector::skip(10),
            ]);
            let cases = [
                ("all", Scan::default()),
                ("projection", Scan::default().with_projection(vec![1])),
                (
                    "row filter on an unprojected column",
                    Scan::default()
                        .with_projection(vec![1, 2])
                        .with_filter(|id| id % 3 == 0),
                ),
                (
                    "row filter that rules out whole groups",
                    Scan::default().with_filter(|id| id >= 35),
                ),
                (
                    "non-contiguous groups",
                    Scan::default().with_groups(vec![0, 2, 4]),
                ),
                (
                    "groups out of file order",
                    Scan::default().with_groups(vec![4, 1, 3]),
                ),
                (
                    "row filter over selected groups",
                    Scan::default()
                        .with_groups(vec![1, 3])
                        .with_filter(|id| id % 2 == 1),
                ),
                (
                    "a repeated group",
                    Scan::default().with_groups(vec![1, 1, 3]),
                ),
                ("one group", Scan::default().with_groups(vec![3])),
                ("no groups", Scan::default().with_groups(vec![])),
                ("row selection", Scan::default().with_selection(selection)),
            ];
            // With the page index, a selection or filter makes the stream ask
            // for page ranges inside a chunk; without it, whole chunks.
            for page_index in [false, true] {
                let meta = metadata(&data, page_index);
                for (name, scan) in &cases {
                    let log = assert_same_batches(&data, &meta, scan).await;
                    if scan.row_groups.as_ref().is_some_and(|rg| rg.is_empty()) {
                        assert!(
                            log.lock().unwrap().is_empty(),
                            "{name}: an empty selection reads nothing"
                        );
                    }
                }
            }
        }

        /// Every chunk of `row_groups` reached the file before the stream asked
        /// for it.
        fn assert_fetched_ahead(
            log: &Log,
            meta: &ArrowReaderMetadata,
            row_groups: Range<usize>,
            columns: &[usize],
        ) {
            let events = log.lock().unwrap().clone();
            let first = |want: &Range<u64>, ask: bool| {
                events.iter().position(|e| match e {
                    Event::Ask(r) if ask => r.contains(want),
                    Event::Fetch(r) if !ask => r.contains(want),
                    _ => false,
                })
            };
            for row_group in row_groups {
                for &column in columns {
                    let want = chunk(meta.metadata(), row_group, column);
                    let fetch = first(&want, false).expect("the chunk was fetched");
                    let ask = first(&want, true).expect("the stream asked for the chunk");
                    assert!(
                        fetch < ask,
                        "row group {row_group} column {column} was not fetched ahead"
                    );
                }
            }
        }

        #[tokio::test]
        async fn next_row_group_is_fetched_before_the_stream_asks_for_it() {
            let data = parquet_bytes(5);
            let meta = metadata(&data, false);
            let log = assert_same_batches(&data, &meta, &Scan::default()).await;
            assert_fetched_ahead(&log, &meta, 1..5, &[0, 1, 2]);

            // Each chunk reached the file once, whole: the first group by the
            // stream's own request, every later one by the prefetch.
            let mut expected: Vec<Range<u64>> = (0..5)
                .flat_map(|rg| (0..3).map(move |c| (rg, c)))
                .map(|(rg, c)| chunk(meta.metadata(), rg, c))
                .collect();
            let mut actual = fetched(&log);
            expected.sort_by_key(|r| r.start);
            actual.sort_by_key(|r| r.start);
            assert_eq!(actual, expected);
        }

        /// With a row filter, the filter column (asked for first in every
        /// group) is fetched ahead, and the projection columns on demand: a
        /// group the filter rules out never has them fetched by the stream, so
        /// the prefetch must not fetch them either. No chunk is fetched twice.
        #[tokio::test]
        async fn a_filtered_read_fetches_no_more_than_a_plain_read() {
            let data = parquet_bytes(5);
            let meta = metadata(&data, false);
            let bytes = |log: &Log| fetched(log).iter().map(|r| r.end - r.start).sum::<u64>();
            let filters: [fn(i64) -> bool; 3] =
                [|id| id % 2 == 0, |id| id < 10, |id| !(10..40).contains(&id)];
            for (i, filter) in filters.into_iter().enumerate() {
                let scan = Scan::default()
                    .with_projection(vec![1, 2])
                    .with_filter(filter);
                let plain = MemReader::new(data.clone());
                let plain_log = plain.log.clone();
                scan.collect(plain, &meta).await.unwrap();
                let log = assert_same_batches(&data, &meta, &scan).await;
                assert!(
                    bytes(&log) <= bytes(&plain_log),
                    "prefetched {} bytes, plain read {}",
                    bytes(&log),
                    bytes(&plain_log)
                );
                // Only the first filter yields a batch, and with it a chance
                // for the prefetch to run, from every group.
                if i == 0 {
                    assert_fetched_ahead(&log, &meta, 1..5, &[0]);
                }

                let mut counts: HashMap<Range<u64>, usize> = HashMap::new();
                for range in fetched(&log) {
                    *counts.entry(range).or_default() += 1;
                }
                assert!(counts.values().all(|&n| n == 1), "refetched: {counts:?}");
            }
        }

        /// Buffers are held for the group the stream is on and the next one
        /// only.
        #[tokio::test]
        async fn prefetched_buffers_stay_within_one_group_ahead() {
            let data = parquet_bytes(5);
            let meta = metadata(&data, false);
            let mut reader =
                prefetching(MemReader::new(data), &meta, (0..5).collect(), false).inner;
            for rg in 0..5 {
                let ranges = (0..3).map(|c| chunk(meta.metadata(), rg, c)).collect();
                reader.get_byte_ranges(ranges).await.unwrap();
                yield_a_few().await;
                let held: Vec<usize> = reader.prefetched.iter().map(|p| p.position).collect();
                assert!(
                    held.iter().all(|&p| p == rg || p == rg + 1),
                    "on group {rg}, holding {held:?}"
                );
            }
        }

        /// A seed serves its row group's chunks, including page ranges inside
        /// them, without fetching them, and is released once the stream asks
        /// for bytes outside that row group.
        #[tokio::test]
        async fn a_seed_serves_its_row_group_and_is_released_after_it() {
            let data = parquet_bytes(2);
            let meta = metadata(&data, false);
            let rg0: Vec<Range<u64>> = (0..3).map(|c| chunk(meta.metadata(), 0, c)).collect();
            let rg1: Vec<Range<u64>> = (0..3).map(|c| chunk(meta.metadata(), 1, c)).collect();
            let seed = SeededRowGroup {
                file_size: data.len() as u64,
                span: rg0.iter().map(|r| r.start).min().unwrap()
                    ..rg0.iter().map(|r| r.end).max().unwrap(),
                chunks: rg0
                    .iter()
                    .map(|r| (r.clone(), data.slice(r.start as usize..r.end as usize)))
                    .collect(),
            };
            let inner = MemReader::new(data.clone());
            let log = inner.log.clone();
            let mut reader = prefetching(inner, &meta, vec![0, 1], false)
                .inner
                .with_seed(Some(seed));

            let inside = rg0[1].start + 1..rg0[1].end - 1;
            let got = reader
                .get_byte_ranges(vec![rg0[0].clone(), inside.clone()])
                .await
                .unwrap();
            assert_eq!(
                got[0],
                data.slice(rg0[0].start as usize..rg0[0].end as usize)
            );
            assert_eq!(
                got[1],
                data.slice(inside.start as usize..inside.end as usize)
            );
            assert!(
                fetched(&log)
                    .iter()
                    .all(|f| !rg0.iter().any(|c| contains(c, f))),
                "a seeded range reached the file"
            );
            assert!(reader.seed.is_some(), "still on the seeded row group");

            reader.get_byte_ranges(rg1.clone()).await.unwrap();
            assert!(reader.seed.is_none(), "kept after the stream moved on");
        }

        /// With the page index, a selection asks for page ranges inside each
        /// chunk. Later groups are still fetched as whole chunks, once, and the
        /// page ranges are cut from them.
        #[tokio::test]
        async fn page_ranges_are_served_from_prefetched_chunks() {
            let data = parquet_bytes(4);
            let meta = metadata(&data, true);
            // Rows 4 and 5 of every group: the third two-row page.
            let selection = RowSelection::from(
                (0..4)
                    .flat_map(|_| {
                        [
                            RowSelector::skip(4),
                            RowSelector::select(2),
                            RowSelector::skip(4),
                        ]
                    })
                    .collect::<Vec<_>>(),
            );
            let scan = Scan::default().with_selection(selection);
            let log = assert_same_batches(&data, &meta, &scan).await;

            let later_chunks: Vec<Range<u64>> = (1..4)
                .flat_map(|rg| (0..3).map(move |c| (rg, c)))
                .map(|(rg, c)| chunk(meta.metadata(), rg, c))
                .collect();
            let asked_sub_ranges = log.lock().unwrap().iter().any(|e| match e {
                Event::Ask(ranges) => ranges.iter().any(|r| {
                    later_chunks
                        .iter()
                        .any(|c| contains(c, r) && (r.start, r.end) != (c.start, c.end))
                }),
                Event::Fetch(_) => false,
            });
            assert!(
                asked_sub_ranges,
                "the selection did not ask for page ranges"
            );

            let mut later_fetches: Vec<Range<u64>> = fetched(&log)
                .into_iter()
                .filter(|r| later_chunks.iter().any(|c| contains(c, r)))
                .collect();
            later_fetches.sort_by_key(|r| r.start);
            let mut expected = later_chunks.clone();
            expected.sort_by_key(|r| r.start);
            assert_eq!(later_fetches, expected);
        }

        /// A selection is split at row-group boundaries: a group it keeps
        /// whole, one it keeps part of, and one it keeps nothing of, which
        /// the stream skips and so leaves the read order.
        #[test]
        fn a_selection_is_split_by_row_group() {
            let selection = RowSelection::from(vec![
                RowSelector::skip(13),
                RowSelector::select(4),
                RowSelector::skip(13),
                RowSelector::select(13),
                RowSelector::skip(7),
            ]);
            assert_eq!(
                rows_selected_per_row_group(&selection, [10; 5]),
                vec![(0, 10), (4, 10), (0, 10), (10, 10), (3, 10)]
            );
            assert_eq!(
                rows_selected_per_row_group(
                    &RowSelection::from(vec![RowSelector::select(5)]),
                    [10]
                ),
                vec![(5, 10)],
                "rows past the end of the selection are not selected"
            );

            let data = parquet_bytes(5);
            let meta = metadata(&data, true);
            let plan = ReadPlan::new(meta.metadata(), (0..5).collect(), false, Some(&selection));
            assert_eq!(plan.row_groups, vec![1, 3, 4]);
            assert_eq!(plan.partly_selected, BTreeSet::from([1, 4]));
            let plan = ReadPlan::new(meta.metadata(), vec![4, 2], true, None);
            assert_eq!(plan.row_groups, vec![4, 2]);
            assert!(plan.partly_selected.is_empty());
        }

        /// A selection that skips one page of one row group keeps the
        /// prefetch for every row group it reads whole: those are fetched
        /// ahead as whole chunks, once, while the group it reads part of is
        /// fetched page by page and its skipped page never.
        #[tokio::test]
        async fn a_page_selection_prefetches_the_row_groups_it_keeps_whole() {
            let data = parquet_bytes(5);
            let meta = metadata(&data, true);
            // Every row but the first page (two rows) of group 2.
            let selection = RowSelection::from(vec![
                RowSelector::select(20),
                RowSelector::skip(2),
                RowSelector::select(28),
            ]);
            let plan = ReadPlan::new(meta.metadata(), (0..5).collect(), false, Some(&selection));
            assert_eq!(plan.partly_selected, BTreeSet::from([2]));

            let scan = Scan::default().with_selection(selection);
            let plain = scan
                .collect(MemReader::new(data.clone()), &meta)
                .await
                .unwrap();
            let reader = MemReader::new(data.clone());
            let log = reader.log.clone();
            let prefetched = scan
                .collect(prefetching_with(reader, &meta, plan), &meta)
                .await
                .unwrap();
            assert_eq!(prefetched, plain);

            let events = log.lock().unwrap().clone();
            let first = |chunk: &Range<u64>, ask: bool| {
                events.iter().position(|e| match e {
                    Event::Ask(r) if ask => r.iter().any(|r| contains(chunk, r)),
                    Event::Fetch(r) if !ask => r.iter().any(|r| contains(chunk, r)),
                    _ => false,
                })
            };
            let fetches = fetched(&log);
            for rg in [1, 3, 4] {
                for column in 0..3 {
                    let whole = chunk(meta.metadata(), rg, column);
                    let fetch = first(&whole, false).expect("the chunk was fetched");
                    let ask = first(&whole, true).expect("the stream asked for the chunk");
                    assert!(
                        fetch < ask,
                        "row group {rg} column {column} not fetched ahead"
                    );
                    assert_eq!(
                        fetches
                            .iter()
                            .filter(|r| contains(&whole, r))
                            .collect::<Vec<_>>(),
                        vec![&whole],
                        "row group {rg} column {column}: fetched whole, once"
                    );
                }
            }
            let offset_index = meta.metadata().offset_index().unwrap();
            for (column, pages) in offset_index[2].iter().enumerate() {
                let whole = chunk(meta.metadata(), 2, column);
                assert!(
                    !fetches.contains(&whole),
                    "column {column} of the partly selected group was fetched whole"
                );
                let page = &pages.page_locations()[0];
                let skipped =
                    page.offset as u64..page.offset as u64 + page.compressed_page_size as u64;
                assert!(
                    fetches
                        .iter()
                        .all(|r| r.end <= skipped.start || skipped.end <= r.start),
                    "column {column}: the skipped page was fetched"
                );
            }
        }

        /// A failed prefetch falls back to a normal fetch; only when that fails
        /// too does the read return the error.
        #[tokio::test]
        async fn a_failed_prefetch_falls_back_to_a_normal_fetch() {
            let data = parquet_bytes(3);
            let meta = metadata(&data, false);
            let plain = Scan::default()
                .collect(MemReader::new(data.clone()), &meta)
                .await
                .unwrap();
            let target = chunk(meta.metadata(), 1, 0);
            for failures in [1, 2] {
                let mut reader = MemReader::new(data.clone());
                reader.fail_at = Some(target.start);
                reader.failures_left.store(failures, Ordering::SeqCst);
                let log = reader.log.clone();
                let result = Scan::default()
                    .collect(prefetching(reader, &meta, vec![0, 1, 2], false), &meta)
                    .await;
                let tries = fetched(&log).iter().filter(|r| **r == target).count();
                assert_eq!(tries, 2, "the failed prefetch, then the normal fetch");
                match result {
                    Ok(batches) if failures == 1 => assert_eq!(batches, plain),
                    Err(e) if failures == 2 => assert!(e.to_string().contains("injected")),
                    other => panic!("{failures} failures: {other:?}"),
                }
            }
        }

        #[tokio::test]
        async fn dropping_the_stream_aborts_an_in_flight_prefetch() {
            let data = parquet_bytes(3);
            let meta = metadata(&data, false);
            let mut reader = MemReader::new(data.clone());
            reader.stall_at = Some(chunk(meta.metadata(), 1, 0).start);
            let stalled = reader.stalled.clone();

            let mut stream =
                Scan::default().stream(prefetching(reader, &meta, vec![0, 1, 2], false), &meta);
            stream.next().await.unwrap().unwrap();
            yield_a_few().await;
            assert_eq!(
                stalled.load(Ordering::SeqCst),
                1,
                "the prefetch is in flight"
            );

            drop(stream);
            yield_a_few().await;
            assert_eq!(
                stalled.load(Ordering::SeqCst),
                0,
                "the prefetch was aborted"
            );
        }

        /// Through the base-file reader: the selection decided in
        /// `apply_options` is the prefetch's read order, so a read that skips
        /// row groups fetches exactly the chunks of the groups it reads.
        #[tokio::test]
        async fn read_stream_prefetches_only_the_selected_row_groups() {
            let dir = tempfile::tempdir().unwrap();
            let data = parquet_bytes(5);
            std::fs::write(dir.path().join("multi.parquet"), &data).unwrap();
            let storage =
                Storage::new_with_base_url(Url::from_directory_path(dir.path()).unwrap()).unwrap();
            let volume = storage.read_volume();
            let reader = ParquetBaseFileReader::new(storage);

            let keep = vec![0, 2, 4];
            let selector = keep.clone();
            let opts = BaseFileReadOptions::default()
                .with_projection(["id", "value"])
                .with_row_group_selector(Arc::new(move |_| Some(selector.clone())));
            let mut stream = reader
                .read_stream("multi.parquet", opts)
                .await
                .unwrap()
                .into_stream();
            let mut batches = Vec::new();
            while let Some(batch) = stream.next().await {
                batches.push(batch.unwrap());
                yield_a_few().await;
            }

            let meta = metadata(&data, false);
            let scan = Scan::default()
                .with_projection(vec![0, 2])
                .with_groups(keep.clone());
            let plain = scan
                .collect(MemReader::new(data.clone()), &meta)
                .await
                .unwrap();
            assert_eq!(batches, plain);

            let selected_bytes: u64 = keep
                .iter()
                .flat_map(|&rg| [0, 2].map(|c| chunk(meta.metadata(), rg, c)))
                .map(|r| r.end - r.start)
                .sum();
            assert_eq!(
                volume.bytes_read.load(Ordering::Relaxed),
                selected_bytes,
                "each selected chunk once, and nothing from the skipped groups"
            );
            assert_eq!(
                volume.io_calls.load(Ordering::Relaxed),
                keep.len() as u64,
                "the first group's own request plus one prefetch per later group"
            );
        }

        /// [`PartSource`] over an `AsyncFileReader`, so the split can be driven
        /// by the in-memory readers here.
        #[derive(Clone)]
        struct ViaReader<R>(R);

        impl<R: AsyncFileReader + Clone + Sync + 'static> PartSource for ViaReader<R> {
            type Opened = ();

            fn open(
                &self,
                _: Range<u64>,
            ) -> BoxFuture<'static, parquet::errors::Result<Option<()>>> {
                Box::pin(futures::future::ready(Ok(Some(()))))
            }

            fn fill(
                &self,
                _: &(),
                range: Range<u64>,
                mut dst: bytes::BytesMut,
            ) -> BoxFuture<'static, parquet::errors::Result<bytes::BytesMut>> {
                let mut reader = self.0.clone();
                Box::pin(async move {
                    let data = reader.get_bytes(range.clone()).await?;
                    if data.len() != dst.len() {
                        return Err(mis_sized_part(&range, data.len()));
                    }
                    dst.copy_from_slice(&data);
                    Ok(dst)
                })
            }

            fn read_whole(
                &self,
                _: &(),
                ranges: Vec<Range<u64>>,
            ) -> BoxFuture<'static, parquet::errors::Result<Vec<Bytes>>> {
                let mut reader = self.0.clone();
                Box::pin(async move { reader.get_byte_ranges(ranges).await })
            }
        }

        fn split_over<R: AsyncFileReader + Clone + Sync + 'static>(
            inner: R,
            part_size: u64,
        ) -> SplittingReader<R, ViaReader<R>> {
            SplittingReader {
                parts: ViaReader(inner.clone()),
                inner,
                part_size,
                max_gap: object_store::OBJECT_STORE_COALESCE_DEFAULT,
                batch_small: false,
            }
        }

        fn splitting(
            inner: MemReader,
            part_size: u64,
        ) -> SplittingReader<MemReader, ViaReader<MemReader>> {
            split_over(inner, part_size)
        }

        /// Counts the `get_bytes` calls in flight, each held over a few
        /// yields, and changes each answer's length by `resize` bytes.
        #[derive(Clone)]
        struct Probe {
            inner: MemReader,
            resize: isize,
            live: Arc<AtomicUsize>,
            peak: Arc<AtomicUsize>,
        }

        impl Probe {
            fn new(inner: MemReader, resize: isize) -> Self {
                Self {
                    inner,
                    resize,
                    live: Arc::default(),
                    peak: Arc::default(),
                }
            }
        }

        impl AsyncFileReader for Probe {
            fn get_bytes(
                &mut self,
                range: Range<u64>,
            ) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
                Box::pin(async move {
                    let now = self.live.fetch_add(1, Ordering::SeqCst) + 1;
                    self.peak.fetch_max(now, Ordering::SeqCst);
                    yield_a_few().await;
                    let data = self.inner.get_bytes(range).await?;
                    self.live.fetch_sub(1, Ordering::SeqCst);
                    let mut data = data.to_vec();
                    data.resize(data.len().saturating_add_signed(self.resize), 0);
                    Ok(Bytes::from(data))
                })
            }

            fn get_byte_ranges(
                &mut self,
                ranges: Vec<Range<u64>>,
            ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
                self.inner.get_byte_ranges(ranges)
            }

            fn get_metadata<'a>(
                &'a mut self,
                options: Option<&'a ArrowReaderOptions>,
            ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
                self.inner.get_metadata(options)
            }
        }

        fn pattern(len: usize) -> Bytes {
            Bytes::from((0..len).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
        }

        fn slices(data: &Bytes, ranges: &[Range<u64>]) -> Vec<Bytes> {
            ranges
                .iter()
                .map(|r| data.slice(r.start as usize..r.end as usize))
                .collect()
        }

        /// Column chunks larger than the part size are fetched in parts, and
        /// the batches match an unsplit read, with and without the prefetch
        /// and the page index.
        #[tokio::test]
        async fn split_reads_match_unsplit_reads() {
            const PART: u64 = 32;
            let data = parquet_bytes(5);
            let selection = RowSelection::from(vec![
                RowSelector::skip(13),
                RowSelector::select(4),
                RowSelector::skip(33),
            ]);
            let cases = [
                Scan::default(),
                Scan::default().with_projection(vec![1]),
                Scan::default()
                    .with_projection(vec![1, 2])
                    .with_filter(|id| id % 3 == 0),
                Scan::default().with_groups(vec![4, 1, 3]),
                Scan::default().with_selection(selection),
            ];
            for page_index in [false, true] {
                let meta = metadata(&data, page_index);
                let first = chunk(meta.metadata(), 0, 1);
                assert!(first.end - first.start > 2 * PART, "chunks span parts");
                for scan in &cases {
                    let plain = scan
                        .collect(MemReader::new(data.clone()), &meta)
                        .await
                        .unwrap();
                    let reader = MemReader::new(data.clone());
                    let log = reader.log.clone();
                    let split = scan
                        .collect(splitting(reader.clone(), PART), &meta)
                        .await
                        .unwrap();
                    assert_eq!(split, plain);
                    let plan = ReadPlanCell::new(OnceLock::from(ReadPlan {
                        row_groups: scan.read_order(&meta),
                        filtered: scan.filter.is_some(),
                        partly_selected: BTreeSet::new(),
                    }));
                    let reader = PrefetchingReader::new(
                        splitting(reader, PART),
                        meta.metadata().clone(),
                        plan,
                    );
                    assert_eq!(scan.collect(reader, &meta).await.unwrap(), plain);
                    assert!(
                        fetched(&log).iter().all(|r| r.end - r.start <= PART),
                        "a range larger than a part reached the file"
                    );
                }
            }
        }

        /// A range larger than the part size is fetched as parts that tile it
        /// exactly, at most `MAX_PARTS_IN_FLIGHT` at once.
        #[tokio::test]
        async fn a_large_range_is_fetched_as_concurrent_parts_that_tile_it() {
            let data = pattern(2000);
            let want = 50..1950;
            let mut reader = splitting(MemReader::new(data.clone()), 100);
            let log = reader.inner.log.clone();
            let got = reader.get_bytes(want.clone()).await.unwrap();
            assert_eq!(got, data.slice(50..1950));
            let mut parts = fetched(&log);
            parts.sort_by_key(|r| r.start);
            assert_eq!(parts.len(), 19);
            assert!(parts.iter().all(|r| r.end - r.start <= 100));
            assert_eq!(parts.first().map(|r| r.start), Some(want.start));
            assert_eq!(parts.last().map(|r| r.end), Some(want.end));
            assert!(
                parts.windows(2).all(|w| w[0].end == w[1].start),
                "parts overlap or leave gaps: {parts:?}"
            );

            // Parts that take a while overlap, up to the bound.
            let probe = Probe::new(MemReader::new(data.clone()), 0);
            let peak = probe.peak.clone();
            let mut reader = split_over(probe, 100);
            assert_eq!(reader.get_bytes(want.clone()).await.unwrap(), got);
            assert_eq!(peak.load(Ordering::SeqCst), MAX_PARTS_IN_FLIGHT);
        }

        /// A stalled part holds no slot hostage: every part after it still
        /// starts.
        #[tokio::test]
        async fn a_stalled_part_does_not_hold_back_the_parts_after_it() {
            let mut stalling = MemReader::new(pattern(2000));
            stalling.stall_at = Some(50);
            let log = stalling.log.clone();
            let mut reader = splitting(stalling, 100);
            let mut call = reader.get_byte_ranges(vec![50..1000, 1000..1950]);
            assert!(futures::FutureExt::now_or_never(&mut call).is_none());
            assert_eq!(fetched(&log).len(), 19, "every part was requested");
        }

        /// A part that comes back short or long fails the call rather than
        /// shifting the bytes after it.
        #[tokio::test]
        async fn a_mis_sized_part_fails_the_call() {
            for resize in [-1, 1] {
                let mut reader = split_over(Probe::new(MemReader::new(pattern(1000)), resize), 100);
                let err = reader
                    .get_byte_ranges(vec![0..400, 400..1000])
                    .await
                    .unwrap_err();
                assert!(err.to_string().contains("returned"), "{resize}: {err}");
            }
        }

        /// Random range sets, sorted or not, with duplicates, empty ranges,
        /// ranges ending at EOF, and ranges far enough apart to coalesce into
        /// more than one range, read the same split as sliced directly.
        #[tokio::test]
        async fn split_reads_return_the_requested_bytes() {
            let data = pattern(4 * 1024 * 1024);
            let len = data.len() as u64;
            let bases = [0, 2 * 1024 * 1024, len - 600];
            let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
            let mut next = |bound: u64| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                seed % bound
            };
            for round in 0..200 {
                let part_size = [1, 3, 7, 64, 100][round % 5];
                let mut ranges: Vec<Range<u64>> = (0..1 + next(8))
                    .map(|_| {
                        let start = (bases[next(3) as usize] + next(600)).min(len);
                        let end = match next(4) {
                            0 => start,
                            1 if start >= bases[2] => len,
                            2 => (start / part_size + 1 + next(3)) * part_size,
                            _ => start + next(400),
                        };
                        start..end.min(len)
                    })
                    .collect();
                if let Some(first) = ranges.first().cloned() {
                    ranges.push(first);
                }
                if round % 7 == 0 {
                    ranges.push(len..len);
                }
                let mut reader = splitting(MemReader::new(data.clone()), part_size);
                let got = reader.get_byte_ranges(ranges.clone()).await.unwrap();
                assert_eq!(got, slices(&data, &ranges), "{ranges:?} at {part_size}");
            }
        }

        /// Over a real object store, a split read returns what an unsplit
        /// one does, with streamed parts and with parts read from a local
        /// file.
        #[tokio::test]
        async fn split_reads_over_an_object_store_match_unsplit_reads() {
            let data = parquet_bytes(5);
            let dir = tempfile::tempdir().unwrap();
            let path = ObjPath::from("multi.parquet");
            let memory: Arc<dyn object_store::ObjectStore> =
                Arc::new(object_store::memory::InMemory::new());
            let local: Arc<dyn object_store::ObjectStore> = Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            );
            for store in [&memory, &local] {
                store.put(&path, data.clone().into()).await.unwrap();
            }
            let local_store = local;
            let object_reader =
                ObjectStoreReader::new(memory.clone(), path.clone(), data.len() as u64);
            let cases = [
                Scan::default(),
                Scan::default()
                    .with_projection(vec![1, 2])
                    .with_filter(|id| id % 3 == 0),
            ];
            for page_index in [false, true] {
                let meta = metadata(&data, page_index);
                for scan in &cases {
                    let plain = scan.collect(object_reader.clone(), &meta).await.unwrap();
                    for local in [false, true] {
                        let split = SplittingReader {
                            inner: object_reader.clone(),
                            parts: StoreParts {
                                store: if local { &local_store } else { &memory }.clone(),
                                path: path.clone(),
                                local,
                                permits: local_part_permits(),
                                reads: Default::default(),
                            },
                            part_size: 32,
                            max_gap: if local { 0 } else { 1024 },
                            batch_small: local,
                        };
                        assert_eq!(scan.collect(split, &meta).await.unwrap(), plain);
                    }
                }
            }
        }

        /// Open `range` through `parts` and read it as one part.
        async fn fill_one(
            parts: &StoreParts,
            range: Range<u64>,
            dst: bytes::BytesMut,
        ) -> parquet::errors::Result<bytes::BytesMut> {
            let opened = parts
                .open(range.clone())
                .await?
                .expect("a file or a remote store");
            parts.fill(&opened, range, dst).await
        }

        /// A part's body is copied into its slice as it streams in, across
        /// the several chunks a local file is read in. A body shorter than its
        /// slice fails rather than leaving the slice's tail unwritten, a slice
        /// of another length than its range fails before any request, and a
        /// failed request fails with the store's error.
        #[tokio::test]
        async fn a_store_part_fills_its_slice_from_a_streamed_body() {
            let dir = tempfile::tempdir().unwrap();
            let store: Arc<dyn object_store::ObjectStore> = Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            );
            let path = ObjPath::from("part.bin");
            let data = pattern(100_000);
            store.put(&path, data.clone().into()).await.unwrap();
            let parts = StoreParts {
                store,
                path,
                local: false,
                permits: local_part_permits(),
                reads: Default::default(),
            };

            let want = 1_000..90_000;
            let slice = bytes::BytesMut::zeroed((want.end - want.start) as usize);
            let filled = fill_one(&parts, want.clone(), slice).await.unwrap();
            assert_eq!(filled.freeze(), data.slice(1_000..90_000));

            let past_end = 90_000..110_000;
            let slice = bytes::BytesMut::zeroed((past_end.end - past_end.start) as usize);
            let err = fill_one(&parts, past_end, slice).await.unwrap_err();
            assert!(err.to_string().contains("returned 10000 bytes"), "{err}");

            let short_slice = bytes::BytesMut::zeroed(500);
            let err = fill_one(&parts, 0..1_000, short_slice).await.unwrap_err();
            assert!(err.to_string().contains("a slice of 500"), "{err}");

            let failing = StoreParts {
                store: Arc::new(crate::storage::fault::GetFails(parts.store.clone(), |_| {
                    true
                })),
                path: parts.path.clone(),
                local: false,
                permits: local_part_permits(),
                reads: Default::default(),
            };
            let err = fill_one(&failing, 0..1_000, bytes::BytesMut::zeroed(1_000))
                .await
                .unwrap_err();
            assert!(err.to_string().contains("get failed"), "{err}");
        }

        /// A local range is opened once and its parts are read from the file
        /// straight into their slices. A range past the end of the file fails,
        /// as does a slice of another length, and a failed request fails with
        /// the store's error.
        #[tokio::test]
        async fn local_parts_are_read_from_one_open_of_their_range() {
            use crate::storage::counting::CountingObjectStore;

            let dir = tempfile::tempdir().unwrap();
            let local: Arc<dyn object_store::ObjectStore> = Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            );
            let path = ObjPath::from("part.bin");
            let data = pattern(100_000);
            local.put(&path, data.clone().into()).await.unwrap();
            let (store, counts) = CountingObjectStore::new(local.clone());
            let parts = StoreParts {
                store,
                path: path.clone(),
                local: true,
                permits: local_part_permits(),
                reads: Default::default(),
            };

            let opened = parts.open(1_000..90_000).await.unwrap().unwrap();
            let mut filled = Vec::new();
            for part in [1_000..40_000, 40_000..90_000] {
                let slice = bytes::BytesMut::zeroed((part.end - part.start) as usize);
                filled.extend_from_slice(&parts.fill(&opened, part, slice).await.unwrap());
            }
            assert_eq!(Bytes::from(filled), data.slice(1_000..90_000));
            assert_eq!(counts.gets(), 1, "one open for the range's parts");
            assert_eq!(parts.reads[0].load(std::sync::atomic::Ordering::Relaxed), 2);

            let past_end = 90_000..110_000;
            let slice = bytes::BytesMut::zeroed((past_end.end - past_end.start) as usize);
            assert!(fill_one(&parts, past_end, slice).await.is_err());

            let short_slice = bytes::BytesMut::zeroed(500);
            let err = fill_one(&parts, 0..1_000, short_slice).await.unwrap_err();
            assert!(err.to_string().contains("a slice of 500"), "{err}");

            let failing = StoreParts {
                store: Arc::new(crate::storage::fault::GetFails(local, |_| true)),
                path,
                local: true,
                permits: local_part_permits(),
                reads: Default::default(),
            };
            let err = fill_one(&failing, 0..1_000, bytes::BytesMut::zeroed(1_000))
                .await
                .unwrap_err();
            assert!(err.to_string().contains("get failed"), "{err}");
        }

        /// A store under a `file://` URL that answers with a body rather than a
        /// file, such as one a caller supplies, has the call read by the inner
        /// reader: the requested ranges and the open's one byte, not the gap
        /// between two ranges far apart.
        #[tokio::test]
        async fn a_streaming_local_store_reads_only_the_requested_ranges() {
            use crate::storage::counting::CountingObjectStore;

            let part = LOCAL_PART_SIZE;
            let data = pattern(12 * part as usize);
            let path = ObjPath::from("part.bin");
            let (store, counts) =
                CountingObjectStore::new(Arc::new(object_store::memory::InMemory::new()));
            store.put(&path, data.clone().into()).await.unwrap();
            let storage = Storage::new_with_object_store(
                Url::parse("file:///t/").unwrap(),
                store.clone(),
                Arc::new(crate::config::HudiConfigs::empty()),
            );
            let mut reader = SplittingReader::for_storage(
                ObjectStoreReader::new(store, path.clone(), data.len() as u64),
                &storage,
                path,
            );
            let ranges = vec![0..2 * part, 10 * part..12 * part];
            let before = counts.bytes_read();
            let got = reader.get_byte_ranges(ranges.clone()).await.unwrap();
            assert_eq!(got, slices(&data, &ranges));
            assert_eq!(counts.bytes_read() - before, 4 * part as usize + 1);
        }

        /// A local part reads while it holds one of its permits: with every
        /// permit held it does not start, and it completes once one is released.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_local_part_reads_only_with_a_permit() {
            let dir = tempfile::tempdir().unwrap();
            let store: Arc<dyn object_store::ObjectStore> = Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            );
            let path = ObjPath::from("part.bin");
            let data = pattern(4096);
            store.put(&path, data.clone().into()).await.unwrap();
            // Its own permits, so holding them stalls no other test's reads.
            let permits = Arc::new(tokio::sync::Semaphore::new(1));
            let parts = StoreParts {
                store,
                path,
                local: true,
                permits: permits.clone(),
                reads: Default::default(),
            };
            let held = permits.clone().acquire_owned().await.unwrap();
            let read = tokio::spawn(async move {
                fill_one(&parts, 0..4096, bytes::BytesMut::zeroed(4096)).await
            });
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            assert!(!read.is_finished(), "the read started without a permit");
            drop(held);
            assert_eq!(read.await.unwrap().unwrap().freeze(), data);
        }

        /// A local split read reads exactly the requested ranges, each in
        /// parts of [`LOCAL_PART_SIZE`]: ranges a gap apart are not joined
        /// across it, ranges that touch are read as one.
        #[tokio::test]
        async fn a_local_split_read_reads_only_the_requested_ranges() {
            use crate::storage::counting::CountingObjectStore;

            let dir = tempfile::tempdir().unwrap();
            let data = pattern(4 * LOCAL_PART_SIZE as usize);
            let (store, counts) = CountingObjectStore::new(Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            ));
            let path = ObjPath::from("parts.bin");
            store.put(&path, data.clone().into()).await.unwrap();
            let storage = Storage::new_with_object_store(
                url::Url::from_directory_path(dir.path()).unwrap(),
                store.clone(),
                Arc::new(crate::config::HudiConfigs::empty()),
            );
            let mut reader = SplittingReader::for_storage(
                ObjectStoreReader::new(store, path.clone(), data.len() as u64),
                &storage,
                path,
            );
            let part = LOCAL_PART_SIZE;
            let ranges = vec![
                0..part + part / 2,
                part + part / 2 + 100..3 * part,
                3 * part..3 * part + 10,
            ];
            let counter = reader.parts.reads.clone();
            let reads = |n: usize| counter[n].load(std::sync::atomic::Ordering::Relaxed);
            let got = reader.get_byte_ranges(ranges.clone()).await.unwrap();
            assert_eq!(got, slices(&data, &ranges));
            let requested: u64 = ranges.iter().map(|r| r.end - r.start).sum();
            assert_eq!(reads(1) as u64, requested, "no gap is read");
            assert_eq!(reads(0), 2 + 2, "two coalesced ranges of two parts each");
            assert_eq!(counts.gets(), 1, "one open for the call");

            // Beside a split range, a hundred small ones, unsorted and one of
            // them empty, are read from the same one open.
            let (before, reads_before) = (counts.gets(), reads(0));
            let mut mixed: Vec<Range<u64>> = (0..100)
                .rev()
                .map(|i| 3 * part + i * 1000..3 * part + i * 1000 + 10)
                .collect();
            mixed.insert(50, 0..part + part / 2);
            mixed.push(3 * part + 500..3 * part + 500);
            let got = reader.get_byte_ranges(mixed.clone()).await.unwrap();
            assert_eq!(got, slices(&data, &mixed));
            assert_eq!(counts.gets() - before, 1, "one open for the call");
            assert_eq!(reads(0) - reads_before, 2 + 101, "two parts, 101 ranges");
        }

        /// A remote store keeps the split it had before local reads were split:
        /// parts of [`PART_SIZE`], ranges coalesced as `object_store` does, and
        /// every coalesced range a part of its own, so a call has at most
        /// [`MAX_PARTS_IN_FLIGHT`] requests in flight. Only the local filesystem
        /// reads small ranges in one call beside its smaller parts.
        #[test]
        fn only_local_storage_batches_small_ranges_and_splits_finer() {
            let dir = tempfile::tempdir().unwrap();
            let local = Url::from_directory_path(dir.path()).unwrap();
            let store: Arc<dyn object_store::ObjectStore> = Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(dir.path()).unwrap(),
            );
            let policy = |url: Url| {
                let storage = Storage::new_with_object_store(
                    url,
                    store.clone(),
                    Arc::new(crate::config::HudiConfigs::empty()),
                );
                let path = ObjPath::from("f.parquet");
                let reader = SplittingReader::for_storage(
                    ObjectStoreReader::new(store.clone(), path.clone(), 0),
                    &storage,
                    path,
                );
                (
                    reader.part_size,
                    reader.max_gap,
                    reader.batch_small,
                    reader.parts.local,
                )
            };
            assert_eq!(policy(local), (LOCAL_PART_SIZE, 0, true, true));
            assert_eq!(
                policy(Url::parse("s3://bucket/t").unwrap()),
                (
                    PART_SIZE,
                    object_store::OBJECT_STORE_COALESCE_DEFAULT,
                    false,
                    false
                )
            );
        }

        /// Coalesced ranges that fit in a part are read together in one call
        /// beside the parts of a split range, whatever order and however many
        /// the call asks for, an empty range included.
        #[tokio::test]
        async fn ranges_that_fit_in_a_part_are_read_in_one_call_beside_a_split() {
            let data = pattern(1000);
            let inner = MemReader::new(data.clone());
            let log = inner.log.clone();
            let mut reader = SplittingReader {
                parts: ViaReader(inner.clone()),
                inner,
                part_size: 100,
                max_gap: 0,
                batch_small: true,
            };
            let ranges = vec![500..520, 0..250, 320..330, 700..700, 300..310, 900..1000];
            let got = reader.get_byte_ranges(ranges.clone()).await.unwrap();
            assert_eq!(got, slices(&data, &ranges));
            let events = std::mem::take(&mut *log.lock().unwrap());
            let mut batches: Vec<Vec<Range<u64>>> = events
                .iter()
                .map(|e| match e {
                    Event::Fetch(r) => r.clone(),
                    other => panic!("{other:?}"),
                })
                .collect();
            batches.sort_by_key(|r| (r.len(), r[0].start));
            assert_eq!(
                batches,
                vec![
                    vec![0..84],
                    vec![84..168],
                    vec![168..250],
                    vec![300..310, 320..330, 500..520, 700..700, 900..1000],
                ]
            );
        }

        /// A call whose coalesced ranges all fit in a part reaches the inner
        /// reader unchanged; otherwise small ranges are coalesced before the
        /// split, so they cost no more requests than their coalesced range.
        #[tokio::test]
        async fn small_adjacent_ranges_are_coalesced_before_splitting() {
            let data = pattern(1000);
            let mut reader = splitting(MemReader::new(data.clone()), 100);
            let log = reader.inner.log.clone();

            let small = vec![0..30, 30..60, 70..100];
            let got = reader.get_byte_ranges(small.clone()).await.unwrap();
            assert_eq!(got, slices(&data, &small));
            let events = std::mem::take(&mut *log.lock().unwrap());
            assert!(
                matches!(events.as_slice(), [Event::Fetch(r)] if *r == small),
                "{events:?}"
            );

            // Coalesced to 0..250: three parts, two of the ranges straddling
            // a part boundary.
            let adjacent = vec![120..170, 0..60, 60..120, 170..250];
            let got = reader.get_byte_ranges(adjacent.clone()).await.unwrap();
            assert_eq!(got, slices(&data, &adjacent));
            let mut parts = fetched(&log);
            parts.sort_by_key(|r| r.start);
            assert_eq!(parts, vec![0..84, 84..168, 168..250]);
        }

        #[tokio::test]
        async fn a_failed_part_fails_the_call() {
            let mut inner = MemReader::new(pattern(1000));
            inner.fail_at = Some(500);
            inner.failures_left.store(1, Ordering::SeqCst);
            let mut reader = splitting(inner, 100);
            let err = reader
                .get_byte_ranges(vec![0..400, 400..1000])
                .await
                .unwrap_err();
            assert!(err.to_string().contains("injected"), "{err}");
        }

        /// Counted above the split, a call is one `io_calls` however many
        /// parts it took, and its bytes are counted once.
        #[tokio::test]
        async fn a_split_call_counts_once() {
            let inner = MemReader::new(pattern(1000));
            let log = inner.log.clone();
            let volume = Arc::new(ReadVolume::default());
            let mut reader = CountingReader {
                inner: splitting(inner, 100),
                volume: volume.clone(),
            };
            reader
                .get_byte_ranges(vec![0..400, 400..1000])
                .await
                .unwrap();
            assert_eq!(fetched(&log).len(), 10);
            assert_eq!(volume.io_calls.load(Ordering::Relaxed), 1);
            assert_eq!(volume.bytes_read.load(Ordering::Relaxed), 1000);
        }

        /// A local call opens its file once for all its ranges, and reads the
        /// column chunks larger than a part in parts from that open, the smaller
        /// ones whole beside them: for two wide chunks apart, and for a wide and a
        /// narrow one apart.
        #[tokio::test]
        async fn a_local_call_opens_its_file_once_for_all_its_ranges() {
            use crate::storage::counting::CountingObjectStore;
            use arrow_array::{BinaryArray, FixedSizeBinaryArray};
            use arrow_schema::{DataType, Field, Schema};

            let rows = 3000_usize;
            let dir = tempfile::tempdir().unwrap();
            let schema = Arc::new(Schema::new(vec![
                Field::new("embedding", DataType::FixedSizeBinary(512), false),
                Field::new("id", DataType::Int64, false),
                Field::new("payload", DataType::Binary, false),
                Field::new("tag", DataType::Int64, false),
            ]));
            let embedding =
                FixedSizeBinaryArray::try_from_iter((0..rows).map(|i| vec![(i % 251) as u8; 512]))
                    .unwrap();
            let payload =
                BinaryArray::from_iter_values((0..rows).map(|i| vec![(i % 241) as u8; 600]));
            let ids = Int64Array::from_iter_values(0..rows as i64);
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(embedding),
                    Arc::new(ids.clone()),
                    Arc::new(payload),
                    Arc::new(ids),
                ],
            )
            .unwrap();
            let props = WriterProperties::builder()
                .set_dictionary_enabled(false)
                .set_compression(parquet::basic::Compression::UNCOMPRESSED)
                .build();
            let file = std::fs::File::create(dir.path().join("wide.parquet")).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
            let data = Bytes::from(std::fs::read(dir.path().join("wide.parquet")).unwrap());

            let (storage, counts) = CountingObjectStore::local_storage(
                url::Url::from_directory_path(dir.path()).unwrap(),
            );
            let footer = ParquetBaseFileReader::new(storage.clone())
                .get_parquet_metadata("wide.parquet")
                .await
                .unwrap();
            let chunks: Vec<Range<u64>> = footer
                .row_group(0)
                .columns()
                .iter()
                .filter_map(chunk_range)
                .collect();
            let path = ObjPath::from_absolute_path(dir.path().join("wide.parquet")).unwrap();
            let mut reader = SplittingReader::for_storage(
                ObjectStoreReader::new(
                    storage.object_store.clone(),
                    path.clone(),
                    data.len() as u64,
                ),
                &storage,
                path,
            );
            let parts = |r: &Range<u64>| (r.end - r.start).div_ceil(LOCAL_PART_SIZE) as usize;
            assert!(parts(&chunks[0]) > 1 && parts(&chunks[2]) > 1 && parts(&chunks[3]) == 1);
            for columns in [[0, 2], [0, 3]] {
                let ranges: Vec<Range<u64>> = columns.iter().map(|&c| chunks[c].clone()).collect();
                let (opens, reads) = (counts.gets(), reader.parts.reads[0].load(Ordering::Relaxed));
                let got = reader.get_byte_ranges(ranges.clone()).await.unwrap();
                assert_eq!(got, slices(&data, &ranges));
                assert_eq!(counts.gets() - opens, 1, "{columns:?}");
                assert_eq!(
                    reader.parts.reads[0].load(Ordering::Relaxed) - reads,
                    ranges.iter().map(parts).sum::<usize>(),
                    "{columns:?}"
                );
            }
        }

        /// A column chunk larger than a part is read in parts: on the local
        /// filesystem in parts of [`LOCAL_PART_SIZE`] from one open of the
        /// chunk, under a remote base URL in parts of [`PART_SIZE`], each its
        /// own request; both return every row.
        #[tokio::test]
        async fn large_chunks_are_read_in_parts_locally_and_remotely() {
            use crate::storage::counting::CountingObjectStore;
            use arrow_schema::{DataType, Field, Schema};
            use url::Url;

            // 12 MB of plain-encoded int64 in one column chunk: two parts.
            let rows = 1_500_000_usize;
            let dir = tempfile::tempdir().unwrap();
            let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))],
            )
            .unwrap();
            let props = WriterProperties::builder()
                .set_max_row_group_row_count(Some(rows))
                .set_dictionary_enabled(false)
                .build();
            let file = std::fs::File::create(dir.path().join("large.parquet")).unwrap();
            let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();

            async fn read_counting_gets(base_url: Url) -> (usize, usize, u64) {
                let (storage, counts) = CountingObjectStore::local_storage(base_url);
                let reader = ParquetBaseFileReader::new(storage);
                let chunk = reader
                    .get_parquet_metadata("large.parquet")
                    .await
                    .unwrap()
                    .row_group(0)
                    .column(0)
                    .compressed_size() as u64;
                assert!(chunk > PART_SIZE && chunk <= 2 * PART_SIZE, "{chunk}");
                let before = counts.gets();
                let batch = reader
                    .read_data("large.parquet", BaseFileReadOptions::default())
                    .await
                    .unwrap();
                (batch.num_rows(), counts.gets() - before, chunk)
            }

            let local = Url::from_directory_path(dir.path()).unwrap();
            let mut remote = Url::parse("s3://bucket").unwrap();
            remote.set_path(local.path());
            let (local_rows, local_gets, chunk) = read_counting_gets(local).await;
            let (remote_rows, remote_gets, _) = read_counting_gets(remote).await;
            assert_eq!((local_rows, remote_rows), (rows, rows));
            assert!(chunk > 2 * LOCAL_PART_SIZE, "{chunk}");
            // The local chunk is opened once and read in parts from that open;
            // the remote one is two ranged requests, as before local reads split.
            assert_eq!(
                (local_gets, remote_gets),
                (1 + 1, 1 + 2),
                "the footer, then the chunk"
            );
        }
    }

    /// Writes a file of `rows` distinct longs whose footer carries a
    /// `bloom_len`-byte key-value entry, reads it all through a counting store
    /// with the size given as `known_size`, and returns the file size and the
    /// HEAD and GET counts.
    async fn read_counting_requests(
        bloom_len: usize,
        rows: i64,
        known_size: impl Fn(u64) -> Option<u64>,
    ) -> (u64, usize, usize) {
        use crate::storage::counting::CountingObjectStore;
        use arrow_array::{Int64Array, RecordBatch};
        #[allow(unused_imports)]
        use object_store::ObjectStore;
        use object_store::PutPayload;
        use parquet::arrow::ArrowWriter;
        use parquet::file::metadata::KeyValue;
        use parquet::file::properties::WriterProperties;

        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| i.wrapping_mul(0x9E37_79B9_7F4A_7C15_u64 as i64)),
            ))],
        )
        .unwrap();
        let bloom = KeyValue::new(
            "org.apache.hudi.bloomfilter".to_string(),
            "A".repeat(bloom_len),
        );
        let properties = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![bloom]))
            .set_dictionary_enabled(false)
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file_size = bytes.len() as u64;

        let memory = object_store::memory::InMemory::new();
        memory
            .put(
                &ObjPath::from("table/bloom.parquet"),
                PutPayload::from(bytes),
            )
            .await
            .unwrap();
        let (store, counts) = CountingObjectStore::new(Arc::new(memory));
        let storage = Storage::new_with_object_store(
            Url::parse("memory:///table/").unwrap(),
            store,
            Arc::new(crate::config::HudiConfigs::empty()),
        );
        let mut options = BaseFileReadOptions::default();
        if let Some(size) = known_size(file_size) {
            options = options.with_known_file_size(size);
        }
        let read = ParquetBaseFileReader::new(storage)
            .read_data("bloom.parquet", options)
            .await
            .unwrap();
        assert_eq!(read.num_rows() as i64, rows);
        (file_size, counts.heads(), counts.gets())
    }

    /// A footer holding a Hudi-sized bloom filter arrives in one request on a
    /// file large enough for the footer hint: with the size known, the read
    /// sends no metadata lookup, one footer fetch and one column chunk.
    #[tokio::test]
    async fn test_a_large_bloom_filter_footer_is_fetched_in_one_request() {
        let (size, heads, gets) = read_counting_requests(862_724, 1_000_000, Some).await;
        assert!(size >= FOOTER_HINT_MIN_FILE_SIZE, "{size} bytes");
        assert_eq!(heads, 0, "a known size needs no metadata lookup");
        assert_eq!(gets, 2, "one footer fetch and one column chunk");
    }

    /// A footer larger than the hint takes one more request for the rest of
    /// it, as it would without the hint.
    #[tokio::test]
    async fn test_a_footer_larger_than_the_hint_takes_two_requests() {
        let (_, heads, gets) =
            read_counting_requests(FOOTER_SIZE_HINT + 256 * 1024, 1_000_000, Some).await;
        assert_eq!(heads, 0);
        assert_eq!(gets, 3, "two footer fetches and one column chunk");
    }

    /// A file below the hint's minimum is not fetched whole for its footer: the
    /// footer is read by its length, in two requests.
    #[tokio::test]
    async fn test_a_small_file_reads_its_footer_by_length() {
        let (size, heads, gets) = read_counting_requests(1_000, 1_000, Some).await;
        assert!(size < FOOTER_HINT_MIN_FILE_SIZE);
        assert_eq!(heads, 0);
        assert_eq!(
            gets, 3,
            "the footer length, the footer and one column chunk"
        );
    }

    /// A known size that is wrong fails the first open, which is retried with
    /// the size looked up: the read succeeds at the cost of one metadata lookup.
    #[tokio::test]
    async fn test_a_stale_known_size_is_retried_with_a_lookup() {
        let (_, heads, _) = read_counting_requests(1_000, 1_000, |size| Some(size + 4096)).await;
        assert_eq!(heads, 1, "the retry looks the size up once");
        let (_, heads, _) = read_counting_requests(1_000, 1_000, |size| Some(size - 1)).await;
        assert_eq!(heads, 1, "the retry looks the size up once");
    }

    /// A filtered read of a file large enough for the footer hint parses the
    /// page index out of the footer's fetch rather than fetching it again, and
    /// the footer a merging read prefetches carries it too.
    #[tokio::test]
    async fn test_a_filtered_read_takes_the_page_index_from_the_footer_fetch() {
        use crate::expr::filter::col;
        use crate::file_group::pushdown::filter_pushdown;
        use crate::storage::counting::CountingObjectStore;
        use arrow_array::Int64Array;
        #[allow(unused_imports)]
        use object_store::ObjectStore;
        use object_store::PutPayload;
        use parquet::file::properties::WriterProperties;
        use std::sync::atomic::Ordering::Relaxed;

        let rows = 1_000_000_i64;
        let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]);
        let batch = RecordBatch::try_new(
            Arc::new(schema.clone()),
            vec![Arc::new(Int64Array::from_iter_values(0..rows)) as ArrayRef],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build();
        let mut bytes = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut bytes, Arc::new(schema.clone()), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file_size = bytes.len() as u64;
        assert!(file_size >= FOOTER_HINT_MIN_FILE_SIZE, "{file_size} bytes");

        let memory = object_store::memory::InMemory::new();
        memory
            .put(
                &ObjPath::from("table/paged.parquet"),
                PutPayload::from(bytes),
            )
            .await
            .unwrap();
        let (store, counts) = CountingObjectStore::new(Arc::new(memory));
        let storage = Storage::new_with_object_store(
            Url::parse("memory:///table/").unwrap(),
            store,
            Arc::new(crate::config::HudiConfigs::empty()),
        );
        let volume = storage.read_volume();
        let pushdown = filter_pushdown(&[col("id").eq("500000")], &[], &schema, false).unwrap();
        let reader =
            ParquetBaseFileReader::new(storage).with_page_selector(pushdown.pages.unwrap());
        let options = BaseFileReadOptions::default()
            .with_known_file_size(file_size)
            .with_row_group_selector(pushdown.row_groups)
            .with_row_filter(pushdown.row_filter);
        let read = reader.read_data("paged.parquet", options).await.unwrap();
        assert_eq!(read.num_rows(), 1);
        assert!(volume.rows_skipped_by_page_index.load(Relaxed) > 0);
        assert_eq!(
            (counts.heads(), counts.gets()),
            (0, 2),
            "one fetch for the footer and its page index, one for the matching page"
        );

        let before = counts.gets();
        let (footer, _) = reader
            .fetch_metadata("paged.parquet", Some(file_size))
            .await
            .unwrap();
        assert_eq!(counts.gets() - before, 1, "the page index came with it");
        assert!(footer.column_index().is_some() && footer.offset_index().is_some());
    }

    /// A merging read's seed: [`ParquetBaseFileReader::seed_row_group`]
    /// fetches the first row group's chunks of the named columns in one
    /// request, a stream opened from the prefetched footer takes them from the
    /// seed instead of fetching them, and a seed cut for another file size is
    /// ignored rather than served.
    #[tokio::test]
    async fn test_a_seed_is_read_instead_of_fetched_and_only_for_its_file() {
        use crate::storage::counting::CountingObjectStore;
        use arrow_array::{Int64Array, RecordBatch};
        #[allow(unused_imports)]
        use object_store::ObjectStore;
        use object_store::PutPayload;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("v", arrow_schema::DataType::Int64, false),
        ]));
        let rows = 2_000i64;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..rows)),
                Arc::new(Int64Array::from_iter_values((0..rows).map(|i| i * 7))),
            ],
        )
        .unwrap();
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1_000))
            .set_dictionary_enabled(false)
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file_size = bytes.len() as u64;
        let memory = object_store::memory::InMemory::new();
        memory
            .put(&ObjPath::from("table/s.parquet"), PutPayload::from(bytes))
            .await
            .unwrap();
        let (store, counts) = CountingObjectStore::new(Arc::new(memory));
        let storage = Storage::new_with_object_store(
            Url::parse("memory:///table/").unwrap(),
            store,
            Arc::new(crate::config::HudiConfigs::empty()),
        );
        let reader = ParquetBaseFileReader::new(storage);
        let (footer, size) = reader
            .fetch_metadata("s.parquet", Some(file_size))
            .await
            .unwrap();
        assert_eq!(footer.num_row_groups(), 2);

        let read = |seed: Option<SeededRowGroup>| {
            let reader = &reader;
            let footer = footer.clone();
            async move {
                let stream = reader
                    .read_stream_with_footer(
                        "s.parquet",
                        BaseFileReadOptions::default().with_known_file_size(size),
                        Box::new(|_| Ok(BaseFileReadOptions::default().with_projection(["v"]))),
                        footer,
                        seed,
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                let batches: Vec<RecordBatch> = stream
                    .into_stream()
                    .try_collect()
                    .await
                    .map_err(|e| e.to_string())?;
                Ok::<Vec<i64>, String>(
                    batches
                        .iter()
                        .flat_map(|b| {
                            b.column(0)
                                .as_any()
                                .downcast_ref::<Int64Array>()
                                .unwrap()
                                .values()
                                .to_vec()
                        })
                        .collect(),
                )
            }
        };
        let expected: Vec<i64> = (0..rows).map(|i| i * 7).collect();

        let before = counts.gets();
        assert_eq!(read(None).await.unwrap(), expected);
        let unseeded = counts.gets() - before;
        assert_eq!(unseeded, 2, "one chunk per row group");

        let before = counts.gets();
        let seed = reader
            .seed_row_group("s.parquet", size, &footer, &["v".to_string()])
            .await
            .expect("the first row group holds `v`");
        assert_eq!(counts.gets() - before, 1, "the seed is one request");
        let v0 = chunk_range(footer.row_group(0).column(1)).unwrap();
        assert_eq!(
            seed.chunks
                .iter()
                .map(|(r, _)| r.clone())
                .collect::<Vec<_>>(),
            vec![v0.clone()],
            "only the named column, of the first row group"
        );
        let before = counts.gets();
        assert_eq!(read(Some(seed)).await.unwrap(), expected);
        assert_eq!(
            counts.gets() - before,
            1,
            "only the second row group is fetched"
        );

        // A seed whose bytes are wrong and whose size is another file's: served,
        // it would corrupt the first row group; ignored, the read is exact.
        let poisoned = |file_size| SeededRowGroup {
            file_size,
            span: 0..file_size,
            chunks: vec![(
                v0.clone(),
                Bytes::from(vec![0u8; (v0.end - v0.start) as usize]),
            )],
        };
        assert_eq!(read(Some(poisoned(size + 1))).await.unwrap(), expected);
        assert_ne!(
            read(Some(poisoned(size))).await,
            Ok(expected),
            "a seed for this file is served"
        );

        assert!(
            reader
                .seed_row_group("s.parquet", size, &footer, &["missing".to_string()])
                .await
                .is_none(),
            "no column to fetch, no seed"
        );
    }
}

#[cfg(test)]
mod estimator_footer_tests {
    use std::collections::HashMap;
    use std::fs::File;
    use std::path::Path;
    use std::sync::Arc;

    use super::ParquetBaseFileReader;
    use crate::config::HudiConfigs;
    use crate::config::table::HudiTableConfig::BasePath;
    use crate::statistics::estimator::FileStatsEstimator;
    use crate::storage::Storage;
    use crate::storage::counting::CountingObjectStore;
    use crate::storage::error::Result;
    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use tempfile::tempdir;
    use url::Url;

    fn write_single_row_parquet_file(path: &Path) {
        write_parquet_file_with_rows(path, &[1]);
    }

    fn write_parquet_file_with_rows(path: &Path, values: &[i64]) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(values.to_vec()))],
        )
        .unwrap();

        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    /// Writes `num_rows` plain-encoded values plus `footer_bytes` of footer metadata,
    /// standing in for the record-key bloom filter a Hudi writer keeps in the footer.
    fn write_parquet_file_with_footer(path: &Path, num_rows: i64, footer_bytes: usize) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..num_rows))],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "bloom_filter".to_string(),
                "0".repeat(footer_bytes),
            )]))
            .build();

        let file = File::create(path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    fn write_empty_parquet_file(path: &Path) {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "value",
            DataType::Int64,
            false,
        )]));
        let file = File::create(path).unwrap();
        let writer = ArrowWriter::try_new(file, schema, None).unwrap();
        writer.close().unwrap();
    }

    async fn new_storage_at(base_url: &Url) -> Arc<Storage> {
        let hudi_configs = Arc::new(HudiConfigs::new([(BasePath.as_ref(), base_url.as_str())]));
        Storage::new(Arc::new(HashMap::new()), hudi_configs).unwrap()
    }

    async fn estimate_from_footer(
        storage: &Arc<Storage>,
        relative_path: &str,
        recorded_size: Option<u64>,
    ) -> Result<FileStatsEstimator> {
        let (parquet_meta, file_size) = ParquetBaseFileReader::new(storage.clone())
            .fetch_metadata_with_size_fallback(relative_path, recorded_size)
            .await?;
        Ok(FileStatsEstimator::from_metadata(&parquet_meta, file_size))
    }

    #[tokio::test]
    async fn from_parquet_footer_handles_success_and_edge_cases() {
        let temp_dir = tempdir().unwrap();
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let storage = new_storage_at(&base_url).await;

        let sample_path = temp_dir.path().join("sample.parquet");
        write_single_row_parquet_file(&sample_path);
        let estimator = estimate_from_footer(&storage, "sample.parquet", None)
            .await
            .unwrap();
        let (_, rows) = estimator.estimate(1024);
        assert!(rows > 0);

        let empty_path = temp_dir.path().join("empty.parquet");
        write_empty_parquet_file(&empty_path);
        let empty_estimator = estimate_from_footer(&storage, "empty.parquet", None)
            .await
            .unwrap();
        let (estimated_size, estimated_rows) = empty_estimator.estimate(1024);
        assert_eq!(estimated_size, 1024);
        assert_eq!(estimated_rows, 0);
    }

    /// The sample's own size must map back to its own row count, even when
    /// file-level metadata dominates the file.
    #[tokio::test]
    async fn test_from_parquet_footer_small_file_estimates_own_row_count() {
        let temp_dir = tempdir().unwrap();
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let storage = new_storage_at(&base_url).await;

        let path = temp_dir.path().join("small.parquet");
        write_parquet_file_with_rows(&path, &[1, 2, 3, 4, 5]);
        let file_size = std::fs::metadata(&path).unwrap().len();

        let estimator = estimate_from_footer(&storage, "small.parquet", None)
            .await
            .unwrap();
        let (_, num_records) = estimator.estimate(file_size);
        assert_eq!(num_records, 5);
    }

    /// The sample's footer is a fixed cost per file, not row data: a small sample must
    /// not underestimate a large file, and a large sample must not overestimate a small one.
    #[tokio::test]
    async fn test_from_parquet_footer_excludes_fixed_footer_from_row_size() {
        let temp_dir = tempdir().unwrap();
        let base_url = Url::from_directory_path(temp_dir.path()).unwrap();
        let storage = new_storage_at(&base_url).await;

        let (small_rows, large_rows) = (10_000_i64, 250_000_i64);
        let footer_bytes = 430_000;
        write_parquet_file_with_footer(
            &temp_dir.path().join("small.parquet"),
            small_rows,
            footer_bytes,
        );
        write_parquet_file_with_footer(
            &temp_dir.path().join("large.parquet"),
            large_rows,
            footer_bytes,
        );
        let small_size = std::fs::metadata(temp_dir.path().join("small.parquet"))
            .unwrap()
            .len();
        let large_size = std::fs::metadata(temp_dir.path().join("large.parquet"))
            .unwrap()
            .len();

        let from_small = estimate_from_footer(&storage, "small.parquet", None)
            .await
            .unwrap();
        let from_large = estimate_from_footer(&storage, "large.parquet", None)
            .await
            .unwrap();

        assert_eq!(from_small.estimate(small_size).1, small_rows);
        assert_eq!(from_large.estimate(large_size).1, large_rows);
        // Inside the row groups only page headers (a few dozen bytes per page of up to
        // 20,000 rows) do not scale exactly with rows, so 1% bounds the cross estimates.
        let within_one_percent = |estimated: i64, actual: i64| {
            assert!(
                (estimated - actual).abs() * 100 <= actual,
                "estimated {estimated} rows for a file of {actual}"
            );
        };
        within_one_percent(from_small.estimate(large_size).1, large_rows);
        within_one_percent(from_large.estimate(small_size).1, small_rows);
    }

    /// A recorded size that matches the file reads its footer with no metadata
    /// lookup, in one request on a file large enough for the footer hint, and
    /// gives the estimator the lookup does.
    #[tokio::test]
    async fn test_from_parquet_footer_of_size_reads_the_footer_without_a_lookup() {
        let temp_dir = tempdir().unwrap();
        let (storage, counts) =
            CountingObjectStore::local_storage(Url::from_directory_path(temp_dir.path()).unwrap());
        write_parquet_file_with_footer(&temp_dir.path().join("small.parquet"), 10_000, 1_000);
        write_parquet_file_with_footer(&temp_dir.path().join("large.parquet"), 1_000_000, 860_000);

        for (name, footer_gets) in [("small.parquet", 2), ("large.parquet", 1)] {
            let size = std::fs::metadata(temp_dir.path().join(name)).unwrap().len();
            let looked_up = estimate_from_footer(&storage, name, None).await.unwrap();

            let (heads, gets) = (counts.heads(), counts.gets());
            let recorded = estimate_from_footer(&storage, name, Some(size))
                .await
                .unwrap();
            assert_eq!(counts.heads() - heads, 0, "{name}");
            assert_eq!(counts.gets() - gets, footer_gets, "{name}");
            assert_eq!(recorded, looked_up, "{name}");
        }
    }

    /// A recorded size that does not match the file, larger or smaller, falls
    /// back to looking the size up and gives the estimator the lookup does. A
    /// larger one on a file large enough for the footer hint reads a hinted
    /// range past the file's end.
    #[tokio::test]
    async fn test_from_parquet_footer_of_size_falls_back_on_a_wrong_size() {
        let temp_dir = tempdir().unwrap();
        let (storage, counts) =
            CountingObjectStore::local_storage(Url::from_directory_path(temp_dir.path()).unwrap());
        write_parquet_file_with_footer(&temp_dir.path().join("small.parquet"), 10_000, 1_000);
        write_parquet_file_with_footer(&temp_dir.path().join("large.parquet"), 1_000_000, 860_000);
        let size_of = |name: &str| std::fs::metadata(temp_dir.path().join(name)).unwrap().len();
        let (small, large) = (size_of("small.parquet"), size_of("large.parquet"));

        for (name, wrong) in [
            ("small.parquet", small + 4096),
            ("small.parquet", small + 1),
            ("small.parquet", small - 1),
            ("small.parquet", small / 2),
            ("small.parquet", 8),
            ("large.parquet", large + 4096),
        ] {
            let looked_up = estimate_from_footer(&storage, name, None).await.unwrap();
            let heads = counts.heads();
            let estimator = estimate_from_footer(&storage, name, Some(wrong))
                .await
                .unwrap();
            assert_eq!(counts.heads() - heads, 1, "{name} recorded at {wrong}");
            assert_eq!(estimator, looked_up, "{name} recorded at {wrong}");
        }
    }

    /// A sampled file that is gone fails without the size lookup, which would
    /// fail the same way.
    #[tokio::test]
    async fn test_from_parquet_footer_of_size_fails_a_missing_file_without_a_lookup() {
        let temp_dir = tempdir().unwrap();
        let (storage, counts) =
            CountingObjectStore::local_storage(Url::from_directory_path(temp_dir.path()).unwrap());

        let err = estimate_from_footer(&storage, "gone.parquet", Some(4096))
            .await
            .unwrap_err();
        assert_eq!((counts.heads(), counts.gets()), (0, 1), "{err:?}");
        assert!(format!("{err:?}").contains("NotFound"), "{err:?}");
    }
}

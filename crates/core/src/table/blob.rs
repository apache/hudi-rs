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
//! Materializing the bytes of a BLOB column.

use std::collections::{BTreeSet, HashMap};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::builder::LargeBinaryBuilder;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, Int64Array, LargeBinaryArray};
use arrow_buffer::NullBuffer;
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::DataType;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use url::Url;

use crate::config::read::HudiReadConfig;
use crate::error::{CoreError, Result};
use crate::schema::blob::{INLINE, OUT_OF_LINE, has_blob_shape};
use crate::storage::Storage;
use crate::storage::error::StorageError;
use crate::table::Table;

/// Requests in flight at once for one [`Table::read_blob`] call.
const MAX_CONCURRENT_REQUESTS: usize = 16;

impl Table {
    /// The bytes of each row of a BLOB column, as Java Hudi's `read_blob()` returns
    /// them.
    ///
    /// `blobs` is a BLOB column as this table reads it: a struct of `type`, `data`
    /// and `reference`. A null row gives null bytes and an `INLINE` row its `data`.
    /// An `OUT_OF_LINE` row reads `length` bytes at `offset` of `external_path`, or
    /// the whole file when both are null. An `external_path` with a URI scheme is
    /// read as given, one starting with `/` from the table's storage, and any other
    /// path relative to the table base path, which it must not leave. Each file is
    /// read once for its whole-file rows, or with one request per run of ranges at
    /// most [`HudiReadConfig::BlobBatchingMaxGapBytes`] apart (4 KiB unless the
    /// table sets it) and of at most [`HudiReadConfig::BlobBatchingLookaheadSize`]
    /// ranges (50), and a file outside the table's storage is read with the
    /// table's storage options. Unlike Java Hudi, overlapping ranges are read rather
    /// than refused. A column without `OUT_OF_LINE` rows returns its `data` values
    /// in the column's own buffer, without copying them, so the result, and any
    /// slice of it, keeps that whole buffer alive.
    ///
    /// # Errors
    ///
    /// Fails if `blobs` is not a BLOB column, if a row is malformed (an unknown
    /// `type`, an `INLINE` row without `data`, an `OUT_OF_LINE` row without a
    /// `reference` or path, only one of `offset` and `length`, or a negative one),
    /// if a referenced range cannot be read in full, or if the table sets
    /// [`HudiReadConfig::BlobBatchingMaxGapBytes`] or
    /// [`HudiReadConfig::BlobBatchingLookaheadSize`] to a value Java Hudi
    /// refuses.
    pub async fn read_blob(&self, blobs: &dyn Array) -> Result<LargeBinaryArray> {
        let setting = |config: HudiReadConfig| -> Result<usize> {
            Ok(self
                .hudi_configs
                .try_get(config)?
                .map(usize::from)
                .unwrap_or_default())
        };
        let batching = Batching {
            max_gap: setting(HudiReadConfig::BlobBatchingMaxGapBytes)? as u64,
            max_ranges: setting(HudiReadConfig::BlobBatchingLookaheadSize)?,
        };
        read_blob(&self.file_system_view.storage, blobs, batching).await
    }
}

/// How [`read_blob`] groups one file's ranges into requests: ranges at most
/// `max_gap` bytes apart, at most `max_ranges` of them per request.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Batching {
    pub(crate) max_gap: u64,
    pub(crate) max_ranges: usize,
}

/// Where one row's bytes come from.
enum Source {
    Null,
    Inline,
    /// An index into the referenced files, and the byte range, if not the whole file.
    External(usize, Option<Range<u64>>),
}

/// A referenced file and what its rows need from it.
struct FileRead {
    url: Url,
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
    whole: bool,
    ranges: BTreeSet<(u64, u64)>,
}

/// A file's fetched bytes: the whole object, or the merged ranges by start offset.
enum Fetched {
    Whole(Bytes),
    Ranges(Vec<(u64, Bytes)>),
}

pub(crate) async fn read_blob(
    storage: &Storage,
    blobs: &dyn Array,
    batching: Batching,
) -> Result<LargeBinaryArray> {
    let column = blobs.as_struct_opt().filter(|s| has_blob_shape(s.fields()));
    let Some(column) = column else {
        return Err(CoreError::InvalidValue(format!(
            "read_blob expects a BLOB column (a struct of type, data and reference), got {}",
            blobs.data_type()
        )));
    };
    let strict = |array: &ArrayRef, to: &DataType| -> Result<ArrayRef> {
        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        Ok(cast_with_options(array, to, &options)?)
    };
    let types = strict(column.column(0), &DataType::Utf8)?;
    let types = types.as_string::<i32>();
    let data = strict(column.column(1), &DataType::LargeBinary)?;
    let data = data.as_binary::<i64>();
    let reference = column.column(2).as_struct();
    let paths = strict(reference.column(0), &DataType::Utf8)?;
    let paths = paths.as_string::<i32>();
    let offsets = strict(reference.column(1), &DataType::Int64)?;
    let offsets = offsets.as_primitive::<Int64Type>();
    let lengths = strict(reference.column(2), &DataType::Int64)?;
    let lengths = lengths.as_primitive::<Int64Type>();

    let mut files: Vec<FileRead> = Vec::new();
    let mut file_index: HashMap<Url, usize> = HashMap::new();
    // The rows of one file repeat its path, so each distinct path is resolved once.
    let mut path_index: HashMap<&str, usize> = HashMap::new();
    let mut stores: HashMap<String, Arc<dyn ObjectStore>> = HashMap::new();
    let mut sources = Vec::with_capacity(column.len());
    for row in 0..column.len() {
        if column.is_null(row) {
            sources.push(Source::Null);
            continue;
        }
        let storage_type = (!types.is_null(row)).then(|| types.value(row));
        match storage_type {
            Some(INLINE) if !data.is_null(row) => sources.push(Source::Inline),
            Some(INLINE) => {
                return Err(CoreError::InvalidValue(format!(
                    "INLINE blob at row {row} has no data"
                )));
            }
            Some(OUT_OF_LINE) => {
                if reference.is_null(row) {
                    return Err(CoreError::InvalidValue(format!(
                        "Out-of-line blob at row {row} must set reference"
                    )));
                }
                if paths.is_null(row) || paths.value(row).is_empty() {
                    return Err(CoreError::InvalidValue(format!(
                        "Blob reference must have non-empty external_path at row {row}"
                    )));
                }
                let path = paths.value(row);
                let range = blob_range(path, offsets, lengths, row)?;
                let index = match path_index.get(path) {
                    Some(&index) => index,
                    None => {
                        let url = resolve_blob_url(&storage.base_url, path)?;
                        let index = match file_index.get(&url) {
                            Some(&index) => index,
                            None => {
                                let (store, object) =
                                    storage.object_store_for(&url, &mut stores)?;
                                files.push(FileRead {
                                    url: url.clone(),
                                    store,
                                    path: object,
                                    whole: false,
                                    ranges: BTreeSet::new(),
                                });
                                file_index.insert(url, files.len() - 1);
                                files.len() - 1
                            }
                        };
                        path_index.insert(path, index);
                        index
                    }
                };
                match &range {
                    // An empty range needs no read, as Java's zero-length readFully.
                    Some(r) if r.is_empty() => {}
                    Some(r) => {
                        files[index].ranges.insert((r.start, r.end));
                    }
                    None => files[index].whole = true,
                }
                sources.push(Source::External(index, range));
            }
            other => {
                return Err(CoreError::InvalidValue(format!(
                    "Unsupported blob storage_type at row {row}: {}",
                    other.unwrap_or("null")
                )));
            }
        }
    }

    if files.is_empty() {
        let nulls = NullBuffer::union(column.nulls(), data.nulls());
        return Ok(LargeBinaryArray::new(
            data.offsets().clone(),
            data.values().clone(),
            nulls,
        ));
    }
    let fetched = fetch(&files, batching).await?;
    let mut values: Vec<Option<Bytes>> = Vec::with_capacity(sources.len());
    for (row, source) in sources.iter().enumerate() {
        values.push(match source {
            Source::Null => None,
            Source::Inline => Some(Bytes::copy_from_slice(data.value(row))),
            Source::External(_, Some(r)) if r.is_empty() => Some(Bytes::new()),
            Source::External(index, range) => {
                let url = &files[*index].url;
                Some(match (&fetched[*index], range) {
                    (Fetched::Whole(bytes), None) => bytes.clone(),
                    (Fetched::Whole(bytes), Some(r)) => slice(bytes, 0, r, url)?,
                    (Fetched::Ranges(merged), Some(r)) => {
                        // Merging keeps every requested range inside one merged range.
                        let i = merged.partition_point(|(start, _)| *start <= r.start) - 1;
                        let (start, bytes) = &merged[i];
                        slice(bytes, *start, r, url)?
                    }
                    (Fetched::Ranges(_), None) => unreachable!("a whole-file row fetches the file"),
                })
            }
        });
    }
    let total = values.iter().flatten().map(Bytes::len).sum();
    let mut builder = LargeBinaryBuilder::with_capacity(values.len(), total);
    for value in values {
        builder.append_option(value);
    }
    Ok(builder.finish())
}

/// The row's byte range, or `None` for the whole file.
fn blob_range(
    path: &str,
    offsets: &Int64Array,
    lengths: &Int64Array,
    row: usize,
) -> Result<Option<Range<u64>>> {
    match (offsets.is_null(row), lengths.is_null(row)) {
        (true, true) => Ok(None),
        (false, false) => {
            let (offset, length) = (offsets.value(row), lengths.value(row));
            if offset < 0 {
                return Err(CoreError::InvalidValue(format!(
                    "Blob offset must be non-negative for '{path}': {offset}"
                )));
            }
            if length < 0 {
                return Err(CoreError::InvalidValue(format!(
                    "Blob length must be non-negative for '{path}': {length}"
                )));
            }
            // Two non-negative i64 values cannot overflow a u64 sum.
            Ok(Some(offset as u64..offset as u64 + length as u64))
        }
        _ => Err(CoreError::InvalidValue(format!(
            "Blob reference for '{path}' must set both offset and length, or neither"
        ))),
    }
}

/// Resolves an `external_path` the way Java Hudi's `BatchedBlobReader` does: a
/// path with a URI scheme or a leading `/` is absolute, anything else is relative to
/// the base path and must resolve inside it. Every path character is taken
/// literally, `%`, `?` and `#` included. A leading `/` resolves on the table's
/// storage, where Java uses the Hadoop default file system.
fn resolve_blob_url(base_url: &Url, path: &str) -> Result<Url> {
    #[cfg(test)]
    tests::RESOLVED.with(|n| n.set(n.get() + 1));
    let invalid =
        |reason: &str| CoreError::InvalidValue(format!("Blob reference '{path}' {reason}"));
    let (mut url, rest, relative) = match split_uri(path)? {
        Some((root, rest)) => (root, rest, false),
        None => match path.strip_prefix('/') {
            Some(rest) => {
                let mut root = base_url.clone();
                root.set_path("/");
                (root, rest, false)
            }
            None => (base_url.clone(), path, true),
        },
    };
    url.set_query(None);
    url.set_fragment(None);
    let base_path = url.path().trim_end_matches('/').to_string();
    let mut depth = if relative {
        url.path_segments()
            .map_or(0, |s| s.filter(|s| !s.is_empty()).count())
    } else {
        0
    };
    {
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| invalid("cannot be resolved against the table base path"))?;
        segments.pop_if_empty();
        for segment in rest.split('/') {
            match segment {
                "" | "." => {}
                ".." if depth == 0 => return Err(invalid("leaves the root of its storage")),
                ".." => {
                    segments.pop();
                    depth -= 1;
                }
                s => {
                    segments.push(s);
                    depth += 1;
                }
            }
        }
    }
    if relative && !url.path().starts_with(&format!("{base_path}/")) {
        return Err(invalid(&format!(
            "resolves outside the table base path '{base_url}'"
        )));
    }
    Ok(url)
}

/// Splits a path with a URI scheme into its root (`scheme://authority/`) and the
/// rest of its path, or returns `None` for a path without one. A one-letter scheme
/// is taken as a Windows drive, not a scheme.
fn split_uri(path: &str) -> Result<Option<(Url, &str)>> {
    let Some((scheme, rest)) = path.split_once(':') else {
        return Ok(None);
    };
    let is_scheme = scheme.len() > 1
        && scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'));
    if !is_scheme {
        return Ok(None);
    }
    let (authority, rest) = match rest.strip_prefix("//") {
        Some(rest) => rest.split_once('/').unwrap_or((rest, "")),
        None => (
            "",
            rest.strip_prefix('/').ok_or_else(|| {
                CoreError::InvalidValue(format!(
                    "Blob reference '{path}' has a scheme but no absolute path"
                ))
            })?,
        ),
    };
    let root = Url::parse(&format!("{scheme}://{authority}/")).map_err(|e| {
        CoreError::InvalidValue(format!("Blob reference '{path}' is not a valid URI: {e}"))
    })?;
    Ok(Some((root, rest)))
}

/// Fetches what each file's rows need: the whole object when any row reads all of
/// it, otherwise each run of ranges `batching` allows with one request. Requests run concurrently, bounded by [`MAX_CONCURRENT_REQUESTS`].
async fn fetch(files: &[FileRead], batching: Batching) -> Result<Vec<Fetched>> {
    let mut requests: Vec<(usize, Option<Range<u64>>)> = Vec::new();
    for (index, file) in files.iter().enumerate() {
        if file.whole {
            requests.push((index, None));
            continue;
        }
        // The run being built, and how many ranges it holds.
        let mut merged: Option<(Range<u64>, usize)> = None;
        for &(start, end) in &file.ranges {
            match &mut merged {
                Some((run, ranges))
                    if *ranges < batching.max_ranges
                        && start <= run.end.saturating_add(batching.max_gap) =>
                {
                    run.end = run.end.max(end);
                    *ranges += 1;
                }
                run => {
                    if let Some((done, _)) = run.take() {
                        requests.push((index, Some(done)));
                    }
                    *run = Some((start..end, 1));
                }
            }
        }
        requests.extend(merged.map(|(run, _)| (index, Some(run))));
    }
    let responses: Vec<(usize, Option<Range<u64>>, Bytes)> = stream::iter(requests)
        .map(|(index, range)| async move {
            let file = &files[index];
            let bytes = match &range {
                None => file
                    .store
                    .get(&file.path)
                    .await
                    .map_err(StorageError::from)?
                    .bytes()
                    .await
                    .map_err(StorageError::from)?,
                Some(r) => {
                    let bytes = file
                        .store
                        .get_range(&file.path, r.clone())
                        .await
                        .map_err(StorageError::from)?;
                    // A store may return fewer bytes than asked for when a range
                    // runs past the end of the object.
                    if bytes.len() as u64 != r.end - r.start {
                        return Err(past_end(&file.url, r));
                    }
                    bytes
                }
            };
            Ok::<_, CoreError>((index, range, bytes))
        })
        .buffered(MAX_CONCURRENT_REQUESTS)
        .try_collect()
        .await?;
    let mut fetched: Vec<Fetched> = files.iter().map(|_| Fetched::Ranges(Vec::new())).collect();
    for (index, range, bytes) in responses {
        match (range, &mut fetched[index]) {
            (None, slot) => *slot = Fetched::Whole(bytes),
            (Some(r), Fetched::Ranges(runs)) => runs.push((r.start, bytes)),
            (Some(_), Fetched::Whole(_)) => unreachable!("a whole-file read is the only request"),
        }
    }
    Ok(fetched)
}

/// The bytes of `range` from `bytes`, which hold the file from offset `start`.
fn slice(bytes: &Bytes, start: u64, range: &Range<u64>, url: &Url) -> Result<Bytes> {
    let (from, to) = (range.start - start, range.end - start);
    if to > bytes.len() as u64 {
        return Err(past_end(url, range));
    }
    Ok(bytes.slice(from as usize..to as usize))
}

fn past_end(url: &Url, range: &Range<u64>) -> CoreError {
    CoreError::InvalidValue(format!(
        "Blob range {}..{} extends past the end of '{url}'",
        range.start, range.end
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::HudiConfigs;
    use arrow_array::StructArray;
    use arrow_array::builder::{BinaryBuilder, BooleanBuilder, Int64Builder, StringBuilder};
    use arrow_schema::Field;
    use object_store::memory::InMemory;

    /// Java Hudi's default batching.
    const JAVA_DEFAULTS: Batching = Batching {
        max_gap: 4096,
        max_ranges: 50,
    };

    thread_local! {
        /// Calls of [`resolve_blob_url`] on this thread.
        pub(super) static RESOLVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[test]
    fn resolves_relative_absolute_and_qualified_paths() {
        let base = Url::parse("s3://bucket/warehouse/t1").unwrap();
        let resolve = |p: &str| resolve_blob_url(&base, p).map(|u| u.to_string());
        assert_eq!(
            resolve("a/b.bin").unwrap(),
            "s3://bucket/warehouse/t1/a/b.bin"
        );
        assert_eq!(
            resolve("./a//b.bin").unwrap(),
            "s3://bucket/warehouse/t1/a/b.bin"
        );
        assert_eq!(
            resolve("a/../b.bin").unwrap(),
            "s3://bucket/warehouse/t1/b.bin"
        );
        assert_eq!(
            resolve("../t1/b.bin").unwrap(),
            "s3://bucket/warehouse/t1/b.bin"
        );
        assert_eq!(resolve("/other/x.bin").unwrap(), "s3://bucket/other/x.bin");
        assert_eq!(
            resolve("gs://elsewhere/x.bin").unwrap(),
            "gs://elsewhere/x.bin"
        );
        assert_eq!(resolve("file:/tmp/x.bin").unwrap(), "file:///tmp/x.bin");
        let outside = |p: &str| resolve(p).unwrap_err().to_string();
        assert!(outside("a/../../t2/x.bin").contains("outside the table base path"));
        assert!(outside(".").contains("outside the table base path"));
        assert!(outside("/../x.bin").contains("leaves the root"));
        assert!(outside("file:relative.bin").contains("no absolute path"));
    }

    #[test]
    fn reads_path_characters_literally() {
        let base = Url::parse("file:///tmp/t1").unwrap();
        let path = |p: &str| {
            let url = resolve_blob_url(&base, p).unwrap();
            ObjPath::from_url_path(url.path()).unwrap().to_string()
        };
        for name in ["a%20b.bin", "clip#1.bin", "q?x.bin", "sp ace.bin"] {
            assert_eq!(path(name), format!("tmp/t1/{name}"));
            assert_eq!(path(&format!("/d/{name}")), format!("d/{name}"));
            assert_eq!(path(&format!("file:///d/{name}")), format!("d/{name}"));
        }
    }

    #[test]
    fn blob_range_requires_both_bounds_or_neither() {
        let offsets = Int64Array::from(vec![Some(5), None, Some(1), Some(-1), Some(0)]);
        let lengths = Int64Array::from(vec![Some(3), None, None, Some(1), Some(-2)]);
        assert_eq!(blob_range("f", &offsets, &lengths, 0).unwrap(), Some(5..8));
        assert_eq!(blob_range("f", &offsets, &lengths, 1).unwrap(), None);
        let err = |row| {
            blob_range("f", &offsets, &lengths, row)
                .unwrap_err()
                .to_string()
        };
        assert!(err(2).contains("both offset and length, or neither"));
        assert!(err(3).contains("offset must be non-negative"));
        assert!(err(4).contains("length must be non-negative"));
    }

    /// An out-of-line column of `(path, offset, length)` rows.
    fn references(rows: &[(&str, i64, i64)]) -> StructArray {
        let (mut types, mut data) = (StringBuilder::new(), BinaryBuilder::new());
        let (mut paths, mut offsets, mut lengths, mut managed) = (
            StringBuilder::new(),
            Int64Builder::new(),
            Int64Builder::new(),
            BooleanBuilder::new(),
        );
        for (path, offset, length) in rows {
            types.append_value(OUT_OF_LINE);
            data.append_null();
            paths.append_value(path);
            offsets.append_value(*offset);
            lengths.append_value(*length);
            managed.append_value(true);
        }
        let reference = StructArray::from(vec![
            (
                Arc::new(Field::new("external_path", DataType::Utf8, false)),
                Arc::new(paths.finish()) as ArrayRef,
            ),
            (
                Arc::new(Field::new("offset", DataType::Int64, true)),
                Arc::new(offsets.finish()) as ArrayRef,
            ),
            (
                Arc::new(Field::new("length", DataType::Int64, true)),
                Arc::new(lengths.finish()) as ArrayRef,
            ),
            (
                Arc::new(Field::new("managed", DataType::Boolean, false)),
                Arc::new(managed.finish()) as ArrayRef,
            ),
        ]);
        StructArray::from(vec![
            (
                Arc::new(Field::new("type", DataType::Utf8, false)),
                Arc::new(types.finish()) as ArrayRef,
            ),
            (
                Arc::new(Field::new("data", DataType::Binary, true)),
                Arc::new(data.finish()) as ArrayRef,
            ),
            (
                Arc::new(Field::new("reference", reference.data_type().clone(), true)),
                Arc::new(reference) as ArrayRef,
            ),
        ])
    }

    /// A store whose ranged reads behave like a remote one: it validates ranges
    /// and coalesces through the trait's default `get_ranges`.
    async fn memory_storage() -> (Arc<Storage>, Arc<crate::storage::counting::RequestCounts>) {
        let memory: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let bytes: Vec<u8> = (0..100u8).collect();
        memory
            .put(&ObjPath::from("t/f.bin"), Bytes::from(bytes).into())
            .await
            .unwrap();
        let (store, counts) = crate::storage::counting::CountingObjectStore::new(memory);
        let storage = Storage::new_with_object_store(
            Url::parse("memory:///t").unwrap(),
            store,
            Arc::new(HudiConfigs::empty()),
        );
        (storage, counts)
    }

    #[tokio::test]
    async fn reads_empty_overlapping_and_distant_ranges_on_a_remote_store() {
        let (storage, counts) = memory_storage().await;
        let column = references(&[
            ("f.bin", 5, 0),
            ("f.bin", 10, 20),
            ("f.bin", 15, 10),
            ("f.bin", 10, 20),
            ("f.bin", 90, 10),
        ]);
        let bytes = read_blob(&storage, &column, JAVA_DEFAULTS).await.unwrap();
        let expected: Vec<Vec<u8>> = vec![
            vec![],
            (10..30).collect(),
            (15..25).collect(),
            (10..30).collect(),
            (90..100).collect(),
        ];
        let actual: Vec<Vec<u8>> = bytes.iter().map(|b| b.unwrap().to_vec()).collect();
        assert_eq!(actual, expected);
        // Ranges within 4 KiB of each other share one request.
        assert_eq!(counts.gets(), 1);

        let (storage, counts) = memory_storage().await;
        let empty = read_blob(&storage, &references(&[("f.bin", 5, 0)]), JAVA_DEFAULTS)
            .await
            .unwrap();
        assert_eq!(empty.value(0), b"");
        assert_eq!(counts.gets(), 0);
    }

    #[tokio::test]
    async fn resolves_each_distinct_path_once() {
        let (storage, counts) = memory_storage().await;
        let column = references(&[
            ("f.bin", 0, 10),
            ("f.bin", 10, 10),
            ("./f.bin", 20, 10),
            ("f.bin", 30, 10),
        ]);
        RESOLVED.with(|n| n.set(0));
        let bytes = read_blob(&storage, &column, JAVA_DEFAULTS).await.unwrap();
        assert_eq!(
            RESOLVED.with(|n| n.get()),
            2,
            "one resolution per distinct path"
        );
        let actual: Vec<Vec<u8>> = bytes.iter().map(|b| b.unwrap().to_vec()).collect();
        let expected: Vec<Vec<u8>> = (0..4).map(|i| (i * 10..i * 10 + 10).collect()).collect();
        assert_eq!(actual, expected);
        // Both spellings name one file, read with one request.
        assert_eq!(counts.gets(), 1);
    }

    /// The table's `hoodie.blob.batching.max.gap.bytes` and
    /// `hoodie.blob.batching.lookahead.size` decide which ranges of a file share
    /// one request: three ranges 10 bytes apart are one request at the
    /// defaults, at a gap of 10 and at a lookahead of 3, and more below them.
    /// Values Java refuses fail the read.
    #[tokio::test]
    async fn the_configured_batching_decides_which_ranges_share_a_request() {
        use crate::storage::counting::CountingObjectStore;
        use crate::table::TableBuilder;
        let path = hudi_test::blob::blob_table_path("blob_cow");
        let file = ".hoodie_blobs/container.bin";
        let column = references(&[(file, 0, 10), (file, 20, 10), (file, 40, 10)]);
        let expected: Vec<Vec<u8>> = [0, 20, 40]
            .into_iter()
            .map(|offset| hudi_test::blob::container_bytes(offset, 10))
            .collect();
        let gap = HudiReadConfig::BlobBatchingMaxGapBytes.as_ref();
        let lookahead = HudiReadConfig::BlobBatchingLookaheadSize.as_ref();
        let table = |options: Vec<(&'static str, &'static str)>| {
            let path = path.clone();
            async move {
                let (store, counts) =
                    CountingObjectStore::new(Arc::new(object_store::local::LocalFileSystem::new()));
                let table = TableBuilder::from_base_uri(path.to_str().unwrap())
                    .with_object_store(store)
                    .with_hudi_options(options)
                    .build()
                    .await
                    .unwrap();
                (table, counts)
            }
        };
        for (options, gets) in [
            (vec![], 1),
            (vec![(gap, "10")], 1),
            (vec![(gap, "9")], 3),
            (vec![(gap, "0")], 3),
            (vec![(lookahead, "3")], 1),
            (vec![(lookahead, "2")], 2),
            (vec![(lookahead, "1")], 3),
        ] {
            let (table, counts) = table(options.clone()).await;
            let bytes = table.read_blob(&column).await.unwrap();
            let actual: Vec<Vec<u8>> = bytes.iter().map(|b| b.unwrap().to_vec()).collect();
            assert_eq!(actual, expected, "{options:?}");
            assert_eq!(
                counts.requests_to("container.bin"),
                (0, gets),
                "{options:?}"
            );
        }

        for (key, value) in [
            (gap, "4k"),
            (gap, "2147483648"),
            (gap, "4294967296"),
            (gap, "-1"),
            (lookahead, "0"),
        ] {
            let (table, _) = table(vec![(key, value)]).await;
            let error = table.read_blob(&column).await.unwrap_err().to_string();
            assert!(error.contains(key), "{key}={value}: {error}");
        }
    }

    #[tokio::test]
    async fn a_range_past_the_end_fails_instead_of_panicking() {
        let (storage, _) = memory_storage().await;
        let column = references(&[("f.bin", 50, 10), ("f.bin", 150, 10)]);
        let error = read_blob(&storage, &column, JAVA_DEFAULTS)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("f.bin"), "{error}");
    }

    #[tokio::test]
    async fn a_malformed_offset_fails_instead_of_reading_the_whole_file() {
        let (storage, _) = memory_storage().await;
        let column = references(&[("f.bin", 1, 2)]);
        let (fields, mut columns, nulls) = column.into_parts();
        let reference = columns[2].as_struct().clone();
        let (ref_fields, mut ref_columns, ref_nulls) = reference.into_parts();
        let mut ref_fields: Vec<_> = ref_fields.iter().map(|f| f.as_ref().clone()).collect();
        ref_fields[1] = Field::new("offset", DataType::Utf8, true);
        ref_columns[1] = Arc::new(arrow_array::StringArray::from(vec!["abc"]));
        let reference = StructArray::new(ref_fields.into(), ref_columns, ref_nulls);
        let mut fields: Vec<_> = fields.iter().map(|f| f.as_ref().clone()).collect();
        fields[2] = Field::new("reference", reference.data_type().clone(), true);
        columns[2] = Arc::new(reference);
        let column = StructArray::new(fields.into(), columns, nulls);
        assert!(read_blob(&storage, &column, JAVA_DEFAULTS).await.is_err());
    }
}

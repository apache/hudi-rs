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
//! Parquet readers that keep base file footers in the session's file metadata
//! cache.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::object_store::ObjectStoreUrl;
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::error::Result;
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
use datafusion::object_store::path::{Path, PathPart};
use datafusion::object_store::{ObjectMeta, ObjectStore};
use datafusion::parquet::arrow::arrow_reader::ArrowReaderOptions;
use datafusion::parquet::arrow::async_reader::AsyncFileReader;
use datafusion::parquet::errors::Result as ParquetResult;
use datafusion::parquet::file::metadata::{FileMetaData, PageIndexPolicy, ParquetMetaData};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use futures::FutureExt;
use futures::future::BoxFuture;

/// The footer key-value entry in which Hudi writers store a base file's bloom
/// filter over its record keys.
pub(crate) const BLOOM_FILTER_FOOTER_KEY: &str = "org.apache.hudi.bloomfilter";

/// Creates readers that read a base file's footer through the session's file
/// metadata cache.
///
/// The cached footer leaves out the Hudi bloom filter, which a parquet scan
/// never reads and which makes up most of a footer's size, so the default
/// cache budget holds the footers of a much larger table. Page indexes are not
/// cached: the parquet scan asks for the footer alone and reads a page index
/// only when a predicate can prune pages.
#[derive(Debug)]
pub(crate) struct FooterCachingReaderFactory {
    inner: DefaultParquetFileReaderFactory,
    store_url: ObjectStoreUrl,
    metadata_cache: Arc<FileMetadataCache>,
}

impl FooterCachingReaderFactory {
    pub(crate) fn new(
        store_url: ObjectStoreUrl,
        store: Arc<dyn ObjectStore>,
        metadata_cache: Arc<FileMetadataCache>,
    ) -> Self {
        Self {
            inner: DefaultParquetFileReaderFactory::new(store),
            store_url,
            metadata_cache,
        }
    }
}

/// Returns the key under which the footer of the file at `location` in the
/// store at `store_url` is cached.
///
/// The session's cache is shared by every object store the session reads, so
/// the key names the store as its first segment, with the URL's `/` encoded so
/// that no path within a store can produce the same key.
pub(crate) fn footer_cache_key(store_url: &ObjectStoreUrl, location: &Path) -> Path {
    std::iter::once(PathPart::from(store_url.as_str()))
        .chain(location.parts())
        .collect()
}

impl ParquetFileReaderFactory for FooterCachingReaderFactory {
    fn create_reader(
        &self,
        partition_index: usize,
        partitioned_file: PartitionedFile,
        metadata_size_hint: Option<usize>,
        metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let object_meta = partitioned_file.object_meta.clone();
        let cache_key = footer_cache_key(&self.store_url, &object_meta.location);
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(FooterCachingReader {
            inner,
            object_meta,
            cache_key,
            metadata_cache: Arc::clone(&self.metadata_cache),
        }))
    }
}

struct FooterCachingReader {
    inner: Box<dyn AsyncFileReader + Send>,
    object_meta: ObjectMeta,
    cache_key: Path,
    metadata_cache: Arc<FileMetadataCache>,
}

impl FooterCachingReader {
    fn cached_footer(&self) -> Option<Arc<ParquetMetaData>> {
        let entry = self.metadata_cache.get(&self.cache_key)?;
        // `is_valid_for` compares size and last-modified time only; an object
        // rewritten within the store's timestamp resolution keeps both.
        if !entry.is_valid_for(&self.object_meta)
            || entry.meta.e_tag != self.object_meta.e_tag
            || entry.meta.version != self.object_meta.version
        {
            return None;
        }
        let cached = entry
            .file_metadata
            .as_any()
            .downcast_ref::<CachedParquetMetaData>()?;
        Some(Arc::clone(cached.parquet_metadata()))
    }
}

impl AsyncFileReader for FooterCachingReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.inner.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.inner.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            // Only a request for the footer alone, which is what the parquet
            // scan makes, goes through the cache, so a cached footer never has
            // to carry a page index.
            let footer_only = options.is_none_or(|options| {
                options.column_index_policy() == PageIndexPolicy::Skip
                    && options.offset_index_policy() == PageIndexPolicy::Skip
            });
            if !footer_only {
                return self.inner.get_metadata(options).await;
            }
            if let Some(footer) = self.cached_footer() {
                return Ok(footer);
            }
            let footer = without_bloom_filter(self.inner.get_metadata(options).await?);
            self.metadata_cache.put(
                &self.cache_key,
                CachedFileMetadataEntry::new(
                    self.object_meta.clone(),
                    Arc::new(CachedParquetMetaData::new(Arc::clone(&footer))),
                ),
            );
            Ok(footer)
        }
        .boxed()
    }
}

/// Returns `metadata` without the Hudi bloom filter entry in the footer's
/// key-value metadata, and without page indexes.
fn without_bloom_filter(metadata: Arc<ParquetMetaData>) -> Arc<ParquetMetaData> {
    let file_metadata = metadata.file_metadata();
    let Some(key_values) = file_metadata.key_value_metadata() else {
        return metadata;
    };
    if !key_values
        .iter()
        .any(|key_value| key_value.key == BLOOM_FILTER_FOOTER_KEY)
    {
        return metadata;
    }
    let key_values = key_values
        .iter()
        .filter(|key_value| key_value.key != BLOOM_FILTER_FOOTER_KEY)
        .cloned()
        .collect();
    let file_metadata = FileMetaData::new(
        file_metadata.version(),
        file_metadata.num_rows(),
        file_metadata.created_by().map(str::to_owned),
        Some(key_values),
        file_metadata.schema_descr_ptr(),
        file_metadata.column_orders().cloned(),
    );
    let row_groups = Arc::unwrap_or_clone(metadata)
        .into_builder()
        .take_row_groups();
    Arc::new(ParquetMetaData::new(file_metadata, row_groups))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
    use datafusion::object_store::memory::InMemory;
    use datafusion::object_store::{ObjectStoreExt, PutPayload};
    use datafusion::parquet::arrow::ArrowWriter;
    use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
    use datafusion::prelude::SessionContext;

    fn parquet_file(ids: Vec<i64>) -> Bytes {
        let batch =
            RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(ids)) as ArrayRef)])
                .unwrap();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(buf)
    }

    fn footer_of(file: &Bytes) -> Arc<ParquetMetaData> {
        SerializedFileReader::new(file.clone())
            .unwrap()
            .metadata()
            .clone()
            .into()
    }

    async fn read_footer(
        factory: &FooterCachingReaderFactory,
        file: PartitionedFile,
    ) -> Arc<ParquetMetaData> {
        let metrics = ExecutionPlanMetricsSet::new();
        let mut reader = factory.create_reader(0, file, None, &metrics).unwrap();
        reader.get_metadata(None).await.unwrap()
    }

    fn session_metadata_cache() -> Arc<FileMetadataCache> {
        SessionContext::new()
            .runtime_env()
            .cache_manager
            .get_file_metadata_cache()
    }

    /// Two buckets holding different files of the same size at the same path
    /// each read their own footer from a shared session cache.
    #[tokio::test]
    async fn test_same_path_in_two_stores_reads_each_stores_footer() {
        let path = Path::from("table/partition/base.parquet");
        let (file_a, file_b) = (parquet_file(vec![1]), parquet_file(vec![2]));
        assert_eq!(file_a.len(), file_b.len());
        assert_ne!(
            footer_of(&file_a).row_groups(),
            footer_of(&file_b).row_groups()
        );

        let metadata_cache = session_metadata_cache();
        let mut factories = Vec::new();
        for (bucket, file) in [("bucket-a", &file_a), ("bucket-b", &file_b)] {
            let store = Arc::new(InMemory::new());
            store
                .put(&path, PutPayload::from_bytes(file.clone()))
                .await
                .unwrap();
            let url = ObjectStoreUrl::parse(format!("s3://{bucket}")).unwrap();
            factories.push(FooterCachingReaderFactory::new(
                url,
                store,
                Arc::clone(&metadata_cache),
            ));
        }

        for _ in 0..2 {
            for (factory, file) in factories.iter().zip([&file_a, &file_b]) {
                let partitioned_file = PartitionedFile::new(path.as_ref(), file.len() as u64);
                let footer = read_footer(factory, partitioned_file).await;
                assert_eq!(footer.row_groups(), footer_of(file).row_groups());
            }
        }
        assert_eq!(metadata_cache.len(), 2);
    }

    /// A file rewritten at the same path is read afresh, whether the rewrite
    /// changes its size or only its entity tag.
    #[tokio::test]
    async fn test_rewritten_file_at_same_path_is_not_served_a_stale_footer() {
        let path = Path::from("table/base.parquet");
        let store = Arc::new(InMemory::new());
        let url = ObjectStoreUrl::parse("s3://bucket").unwrap();
        let factory = FooterCachingReaderFactory::new(
            url,
            Arc::clone(&store) as Arc<dyn ObjectStore>,
            session_metadata_cache(),
        );

        // A scan of a Hudi table knows only each base file's size.
        for ids in [vec![1], vec![1, 2]] {
            let file = parquet_file(ids);
            store
                .put(&path, PutPayload::from_bytes(file.clone()))
                .await
                .unwrap();
            let partitioned_file = PartitionedFile::new(path.as_ref(), file.len() as u64);
            let footer = read_footer(&factory, partitioned_file).await;
            assert_eq!(footer.row_groups(), footer_of(&file).row_groups());
        }

        let first = parquet_file(vec![1]);
        store
            .put(&path, PutPayload::from_bytes(first.clone()))
            .await
            .unwrap();
        let first_meta = store.head(&path).await.unwrap();
        let footer = read_footer(&factory, PartitionedFile::from(first_meta.clone())).await;
        assert_eq!(footer.row_groups(), footer_of(&first).row_groups());

        let second = parquet_file(vec![2]);
        assert_eq!(first.len(), second.len());
        store
            .put(&path, PutPayload::from_bytes(second.clone()))
            .await
            .unwrap();
        let mut second_meta = store.head(&path).await.unwrap();
        assert_ne!(second_meta.e_tag, first_meta.e_tag);
        // A store with second-granular timestamps reports the same time for a
        // rewrite within the same second.
        second_meta.last_modified = first_meta.last_modified;
        let footer = read_footer(&factory, PartitionedFile::from(second_meta)).await;
        assert_eq!(footer.row_groups(), footer_of(&second).row_groups());
    }
}

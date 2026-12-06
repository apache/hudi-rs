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
use datafusion::datasource::physical_plan::ParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::DefaultParquetFileReaderFactory;
use datafusion::datasource::physical_plan::parquet::metadata::CachedParquetMetaData;
use datafusion::error::Result;
use datafusion::execution::cache::cache_manager::{CachedFileMetadataEntry, FileMetadataCache};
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
    metadata_cache: Arc<FileMetadataCache>,
}

impl FooterCachingReaderFactory {
    pub(crate) fn new(store: Arc<dyn ObjectStore>, metadata_cache: Arc<FileMetadataCache>) -> Self {
        Self {
            inner: DefaultParquetFileReaderFactory::new(store),
            metadata_cache,
        }
    }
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
        let inner = self.inner.create_reader(
            partition_index,
            partitioned_file,
            metadata_size_hint,
            metrics,
        )?;
        Ok(Box::new(FooterCachingReader {
            inner,
            object_meta,
            metadata_cache: Arc::clone(&self.metadata_cache),
        }))
    }
}

struct FooterCachingReader {
    inner: Box<dyn AsyncFileReader + Send>,
    object_meta: ObjectMeta,
    metadata_cache: Arc<FileMetadataCache>,
}

impl FooterCachingReader {
    fn cached_footer(&self) -> Option<Arc<ParquetMetaData>> {
        let entry = self.metadata_cache.get(&self.object_meta.location)?;
        if !entry.is_valid_for(&self.object_meta) {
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
                &self.object_meta.location,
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

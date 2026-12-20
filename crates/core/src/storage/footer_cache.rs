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

//! Parsed Parquet footers, kept for the later reads of the same files.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use object_store::path::Path;
use parquet::file::metadata::{FileMetaData, ParquetMetaData, ParquetMetaDataBuilder};

use crate::bloom::BLOOM_FILTER_FOOTER_KEY;

/// Most bytes of parsed footers one cache holds, the default of DataFusion's
/// file metadata cache.
const MAX_BYTES: usize = 50 * 1024 * 1024;

/// A file's path and size, and whether its footer was loaded with the page index.
type Key = (Path, u64, bool);

/// Footers of the Parquet files read through one table's storage, by path and
/// size, so a later read of a file takes its footer from memory instead of
/// fetching and parsing it again.
///
/// A path and size identify a file's bytes because Hudi never rewrites a file in
/// place. A footer is kept apart for each way it can be loaded, with and without
/// the page index, so a read gets the footer it would have fetched, less the
/// record-key bloom filter a Hudi writer may put in its key-value metadata: at
/// close to 1 MB a footer, it would leave room for a few dozen files, and no read
/// through the cache uses it. The oldest footers are dropped once their parsed
/// size passes [`MAX_BYTES`].
#[derive(Debug, Default)]
pub(crate) struct FooterCache {
    entries: Mutex<Entries>,
}

#[derive(Debug, Default)]
struct Entries {
    footers: HashMap<Key, (Arc<ParquetMetaData>, usize)>,
    /// Keys in insertion order, oldest first.
    order: VecDeque<Key>,
    bytes: usize,
}

impl FooterCache {
    pub(crate) fn get(
        &self,
        path: &Path,
        size: u64,
        page_index: bool,
    ) -> Option<Arc<ParquetMetaData>> {
        let entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        entries
            .footers
            .get(&(path.clone(), size, page_index))
            .map(|(footer, _)| footer.clone())
    }

    /// Keeps `footer` without its bloom filter entry, and returns what is kept.
    pub(crate) fn insert(
        &self,
        path: &Path,
        size: u64,
        page_index: bool,
        footer: Arc<ParquetMetaData>,
    ) -> Arc<ParquetMetaData> {
        self.insert_bounded(path, size, page_index, footer, MAX_BYTES)
    }

    fn insert_bounded(
        &self,
        path: &Path,
        size: u64,
        page_index: bool,
        footer: Arc<ParquetMetaData>,
        max_bytes: usize,
    ) -> Arc<ParquetMetaData> {
        let footer = without_bloom_filter(footer);
        let bytes = footer.memory_size();
        if bytes > max_bytes {
            return footer;
        }
        let key = (path.clone(), size, page_index);
        let mut entries = self.entries.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((kept, _)) = entries.footers.get(&key) {
            return kept.clone();
        }
        while entries.bytes + bytes > max_bytes {
            let Some(oldest) = entries.order.pop_front() else {
                break;
            };
            if let Some((_, evicted)) = entries.footers.remove(&oldest) {
                entries.bytes -= evicted;
            }
        }
        entries.footers.insert(key.clone(), (footer.clone(), bytes));
        entries.order.push_back(key);
        entries.bytes += bytes;
        footer
    }
}

/// `footer` without the record-key bloom filter entry of its key-value metadata,
/// keeping its row groups and page index.
fn without_bloom_filter(footer: Arc<ParquetMetaData>) -> Arc<ParquetMetaData> {
    let file = footer.file_metadata();
    let Some(key_values) = file
        .key_value_metadata()
        .filter(|kvs| kvs.iter().any(|kv| kv.key == BLOOM_FILTER_FOOTER_KEY))
    else {
        return footer;
    };
    let file = FileMetaData::new(
        file.version(),
        file.num_rows(),
        file.created_by().map(str::to_owned),
        Some(
            key_values
                .iter()
                .filter(|kv| kv.key != BLOOM_FILTER_FOOTER_KEY)
                .cloned()
                .collect(),
        ),
        file.schema_descr_ptr(),
        file.column_orders().cloned(),
    );
    let mut builder = Arc::unwrap_or_clone(footer).into_builder();
    let row_groups = builder.take_row_groups();
    let column_index = builder.take_column_index();
    let offset_index = builder.take_offset_index();
    Arc::new(
        ParquetMetaDataBuilder::new(file)
            .set_row_groups(row_groups)
            .set_column_index(column_index)
            .set_offset_index(offset_index)
            .build(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::file::metadata::{FileMetaData, ParquetMetaData};
    use parquet::schema::types::{SchemaDescriptor, Type};

    fn footer(rows: i64) -> Arc<ParquetMetaData> {
        let schema = Type::group_type_builder("schema").build().unwrap();
        let file = FileMetaData::new(
            2,
            rows,
            None,
            None,
            Arc::new(SchemaDescriptor::new(Arc::new(schema))),
            None,
        );
        Arc::new(ParquetMetaData::new(file, vec![]))
    }

    /// A footer is served only for the path, size and page-index state it was
    /// loaded with, and as the same parsed footer, not a copy.
    #[test]
    fn serves_a_footer_only_for_the_file_and_load_it_came_from() {
        let cache = FooterCache::default();
        let path = Path::from("t/a.parquet");
        let stored = footer(1);
        let kept = cache.insert(&path, 100, false, stored.clone());
        assert!(
            Arc::ptr_eq(&kept, &stored),
            "a footer without a bloom filter is kept as is"
        );
        assert!(Arc::ptr_eq(&cache.get(&path, 100, false).unwrap(), &stored));
        assert!(cache.get(&path, 101, false).is_none());
        assert!(cache.get(&path, 100, true).is_none());
        assert!(cache.get(&Path::from("t/b.parquet"), 100, false).is_none());
    }

    /// The bloom filter entry stays out of the cache and out of its byte count;
    /// every other key-value entry stays in.
    #[test]
    fn keeps_a_footer_without_its_bloom_filter() {
        use parquet::file::metadata::KeyValue;
        let schema = Type::group_type_builder("schema").build().unwrap();
        let bloom = "0".repeat(1 << 20);
        let file = FileMetaData::new(
            2,
            1,
            None,
            Some(vec![
                KeyValue::new(BLOOM_FILTER_FOOTER_KEY.to_string(), bloom),
                KeyValue::new("hoodie_min_record_key".to_string(), "k1".to_string()),
            ]),
            Arc::new(SchemaDescriptor::new(Arc::new(schema))),
            None,
        );
        let raw = Arc::new(ParquetMetaData::new(file, vec![]));
        assert!(raw.memory_size() > 1 << 20);
        let cache = FooterCache::default();
        let path = Path::from("t/a.parquet");
        let kept = cache.insert(&path, 1, false, raw);
        assert!(Arc::ptr_eq(&kept, &cache.get(&path, 1, false).unwrap()));
        let keys: Vec<_> = kept
            .file_metadata()
            .key_value_metadata()
            .unwrap()
            .iter()
            .map(|kv| kv.key.as_str())
            .collect();
        assert_eq!(keys, ["hoodie_min_record_key"]);
        assert!(cache.entries.lock().unwrap().bytes < 64 * 1024);
    }

    /// Past the byte bound the oldest footers go first, and a footer larger
    /// than the bound is not kept.
    #[test]
    fn drops_the_oldest_footers_past_the_byte_bound() {
        let cache = FooterCache::default();
        let one = footer(1).memory_size();
        let paths: Vec<Path> = (0..3)
            .map(|i| Path::from(format!("t/{i}.parquet")))
            .collect();
        for path in &paths {
            let _ = cache.insert_bounded(path, 1, false, footer(1), 2 * one);
        }
        assert!(cache.get(&paths[0], 1, false).is_none());
        assert!(cache.get(&paths[1], 1, false).is_some());
        assert!(cache.get(&paths[2], 1, false).is_some());
        assert_eq!(cache.entries.lock().unwrap().bytes, 2 * one);

        let _ = cache.insert_bounded(&paths[0], 1, false, footer(1), one - 1);
        assert!(cache.get(&paths[0], 1, false).is_none());
    }
}

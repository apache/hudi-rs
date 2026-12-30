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
//! MDT payload matrix tests: decode files / column_stats / partition_stats
//! records and assert Spark-writer-shaped keys, values, and layout.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray, StringViewArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::HudiConfigs;
use hudi_core::config::table::{HudiTableConfig, TableTypeValue};
use hudi_core::error::CoreError;
use hudi_core::file_group::log_file::scanner::{HFileRecordGroup, LogFileScanner, ScanResult};
use hudi_core::hfile::HFileReader;
use hudi_core::index::HoodieKey;
use hudi_core::metadata::table::encode::{
    ColumnStatValue, ColumnStatsMetadata, decode_column_stats_entry,
};
use hudi_core::metadata::table::hash::{column_stats_index_key, partition_stats_index_key};
use hudi_core::metadata::table::records::{FilesPartitionRecord, decode_files_partition_record};
use hudi_core::storage::Storage;
use hudi_core::table::{ReadOptions, Table, WriteResult};
use hudi_core::timeline::InstantRange;
use hudi_core::write::{CommitOptions, CreateHandle, WriteOperationType};
use tempfile::tempdir;
use url::Url;

fn trips_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn batch(rows: Vec<(&str, &str, i64)>) -> RecordBatch {
    RecordBatch::try_new(
        trips_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter().map(|(_, city, _)| *city).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, _, value)| *value).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

async fn create_partitioned(dir: &Path, table_type: TableTypeValue) -> Table {
    Table::create(dir.to_str().unwrap())
        .with_table_name("trips")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap()
}

fn table_storage(dir: &Path) -> Arc<Storage> {
    let base_url = Url::from_directory_path(dir).unwrap();
    Storage::new(
        Arc::new(HashMap::new()),
        Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath.as_ref().to_string(),
            base_url.as_str().to_string(),
        )])),
    )
    .unwrap()
}

fn list_mdt_partition_files(dir: &Path, mdt_partition: &str) -> (Vec<String>, Vec<String>) {
    let partition_dir = dir.join(".hoodie/metadata").join(mdt_partition);
    let mut bases = Vec::new();
    let mut logs = Vec::new();
    for entry in std::fs::read_dir(partition_dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        if name.ends_with(".hfile") {
            bases.push(format!(".hoodie/metadata/{mdt_partition}/{name}"));
        } else if name.starts_with('.') && name.contains(".log.") {
            logs.push(format!(".hoodie/metadata/{mdt_partition}/{name}"));
        }
    }
    bases.sort();
    logs.sort();
    (bases, logs)
}

/// Read all stats records of an MDT partition (bases then logs, later wins).
async fn read_stats_records(
    table: &Table,
    dir: &Path,
    mdt_partition: &str,
) -> HashMap<String, ColumnStatsMetadata> {
    let storage = table_storage(dir);
    let (bases, logs) = list_mdt_partition_files(dir, mdt_partition);
    let mut merged = HashMap::new();
    for base in bases {
        let mut reader = HFileReader::open(storage.as_ref(), &base).await.unwrap();
        let schema = reader.get_avro_schema().unwrap().cloned();
        for record in reader.collect_records().unwrap() {
            let key = record.key_as_str().unwrap().to_string();
            if let Some(stats) = decode_column_stats_entry(record.value(), schema.as_ref()).unwrap()
            {
                merged.insert(key, stats);
            }
        }
    }
    if !logs.is_empty() {
        let scanner = LogFileScanner::new(table.hudi_configs.clone(), storage);
        let range = InstantRange::up_to("99991231235959999", "UTC");
        for HFileRecordGroup { schema, records } in
            scanner.scan_hfile_records(logs, &range).await.unwrap()
        {
            for record in &records {
                let key = record.key_as_str().unwrap().to_string();
                if let Some(stats) =
                    decode_column_stats_entry(record.value(), schema.as_deref()).unwrap()
                {
                    merged.insert(key, stats);
                }
            }
        }
    }
    merged
}

fn base_file_names(dir: &Path, partition: &str) -> Vec<String> {
    let mut names: Vec<String> = std::fs::read_dir(dir.join(partition))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.ends_with(".parquet"))
        .collect();
    names.sort();
    names
}

fn long_stat(value: i64) -> Option<ColumnStatValue> {
    Some(ColumnStatValue::Long(value))
}

fn string_stat(value: &str) -> Option<ColumnStatValue> {
    Some(ColumnStatValue::String(value.to_string()))
}

/// Find the completed deltacommit `{requested}_{completion}.deltacommit` for a
/// requested instant and return its completion time.
fn completed_deltacommit_completion_time(timeline: &Path, requested: &str) -> String {
    let prefix = format!("{requested}_");
    let name = std::fs::read_dir(timeline)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .find(|n| n.starts_with(&prefix) && n.ends_with(".deltacommit"))
        .unwrap_or_else(|| panic!("missing completed deltacommit for {requested}"));
    name.trim_end_matches(".deltacommit")
        .split_once('_')
        .map(|(_, completion)| completion.to_string())
        .unwrap()
}

#[tokio::test]
async fn test_bootstrap_layout_partitioned_matches_spark() {
    let dir = tempdir().unwrap();
    create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;

    let props = std::fs::read_to_string(dir.path().join(".hoodie/hoodie.properties")).unwrap();
    assert!(
        props.contains(
            "hoodie.table.metadata.partitions=column_stats,files,partition_stats,record_index"
        ),
        "partition list must be alphabetically sorted:\n{props}"
    );

    // One bootstrap deltacommit per MDT partition, Java enum order, with a
    // completion time minted at completion (> requested).
    let timeline = dir.path().join(".hoodie/metadata/.hoodie/timeline");
    for instant in [
        "00000000000000000", // files
        "00000000000000001", // column_stats
        "00000000000000002", // record_index
        "00000000000000003", // partition_stats
    ] {
        let completion = completed_deltacommit_completion_time(&timeline, instant);
        assert!(
            completion.as_str() > instant,
            "bootstrap {instant} completion {completion} must be later"
        );
    }

    // Empty-table files bootstrap: only __all_partitions__ with no entries.
    let storage = table_storage(dir.path());
    let (bases, _) = list_mdt_partition_files(dir.path(), "files");
    assert_eq!(bases.len(), 1);
    let mut reader = HFileReader::open(storage.as_ref(), &bases[0])
        .await
        .unwrap();
    let records = reader.collect_records().unwrap();
    assert_eq!(
        records.len(),
        1,
        "bootstrap files HFile must hold one record"
    );
    assert_eq!(
        records[0].key_as_str(),
        Some(FilesPartitionRecord::ALL_PARTITIONS_KEY)
    );
    let decoded = decode_files_partition_record(&reader, &records[0]).unwrap();
    assert!(decoded.partition_names().is_empty());
}

#[tokio::test]
async fn test_bootstrap_layout_unpartitioned_drops_partition_stats() {
    let dir = tempdir().unwrap();
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();

    let props = std::fs::read_to_string(dir.path().join(".hoodie/hoodie.properties")).unwrap();
    assert!(
        props.contains("hoodie.table.metadata.partitions=column_stats,files,record_index"),
        "unpartitioned tables must not enable partition_stats:\n{props}"
    );
    assert!(!dir.path().join(".hoodie/metadata/partition_stats").exists());

    let timeline = dir.path().join(".hoodie/metadata/.hoodie/timeline");
    for instant in [
        "00000000000000000", // files
        "00000000000000001", // column_stats
        "00000000000000002", // record_index
    ] {
        completed_deltacommit_completion_time(&timeline, instant);
    }
    assert!(
        !std::fs::read_dir(&timeline).unwrap().any(|e| {
            e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("00000000000000003_")
        }),
        "partition_stats bootstrap commit must not exist for unpartitioned tables"
    );
}

#[tokio::test]
async fn test_partition_stats_meta_columns_span_all_commits() {
    // partition_stats must aggregate the always-indexed meta columns across
    // ALL surviving files. Writers pass the raw user schema (no _hoodie_*
    // fields); if that schema decided which columns to fetch for survivors,
    // the aggregate would collapse onto the newest commit's files and Spark
    // pruning would skip partitions that still hold matching rows.
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
    table.append([batch(vec![("aaa", "sf", 1)])]).await.unwrap();
    table.append([batch(vec![("zzz", "sf", 2)])]).await.unwrap();

    let stats = read_stats_records(&table, dir.path(), "partition_stats").await;
    let key = partition_stats_index_key("city=sf", "_hoodie_record_key");
    let record_key_stats = stats
        .get(&key)
        .expect("_hoodie_record_key must be indexed in partition_stats");
    assert_eq!(
        record_key_stats.min_value,
        string_stat("aaa"),
        "partition_stats must still cover the first commit's file"
    );
    assert_eq!(record_key_stats.max_value, string_stat("zzz"));
}

#[tokio::test]
async fn test_truncated_stats_stay_indexed_as_non_tight_bounds() {
    // Parquet truncates long min/max (64 bytes by default), so the bounds are
    // UNKNOWN. Publishing a live record with null min/max would read as
    // "column is all nulls" and make data skipping prune a file that matches;
    // omitting the record instead leaves the file in the reader's
    // not-indexed rescue set.
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let long_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("blob", DataType::Utf8, false),
    ]));
    let long_value = "x".repeat(400);
    table
        .append([RecordBatch::try_new(
            long_schema,
            vec![
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(StringArray::from(vec![long_value.as_str()])),
            ],
        )
        .unwrap()])
        .await
        .unwrap();

    // Truncated bounds are still valid bounds (parquet truncates min down and
    // max up), so the record IS published — never tight — and pruning stays
    // correct. Suppressing it instead would half-index the file, and Spark's
    // rescue set is per file, not per column.
    let stats = read_stats_records(&table, dir.path(), "column_stats").await;
    let blob: Vec<_> = stats
        .values()
        .filter(|r| r.column_name == "blob" && !r.is_deleted)
        .collect();
    assert_eq!(blob.len(), 1, "blob must stay indexed");
    assert!(
        blob[0].min_value.is_some(),
        "truncated bounds are still bounds"
    );
    assert!(!blob[0].is_tight_bound, "truncated bounds are never tight");
    let long_value = "x".repeat(400);
    if let Some(ColumnStatValue::String(min)) = &blob[0].min_value {
        assert!(
            long_value.starts_with(min.as_str()) || min.as_str() <= long_value.as_str(),
            "truncated min must remain a valid lower bound"
        );
    }

    // partition_stats must never publish null bounds: Spark's partition
    // pruning has no not-indexed rescue set, so that would prune everything.
    if !dir.path().join(".hoodie/metadata/partition_stats").exists() {
        return;
    }
    let partition_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
    for (key, record) in &partition_stats {
        if record.is_deleted {
            continue;
        }
        assert!(
            record.min_value.is_some()
                || record.max_value.is_some()
                || record.value_count == record.null_count,
            "partition_stats record with null bounds prunes the partition: {key}"
        );
    }
}

#[tokio::test]
async fn test_append_column_and_partition_stats_partitioned_cow() {
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
    table
        .append([batch(vec![("a", "sf", 1), ("b", "sf", 3), ("c", "nyc", 7)])])
        .await
        .unwrap();

    let col_stats = read_stats_records(&table, dir.path(), "column_stats").await;
    let sf_file = &base_file_names(dir.path(), "city=sf")[0];

    // Data column ranges from the parquet footer.
    let value_key = column_stats_index_key("city=sf", sf_file, "value");
    let value_stats = col_stats.get(&value_key).expect("value column indexed");
    assert_eq!(value_stats.min_value, long_stat(1));
    assert_eq!(value_stats.max_value, long_stat(3));
    assert_eq!(value_stats.value_count, 2);
    assert_eq!(value_stats.null_count, 0);
    assert!(!value_stats.is_tight_bound);
    assert!(!value_stats.is_deleted);
    assert_eq!(&value_stats.file_name, sf_file);
    assert_eq!(value_stats.column_name, "value");

    // Java always indexes these meta fields; never seqno / file name.
    for meta_col in [
        "_hoodie_commit_time",
        "_hoodie_partition_path",
        "_hoodie_record_key",
    ] {
        let key = column_stats_index_key("city=sf", sf_file, meta_col);
        assert!(col_stats.contains_key(&key), "missing meta col {meta_col}");
    }
    let record_key_stats = col_stats
        .get(&column_stats_index_key(
            "city=sf",
            sf_file,
            "_hoodie_record_key",
        ))
        .unwrap();
    assert_eq!(
        record_key_stats.min_value,
        Some(ColumnStatValue::String("a".to_string()))
    );
    assert_eq!(
        record_key_stats.max_value,
        Some(ColumnStatValue::String("b".to_string()))
    );
    for excluded in ["_hoodie_commit_seqno", "_hoodie_file_name"] {
        let key = column_stats_index_key("city=sf", sf_file, excluded);
        assert!(
            !col_stats.contains_key(&key),
            "{excluded} must not be indexed"
        );
    }

    // Partition stats: tight-bound aggregate keyed by (column, partition).
    let part_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
    let sf_value = part_stats
        .get(&partition_stats_index_key("city=sf", "value"))
        .expect("partition stats for value");
    assert_eq!(sf_value.min_value, long_stat(1));
    assert_eq!(sf_value.max_value, long_stat(3));
    assert_eq!(sf_value.value_count, 2);
    assert!(sf_value.is_tight_bound);
    assert_eq!(sf_value.file_name, "city=sf");
    let nyc_value = part_stats
        .get(&partition_stats_index_key("city=nyc", "value"))
        .unwrap();
    assert_eq!(nyc_value.min_value, long_stat(7));
    assert_eq!(nyc_value.max_value, long_stat(7));
}

#[tokio::test]
async fn test_partition_stats_tight_after_cow_upsert() {
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
    table
        .upsert([batch(vec![("a", "sf", 1), ("b", "sf", 2)])])
        .await
        .unwrap();
    table.upsert([batch(vec![("a", "sf", 10)])]).await.unwrap();

    // Same-fileId rewrite: partition stats must be recomputed tight from the
    // new base file (a=10, b=2) — not widened to include the replaced a=1.
    let part_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
    let sf_value = part_stats
        .get(&partition_stats_index_key("city=sf", "value"))
        .expect("partition stats for value");
    assert_eq!(sf_value.min_value, long_stat(2));
    assert_eq!(sf_value.max_value, long_stat(10));
    assert_eq!(sf_value.value_count, 2);
    assert!(sf_value.is_tight_bound);

    // Both base file versions keep column_stats until clean (Java parity).
    let col_stats = read_stats_records(&table, dir.path(), "column_stats").await;
    let files = base_file_names(dir.path(), "city=sf");
    assert_eq!(files.len(), 2);
    for file in &files {
        let key = column_stats_index_key("city=sf", file, "value");
        assert!(
            col_stats.contains_key(&key),
            "column_stats missing for {file}"
        );
        assert!(!col_stats[&key].is_deleted);
    }
}

#[tokio::test]
async fn test_mor_log_files_get_column_stats_and_widen_partition_stats() {
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::MergeOnRead).await;
    table
        .upsert([batch(vec![("a", "sf", 1), ("b", "sf", 2)])])
        .await
        .unwrap();
    table.upsert([batch(vec![("a", "sf", 10)])]).await.unwrap();

    // The MOR update went to a log file; it must be indexed by its log name.
    let mut log_names: Vec<String> = std::fs::read_dir(dir.path().join("city=sf"))
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with('.') && n.contains(".log."))
        .collect();
    log_names.sort();
    assert_eq!(log_names.len(), 1, "expected one MOR log file");
    let col_stats = read_stats_records(&table, dir.path(), "column_stats").await;
    let log_value_key = column_stats_index_key("city=sf", &log_names[0], "value");
    let log_stats = col_stats
        .get(&log_value_key)
        .expect("log file column_stats");
    assert_eq!(log_stats.min_value, long_stat(10));
    assert_eq!(log_stats.max_value, long_stat(10));
    assert_eq!(log_stats.value_count, 1);
    assert_eq!(&log_stats.file_name, &log_names[0]);

    // Tight aggregate over base (1,2) + log (10) files.
    let part_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
    let sf_value = part_stats
        .get(&partition_stats_index_key("city=sf", "value"))
        .unwrap();
    assert_eq!(sf_value.min_value, long_stat(1));
    assert_eq!(sf_value.max_value, long_stat(10));
    assert_eq!(sf_value.value_count, 3);
    assert!(sf_value.is_tight_bound);
}

#[tokio::test]
async fn test_dynamic_partition_overwrite_defers_deletes_and_tightens_stats() {
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
    table
        .append([batch(vec![("a", "sf", 1), ("b", "sf", 2), ("c", "nyc", 7)])])
        .await
        .unwrap();
    table
        .dynamic_partition_overwrite([batch(vec![("d", "sf", 5)])])
        .await
        .unwrap();

    // Replaced bases stay listed (deletes deferred to clean, Java parity).
    let storage = table_storage(dir.path());
    let (bases, logs) = list_mdt_partition_files(dir.path(), "files");
    let mut files_records: HashMap<String, Vec<(String, bool)>> = HashMap::new();
    let mut all_partition_entries: Vec<(String, bool)> = Vec::new();
    {
        let mut reader = HFileReader::open(storage.as_ref(), &bases[0])
            .await
            .unwrap();
        let schema = reader.get_avro_schema().unwrap().unwrap().clone();
        let mut records = reader.collect_records().unwrap();
        if !logs.is_empty() {
            let scanner = LogFileScanner::new(table.hudi_configs.clone(), storage.clone());
            let range = InstantRange::up_to("99991231235959999", "UTC");
            if let ScanResult::HFileRecords(log_records) = scanner.scan(logs, &range).await.unwrap()
            {
                records.extend(log_records);
            }
        }
        for record in &records {
            let key = record.key_as_str().unwrap().to_string();
            let decoded =
                hudi_core::metadata::table::records::decode_files_partition_record_with_schema(
                    record, &schema,
                )
                .unwrap();
            let entries: Vec<(String, bool)> = decoded
                .all_file_names()
                .iter()
                .map(|name| (name.to_string(), !decoded.has_active_file(name)))
                .collect();
            if key == FilesPartitionRecord::ALL_PARTITIONS_KEY {
                all_partition_entries.extend(entries);
            } else {
                files_records.entry(key).or_default().extend(entries);
            }
        }
    }
    // No "." tombstone in __all_partitions__ and no replaced-file tombstones.
    assert!(
        all_partition_entries.iter().all(|(name, deleted)| {
            !deleted && name != FilesPartitionRecord::NON_PARTITIONED_NAME
        }),
        "unexpected tombstones in __all_partitions__: {all_partition_entries:?}"
    );
    let sf_entries = files_records.get("city=sf").unwrap();
    let sf_files = base_file_names(dir.path(), "city=sf");
    assert_eq!(sf_files.len(), 2, "old + new base files on storage");
    for file in &sf_files {
        assert!(
            sf_entries
                .iter()
                .any(|(name, deleted)| name == file && !deleted),
            "file {file} must stay active in MDT files until clean: {sf_entries:?}"
        );
    }

    // Tight partition stats reflect only the replacing file (d=5).
    let part_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
    let sf_value = part_stats
        .get(&partition_stats_index_key("city=sf", "value"))
        .unwrap();
    assert_eq!(sf_value.min_value, long_stat(5));
    assert_eq!(sf_value.max_value, long_stat(5));
    assert_eq!(sf_value.value_count, 1);
    assert!(sf_value.is_tight_bound);
    // Untouched partition unchanged.
    let nyc_value = part_stats
        .get(&partition_stats_index_key("city=nyc", "value"))
        .unwrap();
    assert_eq!(nyc_value.min_value, long_stat(7));
}

/// Merging a survivor's decoded stats with a new file's footer stats must
/// compare timestamps by value: on tv8 a tz-less timestamp decodes back from
/// the MDT as a UTC timestamp while the footer yields a local one.
#[tokio::test]
async fn test_partition_stats_local_timestamp_merge_keeps_min_le_max() {
    use arrow_array::TimestampMicrosecondArray;
    use arrow_schema::TimeUnit;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    let ts_batch = |id: &str, ts: i64| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec![id])),
                Arc::new(StringArray::from(vec!["sf"])),
                Arc::new(TimestampMicrosecondArray::from(vec![ts])),
            ],
        )
        .unwrap()
    };
    for version in [8, 9] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_version(version)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table.append([ts_batch("a", 100)]).await.unwrap();
        table.append([ts_batch("b", 10)]).await.unwrap();

        let part_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
        let sf_ts = part_stats
            .get(&partition_stats_index_key("city=sf", "ts"))
            .expect("partition stats for ts");
        let micros = |v: &Option<ColumnStatValue>| match v {
            Some(
                ColumnStatValue::TimestampMicros(m) | ColumnStatValue::LocalTimestampMicros(m),
            ) => *m,
            other => panic!("tv{version}: unexpected timestamp stat {other:?}"),
        };
        assert_eq!(
            (micros(&sf_ts.min_value), micros(&sf_ts.max_value)),
            (10, 100),
            "tv{version}: {sf_ts:?}"
        );
        assert!(sf_ts.is_tight_bound, "tv{version}");
    }
}

#[tokio::test]
async fn test_view_string_append_preserves_stats_and_filtered_rows() {
    use arrow_array::{LargeStringArray, StringViewArray};
    use hudi_core::table::ReadOptions;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = create_partitioned(dir.path(), table_type.clone()).await;
        let view_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("city", DataType::Utf8, false),
                Field::new("label", DataType::Utf8View, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["view"])),
                Arc::new(StringArray::from(vec!["sf"])),
                Arc::new(StringViewArray::from(vec!["aaa"])),
            ],
        )
        .unwrap();
        let string_batch = |id: &str, label: &str| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("city", DataType::Utf8, false),
                    Field::new("label", DataType::Utf8, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(StringArray::from(vec!["sf"])),
                    Arc::new(StringArray::from(vec![label])),
                ],
            )
            .unwrap()
        };
        let large_string_batch = |id: &str, label: &str| {
            RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Utf8, false),
                    Field::new("city", DataType::Utf8, false),
                    Field::new("label", DataType::LargeUtf8, false),
                ])),
                vec![
                    Arc::new(StringArray::from(vec![id])),
                    Arc::new(StringArray::from(vec!["sf"])),
                    Arc::new(LargeStringArray::from(vec![label])),
                ],
            )
            .unwrap()
        };

        table.append([view_batch]).await.unwrap();
        table
            .append([
                string_batch("string", "zzz"),
                large_string_batch("large", "mmm"),
            ])
            .await
            .unwrap();

        for file in base_file_names(dir.path(), "city=sf") {
            let builder = ParquetRecordBatchReaderBuilder::try_new(
                std::fs::File::open(dir.path().join("city=sf").join(file)).unwrap(),
            )
            .unwrap();
            assert_eq!(
                builder
                    .schema()
                    .field_with_name("label")
                    .unwrap()
                    .data_type(),
                &DataType::Utf8,
                "{table_type:?}"
            );
        }

        let column_stats = read_stats_records(&table, dir.path(), "column_stats").await;
        let label_stats: Vec<_> = column_stats
            .values()
            .filter(|stats| stats.column_name == "label")
            .collect();
        assert_eq!(label_stats.len(), 2, "{table_type:?}: {label_stats:?}");
        assert!(
            label_stats.iter().any(|stats| {
                stats.min_value == string_stat("aaa") && stats.max_value == string_stat("aaa")
            }),
            "{table_type:?}: {label_stats:?}"
        );
        assert!(
            label_stats.iter().any(|stats| {
                stats.min_value == string_stat("mmm") && stats.max_value == string_stat("zzz")
            }),
            "{table_type:?}: {label_stats:?}"
        );

        let partition_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
        let label_partition_stats = partition_stats
            .get(&partition_stats_index_key("city=sf", "label"))
            .expect("partition stats for label");
        assert_eq!(label_partition_stats.min_value, string_stat("aaa"));
        assert_eq!(label_partition_stats.max_value, string_stat("zzz"));

        let filtered = table
            .read(
                &ReadOptions::new()
                    .with_filters([("label", "=", "aaa")])
                    .unwrap(),
            )
            .await
            .unwrap();
        let ids: Vec<_> = filtered
            .iter()
            .flat_map(|batch| {
                batch
                    .column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .flatten()
            })
            .collect();
        assert_eq!(ids, vec!["view"], "{table_type:?}");
    }
}

#[tokio::test]
async fn test_staged_view_schema_is_normalized_for_column_stats_index() {
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("label", DataType::Utf8View, false),
    ]));
    let instant = table
        .start_commit(WriteOperationType::Insert)
        .await
        .unwrap();
    let mut handle = CreateHandle::builder(table.base_url().as_str())
        .with_resolved_options(table.hudi_options())
        .with_data_schema(schema.clone())
        .with_instant_time(&instant)
        .with_partition_path("city=sf")
        .with_file_id("group-0")
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
        .build()
        .unwrap();
    let rows = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("label", DataType::Utf8View, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["z"])),
            Arc::new(StringArray::from(vec!["z"])),
            Arc::new(StringArray::from(vec!["sf"])),
            Arc::new(StringViewArray::from(vec!["zzz"])),
        ],
    )
    .unwrap();
    handle.write(&rows).await.unwrap();
    let status = handle.close().await.unwrap();
    table
        .commit(
            &instant,
            vec![status],
            schema.as_ref(),
            &CommitOptions::new(),
        )
        .await
        .unwrap();

    let definition_path = dir.path().join(".hoodie/.index_defs/index.json");
    let definitions: serde_json::Value =
        serde_json::from_slice(&std::fs::read(definition_path).unwrap()).unwrap();
    let source_fields = definitions["indexDefinitions"]["column_stats"]["sourceFields"]
        .as_array()
        .unwrap();
    assert!(
        source_fields.iter().any(|field| field == "label"),
        "{source_fields:?}"
    );
    let records = read_stats_records(&table, dir.path(), "column_stats").await;
    assert!(records.values().any(|stats| {
        stats.column_name == "label"
            && stats.min_value == string_stat("zzz")
            && stats.max_value == string_stat("zzz")
    }));
}

/// Spark lays out column_stats as log-only MDT file groups (no HFile base).
/// The partition_stats recompute must still read the survivors' stats from
/// those logs, or the tight bound it writes drops every earlier file.
#[tokio::test]
async fn test_partition_stats_recompute_reads_log_only_column_stats_groups() {
    for version in [8, 9] {
        let dir = tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_version(version)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            .create()
            .await
            .unwrap();
        table
            .append([batch(vec![("a", "sf", 1), ("b", "sf", 3)])])
            .await
            .unwrap();
        let (bases, logs) = list_mdt_partition_files(dir.path(), "column_stats");
        assert!(!logs.is_empty(), "tv{version}: survivors live in logs");
        for base in bases {
            std::fs::remove_file(dir.path().join(base)).unwrap();
        }
        table.append([batch(vec![("c", "sf", 10)])]).await.unwrap();

        let part_stats = read_stats_records(&table, dir.path(), "partition_stats").await;
        let sf_value = part_stats
            .get(&partition_stats_index_key("city=sf", "value"))
            .expect("partition stats for value");
        assert_eq!(
            (sf_value.min_value.clone(), sf_value.max_value.clone()),
            (long_stat(1), long_stat(10)),
            "tv{version}"
        );
        assert_eq!(sf_value.value_count, 3, "tv{version}");
        assert!(sf_value.is_tight_bound, "tv{version}");
    }
}

/// Rewrite `hoodie.properties` the way another writer would have left it.
fn set_table_props(dir: &Path, set: &[(&str, &str)]) {
    let path = dir.join(".hoodie/hoodie.properties");
    let mut rewritten: String = std::fs::read_to_string(&path)
        .unwrap()
        .lines()
        .filter(|line| {
            let key = line.split_once('=').map(|(k, _)| k).unwrap_or(line);
            !set.iter().any(|(k, _)| *k == key)
        })
        .map(|line| format!("{line}\n"))
        .collect();
    for (key, value) in set {
        rewritten.push_str(&format!("{key}={value}\n"));
    }
    std::fs::write(&path, rewritten).unwrap();
}

fn timeline_file_count(dir: &Path) -> usize {
    std::fs::read_dir(dir.join(".hoodie/timeline"))
        .unwrap()
        .count()
}

#[tokio::test]
async fn test_write_rejects_metadata_partitions_it_does_not_maintain() {
    let all = "files,column_stats,partition_stats,record_index";
    let cases = [
        (
            "hoodie.table.metadata.partitions",
            format!("{all},bloom_filters"),
            "bloom_filters",
        ),
        (
            "hoodie.table.metadata.partitions",
            format!("{all},secondary_index_idx_city"),
            "secondary_index_idx_city",
        ),
        (
            "hoodie.table.metadata.partitions",
            format!("{all},expr_index_idx_value"),
            "expr_index_idx_value",
        ),
        (
            "hoodie.table.metadata.partitions.inflight",
            "secondary_index_idx_city".to_string(),
            "secondary_index_idx_city",
        ),
    ];
    for (key, value, named) in cases {
        let dir = tempdir().unwrap();
        let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
        table.append([batch(vec![("a", "sf", 1)])]).await.unwrap();
        set_table_props(dir.path(), &[(key, &value)]);
        let instants = timeline_file_count(dir.path());

        let reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        for mut table in [table, reopened] {
            let err = table
                .upsert([batch(vec![("a", "sf", 2)])])
                .await
                .unwrap_err();
            assert!(
                matches!(&err, CoreError::Unsupported(msg) if msg.contains(named) && msg.contains(key)),
                "{key}={value}: {err}"
            );
            let err = table.delete("value = 1").await;
            assert!(
                matches!(&err, Err(CoreError::Unsupported(_))),
                "{key}={value}: {err:?}"
            );
            assert_eq!(timeline_file_count(dir.path()), instants, "{key}={value}");
        }
    }
}

#[tokio::test]
async fn test_write_rejects_partitioned_record_index() {
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::MergeOnRead).await;
    table
        .append([batch(vec![("a", "sf", 1), ("b", "nyc", 2)])])
        .await
        .unwrap();
    // A partitioned record index names its file groups
    // record-index-<escapedPartition>-NNNN-0.
    let rli_dir = dir.path().join(".hoodie/metadata/record_index");
    for entry in std::fs::read_dir(&rli_dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        if name.contains("record-index-") {
            std::fs::rename(
                rli_dir.join(&name),
                rli_dir.join(name.replace("record-index-", "record-index-sf-")),
            )
            .unwrap();
        }
    }
    let instants = timeline_file_count(dir.path());

    let mut table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let err = table
        .upsert([batch(vec![("a", "sf", 10)])])
        .await
        .unwrap_err();
    assert!(
        matches!(&err, CoreError::Unsupported(msg) if msg.contains("record-index-sf-")),
        "{err}"
    );
    assert_eq!(timeline_file_count(dir.path()), instants);
}

fn counts(result: &WriteResult) -> (usize, usize, usize) {
    (result.num_updates, result.num_inserts, result.num_deletes)
}

/// `(id, value)` of every row a newly opened handle reads.
async fn stored_rows(dir: &Path) -> Vec<(String, i64)> {
    let table = Table::new(dir.to_str().unwrap()).await.unwrap();
    let mut rows = Vec::new();
    for batch in table.read(&ReadOptions::new()).await.unwrap() {
        let ids = batch.column_by_name("id").unwrap();
        let ids = ids.as_any().downcast_ref::<StringArray>().unwrap();
        let values = batch.column_by_name("value").unwrap();
        let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
        rows.extend((0..batch.num_rows()).map(|i| (ids.value(i).to_string(), values.value(i))));
    }
    rows.sort();
    rows
}

/// Another engine may drop the record index while a handle is open. The
/// handle's next writes must not trust an index holding only their own keys.
#[tokio::test]
async fn test_open_handle_follows_a_dropped_record_index() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let ctx = format!("{table_type:?}");
        let dir = tempdir().unwrap();
        let ids: Vec<String> = (0..300).map(|i| format!("k{i:03}")).collect();
        let rows = |range: std::ops::Range<usize>, value: i64| {
            batch(
                ids[range]
                    .iter()
                    .map(|id| (id.as_str(), "sf", value))
                    .collect(),
            )
        };
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("trips")
            .with_table_type(table_type)
            .with_record_key_fields(["id"])
            .with_partition_fields(["city"])
            // Inserts open new file groups, so a key looked up as missing is stored twice.
            .with_option("hoodie.parquet.small.file.limit", "0")
            .create()
            .await
            .unwrap();
        table.append([rows(0..200, 1)]).await.unwrap();

        set_table_props(
            dir.path(),
            &[(
                "hoodie.table.metadata.partitions",
                "column_stats,files,partition_stats",
            )],
        );
        let index_dir = dir.path().join(".hoodie/metadata/record_index");
        std::fs::remove_dir_all(&index_dir).unwrap();

        // Enough new keys to reach every shard of the index.
        let inserted = table.upsert([rows(200..300, 2)]).await.unwrap();
        assert_eq!(counts(&inserted), (0, 100, 0), "{ctx}");
        let updated = table.upsert([rows(0..100, 3)]).await.unwrap();
        assert_eq!(counts(&updated), (100, 0, 0), "{ctx}");
        let keys = ids[100..200].iter().map(|id| HoodieKey {
            record_key: id.clone(),
            partition_path: "city=sf".to_string(),
        });
        let deleted = table.delete_keys(keys).await.unwrap();
        assert_eq!(counts(&deleted), (0, 0, 100), "{ctx}");

        assert!(!index_dir.exists(), "{ctx}");
        let expected: Vec<(String, i64)> = (0..100)
            .map(|i| (ids[i].clone(), 3))
            .chain((200..300).map(|i| (ids[i].clone(), 2)))
            .collect();
        assert_eq!(stored_rows(dir.path()).await, expected, "{ctx}");
    }
}

/// The other way around: a handle opened before another engine enabled the
/// indexes keeps them up to date.
#[tokio::test]
async fn test_open_handle_maintains_indexes_enabled_after_it_opened() {
    let partitions = "hoodie.table.metadata.partitions";
    let definitions = "hoodie.table.index.defs.path";
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let ctx = format!("{table_type:?}");
        let dir = tempdir().unwrap();
        let mut table = create_partitioned(dir.path(), table_type).await;
        table.append([batch(vec![("a", "sf", 1)])]).await.unwrap();

        set_table_props(dir.path(), &[(partitions, "files"), (definitions, "")]);
        let mut open = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        set_table_props(
            dir.path(),
            &[
                (
                    partitions,
                    "column_stats,files,partition_stats,record_index",
                ),
                (definitions, ".hoodie/.index_defs/index.json"),
            ],
        );
        let definitions_file = dir.path().join(".hoodie/.index_defs/index.json");
        std::fs::write(&definitions_file, "{}").unwrap();
        let inserted = open.upsert([batch(vec![("b", "sf", 100)])]).await.unwrap();
        assert_eq!(counts(&inserted), (0, 1, 0), "{ctx}");
        let defined = std::fs::read_to_string(&definitions_file).unwrap();
        assert!(defined.contains("\"column_stats\""), "{ctx}: {defined}");

        let mut fresh = Table::new(dir.path().to_str().unwrap()).await.unwrap();
        let stats = read_stats_records(&fresh, dir.path(), "partition_stats").await;
        let value = &stats[&partition_stats_index_key("city=sf", "value")];
        assert_eq!(value.max_value, long_stat(100), "{ctx}");

        let updated = fresh.upsert([batch(vec![("b", "sf", 101)])]).await.unwrap();
        assert_eq!(counts(&updated), (1, 0, 0), "{ctx}");
        assert_eq!(
            stored_rows(dir.path()).await,
            [("a".to_string(), 1), ("b".to_string(), 101)],
            "{ctx}"
        );
    }
}

/// A handle opened before another engine removed or added the whole metadata
/// table stops writing the removed one, and checks its settings for the added
/// one before it starts an instant.
#[tokio::test]
async fn test_open_handle_follows_a_removed_or_added_metadata_table() {
    let partitions = "hoodie.table.metadata.partitions";
    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
    table.append([batch(vec![("a", "sf", 1)])]).await.unwrap();
    set_table_props(dir.path(), &[(partitions, "")]);
    let metadata_dir = dir.path().join(".hoodie/metadata");
    std::fs::remove_dir_all(&metadata_dir).unwrap();
    let updated = table.upsert([batch(vec![("a", "sf", 2)])]).await.unwrap();
    assert_eq!(counts(&updated), (1, 0, 0));
    assert!(!metadata_dir.exists());
    assert_eq!(stored_rows(dir.path()).await, [("a".to_string(), 2)]);

    let dir = tempdir().unwrap();
    let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
    table.append([batch(vec![("a", "sf", 1)])]).await.unwrap();
    set_table_props(dir.path(), &[(partitions, "")]);
    let codec = "hoodie.hfile.compression.algorithm";
    let mut open = Table::new_with_options(dir.path().to_str().unwrap(), [(codec, "unknown")])
        .await
        .unwrap();
    set_table_props(dir.path(), &[(partitions, "files")]);
    let instants = timeline_file_count(dir.path());
    let err = open
        .upsert([batch(vec![("a", "sf", 2)])])
        .await
        .unwrap_err();
    assert!(err.to_string().contains(codec), "{err}");
    assert_eq!(timeline_file_count(dir.path()), instants);
}

/// Java updates `hoodie.properties` by storing a backup, deleting the file,
/// writing it again, and deleting the backup. A write that starts in between
/// reads the backup, and one that finds no complete file stops.
#[tokio::test]
async fn test_open_handle_writes_from_the_table_properties_backup() {
    for left in [None, Some(""), Some("hoodie.table.version=9\nhoodie.tab")] {
        let ctx = format!("{left:?}");
        let dir = tempdir().unwrap();
        let mut table = create_partitioned(dir.path(), TableTypeValue::CopyOnWrite).await;
        table.append([batch(vec![("a", "sf", 1)])]).await.unwrap();
        let file = dir.path().join(".hoodie/hoodie.properties");
        let backup = dir.path().join(".hoodie/hoodie.properties.backup");
        let start_update = || {
            std::fs::rename(&file, &backup).unwrap();
            if let Some(left) = left {
                std::fs::write(&file, left).unwrap();
            }
        };

        start_update();
        let updated = table.upsert([batch(vec![("a", "sf", 2)])]).await.unwrap();
        assert_eq!(counts(&updated), (1, 0, 0), "{ctx}");

        // The write takes the partitions the backup lists.
        std::fs::rename(&backup, &file).unwrap();
        let inflight = "hoodie.table.metadata.partitions.inflight";
        set_table_props(dir.path(), &[(inflight, "record_index")]);
        start_update();
        let instants = timeline_file_count(dir.path());
        let err = table
            .upsert([batch(vec![("a", "sf", 3)])])
            .await
            .unwrap_err();
        assert!(err.to_string().contains(inflight), "{ctx}: {err}");

        let stored = std::fs::read(&backup).unwrap();
        std::fs::remove_file(&backup).unwrap();
        let err = table
            .upsert([batch(vec![("a", "sf", 3)])])
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("hoodie.table.name"),
            "{ctx}: {err}"
        );
        assert_eq!(timeline_file_count(dir.path()), instants, "{ctx}");
        std::fs::write(&file, stored).unwrap();
        assert_eq!(
            stored_rows(dir.path()).await,
            [("a".to_string(), 2)],
            "{ctx}"
        );
    }
}

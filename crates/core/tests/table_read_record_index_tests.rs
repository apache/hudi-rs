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
//! Record-level index lookups on the read path: a key filter reads only the
//! file groups the index names.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::index::HoodieKey;
use hudi_core::table::{ReadOptions, Table};
use tempfile::tempdir;

/// Ten keys `k{group + 3i}` with values `base + i`: the three groups' key
/// ranges overlap, so footer min/max statistics cannot tell them apart and
/// only the index can.
fn batch(group: usize, base: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                (0..10)
                    .map(|i| format!("k{:02}", group + 3 * i))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from_iter_values((0..10).map(|i| base + i))),
        ],
    )
    .unwrap()
}

/// Three file groups: group 0 holds `k00, k03, ...`, group 1 `k01, k04, ...`,
/// group 2 `k02, k05, ...`.
async fn three_groups(
    dir: &std::path::Path,
    table_type: TableTypeValue,
    record_index: bool,
) -> Table {
    let mut table = Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_table_type(table_type)
        .with_record_index_enabled(record_index)
        // One file group per append.
        .with_option("hoodie.parquet.small.file.limit", "0")
        .create()
        .await
        .unwrap();
    for (group, base) in [(0, 0), (1, 100), (2, 200)] {
        table.append([batch(group, base)]).await.unwrap();
    }
    Table::new(dir.to_str().unwrap()).await.unwrap()
}

fn filters(filters: &[(&str, &str, &str)]) -> ReadOptions {
    ReadOptions::new()
        .with_filters(filters.iter().copied())
        .unwrap()
}

/// How many file slices the read plans, and the ids it returns.
async fn slices_and_ids(table: &Table, options: &ReadOptions) -> (usize, Vec<String>) {
    let slices = table.get_file_slices(options).await.unwrap().len();
    let mut ids: Vec<String> = table
        .read(options)
        .await
        .unwrap()
        .iter()
        .flat_map(|b| {
            b.column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(|v| v.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    ids.sort();
    (slices, ids)
}

#[tokio::test]
async fn test_stream_uses_v8_record_index_for_overlapping_keys() {
    use futures::TryStreamExt;

    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("t")
        .with_table_version(8)
        .with_record_key_fields(["id"])
        .with_record_index_enabled(true)
        .with_option("hoodie.parquet.small.file.limit", "0")
        .create()
        .await
        .unwrap();
    for group in 0..3 {
        table.append([batch(group, 0)]).await.unwrap();
    }
    let table = Table::new(path).await.unwrap();
    let options = filters(&[("id", "=", "k04")]);
    let streamed = table
        .get_file_slices_stream(&options)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(streamed.len(), 1);
    assert_eq!(streamed, table.get_file_slices(&options).await.unwrap());
}

#[tokio::test]
async fn test_key_filter_reads_only_the_indexed_file_group() {
    let dir = tempdir().unwrap();
    let table = three_groups(dir.path(), TableTypeValue::CopyOnWrite, true).await;

    assert_eq!(
        table
            .get_file_slices(&ReadOptions::new())
            .await
            .unwrap()
            .len(),
        3
    );
    assert_eq!(
        slices_and_ids(&table, &filters(&[("id", "=", "k04")])).await,
        (1, vec!["k04".to_string()])
    );
    assert_eq!(
        slices_and_ids(&table, &filters(&[("_hoodie_record_key", "IN", "k03,k05")])).await,
        (2, vec!["k03".to_string(), "k05".to_string()])
    );
    // Two key filters intersect; a filter on another column changes nothing.
    assert_eq!(
        slices_and_ids(
            &table,
            &filters(&[
                ("id", "IN", "k03,k04"),
                ("id", "=", "k04"),
                ("value", ">", "0")
            ])
        )
        .await,
        (1, vec!["k04".to_string()])
    );
    // A key the index does not know reads nothing.
    assert_eq!(
        slices_and_ids(&table, &filters(&[("id", "=", "zz")])).await,
        (0, vec![])
    );
}

#[tokio::test]
async fn test_key_filter_does_not_use_the_index_for_an_earlier_snapshot() {
    let dir = tempdir().unwrap();
    let table = three_groups(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let mut instants: Vec<String> = table
        .get_timeline()
        .completed_commits
        .iter()
        .map(|i| i.requested_time.clone())
        .collect();
    instants.sort();
    let options = filters(&[("id", "=", "k04")]).with_as_of_timestamp(&instants[1]);
    // Both file groups of that snapshot are read; the row mask still applies.
    assert_eq!(
        slices_and_ids(&table, &options).await,
        (2, vec!["k04".to_string()])
    );
}

#[tokio::test]
async fn test_key_filter_without_the_index_reads_every_file_group() {
    let dir = tempdir().unwrap();
    let table = three_groups(dir.path(), TableTypeValue::CopyOnWrite, false).await;
    assert_eq!(
        slices_and_ids(&table, &filters(&[("id", "=", "k04")])).await,
        (3, vec!["k04".to_string()])
    );
}

#[tokio::test]
async fn test_key_filter_on_a_merge_on_read_table_reads_the_updated_row() {
    let dir = tempdir().unwrap();
    three_groups(dir.path(), TableTypeValue::MergeOnRead, true).await;
    let mut writer = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    writer.upsert([batch(1, 1000)]).await.unwrap();

    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let options = filters(&[("id", "=", "k04")]);
    let slices = reader.get_file_slices(&options).await.unwrap();
    assert_eq!(slices.len(), 1);
    assert!(slices[0].has_log_file(), "the upsert went to a log file");
    let values: Vec<i64> = reader
        .read(&options)
        .await
        .unwrap()
        .iter()
        .flat_map(|b| {
            b.column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values, vec![1001]);
}

/// A reader opened before a delete keeps its snapshot: the index is read as
/// of it, so the key still reads back from its own file group.
#[tokio::test]
async fn test_a_stale_reader_reads_the_index_as_of_its_snapshot() {
    let dir = tempdir().unwrap();
    let reader = three_groups(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let mut writer = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    writer
        .delete_keys([HoodieKey {
            record_key: "k04".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();
    assert_eq!(
        slices_and_ids(&reader, &filters(&[("id", "=", "k04")])).await,
        (1, vec!["k04".to_string()])
    );
    let fresh = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(
        slices_and_ids(&fresh, &filters(&[("id", "=", "k04")])).await,
        (0, vec![])
    );
}

/// `hoodie.metadata.enable=false` on the reader turns the lookup off.
#[tokio::test]
async fn test_metadata_disabled_on_the_reader_reads_every_file_group() {
    let dir = tempdir().unwrap();
    three_groups(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let table = Table::new_with_options(
        dir.path().to_str().unwrap(),
        [("hoodie.metadata.enable", "false")],
    )
    .await
    .unwrap();
    assert_eq!(
        slices_and_ids(&table, &filters(&[("id", "=", "k04")])).await,
        (3, vec!["k04".to_string()])
    );
}

/// Sorted values of the string column `column` across `batches`.
fn strings(batches: &[RecordBatch], column: &str) -> Vec<String> {
    let mut values: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            b.column_by_name(column)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(|v| v.unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    values.sort();
    values
}

/// A commit still pending when the reader opened is not part of its
/// snapshot, so its index entries are not either, even when it completes
/// before the read.
#[tokio::test]
async fn test_a_commit_pending_when_the_reader_opened_is_not_read_from_the_index() {
    let dir = tempdir().unwrap();
    three_groups(dir.path(), TableTypeValue::CopyOnWrite, true).await;
    let mut writer = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    writer
        .delete_keys([HoodieKey {
            record_key: "k04".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();
    let delete_instant = writer
        .get_timeline()
        .completed_commits
        .iter()
        .map(|i| i.requested_time.clone())
        .max()
        .unwrap();
    writer.upsert([batch(0, 500)]).await.unwrap();

    // Open the reader while the delete looks in flight, then let it complete.
    let timeline = dir.path().join(".hoodie/timeline");
    let completed = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            let name = p.file_name().unwrap().to_string_lossy().to_string();
            name.starts_with(&format!("{delete_instant}_")) && name.ends_with(".commit")
        })
        .unwrap();
    let hidden = dir.path().join("hidden.commit");
    std::fs::rename(&completed, &hidden).unwrap();
    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    std::fs::rename(&hidden, &completed).unwrap();

    let (_, ids) = slices_and_ids(&reader, &filters(&[("id", "=", "k04")])).await;
    assert_eq!(ids, vec!["k04".to_string()]);
}

/// A delete requested before an upsert and completing after it takes the
/// later version. The index already reflects the delete, so a key filter on
/// the upsert's version reads every file group instead of asking it, while the
/// latest version still asks it.
#[tokio::test]
async fn test_a_version_leaving_out_a_later_completed_commit_does_not_use_the_index() {
    let dir = tempdir().unwrap();
    three_groups(dir.path(), TableTypeValue::MergeOnRead, true).await;
    let mut writer = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let delete = writer
        .delete_keys([HoodieKey {
            record_key: "k04".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();
    let upsert = writer.upsert([batch(0, 500)]).await.unwrap();

    let timeline = dir.path().join(".hoodie/timeline");
    let delete_time = delete.requested_time.unwrap();
    let completed = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            let name = p.file_name().unwrap().to_string_lossy().to_string();
            name.starts_with(&format!("{delete_time}_")) && name.ends_with(".deltacommit")
        })
        .unwrap();
    let later =
        chrono::NaiveDateTime::parse_from_str(&upsert.completion_time.unwrap(), "%Y%m%d%H%M%S%3f")
            .unwrap()
            + chrono::TimeDelta::milliseconds(1);
    std::fs::rename(
        &completed,
        timeline.join(format!(
            "{delete_time}_{}.deltacommit",
            later.format("%Y%m%d%H%M%S%3f")
        )),
    )
    .unwrap();

    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let history = reader.get_history(Some(2)).await.unwrap();
    assert_eq!(history[0].requested_time, delete_time);
    assert_eq!(history[1].version, Some(3));
    let key = filters(&[("id", "=", "k04")]);
    assert_eq!(
        slices_and_ids(&reader, &key.clone().with_as_of_version(3)).await,
        (3, vec!["k04".to_string()])
    );
    assert_eq!(
        slices_and_ids(&reader, &key.with_as_of_version(4)).await,
        (0, vec![])
    );
}

/// Spark-written partitioned tables whose metadata table holds an instant
/// newer than the latest data commit (an indexing action). Footer statistics
/// already narrow the copy-on-write read; the merge-on-read one, whose slices
/// carry logs, narrows only through the index.
#[tokio::test]
async fn test_key_filter_on_spark_written_tables() {
    use hudi_test::{SampleTable, TableFormat};
    for format in [TableFormat::Cow, TableFormat::MorAvro] {
        let path = SampleTable::V9TxnsSimpleMeta.path(format);
        let table = Table::new(&path).await.unwrap();
        let all = table
            .get_file_slices(&ReadOptions::new())
            .await
            .unwrap()
            .len();
        let keys = strings(&table.read(&ReadOptions::new()).await.unwrap(), "txn_id");
        let probe = format!("{},{}", keys[0], keys[keys.len() - 1]);
        let options = filters(&[("txn_id", "IN", probe.as_str())]);
        let slices = table.get_file_slices(&options).await.unwrap().len();
        let got = strings(&table.read(&options).await.unwrap(), "txn_id");

        let scan = Table::new_with_options(&path, [("hoodie.metadata.enable", "false")])
            .await
            .unwrap();
        let want = strings(&scan.read(&options).await.unwrap(), "txn_id");
        assert_eq!(got, want, "{format:?}");
        assert!(slices < all, "{format:?}: {slices} of {all} slices planned");
    }
}

/// Create the three-group table with a declared complex key generator at
/// `version`, so a single-field key is stored as `id:<value>`.
async fn complex_three_groups(dir: &std::path::Path, version: isize) {
    Table::create(dir.to_str().unwrap())
        .with_table_name("t")
        .with_table_version(version)
        .with_record_key_fields(["id"])
        .with_record_index_enabled(true)
        .with_option("hoodie.parquet.small.file.limit", "0")
        .create()
        .await
        .unwrap();
    let props = dir.join(".hoodie/hoodie.properties");
    let rewritten: String = std::fs::read_to_string(&props)
        .unwrap()
        .lines()
        .map(|line| {
            if line.starts_with("hoodie.table.keygenerator.type=") {
                "hoodie.table.keygenerator.type=COMPLEX\n".to_string()
            } else {
                format!("{line}\n")
            }
        })
        .collect();
    std::fs::write(&props, rewritten).unwrap();
    let mut writer = Table::new_with_options(
        dir.to_str().unwrap(),
        [("hoodie.write.complex.keygen.validation.enable", "false")],
    )
    .await
    .unwrap();
    for (group, base) in [(0, 0), (1, 100), (2, 200)] {
        writer.append([batch(group, base)]).await.unwrap();
    }
}

#[tokio::test]
async fn test_key_filter_with_a_complex_key_generator() {
    let dir = tempdir().unwrap();
    complex_three_groups(dir.path(), 9).await;
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(
        strings(
            &table.read(&ReadOptions::new()).await.unwrap(),
            "_hoodie_record_key"
        )[0],
        "id:k00"
    );
    assert_eq!(
        slices_and_ids(&table, &filters(&[("id", "=", "k04")])).await,
        (1, vec!["k04".to_string()])
    );
}

/// Below table version 9 the stored form is not knowable from the table, so
/// the lookup stays off whatever the reader claims.
#[tokio::test]
async fn test_key_filter_with_a_complex_key_generator_below_version_9() {
    let dir = tempdir().unwrap();
    complex_three_groups(dir.path(), 8).await;
    let table = Table::new_with_options(
        dir.path().to_str().unwrap(),
        [("hoodie.write.complex.keygen.new.encoding", "true")],
    )
    .await
    .unwrap();
    assert_eq!(
        slices_and_ids(&table, &filters(&[("id", "=", "k04")])).await,
        (3, vec!["k04".to_string()])
    );
}

/// The index describes merged rows, so a read-optimized read, which reads
/// base files only, does not narrow by it: a key deleted in a log file is
/// still in its base file.
#[tokio::test]
async fn test_a_read_optimized_read_does_not_use_the_index() {
    let dir = tempdir().unwrap();
    three_groups(dir.path(), TableTypeValue::MergeOnRead, true).await;
    let mut writer = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    writer
        .delete_keys([HoodieKey {
            record_key: "k04".to_string(),
            partition_path: String::new(),
        }])
        .await
        .unwrap();

    let reader = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    let options = filters(&[("id", "=", "k04")])
        .with_hudi_option("hoodie.read.use.read_optimized.mode", "true");
    let (_, ids) = slices_and_ids(&reader, &options).await;
    assert_eq!(ids, vec!["k04".to_string()]);
}

/// A commit pending when the table was opened and completed before this
/// handle writes is part of the snapshot the handle reads after its write.
#[tokio::test]
async fn test_a_read_after_a_write_sees_a_commit_that_was_pending_at_open() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_record_index_enabled(true)
        .with_option("hoodie.parquet.small.file.limit", "0")
        .create()
        .await
        .unwrap();
    table.append([batch(0, 0)]).await.unwrap();
    table.append([batch(1, 100)]).await.unwrap();
    let pending_instant = Table::new(path)
        .await
        .unwrap()
        .get_timeline()
        .completed_commits
        .iter()
        .map(|i| i.requested_time.clone())
        .max()
        .unwrap();

    // Open the handle while the second append looks in flight.
    let timeline = dir.path().join(".hoodie/timeline");
    let completed = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| {
            let name = p.file_name().unwrap().to_string_lossy().to_string();
            name.starts_with(&format!("{pending_instant}_")) && name.ends_with(".commit")
        })
        .unwrap();
    let hidden = dir.path().join("hidden.commit");
    std::fs::rename(&completed, &hidden).unwrap();
    let mut handle = Table::new(path).await.unwrap();
    std::fs::rename(&hidden, &completed).unwrap();

    handle.append([batch(2, 200)]).await.unwrap();
    let (_, ids) = slices_and_ids(&handle, &filters(&[("id", "=", "k04")])).await;
    assert_eq!(ids, vec!["k04".to_string()]);
}

#[tokio::test]
async fn test_repeated_key_with_spark_timestamp_partition_filter() {
    use arrow_array::{ArrayRef, TimestampMicrosecondArray};
    use hudi_core::write::{CommitOptions, CreateHandle, WriteOperationType};

    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["ts"])
        .with_record_index_enabled(true)
        .with_option("hoodie.datasource.write.partitionpath.urlencode", "true")
        .create()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    // Both files contain "k1" and their key ranges overlap at "a".
    for (hour, ids) in [(12, ["a", "k1"]), (2, ["0", "k1"])] {
        let instant = table
            .start_commit(WriteOperationType::Insert)
            .await
            .unwrap();
        let mut handle = CreateHandle::builder(table.base_url().as_str())
            .with_resolved_options(table.hudi_options())
            .with_data_schema(schema.clone())
            .with_instant_time(&instant)
            .with_partition_path(format!("ts=1970-01-01 {hour:02}%3A00%3A00"))
            .with_file_id(format!("group-{hour}"))
            .with_write_token("0-1-0")
            .with_task_partition_id(0)
            .build()
            .unwrap();
        let keys = Arc::new(StringArray::from_iter_values(ids)) as ArrayRef;
        let ts = TimestampMicrosecondArray::from(vec![hour * 3_600_000_000 + 500_000; 2]);
        let batch = RecordBatch::try_from_iter([
            ("_hoodie_record_key", keys.clone()),
            ("id", keys),
            ("ts", Arc::new(ts) as ArrayRef),
        ])
        .unwrap();
        handle.create_marker().await.unwrap();
        handle.write(&batch).await.unwrap();
        let status = handle.close().await.unwrap();
        table
            .commit(&instant, vec![status], &schema, &CommitOptions::default())
            .await
            .unwrap();
    }
    let table = Table::new(path).await.unwrap();
    // The record index keeps only the last location of "k1".
    let key = ("id", "=", "k1");
    let indexed = table.get_file_slices(&filters(&[key])).await.unwrap();
    assert_eq!(indexed.len(), 1);
    assert_eq!(indexed[0].partition_path, "ts=1970-01-01 02%3A00%3A00");

    let after = ("ts", ">", "1970-01-01T10:00:00");
    let by_time = table.get_file_slices(&filters(&[after])).await.unwrap();
    assert_eq!(by_time.len(), 2);
    let (slices, ids) = slices_and_ids(&table, &filters(&[key, after])).await;
    assert_eq!(ids, ["k1"]);
    assert_eq!(slices, 2);

    let unique = ("id", "=", "a");
    let query = filters(&[unique, ("ts", ">", "1970-01-01T12:00:00Z")]);
    assert_eq!(strings(&table.read(&query).await.unwrap(), "id"), ["a"]);
    let excluded = filters(&[unique, ("ts", ">", "1970-01-01T12:00:00.500Z")]);
    assert!(strings(&table.read(&excluded).await.unwrap(), "id").is_empty());
}

/// One key appended to two partitions. The index keeps only its last location,
/// so a filter that rules that one out must not take the index's word.
#[tokio::test]
async fn test_repeated_key_is_found_outside_its_indexed_location() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut table = Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_partition_fields(["p"])
            .with_table_type(table_type)
            .with_record_index_enabled(true)
            .with_option("hoodie.parquet.small.file.limit", "0")
            .create()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
            Field::new("p", DataType::Utf8, false),
        ]));
        for (partition, value) in [("x", 1), ("y", 2)] {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(StringArray::from(vec!["k1"])),
                    Arc::new(Int64Array::from(vec![value])),
                    Arc::new(StringArray::from(vec![partition])),
                ],
            )
            .unwrap();
            table.append([batch]).await.unwrap();
        }
        let table = Table::new(path).await.unwrap();
        // The index names only the file group in `y`.
        let (slices, _) = slices_and_ids(&table, &filters(&[("id", "=", "k1")])).await;
        assert_eq!(slices, 1);
        let mut others = vec![("p", "=", "x")];
        if !table.is_mor() {
            // Statistics, which only prune base files, rule out the one in `y`.
            others.push(("value", "=", "1"));
        }
        for other in others {
            let (_, ids) = slices_and_ids(&table, &filters(&[("id", "=", "k1"), other])).await;
            assert_eq!(ids, ["k1"], "{other:?}, merge-on-read: {}", table.is_mor());
        }
    }
}

/// As above for a key that is not a string. A filter on it is no lookup, and
/// one on the record key field next to it must not become one.
#[tokio::test]
async fn test_a_filter_on_a_key_of_another_type_is_not_looked_up() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["p"])
        .with_record_index_enabled(true)
        .with_option("hoodie.parquet.small.file.limit", "0")
        .create()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("p", DataType::Utf8, false),
    ]));
    for partition in ["x", "y"] {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![7])),
                Arc::new(StringArray::from(vec![partition])),
            ],
        )
        .unwrap();
        table.append([batch]).await.unwrap();
    }
    let table = Table::new(path).await.unwrap();
    let rows = async |filters: &[(&str, &str, &str)]| {
        let options = ReadOptions::new()
            .with_filters(filters.iter().copied())
            .unwrap();
        let batches = table.read(&options).await.unwrap();
        batches.iter().map(RecordBatch::num_rows).sum::<usize>()
    };
    // The index names only the file group in `y`.
    let meta = ("_hoodie_record_key", "=", "7");
    assert_eq!(rows(&[meta]).await, 1);
    for key in [("id", "=", "7"), ("id", "IN", "7,8")] {
        assert_eq!(rows(&[key]).await, 2);
        assert_eq!(rows(&[key, meta]).await, 2);
    }
}

/// A write after the table was opened adds to the index without rebuilding it,
/// so the open table keeps using it.
#[tokio::test]
async fn test_an_open_table_uses_the_index_after_later_writes() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let mut table = Table::create(path)
            .with_table_name("t")
            .with_record_key_fields(["id"])
            .with_table_type(table_type)
            .with_record_index_enabled(true)
            .with_option("hoodie.parquet.small.file.limit", "0")
            .create()
            .await
            .unwrap();
        for group in 0..3 {
            table.append([batch(group, 100)]).await.unwrap();
        }
        let opened = Table::new(path).await.unwrap();
        let lookup = filters(&[("id", "=", "k04")]);
        let found = (1, vec!["k04".to_string()]);
        assert_eq!(slices_and_ids(&opened, &lookup).await, found);
        table.append([batch(3, 100)]).await.unwrap();
        assert_eq!(slices_and_ids(&opened, &lookup).await, found);
        // As well when it first looks after the write.
        let opened = Table::new(path).await.unwrap();
        table.append([batch(4, 100)]).await.unwrap();
        assert_eq!(slices_and_ids(&opened, &lookup).await, found);
    }
}

/// Spark leaves the instant of a `create index` on the metadata table's timeline,
/// below compactions that it has archived. The record index still finds every key
/// in the base files of those compactions, for reads and for writes.
#[tokio::test]
async fn test_an_active_index_build_hides_no_key_of_an_archived_compaction() {
    let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test/data/secondary_index/cow_dropped.zip");
    let path = hudi_test::extract_test_table_fresh(&zip).join("cow_dropped");
    let path = path.to_str().unwrap();
    let mut table = Table::new(path).await.unwrap();
    let all = ReadOptions::new();
    let (slices, ids) = slices_and_ids(&table, &all).await;
    assert_eq!((slices, ids.len()), (3, 18));
    for id in &ids {
        assert_eq!(
            slices_and_ids(&table, &filters(&[("id", "=", id)])).await,
            (1, vec![id.clone()])
        );
    }

    let rows: Vec<RecordBatch> = table
        .read(&all.with_projection(["id", "city", "note", "ts", "p"]))
        .await
        .unwrap();
    let result = table.upsert(rows).await.unwrap();
    assert_eq!((result.num_updates, result.num_inserts), (18, 0));
    assert_eq!(slices_and_ids(&table, &ReadOptions::new()).await, (3, ids));

    assert_eq!(table.delete("id = 'b0'").await.unwrap().num_deletes, 1);
    let (_, left) = slices_and_ids(&table, &ReadOptions::new()).await;
    assert_eq!(left.len(), 17);
}

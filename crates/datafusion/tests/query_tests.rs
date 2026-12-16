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

//! DataFusion read tests for Hudi sample tables.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::prelude::SessionContext;
use hudi_core::config::internal::HudiInternalConfig;
use hudi_core::config::read::HudiReadConfig::{InputPartitions, UseReadOptimizedMode};
use hudi_core::config::table::HudiTableConfig;
use hudi_core::table::{ReadOptions, Table};
use hudi_datafusion::HudiDataSource;
use hudi_test::QuickstartTripsTable;
use hudi_test::SampleTable;
use hudi_test::util::{explain_physical_plan, get_i32_column, get_str_column};
use hudi_test::v9_verification::{
    verify_partitioned_records, verify_v9_txns_table, verify_v9_txns_table_snapshot,
};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn rider_fare_rows(batches: &[RecordBatch]) -> Vec<(String, f64)> {
    let mut rows = Vec::new();
    for batch in batches {
        let riders = hudi_test::util::str_values(batch.column_by_name("rider").unwrap().as_ref());
        let fares = batch
            .column_by_name("fare")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();

        for (rider, fare) in riders.iter().zip(fares.values()) {
            rows.push((rider.to_string(), *fare));
        }
    }
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    rows
}

fn uuid_rider_fare_rows(batches: &[RecordBatch]) -> Vec<(String, String, f64)> {
    let mut rows = Vec::new();
    for batch in batches {
        rows.extend(QuickstartTripsTable::uuid_rider_and_fare(batch));
    }
    rows.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    rows
}

fn fares_for_rider(rows: &[(String, f64)], rider: &str) -> Vec<f64> {
    let mut fares = rows
        .iter()
        .filter_map(|(row_rider, fare)| (row_rider == rider).then_some(*fare))
        .collect::<Vec<_>>();
    fares.sort_unstable_by(f64::total_cmp);
    fares
}

fn uuid_fares_for_rider(rows: &[(String, String, f64)], rider: &str) -> Vec<f64> {
    let mut fares = rows
        .iter()
        .filter_map(|(_, row_rider, fare)| (row_rider == rider).then_some(*fare))
        .collect::<Vec<_>>();
    fares.sort_unstable_by(f64::total_cmp);
    fares
}

fn id_name_active_rows(batches: &[RecordBatch]) -> Vec<(i32, String, bool)> {
    let mut rows = Vec::new();
    for batch in batches {
        rows.extend(
            SampleTable::sample_data_order_by_id(batch)
                .into_iter()
                .map(|(id, name, active)| (id, name.to_string(), active)),
        );
    }
    rows.sort_unstable_by_key(|(id, _, _)| *id);
    rows
}

fn collect_parquet_files(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path
            .file_name()
            .is_some_and(|name| name.to_string_lossy() == ".hoodie")
        {
            continue;
        }
        if path.is_dir() {
            collect_parquet_files(&path, files);
        } else if path.extension().is_some_and(|ext| ext == "parquet") {
            files.push(path);
        }
    }
}

fn record_batch_without_column(
    batch: &RecordBatch,
    schema: SchemaRef,
    indices: &[usize],
) -> RecordBatch {
    let columns: Vec<ArrayRef> = indices
        .iter()
        .map(|index| batch.column(*index).clone())
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}

fn rewrite_parquet_without_column(path: &Path, column_name: &str) {
    let input = File::open(path).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(input).unwrap();
    let original_schema = builder.schema().clone();
    let indices: Vec<usize> = original_schema
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| (field.name() != column_name).then_some(index))
        .collect();
    assert!(
        indices.len() < original_schema.fields().len(),
        "test fixture parquet file should contain {column_name}: {path:?}"
    );

    let projected_fields: Vec<Field> = indices
        .iter()
        .map(|index| original_schema.field(*index).as_ref().clone())
        .collect();
    let projected_schema = SchemaRef::new(Schema::new(projected_fields));
    let temp_path = path.with_extension("parquet.tmp");
    let output = File::create(&temp_path).unwrap();
    let mut writer = ArrowWriter::try_new(output, projected_schema.clone(), None).unwrap();

    for batch in builder.build().unwrap() {
        let batch = batch.unwrap();
        let projected_batch =
            record_batch_without_column(&batch, projected_schema.clone(), &indices);
        writer.write(&projected_batch).unwrap();
    }

    writer.close().unwrap();
    fs::rename(temp_path, path).unwrap();
}

fn set_drop_partition_columns(table_path: &Path) {
    let props_path = table_path.join(".hoodie/hoodie.properties");
    let props = fs::read_to_string(&props_path).unwrap();
    let key = HudiTableConfig::DropsPartitionFields.as_ref();
    let mut replaced = false;
    let mut lines = Vec::new();

    for line in props.lines() {
        if line
            .split_once('=')
            .is_some_and(|(line_key, _)| line_key == key)
        {
            lines.push(format!("{key}=true"));
            replaced = true;
        } else {
            lines.push(line.to_string());
        }
    }

    if !replaced {
        lines.push(format!("{key}=true"));
    }

    fs::write(props_path, format!("{}\n", lines.join("\n"))).unwrap();
}

fn dropped_partition_column_mor_table() -> PathBuf {
    let table_path =
        PathBuf::from(SampleTable::V6SimplekeygenNonhivestyle.path_to_mor_parquet_fresh());
    set_drop_partition_columns(&table_path);

    let mut parquet_files = Vec::new();
    collect_parquet_files(&table_path, &mut parquet_files);
    assert!(!parquet_files.is_empty());
    for parquet_file in parquet_files {
        rewrite_parquet_without_column(&parquet_file, "byteField");
    }

    table_path
}

// ============================================================================
// COW tests
// ============================================================================

fn v9_txns_cases() -> [(SampleTable, bool); 6] {
    [
        (SampleTable::V9TxnsSimpleNometa, true),
        (SampleTable::V9TxnsSimpleMeta, true),
        (SampleTable::V9TxnsComplexNometa, true),
        (SampleTable::V9TxnsComplexMeta, true),
        (SampleTable::V9TxnsNonpartNometa, false),
        (SampleTable::V9TxnsNonpartMeta, false),
    ]
}

#[tokio::test]
async fn test_v9_txns_cow_tables() {
    for (table, partitioned) in v9_txns_cases() {
        verify_v9_txns_table(&table, true, partitioned).await;
    }
}

#[tokio::test]
async fn test_cow_partition_not_in_preserves_literal_whitespace() {
    let base_url = SampleTable::V9TxnsSimpleMeta.url_to_cow();
    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new(base_url.as_str()).await.unwrap();
    ctx.register_table("txns", Arc::new(hudi)).unwrap();

    // Four literals keep the predicate as an InList during optimization.
    let batches = ctx
        .sql(
            "SELECT txn_id FROM txns \
             WHERE region NOT IN (' us ', 'no-such-region-1', 'no-such-region-2', 'no-such-region-3') \
             ORDER BY txn_id",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids: Vec<_> = batches
        .iter()
        .flat_map(|batch| get_str_column(batch, "txn_id"))
        .collect();
    assert_eq!(
        ids,
        [
            "TXN-001", "TXN-003", "TXN-007", "TXN-008", "TXN-011", "TXN-012", "TXN-013", "TXN-014",
            "TXN-015", "TXN-016", "TXN-017", "TXN-018",
        ]
    );
}

// ============================================================================
// MOR tests (read-optimized mode, after compaction + clustering)
// ============================================================================

#[tokio::test]
async fn test_v9_txns_mor_read_optimized_tables() {
    for (table, partitioned) in v9_txns_cases() {
        verify_v9_txns_table(&table, false, partitioned).await;
    }
}

// ============================================================================
// MOR tests (snapshot mode, after compaction + clustering)
// ============================================================================

#[tokio::test]
async fn test_v9_txns_mor_snapshot_simple_nometa() {
    let base_url = SampleTable::V9TxnsSimpleNometa.url_to_mor_avro();
    let ctx = SessionContext::new();
    let hudi =
        HudiDataSource::new_with_options(base_url.as_str(), [(InputPartitions.as_ref(), "2")])
            .await
            .unwrap();
    ctx.register_table("txns", Arc::new(hudi)).unwrap();

    verify_partitioned_records(&ctx).await;

    let plan = explain_physical_plan(&ctx, "SELECT txn_id FROM txns WHERE region = 'us'").await;
    assert!(plan.contains("HudiScanExec"));
    assert!(plan.contains("input_partitions=2"));
}

#[tokio::test]
async fn test_v9_txns_mor_snapshot_simple_meta() {
    verify_v9_txns_table_snapshot(&SampleTable::V9TxnsSimpleMeta, true).await;
}

#[tokio::test]
async fn test_v9_txns_mor_snapshot_complex_nometa() {
    verify_v9_txns_table_snapshot(&SampleTable::V9TxnsComplexNometa, true).await;
}

#[tokio::test]
async fn test_v9_txns_mor_snapshot_complex_meta() {
    verify_v9_txns_table_snapshot(&SampleTable::V9TxnsComplexMeta, true).await;
}

#[tokio::test]
async fn test_v9_txns_mor_snapshot_nonpart_nometa() {
    verify_v9_txns_table_snapshot(&SampleTable::V9TxnsNonpartNometa, false).await;
}

#[tokio::test]
async fn test_v9_txns_mor_snapshot_nonpart_meta() {
    verify_v9_txns_table_snapshot(&SampleTable::V9TxnsNonpartMeta, false).await;
}

#[tokio::test]
async fn test_mor_snapshot_query_matches_core_log_merged_read() {
    let base_url = QuickstartTripsTable::V8Trips8I3U1D.url_to_mor_avro();
    let projection = ["rider", "fare"];

    let table = Table::new(base_url.path()).await.unwrap();
    let expected_batches = table
        .read(&ReadOptions::new().with_projection(projection))
        .await
        .unwrap();
    let expected_rows = rider_fare_rows(&expected_batches);
    let read_optimized_batches = table
        .read(
            &ReadOptions::new()
                .with_projection(projection)
                .with_hudi_option(UseReadOptimizedMode.as_ref(), "true"),
        )
        .await
        .unwrap();
    let read_optimized_rows = rider_fare_rows(&read_optimized_batches);

    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new(base_url.as_str()).await.unwrap();
    ctx.register_table("trips", Arc::new(hudi)).unwrap();
    let actual_batches = ctx
        .sql("SELECT rider, fare FROM trips")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let actual_rows = rider_fare_rows(&actual_batches);

    assert_eq!(actual_rows, expected_rows);
    assert_eq!(actual_rows.len(), 6);
    assert!(actual_rows.iter().all(|(rider, _)| rider != "rider-F"));
    assert!(actual_rows.iter().all(|(rider, _)| rider != "rider-J"));
    assert_ne!(
        actual_rows, read_optimized_rows,
        "snapshot read should merge Parquet MOR log files"
    );
    assert_eq!(fares_for_rider(&actual_rows, "rider-A"), vec![0.0]);
    assert_eq!(fares_for_rider(&actual_rows, "rider-G"), vec![0.0]);
}

#[tokio::test]
async fn test_lance_mor_snapshot_query_matches_core_log_merged_read() {
    let base_url = QuickstartTripsTable::V9TripsLance.url_to_mor_avro();

    let table = Table::new(base_url.path()).await.unwrap();
    let expected_batches = table
        .read(&ReadOptions::new().with_projection(["uuid", "rider", "fare"]))
        .await
        .unwrap();
    let expected_rows = uuid_rider_fare_rows(&expected_batches);
    let read_optimized_batches = table
        .read(
            &ReadOptions::new()
                .with_projection(["uuid", "rider", "fare"])
                .with_hudi_option(UseReadOptimizedMode.as_ref(), "true"),
        )
        .await
        .unwrap();
    let read_optimized_rows = uuid_rider_fare_rows(&read_optimized_batches);

    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new(base_url.as_str()).await.unwrap();
    ctx.register_table("trips", Arc::new(hudi)).unwrap();
    let actual_batches = ctx
        .sql("SELECT uuid, rider, fare FROM trips")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let actual_rows = uuid_rider_fare_rows(&actual_batches);

    assert_eq!(actual_rows, expected_rows);
    assert_eq!(actual_rows.len(), 12);
    assert_ne!(
        actual_rows, read_optimized_rows,
        "snapshot read should merge the active Lance MOR data log"
    );

    // The archived fixture has one active data log, for rider-A. The later
    // SQL delete operations are not present as active data-log delete blocks,
    // so the merge-specific assertion here is the rider-A fare update.
    assert_eq!(uuid_fares_for_rider(&actual_rows, "rider-A"), vec![0.0]);
    assert_eq!(
        uuid_fares_for_rider(&read_optimized_rows, "rider-A"),
        vec![19.1]
    );
}

#[tokio::test]
async fn test_partitioned_parquet_mor_snapshot_query_matches_core_after_partition_pruning() {
    let base_url = SampleTable::V6SimplekeygenNonhivestyle.url_to_mor_parquet();
    let projection = ["id", "name", "isActive"];

    let table = Table::new(base_url.path()).await.unwrap();
    let expected_all_batches = table
        .read(&ReadOptions::new().with_projection(projection))
        .await
        .unwrap();
    let expected_all_rows = id_name_active_rows(&expected_all_batches);
    let expected_filtered_batches = table
        .read(
            &ReadOptions::new()
                .with_filters([("byteField", "=", "10")])
                .unwrap()
                .with_projection(projection),
        )
        .await
        .unwrap();
    let expected_filtered_rows = id_name_active_rows(&expected_filtered_batches);
    let read_optimized_filtered_batches = table
        .read(
            &ReadOptions::new()
                .with_filters([("byteField", "=", "10")])
                .unwrap()
                .with_projection(projection)
                .with_hudi_option(UseReadOptimizedMode.as_ref(), "true"),
        )
        .await
        .unwrap();
    let read_optimized_filtered_rows = id_name_active_rows(&read_optimized_filtered_batches);

    let ctx = SessionContext::new();
    let hudi =
        HudiDataSource::new_with_options(base_url.as_str(), [(InputPartitions.as_ref(), "2")])
            .await
            .unwrap();
    ctx.register_table("sample", Arc::new(hudi)).unwrap();

    let actual_all_batches = ctx
        .sql(r#"SELECT id, name, "isActive" FROM sample"#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let actual_all_rows = id_name_active_rows(&actual_all_batches);
    let actual_filtered_batches = ctx
        .sql(r#"SELECT id, name, "isActive" FROM sample WHERE "byteField" = 10"#)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let actual_filtered_rows = id_name_active_rows(&actual_filtered_batches);

    assert_eq!(actual_all_rows, expected_all_rows);
    assert_eq!(actual_all_rows.len(), 4);
    assert_eq!(actual_filtered_rows, expected_filtered_rows);
    assert_eq!(
        actual_filtered_rows,
        [
            (1, "Alice".to_string(), false),
            (3, "Carol".to_string(), true)
        ]
    );
    assert_ne!(
        actual_filtered_rows, read_optimized_filtered_rows,
        "partition-filtered snapshot should merge the active MOR log in byteField=10"
    );
    assert_eq!(
        read_optimized_filtered_rows,
        [
            (1, "Alice".to_string(), true),
            (3, "Carol".to_string(), true)
        ]
    );
}

#[tokio::test]
async fn test_hudi_scan_exec_strips_filters_on_dropped_partition_columns() {
    let table_path = dropped_partition_column_mor_table();
    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new_with_options(
        table_path.to_str().unwrap(),
        [
            (InputPartitions.as_ref(), "2"),
            (HudiInternalConfig::SkipConfigValidation.as_ref(), "true"),
        ],
    )
    .await
    .unwrap();
    ctx.register_table("sample", Arc::new(hudi)).unwrap();

    let sql = r#"SELECT id, name, "isActive" FROM sample WHERE "byteField" = 10 ORDER BY id"#;
    let plan = explain_physical_plan(&ctx, sql).await;
    assert!(
        plan.contains("HudiScanExec"),
        "dropped-partition MOR snapshot should use HudiScanExec. Plan: {plan}"
    );

    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let rows = id_name_active_rows(&batches);

    assert_eq!(
        rows,
        [
            (1, "Alice".to_string(), false),
            (3, "Carol".to_string(), true)
        ]
    );

    let err = match ctx
        .sql(r#"SELECT "byteField" FROM sample WHERE "byteField" = 10"#)
        .await
        .unwrap()
        .collect()
        .await
    {
        Ok(_) => panic!("projecting a dropped partition column should fail"),
        Err(err) => err,
    };
    let err_message = err.to_string();
    assert!(
        err_message.contains("byteField"),
        "dropped partition projection error should name byteField, got: {err_message}"
    );

    // A read-optimized scan goes through the parquet source, whose files hold
    // no `byteField`; the filter is answered by partition pruning alone.
    let ro_ctx = SessionContext::new();
    let ro = HudiDataSource::new_with_options(
        table_path.to_str().unwrap(),
        [
            (UseReadOptimizedMode.as_ref(), "true"),
            (HudiInternalConfig::SkipConfigValidation.as_ref(), "true"),
        ],
    )
    .await
    .unwrap();
    ro_ctx.register_table("sample", Arc::new(ro)).unwrap();
    let ro_rows = id_name_active_rows(&ro_ctx.sql(sql).await.unwrap().collect().await.unwrap());
    let expected = Table::new_with_options(
        table_path.to_str().unwrap(),
        [(HudiInternalConfig::SkipConfigValidation.as_ref(), "true")],
    )
    .await
    .unwrap()
    .read(
        &ReadOptions::new()
            .with_hudi_option(UseReadOptimizedMode.as_ref(), "true")
            .with_filters([("byteField", "=", "10")])
            .unwrap(),
    )
    .await
    .unwrap();
    let expected = id_name_active_rows(&expected);
    assert!(!expected.is_empty(), "the partition holds base file rows");
    assert_eq!(ro_rows, expected);
}

/// Partition pruning keeps the default partition for `city = ''`, and that
/// partition also holds the rows whose `city` is NULL, so the equality must
/// still be evaluated per row.
#[tokio::test]
async fn test_cow_partition_equality_filter_excludes_null_rows_in_default_partition() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, true),
        Field::new("value", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(StringArray::from(vec![Some(""), None, Some("sf")])),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        ],
    )
    .unwrap();
    table.append([batch]).await.unwrap();

    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new(base_uri).await.unwrap();
    ctx.register_table("t", Arc::new(hudi)).unwrap();
    let batches = ctx
        .sql("SELECT id FROM t WHERE city = ''")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids: Vec<&str> = batches
        .iter()
        .flat_map(|batch| get_str_column(batch, "id"))
        .collect();
    assert_eq!(ids, ["a"]);
}

/// The partition column is a real TIMESTAMP declared as `EPOCHMICROSECONDS`. DataFusion
/// pushes a typed timestamp literal down as the raw epoch integer in the column's unit,
/// which is the declared encoding, so the key generator could always parse it. What kept
/// this query from pruning was the provider: it classified partition predicates by the
/// partition schema, which for a timestamp key generator holds only
/// `_hoodie_partition_path`, so a predicate on `ts` never reached file listing and all
/// four partitions were scanned.
#[tokio::test]
async fn test_timestamp_keygen_typed_literal_prunes_partitions() {
    let base_url = SampleTable::V9TimebasedkeygenHivestyleEpochmicros.url_to_cow();
    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new(base_url.as_str()).await.unwrap();
    ctx.register_table("events", Arc::new(hudi)).unwrap();

    let sql = "SELECT id FROM events \
               WHERE ts >= TIMESTAMP '2024-03-01 00:00:00' AND ts < TIMESTAMP '2024-03-03 00:00:00' \
               ORDER BY id";
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| get_i32_column(batch, "id"))
        .collect();
    assert_eq!(ids, vec![1, 2, 3]);

    // Partition pruning widens the half-open upper bound to the boundary day, so
    // `ts=2024-03-03` stays in the listing; DataFusion's Parquet statistics drop it at
    // execution. What must not appear is the day before the range.
    let plan = explain_physical_plan(&ctx, sql).await;
    for kept in ["ts=2024-03-01/", "ts=2024-03-02/", "ts=2024-03-03/"] {
        assert!(plan.contains(kept), "{kept} must be listed:\n{plan}");
    }
    assert!(
        !plan.contains("ts=2024-02-29/"),
        "2024-02-29 must be pruned:\n{plan}"
    );

    // A predicate on the source column is forwarded for listing but is never exact: the
    // day partition also holds row 2 at 18:30, which DataFusion must still filter out.
    let batches = ctx
        .sql("SELECT id FROM events WHERE ts = TIMESTAMP '2024-03-01 08:00:00'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| get_i32_column(batch, "id"))
        .collect();
    assert_eq!(ids, vec![1]);

    // Excluding a timestamp can never exclude its partition, so these keep rows from all
    // four partitions.
    for sql in [
        "SELECT id FROM events WHERE ts <> TIMESTAMP '2024-03-01 08:00:00' ORDER BY id",
        "SELECT id FROM events \
         WHERE ts NOT IN (TIMESTAMP '2024-03-01 08:00:00', TIMESTAMP '1999-01-01 00:00:00') \
         ORDER BY id",
    ] {
        let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
        let ids: Vec<i32> = batches
            .iter()
            .flat_map(|batch| get_i32_column(batch, "id"))
            .collect();
        assert_eq!(ids, vec![2, 3, 4, 5], "{sql}");
    }
}

/// A `DATE_STRING` source column is a string that DataFusion compares lexically, while the
/// key generator compares instants, so its predicates must not reach file listing:
/// `'2024-01-16T09:00:00.000Z'` sorts before the literal, so TXN-003 matches although its
/// partition `2024/01/16/09` lies after the literal's instant.
#[tokio::test]
async fn test_timestamp_keygen_date_string_column_is_compared_as_a_string() {
    let base_url = SampleTable::V9TimebasedkeygenNonhivestyle.url_to_cow();
    let ctx = SessionContext::new();
    let hudi = HudiDataSource::new(base_url.as_str()).await.unwrap();
    ctx.register_table("txns", Arc::new(hudi)).unwrap();

    let batches = ctx
        .sql(
            "SELECT txn_id FROM txns WHERE ts_str <= '2024-01-16T10:00:00.000+0200' \
             ORDER BY txn_id",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ids: Vec<String> = batches
        .iter()
        .flat_map(|batch| get_str_column(batch, "txn_id"))
        .map(|s| s.to_string())
        .collect();
    assert_eq!(ids, vec!["TXN-001", "TXN-001", "TXN-003"]);
}

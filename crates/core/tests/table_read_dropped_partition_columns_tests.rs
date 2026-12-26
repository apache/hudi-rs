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
//! Reads of tables that leave the partition columns out of their data files
//! (`hoodie.datasource.write.drop.partition.columns=true`).
//!
//! The writer here keeps partition columns and refuses a table that drops
//! them, so no test can write such a table directly. Each table is written
//! partitioned by `region`, without hive-style paths, and is then declared to
//! be partitioned by `city` with its partition columns dropped. That leaves
//! what Spark writes with the config on: no `city` in the base files, the log
//! files or the schema the commits record, and its values in the partition
//! paths.

use std::fs;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use futures::TryStreamExt;
use hudi_core::config::table::TableTypeValue;
use hudi_core::error::{CoreError, Result};
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::{ReadOptions, Table};
use tempfile::{TempDir, tempdir};

const DROP_PARTITION_COLUMNS: &str = "hoodie.datasource.write.drop.partition.columns";

fn batch(rows: &[(&str, i64, &str)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|(_, ts, _)| *ts).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|(_, _, region)| *region)
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

/// Declares the table at `base_dir` to be partitioned by `city`, a column none
/// of its files hold, with its partition columns dropped.
fn declare_city_dropped(base_dir: &Path) {
    let path = base_dir.join(".hoodie/hoodie.properties");
    let properties = fs::read_to_string(&path).unwrap();
    let partition_fields = "hoodie.table.partition.fields=region";
    let keeps_partition_columns = format!("{DROP_PARTITION_COLUMNS}=false");
    assert!(properties.contains(partition_fields), "{properties}");
    assert!(
        properties.contains(&keeps_partition_columns),
        "{properties}"
    );
    let properties = properties
        .replace(partition_fields, "hoodie.table.partition.fields=city")
        .replace(
            &keeps_partition_columns,
            &format!("{DROP_PARTITION_COLUMNS}=true"),
        );
    fs::write(path, properties).unwrap();
}

/// The table of the steps in apache/hudi-rs#1463: `(a, 1, sf)` and
/// `(b, 1, nyc)` inserted, then `a` updated to `(a, 2, sf)`.
async fn dropped_partition_columns_table(table_type: TableTypeValue) -> Result<(TempDir, Table)> {
    let dir = tempdir()?;
    let base_uri = dir.path().to_str().expect("valid temp path");
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .with_partition_fields(["region"])
        .with_hive_style_partitioning(false)
        .with_metadata_table_enabled(false)
        .create()
        .await?;
    table
        .append([batch(&[("a", 1, "sf"), ("b", 1, "nyc")])])
        .await?;
    table.upsert([batch(&[("a", 2, "sf")])]).await?;
    drop(table);

    declare_city_dropped(dir.path());
    let table = Table::new(base_uri).await?;
    Ok((dir, table))
}

fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let column = batch
        .column_by_name(name)
        .unwrap_or_else(|| panic!("no column {name} in {:?}", batch.schema()));
    let column = column
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap_or_else(|| panic!("{name} is {:?}", column.data_type()));
    column
        .iter()
        .map(|value| value.map(str::to_string))
        .collect()
}

/// `(id, ts, city)` of every row, ordered by `id`.
fn id_ts_city(batches: &[RecordBatch]) -> Vec<(String, i64, Option<String>)> {
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            let ids = strings(batch, "id");
            let cities = strings(batch, "city");
            let ts = batch
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec();
            ids.into_iter()
                .zip(ts)
                .zip(cities)
                .map(|((id, ts), city)| (id.unwrap(), ts, city))
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    rows
}

/// `(id, city)` of every row, ordered by `id`.
fn id_city(batches: &[RecordBatch]) -> Vec<(String, Option<String>)> {
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            strings(batch, "id")
                .into_iter()
                .map(Option::unwrap)
                .zip(strings(batch, "city"))
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    rows
}

fn column_names(batch: &RecordBatch) -> Vec<String> {
    batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

fn city(value: &str) -> Option<String> {
    Some(value.to_string())
}

/// The file names in a partition directory of the table.
fn file_names(dir: &TempDir, partition: &str) -> Vec<String> {
    fs::read_dir(dir.path().join(partition))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect()
}

#[tokio::test]
async fn table_schema_appends_the_dropped_partition_columns_as_strings() -> Result<()> {
    let (_dir, table) = dropped_partition_columns_table(TableTypeValue::CopyOnWrite).await?;

    let schema = table.get_schema().await?;
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["id", "ts", "region", "city"]);
    let city = schema.field_with_name("city")?;
    assert_eq!(city.data_type(), &DataType::Utf8);
    assert!(city.is_nullable());

    let partition_schema = table.get_partition_schema().await?;
    assert_eq!(
        partition_schema,
        Schema::new(vec![Field::new("city", DataType::Utf8, true)])
    );

    let avro: serde_json::Value = serde_json::from_str(&table.get_schema_in_avro_str().await?)
        .expect("the Avro schema is JSON");
    let fields = avro["fields"].as_array().expect("a record schema");
    assert_eq!(fields.last().unwrap()["name"], "city");
    assert_eq!(
        fields.last().unwrap()["type"],
        serde_json::json!(["null", "string"])
    );
    Ok(())
}

#[tokio::test]
async fn read_fills_dropped_partition_columns_from_the_partition_path() -> Result<()> {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let (dir, table) = dropped_partition_columns_table(table_type.clone()).await?;

        // None of the data files hold `city`; the merge-on-read slice of `sf`
        // is a base file and a log file.
        let has_log_file = file_names(&dir, "sf")
            .iter()
            .any(|name| name.contains(".log."));
        assert_eq!(
            has_log_file,
            table_type == TableTypeValue::MergeOnRead,
            "{table_type:?}"
        );
        for partition in ["sf", "nyc"] {
            for name in file_names(&dir, partition) {
                if !name.ends_with(".parquet") {
                    continue;
                }
                let file = fs::File::open(dir.path().join(partition).join(&name))?;
                let reader =
                    parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(file)
                        .expect("a parquet base file");
                assert!(reader.schema().field_with_name("city").is_err(), "{name}");
            }
        }

        let expected = vec![
            ("a".to_string(), 2, city("sf")),
            ("b".to_string(), 1, city("nyc")),
        ];
        let batches = table.read(&ReadOptions::new()).await?;
        assert_eq!(id_ts_city(&batches), expected, "{table_type:?}");
        for batch in &batches {
            assert_eq!(
                column_names(batch).last().map(String::as_str),
                Some("city"),
                "{table_type:?}"
            );
        }

        let streamed: Vec<RecordBatch> = table
            .read_stream(&ReadOptions::new())
            .await?
            .try_collect()
            .await?;
        assert_eq!(id_ts_city(&streamed), expected, "{table_type:?} stream");
    }
    Ok(())
}

#[tokio::test]
async fn read_projects_dropped_partition_columns() -> Result<()> {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let (_dir, table) = dropped_partition_columns_table(table_type.clone()).await?;
        let expected = vec![
            ("a".to_string(), city("sf")),
            ("b".to_string(), city("nyc")),
        ];

        let options = ReadOptions::new().with_projection(["city", "id"]);
        let batches = table.read(&options).await?;
        assert_eq!(id_city(&batches), expected, "{table_type:?}");
        for batch in &batches {
            assert_eq!(column_names(batch), ["city", "id"], "{table_type:?}");
        }
        let streamed: Vec<RecordBatch> = table.read_stream(&options).await?.try_collect().await?;
        assert_eq!(id_city(&streamed), expected, "{table_type:?} stream");
        for batch in &streamed {
            assert_eq!(column_names(batch), ["city", "id"], "{table_type:?} stream");
        }

        // Nothing but the partition column, which no file holds.
        let options = ReadOptions::new().with_projection(["city"]);
        let mut cities: Vec<Option<String>> = Vec::new();
        for batch in table.read(&options).await? {
            assert_eq!(column_names(&batch), ["city"], "{table_type:?}");
            cities.extend(strings(&batch, "city"));
        }
        cities.sort();
        assert_eq!(cities, [city("nyc"), city("sf")], "{table_type:?}");
    }
    Ok(())
}

#[tokio::test]
async fn read_filters_on_dropped_partition_columns() -> Result<()> {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let (_dir, table) = dropped_partition_columns_table(table_type.clone()).await?;

        let options = ReadOptions::new().with_filters([("city", "=", "sf")])?;
        let expected = vec![("a".to_string(), 2, city("sf"))];
        assert_eq!(
            id_ts_city(&table.read(&options).await?),
            expected,
            "{table_type:?}"
        );
        let streamed: Vec<RecordBatch> = table.read_stream(&options).await?.try_collect().await?;
        assert_eq!(id_ts_city(&streamed), expected, "{table_type:?} stream");

        // The filter names a column the projection leaves out.
        let options = ReadOptions::new()
            .with_projection(["id"])
            .with_filters([("city", "!=", "sf")])?;
        let batches = table.read(&options).await?;
        let ids: Vec<Option<String>> = batches.iter().flat_map(|b| strings(b, "id")).collect();
        assert_eq!(ids, [Some("b".to_string())], "{table_type:?}");
        for batch in &batches {
            assert_eq!(column_names(batch), ["id"], "{table_type:?}");
        }

        let options = ReadOptions::new().with_filters([("city", "=", "la")])?;
        let rows: usize = table
            .read(&options)
            .await?
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 0, "{table_type:?}");
    }
    Ok(())
}

/// A `FileGroupReader` built from options has no table schema and no partition
/// pruning in front of it, which is how the bindings read a slice from paths.
#[tokio::test]
async fn file_group_reader_fills_and_filters_dropped_partition_columns() -> Result<()> {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let (dir, table) = dropped_partition_columns_table(table_type.clone()).await?;
        let base_uri = dir.path().to_str().expect("valid temp path");
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        let sf = slices
            .iter()
            .find(|slice| slice.partition_path == "sf")
            .expect("a file slice in sf");
        let reader =
            FileGroupReader::new_with_options(base_uri, Vec::<(&str, &str)>::new()).await?;

        let batch = reader.read_file_slice(sf, &ReadOptions::new()).await?;
        assert_eq!(
            id_ts_city(std::slice::from_ref(&batch)),
            vec![("a".to_string(), 2, city("sf"))],
            "{table_type:?}"
        );

        let options = ReadOptions::new()
            .with_projection(["id", "city"])
            .with_filters([("city", "=", "sf")])?;
        let batch = reader.read_file_slice(sf, &options).await?;
        assert_eq!(column_names(&batch), ["id", "city"], "{table_type:?}");
        assert_eq!(
            id_city(std::slice::from_ref(&batch)),
            vec![("a".to_string(), city("sf"))],
            "{table_type:?}"
        );
        let streamed: Vec<RecordBatch> = reader
            .read_file_slice_stream(sf, &options)
            .await?
            .try_collect()
            .await?;
        assert_eq!(
            id_city(&streamed),
            vec![("a".to_string(), city("sf"))],
            "{table_type:?} stream"
        );

        let options = ReadOptions::new()
            .with_projection(["id"])
            .with_filters([("city", "=", "nyc")])?;
        let batch = reader.read_file_slice(sf, &options).await?;
        assert_eq!(batch.num_rows(), 0, "{table_type:?}");
    }
    Ok(())
}

#[tokio::test]
async fn writes_refuse_a_table_that_drops_its_partition_columns() -> Result<()> {
    let (_dir, mut table) = dropped_partition_columns_table(TableTypeValue::CopyOnWrite).await?;

    let err = table
        .append([batch(&[("c", 3, "sf")])])
        .await
        .expect_err("the writer keeps partition columns in the files it writes");
    assert!(
        matches!(&err, CoreError::Unsupported(msg) if msg.contains(DROP_PARTITION_COLUMNS)),
        "{err:?}"
    );

    // The refused write left the table as it was.
    let batches = table.read(&ReadOptions::new()).await?;
    assert_eq!(
        id_ts_city(&batches),
        vec![
            ("a".to_string(), 2, city("sf")),
            ("b".to_string(), 1, city("nyc")),
        ]
    );
    Ok(())
}

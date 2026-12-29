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
//! (`hoodie.datasource.write.drop.partition.columns=true`), on the tables Spark
//! wrote in `crates/test/data/dropped_partition_columns`.

use std::fs;
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use futures::TryStreamExt;
use hudi_core::error::{CoreError, Result};
use hudi_core::file_group::reader::FileGroupReader;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::dropped_partition_columns_table;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tempfile::tempdir;

const DROP_PARTITION_COLUMNS: &str = "hoodie.datasource.write.drop.partition.columns";
const COLUMNS: [&str; 4] = ["id", "ts", "yr", "dt"];
/// The rows Spark returns for `cow` and `mor`.
const ROWS: [&str; 2] = ["a,2,2024,2024-01-10", "b,1,2025,2025-02-20"];

fn base_uri(name: &str) -> String {
    let path = dropped_partition_columns_table(name);
    path.to_str().expect("valid path").to_string()
}

async fn spark_table(name: &str) -> Result<Table> {
    Table::new(&base_uri(name)).await
}

/// Every row as the values of `columns` joined by `,`, ordered.
fn csv_rows(batches: &[RecordBatch], columns: &[&str]) -> Vec<String> {
    let mut rows: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows())
                .map(|row| {
                    let values: Vec<String> = columns
                        .iter()
                        .map(|name| {
                            let column = batch.column_by_name(name).expect(name);
                            if column.is_null(row) {
                                "NULL".to_string()
                            } else {
                                array_value_to_string(column.as_ref(), row).unwrap()
                            }
                        })
                        .collect();
                    values.join(",")
                })
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    rows
}

fn column_names(batch: &RecordBatch) -> Vec<String> {
    let schema = batch.schema();
    schema.fields().iter().map(|f| f.name().clone()).collect()
}

#[tokio::test]
async fn table_schema_appends_the_dropped_partition_columns_as_strings() -> Result<()> {
    let table = spark_table("cow").await?;

    let schema = table.get_schema().await?;
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, COLUMNS);
    let partition_fields = vec![
        Field::new("yr", DataType::Utf8, true),
        Field::new("dt", DataType::Utf8, true),
    ];
    for field in &partition_fields {
        assert_eq!(schema.field_with_name(field.name())?, field);
    }
    assert_eq!(
        table.get_partition_schema().await?,
        Schema::new(partition_fields)
    );

    let avro: serde_json::Value = serde_json::from_str(&table.get_schema_in_avro_str().await?)
        .expect("the Avro schema is JSON");
    let fields = avro["fields"].as_array().expect("a record schema");
    assert_eq!(fields.last().unwrap()["name"], "dt");
    assert_eq!(
        fields.last().unwrap()["type"],
        serde_json::json!(["null", "string"])
    );
    Ok(())
}

#[tokio::test]
async fn read_fills_dropped_partition_columns_from_the_partition_path() -> Result<()> {
    for name in ["cow", "mor"] {
        let table = spark_table(name).await?;

        // No base file holds the partition columns; `mor` also has a log file.
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        let has_log_file = slices.iter().any(|slice| slice.has_log_file());
        assert_eq!(has_log_file, name == "mor");
        for slice in &slices {
            let path = slice.base_file_relative_path()?.expect("a base file");
            let file = fs::File::open(dropped_partition_columns_table(name).join(path))?;
            let reader =
                ParquetRecordBatchReaderBuilder::try_new(file).expect("a parquet base file");
            assert!(reader.schema().field_with_name("yr").is_err(), "{name}");
        }

        let batches = table.read(&ReadOptions::new()).await?;
        assert_eq!(csv_rows(&batches, &COLUMNS), ROWS, "{name}");
        let streamed: Vec<RecordBatch> = table
            .read_stream(&ReadOptions::new())
            .await?
            .try_collect()
            .await?;
        assert_eq!(csv_rows(&streamed, &COLUMNS), ROWS, "{name} stream");
    }

    // The default partition path reads as a null.
    let nulls = spark_table("nulls").await?;
    let batches = nulls.read(&ReadOptions::new()).await?;
    assert_eq!(
        csv_rows(&batches, &["id", "ts", "yr"]),
        ["a,1,2024", "b,1,NULL"]
    );
    Ok(())
}

/// The path's value, as in Spark: over the one a log block holds, and with
/// dashes for a slash separated date.
#[tokio::test]
async fn read_takes_the_partition_value_from_the_path() -> Result<()> {
    let cases = [
        (
            "tslog",
            "ts_str",
            vec!["a,2,2024/01/10", "b,1,2025/02/20", "c,1,2024/01/10"],
        ),
        ("slashdate", "dt", vec!["a,1,2024-01-10", "b,1,2025-02-20"]),
    ];
    for (name, column, rows) in cases {
        let table = spark_table(name).await?;
        let columns = ["id", "ts", column];

        let batches = table.read(&ReadOptions::new()).await?;
        assert_eq!(csv_rows(&batches, &columns), rows, "{name}");
        let streamed: Vec<RecordBatch> = table
            .read_stream(&ReadOptions::new())
            .await?
            .try_collect()
            .await?;
        assert_eq!(csv_rows(&streamed, &columns), rows, "{name} stream");
    }
    Ok(())
}

/// The schema of an earlier commit has no partition columns either.
#[tokio::test]
async fn time_travel_fills_dropped_partition_columns() -> Result<()> {
    for (name, first_commit) in [("cow", "20261226101847378"), ("mor", "20261226101829293")] {
        let table = spark_table(name).await?;
        let options = ReadOptions::new().with_as_of_timestamp(first_commit);
        let rows = ["a,1,2024,2024-01-10", "b,1,2025,2025-02-20"];

        let batches = table.read(&options).await?;
        assert_eq!(csv_rows(&batches, &COLUMNS), rows, "{name}");

        let filtered = options.with_filters([("yr", "=", "2024")])?;
        let batches = table.read(&filtered).await?;
        assert_eq!(csv_rows(&batches, &COLUMNS), rows[..1], "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn read_projects_dropped_partition_columns() -> Result<()> {
    for name in ["cow", "mor"] {
        let table = spark_table(name).await?;

        let options = ReadOptions::new().with_projection(["dt", "id"]);
        let batches = table.read(&options).await?;
        let streamed: Vec<RecordBatch> = table.read_stream(&options).await?.try_collect().await?;
        for batches in [batches, streamed] {
            assert_eq!(
                csv_rows(&batches, &["dt", "id"]),
                ["2024-01-10,a", "2025-02-20,b"],
                "{name}"
            );
            for batch in &batches {
                assert_eq!(column_names(batch), ["dt", "id"], "{name}");
            }
        }
    }

    // Nothing but a partition column, which no file holds.
    for (name, column, all, of_a) in [
        ("cow", "yr", vec!["2024", "2025"], "2024"),
        ("mor", "yr", vec!["2024", "2025"], "2024"),
        (
            "tslog",
            "ts_str",
            vec!["2024/01/10", "2024/01/10", "2025/02/20"],
            "2024/01/10",
        ),
    ] {
        let table = spark_table(name).await?;
        let unfiltered = ReadOptions::new().with_projection([column]);
        let filtered = unfiltered.clone().with_filters([("id", "=", "a")])?;
        for (options, expected) in [(unfiltered, all), (filtered, vec![of_a])] {
            let batches = table.read(&options).await?;
            let streamed: Vec<RecordBatch> =
                table.read_stream(&options).await?.try_collect().await?;
            for batches in [batches, streamed] {
                assert_eq!(csv_rows(&batches, &[column]), expected, "{name}");
                for batch in &batches {
                    assert_eq!(column_names(batch), [column], "{name}");
                }
            }
        }
    }
    Ok(())
}

/// Each filter returns the ids Spark returns for it.
#[tokio::test]
async fn read_filters_on_dropped_partition_columns() -> Result<()> {
    let cases = [
        ("cow", ("yr", "=", "2024"), vec!["a"]),
        ("cow", ("yr", "!=", "2024"), vec!["b"]),
        ("cow", ("yr", "<", "2025"), vec!["a"]),
        ("cow", ("yr", "IN", "2024,2030"), vec!["a"]),
        ("mor", ("dt", "=", "2024-01-10"), vec!["a"]),
        // The default partition is a null, which no comparison matches.
        ("nulls", ("yr", "!=", "2024"), vec![]),
        // One partition field takes the whole path.
        ("slash", ("dt", "=", "2024/01/10"), vec!["a"]),
        // The path text, not the epoch value the key generator formatted.
        ("custom", ("ems", "=", "20240110"), vec!["a"]),
        ("tskeygen", ("ems", "=", "2024/01/10"), vec!["a"]),
        // Not the `2024-01-10 10:00:00` a log block holds for `a`.
        ("tslog", ("ts_str", "=", "2024/01/10"), vec!["a", "c"]),
        // A slash separated date reads back with dashes.
        ("slashdate", ("dt", "=", "2024-01-10"), vec!["a"]),
        ("slashdate", ("dt", "=", "2024/01/10"), vec![]),
    ];
    for (name, filter, expected) in cases {
        let table = spark_table(name).await?;
        let options = ReadOptions::new().with_filters([filter])?;
        let streamed: Vec<RecordBatch> = table.read_stream(&options).await?.try_collect().await?;
        assert_eq!(csv_rows(&streamed, &["id"]), expected, "{name} {filter:?}");

        // The filter names a column the projection leaves out.
        let batches = table.read(&options.with_projection(["id"])).await?;
        assert_eq!(csv_rows(&batches, &["id"]), expected, "{name} {filter:?}");
        for batch in &batches {
            assert_eq!(column_names(batch), ["id"], "{name} {filter:?}");
        }
    }
    Ok(())
}

/// A `FileGroupReader` built from options has no table schema and no partition
/// pruning in front of it, which is how the bindings read a slice from paths.
#[tokio::test]
async fn file_group_reader_fills_and_filters_dropped_partition_columns() -> Result<()> {
    for name in ["cow", "mor"] {
        let table = spark_table(name).await?;
        let slices = table.get_file_slices(&ReadOptions::new()).await?;
        let slice = slices
            .iter()
            .find(|slice| slice.partition_path == "yr=2024/dt=2024-01-10")
            .expect("a file slice of 2024");
        let reader =
            FileGroupReader::new_with_options(&base_uri(name), Vec::<(&str, &str)>::new()).await?;

        let batch = reader.read_file_slice(slice, &ReadOptions::new()).await?;
        assert_eq!(csv_rows(&[batch], &COLUMNS), ROWS[..1], "{name}");

        let options = ReadOptions::new()
            .with_projection(["id", "dt"])
            .with_filters([("yr", "=", "2024")])?;
        let batch = reader.read_file_slice(slice, &options).await?;
        assert_eq!(column_names(&batch), ["id", "dt"], "{name}");
        assert_eq!(
            csv_rows(&[batch], &["id", "dt"]),
            ["a,2024-01-10"],
            "{name}"
        );
        let streamed: Vec<RecordBatch> = reader
            .read_file_slice_stream(slice, &options)
            .await?
            .try_collect()
            .await?;
        assert_eq!(
            csv_rows(&streamed, &["id", "dt"]),
            ["a,2024-01-10"],
            "{name} stream"
        );

        let options = ReadOptions::new()
            .with_projection(["id"])
            .with_filters([("yr", "=", "2025")])?;
        let batch = reader.read_file_slice(slice, &options).await?;
        assert_eq!(batch.num_rows(), 0, "{name}");
    }
    Ok(())
}

#[tokio::test]
async fn writes_refuse_a_table_that_drops_its_partition_columns() -> Result<()> {
    let dir = tempdir()?;
    let base_uri = dir.path().to_str().expect("valid temp path");
    let table = Table::create(base_uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .with_partition_fields(["city"])
        .with_metadata_table_enabled(false)
        .create()
        .await?;
    drop(table);
    let path = dir.path().join(".hoodie/hoodie.properties");
    let properties = fs::read_to_string(&path)?;
    let keeps = format!("{DROP_PARTITION_COLUMNS}=false");
    assert!(properties.contains(&keeps), "{properties}");
    let drops = format!("{DROP_PARTITION_COLUMNS}=true");
    fs::write(path, properties.replace(&keeps, &drops))?;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["sf"])),
        ],
    )
    .unwrap();
    let mut table = Table::new(base_uri).await?;
    let err = table
        .append([batch])
        .await
        .expect_err("the writer keeps partition columns in the files it writes");
    assert!(
        matches!(&err, CoreError::Unsupported(msg) if msg.contains(DROP_PARTITION_COLUMNS)),
        "{err:?}"
    );
    Ok(())
}

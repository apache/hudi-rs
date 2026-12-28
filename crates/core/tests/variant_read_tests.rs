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
//! Reads of Spark-written tables with Variant columns.
//!
//! `variant_cow`, `variant_mor_*` and `variant_shredded_mixed_cow` are Hudi's own
//! backward-compatibility fixtures (see the fixture README). `variant_multi_*` and
//! `variant_shredded_*` hold a top-level Variant, one inside a struct and one inside
//! an array. Hudi defines the Variant record once and refers to it by name after
//! that, through Java Avro's null-namespace lookup, so these tables only open if
//! that reference resolves. `variant_multi_*` come from Hudi 1.2 on Spark 4.0 and
//! are unshredded; `variant_shredded_*` come from Hudi 1.3 on Spark 4.2 with every
//! base file shredding `v` and `s.nv`. Their expected values are the writer's
//! inputs: Spark 4.0 with Hudi 1.2.1 cannot read the nested Variants back itself.

use std::collections::BTreeMap;
use std::path::Path;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use hudi_core::expr::variant::VariantScan;
use hudi_core::table::{QueryType, ReadOptions, Table};
use hudi_test::variant::{variant_rows, variant_table_path};
use parquet::arrow::parquet_to_arrow_schema;
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::variant::{VariantType, variant_to_json};
use serde_json::{Value, json};

#[tokio::test]
async fn test_spark_variant_tables_snapshot_time_travel_and_projection() {
    for name in ["variant_cow", "variant_mor_avro", "variant_mor_spark"] {
        let root = variant_table_path(name);
        let table = Table::new(root.to_str().unwrap()).await.unwrap();
        let batch = table
            .read(&ReadOptions::new().with_projection(["id", "v"]))
            .await
            .unwrap();
        assert_eq!(
            variant_rows(&batch),
            vec![(1, json!({"new_field": 123, "updated": true}))],
            "{name} snapshot"
        );
        use futures::TryStreamExt;
        use hudi_core::expr::variant::TypedVariantPath;
        let path = TypedVariantPath::new("new_field", DataType::Int64).unwrap();
        let batches: Vec<_> = table
            .read_stream_with_variant(
                &ReadOptions {
                    projection: Some(vec!["v".into()]),
                    ..Default::default()
                },
                VariantScan::default().with_projection("v", path),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let actual: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .iter()
            })
            .collect();
        assert_eq!(actual, [Some(123)], "{name} scalar snapshot");
        let commits = &table.get_timeline().completed_commits;
        let incremental = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(commits[0].completion_time.as_ref().unwrap())
                    .with_end_timestamp(commits[1].completion_time.as_ref().unwrap())
                    .with_projection(["id", "v"]),
            )
            .await
            .unwrap();
        assert_eq!(
            variant_rows(&incremental),
            vec![(1, json!({"new_field":123,"updated":true}))],
            "{name} incremental update"
        );
        let first = &commits[0].requested_time;
        let initial = table
            .read(&ReadOptions::new().with_as_of_timestamp(first))
            .await
            .unwrap();
        assert_eq!(
            variant_rows(&initial),
            vec![
                (1, json!({"key":"value1", "num":1})),
                (2, json!({"key":"value2", "list":[1,2,3]}))
            ],
            "{name} initial commit"
        );
    }
}

#[tokio::test]
async fn test_mixed_spark_variants_reconstruct_before_projection() {
    use arrow_schema::Schema;
    use hudi_core::file_group::base_file::parquet::ParquetBaseFileReader;
    use hudi_core::file_group::base_file::reader::{BaseFileReadOptions, BaseFileReader};
    use hudi_core::schema::batch_evolution::project_batch_to_schema;
    use hudi_core::storage::Storage;
    use std::sync::Arc;
    let root = variant_table_path("variant_shredded_mixed_cow");
    let storage = Storage::new(
        Arc::new(Default::default()),
        Arc::new(hudi_core::config::HudiConfigs::new([(
            hudi_core::config::table::HudiTableConfig::BasePath.as_ref(),
            root.to_str().unwrap(),
        )])),
    )
    .unwrap();
    let reader = ParquetBaseFileReader::new(storage);
    let mut reconstructed = Vec::new();
    let mut shredded_files = 0;
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|s| s != "parquet") {
            continue;
        }
        let batch = reader
            .read_data(
                path.file_name().unwrap().to_str().unwrap(),
                BaseFileReadOptions::default(),
            )
            .await
            .unwrap();
        let schema = batch.schema();
        let DataType::Struct(fields) = schema.field_with_name("v").unwrap().data_type() else {
            panic!("variant must be a struct")
        };
        shredded_files += usize::from(fields.iter().any(|f| f.name() == "typed_value"));
        let logical: arrow_schema::Fields = fields
            .iter()
            .filter(|f| f.name() != "typed_value")
            .cloned()
            .collect();
        let target = Arc::new(Schema::new(
            schema
                .fields()
                .iter()
                .map(|f| {
                    if f.name() == "v" {
                        Arc::new(
                            f.as_ref()
                                .clone()
                                .with_data_type(DataType::Struct(logical.clone()))
                                .with_extension_type(parquet::variant::VariantType),
                        )
                    } else {
                        f.clone()
                    }
                })
                .collect::<Vec<_>>(),
        ));
        let projected = project_batch_to_schema(&batch, &target).unwrap();
        assert_eq!(
            projected.schema().field_with_name("v").unwrap().data_type(),
            &DataType::Struct(logical)
        );
        reconstructed.push(projected);
    }
    assert_eq!(shredded_files, 1);
    assert_eq!(
        variant_rows(&reconstructed),
        vec![
            (1, json!({"key":"k1"})),
            (2, json!({"key":"k2"})),
            (3, json!({"key":3})),
            (4, json!({"key":"k4"})),
        ]
    );
}

const INSERTS: [(i32, Option<&str>); 11] = [
    (1, Some(r#"{"a":1,"b":"x","c":[1,2,3]}"#)),
    (2, Some(r#""plain string""#)),
    (3, Some("123")),
    (4, Some("1.5")),
    (5, Some("true")),
    (6, Some("null")),
    (7, Some(r#"{"big":12345678901234567890.123,"neg":-7}"#)),
    (
        8,
        Some(r#"{"deep":{"x":{"y":{"z":[{"k":"v"},null,[]]}}},"u":"héllo ☃"}"#),
    ),
    (9, None),
    (10, Some("[]")),
    (11, Some("{}")),
];
const UPSERTS: [(i32, &str); 4] = [
    (1, r#"{"a":2,"b":"y","added":{"n":null}}"#),
    (2, r#"[1,"two",3.0,false]"#),
    (9, r#"{"was":"null"}"#),
    (12, r#"{"inserted":"later"}"#),
];
const DELETED: i32 = 3;

/// What one row holds: `v`, `s.nv` and the two elements of `arr`, as JSON.
type Row = (Option<Value>, Option<Value>, Vec<Option<Value>>);

fn table_path(name: &str) -> String {
    variant_table_path(name).to_str().unwrap().to_string()
}

/// The requested time of the table's first commit.
fn first_instant(path: &str) -> String {
    let mut completed: Vec<String> = std::fs::read_dir(Path::new(path).join(".hoodie/timeline"))
        .unwrap()
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .filter(|n| n.ends_with(".commit") || n.ends_with(".deltacommit"))
        .collect();
    completed.sort();
    completed[0].split('_').next().unwrap().to_string()
}

/// Numbers compared by value: Variant stores `3.0` as a decimal that prints as `3`.
fn normalize(value: Value) -> Value {
    match value {
        Value::Number(n) => serde_json::json!(n.as_f64().unwrap()),
        Value::Array(items) => Value::Array(items.into_iter().map(normalize).collect()),
        Value::Object(map) => {
            Value::Object(map.into_iter().map(|(k, v)| (k, normalize(v))).collect())
        }
        other => other,
    }
}

fn parse(json: &str) -> Value {
    normalize(serde_json::from_str(json).unwrap())
}

fn variant_json(array: &ArrayRef) -> Vec<Option<Value>> {
    let strings = variant_to_json(array).unwrap();
    (0..strings.len())
        .map(|i| strings.is_valid(i).then(|| parse(strings.value(i))))
        .collect()
}

fn expected_row(json: Option<&str>, id: i32) -> Row {
    let value = json.map(parse);
    // The generator writes a Variant null into the array where the column is SQL NULL.
    let element = Some(value.clone().unwrap_or(Value::Null));
    let marker = Some(parse(&format!(r#"{{"i":{id}}}"#)));
    (value.clone(), value, vec![element, marker])
}

fn expected(with_later_commits: bool) -> BTreeMap<i32, Row> {
    let mut rows: BTreeMap<i32, Row> = INSERTS
        .iter()
        .map(|&(id, json)| (id, expected_row(json, id)))
        .collect();
    if with_later_commits {
        for (id, json) in UPSERTS {
            rows.insert(id, expected_row(Some(json), id));
        }
        rows.remove(&DELETED);
    }
    rows
}

fn rows(batches: &[RecordBatch]) -> BTreeMap<i32, Row> {
    let batch = concat_batches(&batches[0].schema(), batches).unwrap();
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_primitive::<Int32Type>();
    let v = variant_json(batch.column_by_name("v").unwrap());
    let s = batch.column_by_name("s").unwrap().as_struct();
    let nv = variant_json(s.column_by_name("nv").unwrap());
    let arr = batch.column_by_name("arr").unwrap().as_list::<i32>();
    (0..batch.num_rows())
        .map(|i| {
            let elements = variant_json(&arr.value(i));
            (ids.value(i), (v[i].clone(), nv[i].clone(), elements))
        })
        .collect()
}

async fn string_path_for_id(table: &Table, path: &str, id: &str) -> Vec<Option<String>> {
    use futures::TryStreamExt;
    use hudi_core::expr::variant::TypedVariantPath;

    let options = ReadOptions::new().with_filters([("id", "=", id)]).unwrap();
    let path = TypedVariantPath::new(path, DataType::Utf8).unwrap();
    let batches: Vec<_> = table
        .read_stream_with_variant(
            &options.with_projection(["v"]),
            VariantScan::default().with_projection("v", path),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_string::<i32>()
                .iter()
                .map(|v| v.map(str::to_owned))
        })
        .collect()
}

#[tokio::test]
async fn file_group_scalar_rejects_an_ordinary_column_of_the_requested_type() {
    use futures::TryStreamExt;
    use hudi_core::expr::variant::TypedVariantPath;
    let opts = ReadOptions::new();
    let table = Table::new(&table_path("variant_shredded_cow"))
        .await
        .unwrap();
    let slice = table.get_file_slices(&opts).await.unwrap().remove(0);
    let reader = table
        .create_file_group_reader_with_options(None, std::iter::empty::<(&str, &str)>())
        .await
        .unwrap()
        .with_variant_scan(VariantScan::default().with_projection(
            "id",
            TypedVariantPath::new("no_such_path", DataType::Int32).unwrap(),
        ));
    let mut stream = reader.read_file_slice_stream(&slice, &opts).await.unwrap();
    assert!(stream.try_next().await.is_err());
}

#[tokio::test]
async fn shredded_scalar_reads_the_latest_value() {
    for fixture in ["variant_shredded_cow", "variant_shredded_mor"] {
        let table = Table::new(&table_path(fixture)).await.unwrap();
        assert_eq!(
            string_path_for_id(&table, "b", "1").await,
            [Some("y".to_owned())],
            "{fixture}"
        );
    }
}

#[tokio::test]
async fn shredded_projection_keeps_the_filter_path() -> hudi_core::error::Result<()> {
    use futures::TryStreamExt;
    use hudi_core::expr::{
        filter::col,
        variant::{TypedVariantPath, VariantPredicate},
    };

    let table = Table::new(&table_path("variant_shredded_cow")).await?;
    let predicate = VariantPredicate::new(col("v").eq("y"), "b", DataType::Utf8)?;
    let scan = VariantScan::default()
        .with_projection("v", TypedVariantPath::new("a", DataType::Int32)?)
        .with_predicate(predicate);
    let batches: Vec<_> = table
        .read_stream_with_variant(&ReadOptions::new().with_projection(["v"]), scan)
        .await?
        .try_collect()
        .await?;
    let values: Vec<_> = batches
        .iter()
        .flat_map(|batch| batch.column(0).as_primitive::<Int32Type>().iter())
        .collect();
    assert_eq!(values, [Some(2)]);
    Ok(())
}

#[tokio::test]
async fn v1_scalar_reads_use_the_table_variant_field() {
    let table = Table::new_with_options(
        &table_path("variant_mor_avro"),
        [("hoodie.read.file.group.reader.version", "1")],
    )
    .await
    .unwrap();
    use hudi_core::expr::variant::TypedVariantPath;
    let options = ReadOptions::new().with_projection(["v"]);
    let scan = VariantScan::default().with_projection(
        "v",
        TypedVariantPath::new("new_field", DataType::Int64).unwrap(),
    );
    let batches = table.read_with_variant(&options, scan).await.unwrap();
    let values: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .iter()
        })
        .collect();
    assert_eq!(values, [Some(123)]);
}

#[tokio::test]
async fn ignore_defaults_merges_the_variant_before_extracting_its_scalar() {
    let table = Table::new_with_options(
        &table_path("variant_shredded_mor"),
        [("hoodie.table.partial.update.mode", "IGNORE_DEFAULTS")],
    )
    .await
    .unwrap();
    use futures::TryStreamExt;
    use hudi_core::expr::variant::TypedVariantPath;
    let options = ReadOptions::new()
        .with_filters([("id", "=", "1")])
        .unwrap()
        .with_projection(["v"]);
    let scan = VariantScan::default()
        .with_projection("v", TypedVariantPath::new("c[0]", DataType::Int64).unwrap());
    let batches: Vec<_> = table
        .read_stream_with_variant(&options, scan)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    // The winning object omits c. Projecting before IGNORE_DEFAULTS would retain the base value 1.
    let values: Vec<_> = batches
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_primitive::<arrow_array::types::Int64Type>()
                .iter()
        })
        .collect();
    assert_eq!(values, [None]);
}

#[tokio::test]
async fn reads_every_variant_column_in_snapshot_and_time_travel() {
    for name in [
        "variant_multi_cow",
        "variant_multi_mor",
        "variant_shredded_cow",
        "variant_shredded_mor",
    ] {
        let path = table_path(name);
        let table = Table::new(&path).await.unwrap();

        let schema = table.get_schema().await.unwrap();
        schema
            .field_with_name("v")
            .unwrap()
            .try_extension_type::<VariantType>()
            .unwrap();

        // The rewrite that lets the schema parse stays internal.
        let avro = table.get_schema_in_avro_str().await.unwrap();
        assert!(!avro.contains("hudi_rs_null_namespace"), "{name}: {avro}");

        let snapshot = table.read(&ReadOptions::new()).await.unwrap();
        assert_eq!(rows(&snapshot), expected(true), "{name} snapshot");

        let as_of = ReadOptions::new().with_as_of_timestamp(first_instant(&path));
        let first = table.read(&as_of).await.unwrap();
        assert_eq!(
            rows(&first),
            expected(false),
            "{name} as of the first commit"
        );
    }
}

/// The shredded fixtures only test unshredding if their base files are shredded.
#[test]
fn shredded_fixtures_hold_shredded_base_files() {
    for name in ["variant_shredded_cow", "variant_shredded_mor"] {
        let base_files: Vec<_> = walk(Path::new(&table_path(name)))
            .into_iter()
            .filter(|p| p.extension().is_some_and(|e| e == "parquet"))
            .collect();
        assert!(!base_files.is_empty(), "{name} has no base files");
        for file in base_files {
            let reader = SerializedFileReader::new(std::fs::File::open(&file).unwrap()).unwrap();
            let schema =
                parquet_to_arrow_schema(reader.metadata().file_metadata().schema_descr(), None)
                    .unwrap();
            let DataType::Struct(s) = schema.field_with_name("s").unwrap().data_type() else {
                panic!("{} `s` is not a struct", file.display());
            };
            let nv = s.iter().find(|f| f.name() == "nv").unwrap();
            for (name, field) in [("v", schema.field_with_name("v").unwrap()), ("s.nv", nv)] {
                let DataType::Struct(children) = field.data_type() else {
                    panic!("{} `{name}` is not a struct", file.display());
                };
                assert!(
                    children.iter().any(|c| c.name() == "typed_value"),
                    "{} does not shred `{name}`",
                    file.display()
                );
            }
        }
    }
}

fn walk(dir: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(dir)
        .unwrap()
        .flat_map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path)
            } else {
                vec![path]
            }
        })
        .collect()
}

/// Projecting `arr` leaves out `v`, the field that defines the Variant record,
/// so a log block's narrowed schema has to carry the definition along.
#[tokio::test]
async fn projects_a_variant_whose_definition_is_in_a_dropped_column() {
    let table = Table::new(&table_path("variant_multi_mor")).await.unwrap();
    let options = ReadOptions::new().with_projection(["id", "arr"]);
    let batches = table.read(&options).await.unwrap();
    let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(batch.num_columns(), 2);

    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_primitive::<Int32Type>();
    let arr = batch.column_by_name("arr").unwrap().as_list::<i32>();
    let got: BTreeMap<i32, Vec<Option<Value>>> = (0..batch.num_rows())
        .map(|i| (ids.value(i), variant_json(&arr.value(i))))
        .collect();
    let want: BTreeMap<i32, Vec<Option<Value>>> = expected(true)
        .into_iter()
        .map(|(id, (_, _, arr))| (id, arr))
        .collect();
    assert_eq!(got, want);
}

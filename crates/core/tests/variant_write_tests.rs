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
#[path = "common/variant_write.rs"]
mod fixture;
use arrow_array::{Array, ArrayRef, BinaryArray, Int32Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field};
use hudi_core::config::table::TableTypeValue;
use hudi_core::expr::variant::VariantScan;
use hudi_core::table::{QueryType, ReadOptions, Table};
use hudi_test::variant::variant_rows;
use parquet::variant::{Variant, VariantArray, VariantType};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn native_variant_append_round_trip() {
    for (kind, partitioned) in [
        (TableTypeValue::CopyOnWrite, false),
        (TableTypeValue::MergeOnRead, true),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let (table, first, second) = fixture::write_table(temp.path(), kind, partitioned).await;
        if !partitioned {
            use parquet::file::reader::{FileReader, SerializedFileReader};
            let mut layouts = Vec::new();
            for entry in std::fs::read_dir(temp.path()).unwrap() {
                let path = entry.unwrap().path();
                if path.extension().is_none_or(|ext| ext != "parquet") {
                    continue;
                }
                let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
                let footer = reader.metadata();
                let v = footer
                    .file_metadata()
                    .schema()
                    .get_fields()
                    .iter()
                    .find(|f| f.name() == "v")
                    .unwrap();
                assert_eq!(
                    v.get_basic_info().logical_type_ref(),
                    Some(&parquet::basic::LogicalType::variant(Some(1)))
                );
                layouts.push(v.get_fields().iter().any(|f| f.name() == "typed_value"));
                assert!(
                    footer
                        .row_group(0)
                        .columns()
                        .iter()
                        .all(|col| col.compression() == parquet::basic::Compression::SNAPPY)
                );
            }
            layouts.sort();
            assert_eq!(layouts, [false, true]);
        }
        let first = first.completion_time.unwrap();
        let second = second.completion_time.unwrap();
        assert!(second > first);
        let records = table
            .read(&ReadOptions::new().with_projection(["id", "v"]))
            .await
            .unwrap();
        assert_eq!(
            variant_rows(&records),
            vec![
                (1, json!(null)),
                (2, json!(null)),
                (3, json!({"key":"first","n":1,"a":[1,null]})),
                (4, json!({"key":"second","n":"fallback"})),
                (5, json!(["x", null]))
            ]
        );
        for batch in &records {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let variants = VariantArray::try_new(batch.column_by_name("v").unwrap()).unwrap();
            for row in 0..batch.num_rows() {
                if ids.value(row) == 1 {
                    assert!(variants.is_null(row));
                }
                if ids.value(row) == 2 {
                    assert!(!variants.is_null(row));
                    assert_eq!(variants.try_value(row).unwrap(), Variant::Null);
                }
            }
        }
        let incremental = table
            .read(
                &ReadOptions::new()
                    .with_query_type(QueryType::Incremental)
                    .with_start_timestamp(&first)
                    .with_end_timestamp(&second),
            )
            .await
            .unwrap();
        assert_eq!(
            variant_rows(&incremental),
            vec![
                (4, json!({"key":"second","n":"fallback"})),
                (5, json!(["x", null]))
            ]
        );
    }
}

/// Data-table instant files under `.hoodie`; the metadata table keeps its own.
fn instant_files(base: &std::path::Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut dirs = vec![base.join(".hoodie")];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() && name != "metadata" {
                dirs.push(path);
            } else if [".commit", ".requested", ".inflight"]
                .iter()
                .any(|suffix| name.ends_with(suffix))
            {
                found.push(name);
            }
        }
    }
    found
}

#[tokio::test]
async fn invalid_variant_is_rejected_before_fencing() {
    use arrow_array::{MapArray, StringArray};
    let invalid = StructArray::from(vec![
        (
            Arc::new(Field::new("metadata", DataType::Binary, false)),
            Arc::new(BinaryArray::from_vec(vec![&[255, 255]])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("value", DataType::Binary, false)),
            Arc::new(BinaryArray::from_vec(vec![&[0]])) as ArrayRef,
        ),
    ]);
    let variant =
        Field::new("v", invalid.data_type().clone(), false).with_extension_type(VariantType);
    let entries = StructArray::from(vec![
        (
            Arc::new(Field::new("keys", DataType::Utf8, false)),
            Arc::new(StringArray::from(vec!["k"])) as ArrayRef,
        ),
        (
            Arc::new(variant.clone().with_name("values")),
            Arc::new(invalid.clone()) as ArrayRef,
        ),
    ]);
    let entries_field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
    let map = MapArray::try_new(
        entries_field,
        arrow_buffer::OffsetBuffer::new(vec![0, 1].into()),
        entries,
        None,
        false,
    )
    .unwrap();
    let in_map = Field::new("m", map.data_type().clone(), false);
    let cases: [(Field, ArrayRef); 2] = [(variant, Arc::new(invalid)), (in_map, Arc::new(map))];
    for (field, column) in cases {
        let temp = tempfile::tempdir().unwrap();
        let mut table = Table::create(temp.path().to_str().unwrap())
            .with_table_name("variants")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let name = field.name().clone();
        let schema =
            arrow_schema::Schema::new(vec![Field::new("id", DataType::Int32, false), field]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![1])), column],
        )
        .unwrap();
        let err = table.append([batch]).await.unwrap_err();
        assert!(err.to_string().contains("invalid Variant"), "{name}: {err}");
        assert_eq!(instant_files(temp.path()), Vec::<String>::new(), "{name}");
        assert!(table.get_timeline().completed_commits.is_empty());
    }
}

/// Only the entries a map's visible, non-null rows reference are validated: a
/// zero-copy slice keeps its parent's entries, and a null row may still span some.
#[tokio::test]
async fn invalid_variant_outside_visible_map_rows_is_not_validated() {
    use arrow_array::{MapArray, StringArray};
    let invalid = StructArray::from(vec![
        (
            Arc::new(Field::new("metadata", DataType::Binary, false)),
            Arc::new(BinaryArray::from_vec(vec![&[255, 255], &[255, 255]])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("value", DataType::Binary, false)),
            Arc::new(BinaryArray::from_vec(vec![&[0], &[0]])) as ArrayRef,
        ),
    ]);
    let variant =
        Field::new("values", invalid.data_type().clone(), false).with_extension_type(VariantType);
    let entries = StructArray::from(vec![
        (
            Arc::new(Field::new("keys", DataType::Utf8, false)),
            Arc::new(StringArray::from(vec!["k", "k"])) as ArrayRef,
        ),
        (Arc::new(variant), Arc::new(invalid) as ArrayRef),
    ]);
    // Row 0 holds entry 0, row 1 is empty, and the null row 2 spans entry 1.
    let map = MapArray::try_new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        arrow_buffer::OffsetBuffer::new(vec![0, 1, 1, 2].into()),
        entries,
        Some(vec![true, true, false].into()),
        false,
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("m", map.data_type().clone(), true),
    ]));
    let batch = |ids: Vec<i32>, map: MapArray| {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(ids)), Arc::new(map)],
        )
        .unwrap()
    };
    for (rows, visible) in [
        (batch(vec![1, 2, 3], map.clone()), true),
        (batch(vec![2, 3], map.slice(1, 2)), false),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let mut table = Table::create(temp.path().to_str().unwrap())
            .with_table_name("variants")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        let result = table.append([rows]).await;
        if visible {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("invalid Variant"), "{err}");
            continue;
        }
        result.unwrap();
        let read = table.read(&ReadOptions::new()).await.unwrap();
        let ids = arrow::compute::concat(
            &read
                .iter()
                .map(|b| b.column_by_name("id").unwrap().as_ref())
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let mut ids: Vec<i32> = ids
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec();
        ids.sort();
        assert_eq!(ids, [2, 3]);
    }
}

#[tokio::test]
async fn native_append_preserves_nested_variant_schema() {
    use arrow_array::{ListArray, StringArray, cast::AsArray};
    use arrow_buffer::OffsetBuffer;
    let temp = tempfile::tempdir().unwrap();
    let mut table = Table::create(temp.path().to_str().unwrap())
        .with_table_name("nested")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let json: ArrayRef = Arc::new(StringArray::from(vec!["42"]));
    let values = parquet::variant::json_to_variant(&json).unwrap();
    let element = Arc::new(values.field("element"));
    let list = ListArray::new(
        element,
        OffsetBuffer::new(vec![0, 1].into()),
        Arc::new(values.into_inner()),
        None,
    );
    let batch = RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int32Array::from(vec![1])) as ArrayRef),
        ("items", Arc::new(list) as ArrayRef),
    ])
    .unwrap();
    table.append([batch]).await.unwrap();
    let records = table.read(&ReadOptions::new()).await.unwrap();
    let list = records[0].column_by_name("items").unwrap().as_list::<i32>();
    let DataType::List(element) = list.data_type() else {
        unreachable!()
    };
    element.try_extension_type::<VariantType>().unwrap();
    let variants = VariantArray::try_new(list.values().as_ref()).unwrap();
    assert_eq!(variants.try_value(0).unwrap(), Variant::from(42_i8));
}

#[tokio::test]
async fn version_8_rejects_variant_on_rewrite() {
    let temp = tempfile::tempdir().unwrap();
    let mut table = Table::create(temp.path().to_str().unwrap())
        .with_table_name("old_table")
        .with_table_version(8)
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let batch = fixture::batch(vec![1], vec![Some("42")]);
    for err in [
        table.upsert([batch.clone()]).await.unwrap_err(),
        table.overwrite([batch]).await.unwrap_err(),
    ] {
        assert!(
            err.to_string()
                .contains("Variant writes require table version 9"),
            "{err}"
        );
    }
    assert!(table.get_timeline().completed_commits.is_empty());
}

#[tokio::test]
async fn append_to_spark_variant_table() {
    use arrow_array::{Int64Array, StringArray};
    let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../test/data/variant/variant_cow.zip");
    let root = hudi_test::extract_test_table_fresh(&zip);
    let path = root.join("variant_cow");
    let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
    let values = fixture::batch(vec![42], vec![Some(r#"{"origin":"rust"}"#)]);
    let v = values.schema().field_with_name("v").unwrap().clone();
    let batch = RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
            v,
            Field::new("ts", DataType::Int64, true),
        ])),
        vec![
            values.column(0).clone(),
            Arc::new(StringArray::from(vec!["new"])),
            values.column(1).clone(),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    table.append([batch]).await.unwrap();
    let reopened = Table::new(path.to_str().unwrap()).await.unwrap();
    let rows = reopened
        .read(&ReadOptions::new().with_projection(["id", "v"]))
        .await
        .unwrap();
    assert_eq!(
        variant_rows(&rows),
        vec![
            (1, json!({"new_field":123,"updated":true})),
            (42, json!({"origin":"rust"}))
        ]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn scalar_projection_reads_dense_and_residual_batches() {
    use arrow_array::{cast::AsArray, types::Int64Type};
    use futures::TryStreamExt;
    use hudi_core::{expr::variant::TypedVariantPath, table::AppendOptions};
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("typed_paths")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let options = AppendOptions {
        variant_shredding: [(
            "v".into(),
            DataType::Struct(vec![Field::new("k", DataType::Int64, true)].into()),
        )]
        .into(),
    };
    for (ids, values) in [
        (vec![1, 2], vec![Some(r#"{"k":3}"#), Some(r#"{"k":7}"#)]),
        (vec![3, 4], vec![Some(r#"{"k":"other"}"#), None]),
    ] {
        table
            .append_with([fixture::batch(ids, values)], options.clone())
            .await
            .unwrap();
    }
    let read = ReadOptions::new().with_filters([("id", ">", "1")]).unwrap();
    let batches: Vec<_> = table
        .read_stream_with_variant(
            &read.clone().with_projection(["v"]),
            VariantScan::default()
                .with_projection("v", TypedVariantPath::new("k", DataType::Int64).unwrap()),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut got: Vec<_> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int64Type>().iter())
        .collect();
    got.sort();
    assert_eq!(got, [None, None, Some(7)]);
    let batches: Vec<_> = table
        .read_stream_with_variant(
            &read.clone().with_projection(["v"]),
            VariantScan::default()
                .with_projection("v", TypedVariantPath::new("k", DataType::Utf8).unwrap()),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut got: Vec<_> = batches
        .iter()
        .flat_map(|b| b.column(0).as_string::<i32>().iter())
        .collect();
    got.sort();
    assert_eq!(got, [None, None, Some("other")]);
}

#[tokio::test]
async fn typed_path_filter_returns_expected_rows_across_layouts() {
    use futures::TryStreamExt;
    use hudi_core::expr::{filter::col, variant::VariantPredicate};
    use hudi_core::table::AppendOptions;
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("mixed")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let options = AppendOptions {
        variant_shredding: [(
            "v".into(),
            DataType::Struct(vec![Field::new("k", DataType::Int64, true)].into()),
        )]
        .into(),
    };
    table
        .append_with(
            [fixture::batch(
                vec![1, 2],
                vec![Some(r#"{"k":1}"#), Some(r#"{"k":5}"#)],
            )],
            options.clone(),
        )
        .await
        .unwrap();
    table
        .append_with(
            [fixture::batch(
                vec![3, 4],
                vec![Some(r#"{"k":20}"#), Some(r#"{"k":"100"}"#)],
            )],
            options,
        )
        .await
        .unwrap();
    table
        .append([fixture::batch(
            vec![5, 6, 7, 8, 9],
            vec![
                Some(r#"{"k":100}"#),
                None,
                Some("null"),
                Some("{}"),
                Some(r#"{"k":"bad"}"#),
            ],
        )])
        .await
        .unwrap();
    let predicate = VariantPredicate::new(col("v").eq("100"), "k", DataType::Int64).unwrap();
    let ids = |batches: &[RecordBatch]| {
        let mut result: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                b.column_by_name("id")
                    .unwrap()
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .values()
                    .iter()
                    .copied()
            })
            .collect();
        result.sort();
        result
    };
    for (predicate, expected) in [
        (predicate, vec![5]),
        (
            VariantPredicate::new(col("v").eq("100"), "k", DataType::Utf8).unwrap(),
            vec![4],
        ),
    ] {
        let scan = VariantScan::default().with_predicate(predicate);
        let options = ReadOptions::new().with_projection(["id"]);
        assert_eq!(
            ids(&table
                .read_with_variant(&options, scan.clone())
                .await
                .unwrap()),
            expected
        );
        let streamed: Vec<_> = table
            .read_stream_with_variant(&options, scan.clone())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(ids(&streamed), expected);
        // A different projected type must still apply the original comparison.
        let projected: Vec<_> = table
            .read_stream_with_variant(
                &options.clone().with_projection(["v"]),
                scan.with_projection(
                    "v",
                    hudi_core::expr::variant::TypedVariantPath::new("k", DataType::Int64).unwrap(),
                ),
            )
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let values: Vec<_> = projected
            .iter()
            .flat_map(|b| {
                use arrow_array::cast::AsArray;
                b.column(0)
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .iter()
            })
            .collect();
        assert_eq!(
            values,
            if expected == [5] {
                vec![Some(100)]
            } else {
                vec![None]
            }
        );
    }
}

#[tokio::test]
async fn upsert_shredded_variant_into_spark_cow_and_mor() {
    use arrow_array::{Int64Array, StringArray};
    use hudi_core::file_group::log_file::reader::LogFileReader;
    use hudi_core::storage::Storage;
    use hudi_core::table::UpsertOptions;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    for name in ["variant_cow", "variant_mor_avro"] {
        let zip = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../test/data/variant/{name}.zip"));
        let root = hudi_test::extract_test_table_fresh(&zip);
        let path = root.join(name);
        let uri = path.to_str().unwrap();
        let mut table = Table::new(uri).await.unwrap();
        let values = fixture::batch(
            vec![1, 42],
            vec![Some(r#"{"qty":100}"#), Some(r#"{"qty":"fallback"}"#)],
        );
        let batch = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("name", DataType::Utf8, false),
                values.schema().field_with_name("v").unwrap().clone(),
                Field::new("ts", DataType::Int64, false),
            ])),
            vec![
                values.column(0).clone(),
                Arc::new(StringArray::from(vec!["updated", "inserted"])),
                values.column(1).clone(),
                Arc::new(Int64Array::from(vec![i64::MAX; 2])),
            ],
        )
        .unwrap();
        let options = UpsertOptions {
            variant_shredding: [(
                "v".into(),
                DataType::Struct(vec![Field::new("qty", DataType::Int64, true)].into()),
            )]
            .into(),
            ..Default::default()
        };
        let result = table.upsert_with([batch], options).await.unwrap();
        assert_eq!((result.num_updates, result.num_inserts), (1, 1));
        let instant = result.requested_time.unwrap();
        let reopened = Table::new(uri).await.unwrap();
        let rows = reopened
            .read(&ReadOptions::new().with_projection(["id", "v"]))
            .await
            .unwrap();
        assert_eq!(
            variant_rows(&rows),
            vec![(1, json!({"qty":100})), (42, json!({"qty":"fallback"}))],
            "{name}"
        );

        let storage = Storage::new(
            reopened.storage_options.clone(),
            reopened.hudi_configs.clone(),
        )
        .unwrap();
        let mut saw_base = false;
        let mut saw_log = false;
        for entry in std::fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap();
            let file = entry.file_name().into_string().unwrap();
            if !file.contains(&instant) {
                continue;
            }
            let bytes = if file.ends_with(".parquet") {
                saw_base = true;
                bytes::Bytes::from(std::fs::read(entry.path()).unwrap())
            } else if file.contains(".log.") {
                saw_log = true;
                let mut reader =
                    LogFileReader::new(reopened.hudi_configs.clone(), storage.clone(), &file)
                        .await
                        .unwrap();
                let blocks = reader
                    .read_all_blocks_metadata_only_unbounded()
                    .await
                    .unwrap();
                let block = blocks
                    .into_iter()
                    .find_map(|block| block.deferred_content)
                    .unwrap();
                storage.get_file_data(&file).await.unwrap().slice(
                    block.location.content_position as usize
                        ..(block.location.content_position + block.location.content_length)
                            as usize,
                )
            } else {
                continue;
            };
            let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
            let schema = reader.schema();
            let DataType::Struct(fields) = schema.field_with_name("v").unwrap().data_type() else {
                panic!("Variant must use Struct storage");
            };
            assert!(fields.find("typed_value").is_some(), "{file}");
        }
        assert!(saw_base, "{name} must write a base file for new rows");
        assert_eq!(saw_log, reopened.is_mor(), "{name}");
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
async fn mor_ignore_defaults_retains_base_variant_for_shredded_null_update() {
    use hudi_core::table::UpsertOptions;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("variants")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_option("hoodie.table.partial.update.mode", "IGNORE_DEFAULTS")
        .create()
        .await
        .unwrap();
    table
        .append([fixture::batch(
            vec![1, 2, 3],
            vec![Some(r#"{"qty":5}"#), Some(r#"{"qty":5}"#), None],
        )])
        .await
        .unwrap();
    let opts = UpsertOptions {
        variant_shredding: [(
            "v".into(),
            DataType::Struct(vec![Field::new("qty", DataType::Int64, true)].into()),
        )]
        .into(),
        ..Default::default()
    };
    let updates = fixture::batch(vec![1, 2], vec![None, Some(r#"{"qty":7}"#)]);
    assert!(updates.column(1).is_null(0));
    table.upsert_with([updates], opts).await.unwrap();
    table
        .upsert([fixture::batch(vec![2], vec![None])])
        .await
        .unwrap();

    let read = ReadOptions::new()
        .with_filters([("id", "<", "3")])
        .unwrap()
        .with_projection(["id", "v"]);
    let expected = [(1, json!({"qty":5})), (2, json!({"qty":7}))];
    assert_eq!(
        variant_rows(&Table::new(uri).await.unwrap().read(&read).await.unwrap()),
        expected
    );
    // Java's compaction trigger, met by any delta commit.
    let mut table =
        Table::new_with_options(uri, [("hoodie.compact.inline.max.delta.commits", "1")])
            .await
            .unwrap();
    assert!(table.compact().await.unwrap().num_file_groups > 0);
    assert_eq!(
        variant_rows(&Table::new(uri).await.unwrap().read(&read).await.unwrap()),
        expected
    );
}

#[tokio::test]
async fn invalid_shredding_targets_return_schema_errors() {
    use hudi_core::table::AppendOptions;
    let dir = tempfile::tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("variants")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    for (target, reason) in [
        (DataType::Struct(Default::default()), "empty struct"),
        (
            DataType::Struct(vec![Field::new("uuid", DataType::FixedSizeBinary(16), false)].into()),
            "FixedSizeBinary(16)",
        ),
    ] {
        let opts = AppendOptions {
            variant_shredding: [("v".into(), target)].into(),
        };
        let err = table
            .append_with([fixture::batch(vec![1], vec![Some("{}")])], opts)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(reason), "{err}");
    }
}

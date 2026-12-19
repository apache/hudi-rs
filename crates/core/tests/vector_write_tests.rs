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
//! Writes of VECTOR columns, read back by hudi-rs and checked against the bytes Java writes.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type};
use arrow_array::{Array, ArrayRef, FixedSizeListArray, Float32Array, Float64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::read::HudiReadConfig;
use hudi_core::config::table::TableTypeValue;
use hudi_core::error::CoreError;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::vector::vector_table_path_fresh;

#[path = "common/vector_write.rs"]
mod fixture;
use fixture::{COLUMNS, Vectors, batch, create_table, f32s, list, negated, vectors};
use parquet::file::reader::{FileReader, SerializedFileReader};

fn rows_by_id(batches: &[RecordBatch]) -> BTreeMap<i32, Vectors> {
    let schema = batches[0].schema();
    for (name, descriptor) in COLUMNS {
        let field = schema.field_with_name(name).unwrap();
        assert_eq!(field.metadata()["hudi_type"], descriptor, "{name}");
        let DataType::FixedSizeList(item, _) = field.data_type() else {
            panic!("{name} is {}", field.data_type());
        };
        assert_eq!(item.name(), "element");
        assert!(!item.is_nullable());
    }
    let batch = concat_batches(&schema, batches).unwrap();
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_primitive::<arrow_array::types::Int32Type>();
    let column = |name: &str| batch.column_by_name(name).unwrap().as_fixed_size_list();
    let (e1, e2, e3, e4) = (column("e1"), column("e2"), column("e3"), column("e4"));
    let value =
        |list: &FixedSizeListArray, row: usize| (!list.is_null(row)).then(|| list.value(row));
    (0..batch.num_rows())
        .map(|row| {
            let vectors = (
                value(e1, row).map(|v| v.as_primitive::<Float32Type>().values().to_vec()),
                value(e2, row).map(|v| v.as_primitive::<Float64Type>().values().to_vec()),
                value(e3, row).map(|v| v.as_primitive::<Int8Type>().values().to_vec()),
            );
            let fourth = value(e4, row).map(|v| v.as_primitive::<Float32Type>().values().to_vec());
            let bits =
                |v: Option<Vec<f32>>| v.map(|v| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>());
            assert_eq!(
                bits(fourth),
                bits(vectors.0.as_deref().map(negated)),
                "e4 of row {row}"
            );
            (ids.value(row), vectors)
        })
        .collect()
}

async fn read_all(table: &Table) -> BTreeMap<i32, Vectors> {
    let mut by_version = Vec::new();
    for version in ["1", "2"] {
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), version);
        let batches = table
            .read(&options)
            .await
            .unwrap_or_else(|e| panic!("reader version {version}: {e}"));
        by_version.push(rows_by_id(&batches));
    }
    assert_eq!(by_version[0], by_version[1], "reader versions disagree");
    by_version.remove(0)
}

fn parquet_files(dir: &Path, files: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().unwrap() != ".hoodie" {
                parquet_files(&path, files);
            }
        } else if path.extension().is_some_and(|e| e == "parquet") {
            files.push(path);
        }
    }
}

/// Every base file stores the vectors as Java does: an unannotated `FIXED_LEN_BYTE_ARRAY`
/// listed in the `hoodie.vector.columns` footer entry. With `expected`, each stored value
/// must be its elements packed little-endian.
fn assert_base_files_store_vectors_as_java(root: &Path, expected: Option<&BTreeMap<i32, Vectors>>) {
    let mut files = Vec::new();
    parquet_files(root, &mut files);
    assert!(!files.is_empty());
    for path in files {
        let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
        let footer = reader.metadata().file_metadata();
        let vector_columns = footer
            .key_value_metadata()
            .unwrap()
            .iter()
            .find(|kv| kv.key == "hoodie.vector.columns")
            .and_then(|kv| kv.value.clone());
        assert_eq!(
            vector_columns.as_deref(),
            Some("e1:VECTOR(4),e2:VECTOR(3, DOUBLE),e3:VECTOR(5, INT8),e4:VECTOR(4)"),
            "{path:?}"
        );
        for (name, width) in [("e1", 16), ("e2", 24), ("e3", 5), ("e4", 16)] {
            let column = footer
                .schema()
                .get_fields()
                .iter()
                .find(|f| f.name() == name)
                .unwrap();
            assert!(column.is_primitive());
            assert_eq!(
                column.get_physical_type(),
                parquet::basic::Type::FIXED_LEN_BYTE_ARRAY
            );
            assert_eq!(column.get_basic_info().logical_type_ref(), None);
            assert_eq!(
                column.get_basic_info().converted_type(),
                parquet::basic::ConvertedType::NONE
            );
            if let parquet::schema::types::Type::PrimitiveType { type_length, .. } = column.as_ref()
            {
                assert_eq!(*type_length, width, "{name}");
            }
        }
        // Vectors are stored plain: uncompressed, without a dictionary or statistics,
        // while other columns keep the table's codec.
        for row_group in reader.metadata().row_groups() {
            for chunk in row_group.columns() {
                let name = chunk.column_path().string();
                if ["e1", "e2", "e3", "e4"].contains(&name.as_str()) {
                    assert_eq!(
                        chunk.compression(),
                        parquet::basic::Compression::UNCOMPRESSED,
                        "{name}"
                    );
                    assert_eq!(chunk.dictionary_page_offset(), None, "{name}");
                    assert!(chunk.statistics().is_none(), "{name}");
                } else if name == "id" {
                    assert_ne!(
                        chunk.compression(),
                        parquet::basic::Compression::UNCOMPRESSED,
                        "{name}"
                    );
                }
            }
        }
        let Some(expected) = expected else {
            continue;
        };
        // The raw bytes, read without the Arrow schema hint.
        let file = std::fs::File::open(&path).unwrap();
        let options =
            parquet::arrow::arrow_reader::ArrowReaderOptions::new().with_skip_arrow_metadata(true);
        let raw =
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new_with_options(
                file, options,
            )
            .unwrap()
            .build()
            .unwrap();
        for batch in raw {
            let batch = batch.unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<arrow_array::types::Int32Type>();
            let bytes = |name: &str| {
                batch
                    .column_by_name(name)
                    .unwrap()
                    .as_fixed_size_binary()
                    .clone()
            };
            let (e1, e2, e3, e4) = (bytes("e1"), bytes("e2"), bytes("e3"), bytes("e4"));
            for row in 0..batch.num_rows() {
                let (v1, v2, v3) = &expected[&ids.value(row)];
                let le = |present: bool, values: Vec<u8>| present.then_some(values);
                let stored = |array: &arrow_array::FixedSizeBinaryArray| {
                    (!array.is_null(row)).then(|| array.value(row).to_vec())
                };
                assert_eq!(
                    stored(&e1),
                    le(
                        v1.is_some(),
                        v1.iter().flatten().flat_map(|v| v.to_le_bytes()).collect()
                    )
                );
                assert_eq!(
                    stored(&e2),
                    le(
                        v2.is_some(),
                        v2.iter().flatten().flat_map(|v| v.to_le_bytes()).collect()
                    )
                );
                assert_eq!(
                    stored(&e3),
                    le(
                        v3.is_some(),
                        v3.iter().flatten().map(|v| *v as u8).collect()
                    )
                );
                assert_eq!(
                    stored(&e4),
                    le(
                        v1.is_some(),
                        v1.iter()
                            .flatten()
                            .flat_map(|v| (-v).to_le_bytes())
                            .collect()
                    )
                );
            }
        }
    }
}

/// One append stores tagged vectors in a base file the way Java does, and reads them back.
#[tokio::test]
async fn test_append_stores_vectors_as_java_does() {
    let temp = tempfile::tempdir().unwrap();
    let mut table = create_table(temp.path(), TableTypeValue::CopyOnWrite).await;
    table
        .append([batch(&[(1, Some(1)), (2, Some(-128)), (3, None)], true, 1)])
        .await
        .unwrap();
    let expected: BTreeMap<i32, Vectors> = [
        (1, vectors(Some(1))),
        (2, vectors(Some(-128))),
        (3, vectors(None)),
    ]
    .into();
    assert_eq!(read_all(&table).await, expected);
    assert_base_files_store_vectors_as_java(temp.path(), Some(&expected));
    let avro = table.get_schema_in_avro_str().await.unwrap();
    assert!(
        avro.contains(
            r#"{"name":"e1","type":["null",{"type":"fixed","name":"vector_float_4","namespace":"","size":16,"logicalType":"vector","dimension":4,"elementType":"FLOAT","storageBacking":"FIXED_BYTES"}]"#
        ) && avro.contains(r#"{"name":"e4","type":["null","vector_float_4"]}"#),
        "{avro}"
    );
}

/// A batch large enough to be encoded column by column in parallel stores its
/// vectors the same way as a small one.
#[tokio::test]
async fn test_large_append_stores_vectors_as_java_does() {
    let temp = tempfile::tempdir().unwrap();
    let mut table = create_table(temp.path(), TableTypeValue::CopyOnWrite).await;
    let rows: Vec<(i32, Option<i32>)> = (0..20_000).map(|i| (i, Some(i % 100))).collect();
    table.append([batch(&rows, true, 1)]).await.unwrap();
    assert_eq!(read_all(&table).await.len(), rows.len());
    assert_base_files_store_vectors_as_java(temp.path(), None);
}

/// Special `f32` and `f64` values keep their exact bits: NaN payloads, negative zero,
/// subnormals and infinities.
#[tokio::test]
async fn test_special_float_values_round_trip_bit_exact() {
    let temp = tempfile::tempdir().unwrap();
    let mut table = create_table(temp.path(), TableTypeValue::CopyOnWrite).await;
    let floats = [
        f32::from_bits(0x7fc0_0001),
        -0.0,
        f32::from_bits(1),
        f32::NEG_INFINITY,
    ];
    let doubles = [
        f64::from_bits(0x7ff8_0000_0000_0042),
        -0.0,
        f64::from_bits(1),
    ];
    let input = batch(&[(1, Some(1))], true, 1);
    let mut columns = input.columns().to_vec();
    columns[1] = list(&[Some(floats.to_vec())], 4, |v| {
        Arc::new(Float32Array::from(v))
    });
    columns[2] = list(&[Some(doubles.to_vec())], 3, |v| {
        Arc::new(Float64Array::from(v))
    });
    columns[4] = list(&[Some(negated(&floats))], 4, |v| {
        Arc::new(Float32Array::from(v))
    });
    table
        .append([RecordBatch::try_new(input.schema(), columns).unwrap()])
        .await
        .unwrap();
    for version in ["1", "2"] {
        let options = ReadOptions::new()
            .with_hudi_option(HudiReadConfig::FileGroupReaderVersion.as_ref(), version);
        let read = rows_by_id(&table.read(&options).await.unwrap());
        let (e1, e2, _) = &read[&1];
        let bits = |v: &[f32]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert_eq!(bits(e1.as_ref().unwrap()), bits(&floats), "v{version}");
        assert_eq!(
            e2.as_ref()
                .unwrap()
                .iter()
                .map(|x| x.to_bits())
                .collect::<Vec<_>>(),
            doubles.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
            "v{version}"
        );
    }
}

/// `List` input, as PyArrow and pandas build it, is written as the vector its tag or the
/// table names, with Java's per-row dimension check.
#[tokio::test]
async fn test_list_input_is_written_as_vectors() {
    let temp = tempfile::tempdir().unwrap();
    let mut table = create_table(temp.path(), TableTypeValue::MergeOnRead).await;
    let as_lists = |batch: RecordBatch, tagged: bool| {
        let schema = batch.schema();
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (field, column) in schema.fields().iter().zip(batch.columns()) {
            let (field, column) = match column.data_type() {
                DataType::FixedSizeList(item, _) => {
                    let list = column.as_fixed_size_list();
                    let offsets =
                        arrow_buffer::OffsetBuffer::from_lengths((0..list.len()).map(|row| {
                            if list.is_null(row) {
                                0
                            } else {
                                list.value_length() as usize
                            }
                        }));
                    let take: Vec<u32> = (0..list.len())
                        .filter(|row| list.is_valid(*row))
                        .flat_map(|row| {
                            let d = list.value_length() as u32;
                            (row as u32 * d)..(row as u32 + 1) * d
                        })
                        .collect();
                    let values = arrow::compute::take(
                        list.values(),
                        &arrow_array::UInt32Array::from(take),
                        None,
                    )
                    .unwrap();
                    let array: ArrayRef = Arc::new(arrow_array::ListArray::new(
                        item.clone(),
                        offsets,
                        values,
                        list.nulls().cloned(),
                    ));
                    let mut metadata = field.metadata().clone();
                    if !tagged {
                        metadata.clear();
                    }
                    (
                        Field::new(field.name(), array.data_type().clone(), true)
                            .with_metadata(metadata),
                        array,
                    )
                }
                _ => (field.as_ref().clone(), column.clone()),
            };
            fields.push(field);
            columns.push(column);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    table
        .append([as_lists(batch(&[(1, Some(1)), (2, None)], true, 1), true)])
        .await
        .unwrap();
    let mut table = Table::new(temp.path().to_str().unwrap()).await.unwrap();
    table
        .upsert([as_lists(
            batch(&[(2, Some(7)), (3, Some(3))], false, 2),
            false,
        )])
        .await
        .unwrap();
    let expected: BTreeMap<i32, Vectors> = [
        (1, vectors(Some(1))),
        (2, vectors(Some(7))),
        (3, vectors(Some(3))),
    ]
    .into();
    assert_eq!(read_all(&table).await, expected);

    // A row of another length is refused, as Java's row writer refuses it.
    let wrong = {
        let lists = as_lists(batch(&[(4, Some(4))], false, 3), false);
        let mut columns = lists.columns().to_vec();
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        columns[1] = Arc::new(arrow_array::ListArray::new(
            item,
            arrow_buffer::OffsetBuffer::from_lengths([3]),
            Arc::new(Float32Array::from(vec![1.0, 2.0, 3.0])),
            None,
        ));
        let mut fields: Vec<Field> = lists
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields[1] = Field::new("e1", columns[1].data_type().clone(), true);
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    let error = table.upsert([wrong]).await.unwrap_err();
    assert!(
        matches!(&error, CoreError::Schema(msg)
            if msg == "Vector dimension mismatch: schema expects 4 elements but got 3"),
        "{error}"
    );
}

/// A partitioned table, and an update that sets a vector column by predicate.
#[tokio::test]
async fn test_partitioned_table_and_update_of_a_vector() {
    for kind in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let temp = tempfile::tempdir().unwrap();
        let mut table = Table::create(temp.path().to_str().unwrap())
            .with_table_name("vectors")
            .with_table_type(kind.clone())
            .with_record_key_fields(["id"])
            .with_partition_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        table
            .append([batch(&[(1, Some(1)), (2, Some(2))], true, 1)])
            .await
            .unwrap();
        let mut table = Table::new(temp.path().to_str().unwrap()).await.unwrap();
        let set = batch(&[(0, Some(9))], false, 5);
        let set = set.project(&[1, 2, 3, 4]).unwrap();
        table.update("id = 2", set).await.unwrap();
        let table = Table::new(temp.path().to_str().unwrap()).await.unwrap();
        let expected: BTreeMap<i32, Vectors> =
            [(1, vectors(Some(1))), (2, vectors(Some(9)))].into();
        assert_eq!(read_all(&table).await, expected, "{kind:?}");
        assert_base_files_store_vectors_as_java(temp.path(), None);
    }
}

/// An upsert of untagged `FixedSizeList`s takes the table's vector types; a MOR table keeps
/// the update in a log file and compacts it. Every read returns the exact values.
#[tokio::test]
async fn test_vector_upsert_and_compaction_round_trip() {
    for mor in [false, true] {
        let kind = if mor {
            TableTypeValue::MergeOnRead
        } else {
            TableTypeValue::CopyOnWrite
        };
        let temp = tempfile::tempdir().unwrap();
        let expected = fixture::write_table(temp.path(), kind).await;
        let mut table = Table::new(temp.path().to_str().unwrap()).await.unwrap();
        assert_eq!(read_all(&table).await, expected, "mor={mor} upsert");
        let logs = std::fs::read_dir(temp.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".log.")
            })
            .count();
        assert_eq!(logs > 0, mor, "log files: {logs}");

        // A key predicate goes through the index and a range one scans the snapshot; COW
        // rewrites the base file both times and MOR writes delete blocks.
        let mut expected = expected;
        for (filter, id) in [("id = 1", 1), ("id > 3", 4)] {
            let result = table.delete(filter).await.unwrap();
            assert_eq!(result.num_deletes, 1, "mor={mor} {filter}");
            expected.remove(&id);
            let reloaded = Table::new(temp.path().to_str().unwrap()).await.unwrap();
            assert_eq!(read_all(&reloaded).await, expected, "mor={mor} {filter}");
            table = reloaded;
        }
        if mor {
            table.compact().await.unwrap();
            let table = Table::new(temp.path().to_str().unwrap()).await.unwrap();
            assert_eq!(read_all(&table).await, expected, "mor={mor} compacted");
        }
        // Every base file, including those the deletes and compaction rewrote, stores the
        // vectors as Spark reads them.
        assert_base_files_store_vectors_as_java(temp.path(), None);
    }
}

/// A Spark-written table takes hudi-rs upserts into its vector columns and compacts.
#[tokio::test]
async fn test_upsert_and_compact_a_spark_written_vector_table() {
    for name in [
        "vector_gen_cow",
        "vector_gen_mor_parquet",
        "vector_gen_mor_avro",
    ] {
        let root = vector_table_path_fresh(name);
        let mut table = Table::new(root.to_str().unwrap()).await.unwrap();
        let schema = table.get_schema().await.unwrap();
        let input = batch(&[(2, Some(9)), (6, Some(6))], true, 1);
        let renamed: Vec<ArrayRef> = vec![
            input.column(0).clone(),
            Arc::new(arrow_array::StringArray::from(vec!["doc-2", "doc-6"])),
            input.column(1).clone(),
            input.column(2).clone(),
            input.column(3).clone(),
            Arc::new(arrow_array::Int64Array::from(vec![3, 3])),
            Arc::new(arrow_array::StringArray::from(vec!["p2", "p2"])),
        ];
        let fields: Vec<_> = [
            "id",
            "name",
            "embedding1",
            "embedding2",
            "embedding3",
            "ts",
            "part",
        ]
        .iter()
        .zip(&renamed)
        .map(|(n, column)| {
            schema
                .field_with_name(n)
                .unwrap()
                .clone()
                .with_data_type(column.data_type().clone())
                .with_nullable(true)
        })
        .collect();
        let upsert = RecordBatch::try_new(Arc::new(Schema::new(fields)), renamed).unwrap();
        table.upsert([upsert]).await.unwrap();
        if name.contains("mor") {
            table.compact().await.unwrap();
        }
        let table = Table::new(root.to_str().unwrap()).await.unwrap();
        let read = table.read(&ReadOptions::new()).await.unwrap();
        let batch = concat_batches(&read[0].schema(), &read).unwrap();
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<arrow_array::types::Int32Type>();
        let e1 = batch
            .column_by_name("embedding1")
            .unwrap()
            .as_fixed_size_list();
        let mut rows: BTreeMap<i32, Option<Vec<f32>>> = BTreeMap::new();
        for row in 0..batch.num_rows() {
            rows.insert(
                ids.value(row),
                (!e1.is_null(row)).then(|| {
                    e1.value(row)
                        .as_primitive::<Float32Type>()
                        .values()
                        .to_vec()
                }),
            );
        }
        // `generate.py` writes the same `f32s` values: ids 1, 4 and 5 are Spark's rows.
        let expected: BTreeMap<i32, Option<Vec<f32>>> = [1, 2, 4, 5, 6]
            .into_iter()
            .zip([11, 9, 4, 5, 6])
            .map(|(id, key)| (id, Some(f32s(key))))
            .collect();
        assert_eq!(rows, expected, "{name}");
    }
}

#[tokio::test]
async fn test_invalid_vector_writes_are_refused_before_the_timeline_changes() {
    let temp = tempfile::tempdir().unwrap();
    let mut table = create_table(temp.path(), TableTypeValue::MergeOnRead).await;
    table
        .append([batch(&[(1, Some(1))], true, 1)])
        .await
        .unwrap();
    let timeline_files = || {
        std::fs::read_dir(temp.path().join(".hoodie/timeline"))
            .unwrap()
            .count()
    };
    let before = timeline_files();

    let good = batch(&[(2, Some(2))], true, 1);
    let with_column = |index: usize, field: Field, column: ArrayRef| {
        let mut fields: Vec<Field> = good
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        let mut columns = good.columns().to_vec();
        fields[index] = field;
        columns[index] = column;
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    let tag = |descriptor: &str| HashMap::from([("hudi_type".to_string(), descriptor.to_string())]);

    // A null element in a non-null vector.
    let null_element = list(&[Some(vec![1.0_f32, 0.0, 2.0, 3.0])], 4, |v| {
        let mut v = v;
        v[1] = None;
        Arc::new(Float32Array::from(v))
    });
    let e1 =
        Field::new("e1", null_element.data_type().clone(), true).with_metadata(tag("VECTOR(4)"));
    let cases = [
        (
            with_column(1, e1, null_element),
            "VECTOR type does not support nullable elements (field: e1)",
        ),
        (
            {
                let wrong = list(&[Some(vec![1.0_f32, 2.0, 3.0])], 3, |v| {
                    Arc::new(Float32Array::from(v))
                });
                with_column(1, Field::new("e1", wrong.data_type().clone(), true), wrong)
            },
            "Vector dimension mismatch: schema expects 4 elements but got 3",
        ),
        (
            {
                let wrong = list(&[Some(vec![1.0_f64, 2.0, 3.0, 4.0])], 4, |v| {
                    Arc::new(Float64Array::from(v))
                });
                with_column(
                    1,
                    Field::new("e1", wrong.data_type().clone(), true)
                        .with_metadata(tag("VECTOR(4)")),
                    wrong,
                )
            },
            "VECTOR element type mismatch for field e1: metadata requires FLOAT, Arrow array has Float64",
        ),
    ];
    for (input, message) in cases {
        for write in ["append", "upsert"] {
            let error = match write {
                "append" => table.append([input.clone()]).await.unwrap_err(),
                _ => table.upsert([input.clone()]).await.unwrap_err(),
            };
            assert!(
                matches!(&error, CoreError::Schema(msg) if msg == message),
                "{write}: {error}"
            );
        }
    }

    let nested = {
        let vector = good.column(1).clone();
        let field = Arc::new(good.schema().field(1).clone());
        let item = arrow_array::StructArray::new(vec![field].into(), vec![vector], None);
        with_column(
            1,
            Field::new("e1", item.data_type().clone(), true),
            Arc::new(item),
        )
    };
    let other = tempfile::tempdir().unwrap();
    let error = create_table(other.path(), TableTypeValue::CopyOnWrite)
        .await
        .append([nested])
        .await
        .unwrap_err();
    assert!(
        matches!(&error, CoreError::Unsupported(msg) if msg.starts_with("VECTOR column 'e1' must be a top-level field")),
        "{error}"
    );
    assert_eq!(timeline_files(), before);
    assert_eq!(read_all(&table).await, [(1, vectors(Some(1)))].into());
}

/// A reader built from paths alone, as the C ABI and Python file-group readers build one,
/// decodes vectors held in a MOR table's Parquet log data blocks with both reader versions.
#[tokio::test]
async fn test_paths_only_reader_decodes_vectors_in_log_blocks() {
    use futures::TryStreamExt;
    use hudi_core::file_group::reader::FileGroupReader;
    let temp = tempfile::tempdir().unwrap();
    let expected = fixture::write_table(temp.path(), TableTypeValue::MergeOnRead).await;
    let base_uri = temp.path().to_str().unwrap();
    let table = Table::new(base_uri).await.unwrap();
    let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    assert!(slices.iter().any(|s| s.has_log_file()));
    for version in ["1", "2"] {
        let reader = FileGroupReader::new_with_options(
            base_uri,
            [(HudiReadConfig::FileGroupReaderVersion.as_ref(), version)],
        )
        .await
        .unwrap();
        let mut eager = Vec::new();
        let mut streamed = Vec::new();
        for slice in &slices {
            eager.push(
                reader
                    .read_file_slice(slice, &ReadOptions::new())
                    .await
                    .unwrap(),
            );
            let batches: Vec<RecordBatch> = reader
                .read_file_slice_stream(slice, &ReadOptions::new())
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            streamed.extend(batches);
        }
        for (read, batches) in [("eager", eager), ("stream", streamed)] {
            let batches: Vec<RecordBatch> =
                batches.into_iter().filter(|b| b.num_rows() > 0).collect();
            assert_eq!(rows_by_id(&batches), expected, "v{version} {read}");
        }
    }
}

/// A sliced `List` or `LargeList` keeps its own rows: the vectors come from the slice's
/// offsets, not from the start of the values buffer, also around a null vector and when
/// the column takes the table's vector type untagged.
#[tokio::test]
async fn test_sliced_list_input_writes_its_own_rows() {
    use arrow_array::{GenericListArray, Int32Array, OffsetSizeTrait};
    fn input<O: OffsetSizeTrait>(
        ids: [i32; 4],
        tagged: bool,
        slice: (usize, usize),
    ) -> RecordBatch {
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let list = GenericListArray::<O>::new(
            item,
            arrow_buffer::OffsetBuffer::from_lengths([4, 0, 4, 4]),
            Arc::new(Float32Array::from_iter_values((1..=12).map(|v| v as f32))),
            Some(vec![true, false, true, true].into()),
        );
        let mut vector = Field::new("v", list.data_type().clone(), true);
        if tagged {
            vector = vector.with_metadata(HashMap::from([(
                "hudi_type".to_string(),
                "VECTOR(4)".to_string(),
            )]));
        }
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                vector,
            ])),
            vec![Arc::new(Int32Array::from(ids.to_vec())), Arc::new(list)],
        )
        .unwrap();
        batch.slice(slice.0, slice.1)
    }
    let first = |start: f32| Some((0..4).map(|i| start + i as f32).collect::<Vec<_>>());
    for large in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let mut table = Table::create(temp.path().to_str().unwrap())
            .with_table_name("sliced")
            .with_record_key_fields(["id"])
            .create()
            .await
            .unwrap();
        // Rows 2..4: [5..8] and [9..12]; then rows 1..4 of another batch: null, [5..8], [9..12].
        let (tagged, untagged) = if large {
            (
                input::<i64>([1, 2, 3, 4], true, (2, 2)),
                input::<i64>([5, 6, 7, 8], false, (1, 3)),
            )
        } else {
            (
                input::<i32>([1, 2, 3, 4], true, (2, 2)),
                input::<i32>([5, 6, 7, 8], false, (1, 3)),
            )
        };
        let read = |root: std::path::PathBuf| async move {
            let table = Table::new(root.to_str().unwrap()).await.unwrap();
            let read = table.read(&ReadOptions::new()).await.unwrap();
            let batch = concat_batches(&read[0].schema(), &read).unwrap();
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<arrow_array::types::Int32Type>()
                .clone();
            let vectors = batch
                .column_by_name("v")
                .unwrap()
                .as_fixed_size_list()
                .clone();
            (0..batch.num_rows())
                .map(|row| {
                    let vector = (!vectors.is_null(row)).then(|| {
                        vectors
                            .value(row)
                            .as_primitive::<Float32Type>()
                            .values()
                            .to_vec()
                    });
                    (ids.value(row), vector)
                })
                .collect::<BTreeMap<i32, Option<Vec<f32>>>>()
        };
        table.append([tagged]).await.unwrap();
        let mut expected: BTreeMap<i32, Option<Vec<f32>>> =
            [(3, first(5.0)), (4, first(9.0))].into();
        assert_eq!(
            read(temp.path().to_path_buf()).await,
            expected,
            "large={large} tagged"
        );
        let mut table = Table::new(temp.path().to_str().unwrap()).await.unwrap();
        table.append([untagged]).await.unwrap();
        expected.extend([(6, None), (7, first(5.0)), (8, first(9.0))]);
        assert_eq!(
            read(temp.path().to_path_buf()).await,
            expected,
            "large={large} untagged"
        );
    }
}

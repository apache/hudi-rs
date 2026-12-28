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
//! Writes carrying list columns, the shape embedding vectors arrive in, and map columns.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Int64Array, ListArray, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use hudi_core::config::read::HudiReadConfig;
use hudi_core::config::table::TableTypeValue;
use hudi_core::error::CoreError;
use hudi_core::table::{ReadOptions, Table};
use tempfile::tempdir;

fn embedding_values(rows: &[(&str, f32)]) -> Float32Array {
    Float32Array::from(
        rows.iter()
            .flat_map(|(_, v)| [*v, *v + 1.0])
            .collect::<Vec<_>>(),
    )
}

/// `id`, `embedding: list<item: float32>`, `v`, with the item field named the way
/// PyArrow names it.
fn list_batch(rows: &[(&str, f32)], version: i64) -> RecordBatch {
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let offsets = arrow::buffer::OffsetBuffer::from_lengths(rows.iter().map(|_| 2));
    let embedding = ListArray::new(
        item.clone(),
        offsets,
        Arc::new(embedding_values(rows)),
        None,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("embedding", DataType::List(item), true),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(embedding) as ArrayRef,
            Arc::new(Int64Array::from(vec![version; rows.len()])),
        ],
    )
    .unwrap()
}

/// The same rows with `embedding: fixed_size_list<item: float32>[2]`.
fn fixed_batch(rows: &[(&str, f32)], version: i64) -> RecordBatch {
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let embedding =
        FixedSizeListArray::new(item.clone(), 2, Arc::new(embedding_values(rows)), None);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("embedding", DataType::FixedSizeList(item, 2), true),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(embedding) as ArrayRef,
            Arc::new(Int64Array::from(vec![version; rows.len()])),
        ],
    )
    .unwrap()
}

/// `(id, first embedding value)` for every row, sorted by id.
///
/// Read with both file group readers: version 1 takes each file's schema as it
/// is, so it combines the files only when they all name the list item alike.
async fn read_embeddings(table: &Table) -> Vec<(String, f32)> {
    let v1 = read_embeddings_with(table, "1").await;
    assert_eq!(v1, read_embeddings_with(table, "2").await);
    v1
}

async fn read_embeddings_with(table: &Table, reader_version: &str) -> Vec<(String, f32)> {
    let options = ReadOptions::new().with_hudi_option(
        HudiReadConfig::FileGroupReaderVersion.as_ref(),
        reader_version,
    );
    let batches = table.read(&options).await.unwrap();
    for batch in &batches {
        assert_eq!(
            batch.schema(),
            batches[0].schema(),
            "reader version {reader_version}"
        );
    }
    let mut rows = Vec::new();
    for batch in &batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let embeddings = batch
            .column_by_name("embedding")
            .unwrap()
            .as_any()
            .downcast_ref::<ListArray>()
            .expect("embedding reads back as a variable-size list");
        for i in 0..batch.num_rows() {
            let values = embeddings.value(i);
            let first = values
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(0);
            rows.push((ids.value(i).to_string(), first));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

#[tokio::test]
async fn test_upsert_accepts_list_column_whose_item_name_differs_from_table_schema() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("chunks")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["v"])
        .create()
        .await
        .unwrap();
    table
        .append([list_batch(&[("a", 1.0), ("b", 2.0)], 1)])
        .await
        .unwrap();
    // The table schema now comes from Avro and names the item `element`; the
    // incoming batch still names it `item`.
    let result = table
        .upsert([list_batch(&[("b", 20.0), ("c", 3.0)], 2)])
        .await
        .unwrap();
    assert_eq!((result.num_updates, result.num_inserts), (1, 1));
    assert_eq!(
        read_embeddings(&table).await,
        vec![("a".into(), 1.0), ("b".into(), 20.0), ("c".into(), 3.0)]
    );

    let result = table.delete("id = 'a'").await.unwrap();
    assert_eq!(result.num_deletes, 1);
    assert_eq!(
        read_embeddings(&table).await,
        vec![("b".into(), 20.0), ("c".into(), 3.0)]
    );
}

#[tokio::test]
async fn test_fixed_size_list_column_is_written_as_list() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("chunks")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["v"])
        .create()
        .await
        .unwrap();
    table
        .append([fixed_batch(&[("a", 1.0), ("b", 2.0)], 1)])
        .await
        .unwrap();
    let schema = table.get_schema().await.unwrap();
    assert!(matches!(
        schema.field_with_name("embedding").unwrap().data_type(),
        DataType::List(_)
    ));
    let result = table
        .upsert([fixed_batch(&[("b", 20.0)], 2)])
        .await
        .unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(
        read_embeddings(&table).await,
        vec![("a".into(), 1.0), ("b".into(), 20.0)]
    );
}

async fn new_table(dir: &tempfile::TempDir, table_type: TableTypeValue) -> Table {
    Table::create(dir.path().to_str().unwrap())
        .with_table_name("chunks")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["v"])
        .create()
        .await
        .unwrap()
}

#[tokio::test]
async fn test_update_and_multi_batch_upsert_accept_list_item_name_mismatch() {
    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::CopyOnWrite).await;
    table
        .append([list_batch(&[("a", 1.0), ("b", 2.0)], 1)])
        .await
        .unwrap();
    // Two batches in one write, both named `item` against a table that says `element`.
    let result = table
        .upsert([list_batch(&[("a", 10.0)], 2), fixed_batch(&[("c", 3.0)], 2)])
        .await
        .unwrap();
    assert_eq!((result.num_updates, result.num_inserts), (1, 1));
    // SET on the list column itself through a one-row batch named `item`.
    let set = list_batch(&[("ignored", 7.0)], 3).project(&[1]).unwrap();
    let result = table.update("id = 'b'", set).await.unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(
        read_embeddings(&table).await,
        vec![("a".into(), 10.0), ("b".into(), 7.0), ("c".into(), 3.0)]
    );
}

#[tokio::test]
async fn test_merge_on_read_upsert_accepts_list_column() {
    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::MergeOnRead).await;
    table
        .append([list_batch(&[("a", 1.0), ("b", 2.0)], 1)])
        .await
        .unwrap();
    let result = table
        .upsert([fixed_batch(&[("b", 20.0), ("c", 3.0)], 2)])
        .await
        .unwrap();
    assert_eq!((result.num_updates, result.num_inserts), (1, 1));
    assert_eq!(
        read_embeddings(&table).await,
        vec![("a".into(), 1.0), ("b".into(), 20.0), ("c".into(), 3.0)]
    );
}

#[tokio::test]
async fn test_nested_fixed_size_list_is_widened_and_struct_child_names_stay_strict() {
    use arrow::array::StructArray;
    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::CopyOnWrite).await;
    // `payload: struct<vec: fixed_size_list<float32>[2]>`
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let vec_field = Arc::new(Field::new(
        "vec",
        DataType::FixedSizeList(item.clone(), 2),
        true,
    ));
    let payload = StructArray::from(vec![(
        vec_field.clone(),
        Arc::new(FixedSizeListArray::new(
            item,
            2,
            Arc::new(Float32Array::from(vec![1.0, 2.0])),
            None,
        )) as ArrayRef,
    )]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("payload", DataType::Struct(vec![vec_field].into()), true),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(payload) as ArrayRef,
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap();
    table.append([batch]).await.unwrap();
    let stored = table.get_schema().await.unwrap();
    let DataType::Struct(children) = stored.field_with_name("payload").unwrap().data_type() else {
        panic!("payload must stay a struct");
    };
    assert!(matches!(children[0].data_type(), DataType::List(_)));

    // Same shape but a differently named struct child: not the same column.
    let other = Arc::new(Field::new(
        "other",
        DataType::List(Arc::new(Field::new("item", DataType::Float32, true))),
        true,
    ));
    let payload = StructArray::from(vec![(
        other.clone(),
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", DataType::Float32, true)),
            arrow::buffer::OffsetBuffer::from_lengths([2]),
            Arc::new(Float32Array::from(vec![3.0, 4.0])),
            None,
        )) as ArrayRef,
    )]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("payload", DataType::Struct(vec![other].into()), true),
        Field::new("v", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(payload) as ArrayRef,
            Arc::new(Int64Array::from(vec![2])),
        ],
    )
    .unwrap();
    let err = table.upsert([batch]).await.unwrap_err();
    assert!(
        matches!(&err, CoreError::Schema(msg) if msg.contains("does not match")),
        "{err}"
    );
}

#[tokio::test]
async fn test_stale_handle_and_overwrite_accept_list_item_name_mismatch() {
    let dir = tempdir().unwrap();
    let mut stale = new_table(&dir, TableTypeValue::CopyOnWrite).await;
    // Another handle writes first, so `stale` has not seen any commit.
    let mut fresh = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    fresh
        .append([list_batch(&[("a", 1.0), ("b", 2.0)], 1)])
        .await
        .unwrap();
    let result = stale.upsert([list_batch(&[("b", 20.0)], 2)]).await.unwrap();
    assert_eq!(result.num_updates, 1);
    stale
        .overwrite([fixed_batch(&[("c", 3.0)], 3)])
        .await
        .unwrap();
    assert_eq!(read_embeddings(&stale).await, vec![("c".into(), 3.0)]);
}

#[tokio::test]
async fn test_merge_on_read_update_sets_list_column() {
    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::MergeOnRead).await;
    table
        .append([list_batch(&[("a", 1.0), ("b", 2.0)], 1)])
        .await
        .unwrap();
    let set = fixed_batch(&[("ignored", 7.0)], 2).project(&[1]).unwrap();
    let result = table.update("id = 'a'", set).await.unwrap();
    assert_eq!(result.num_updates, 1);
    assert_eq!(
        read_embeddings(&table).await,
        vec![("a".into(), 7.0), ("b".into(), 2.0)]
    );
}

#[tokio::test]
async fn test_appends_keep_one_list_item_name_across_files() {
    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::CopyOnWrite).await;
    table.append([list_batch(&[("a", 1.0)], 1)]).await.unwrap();
    table.append([list_batch(&[("b", 2.0)], 1)]).await.unwrap();
    assert_eq!(
        read_embeddings(&table).await,
        vec![("a".into(), 1.0), ("b".into(), 2.0)]
    );
}

/// `batch` with a `part` column holding `part` on every row.
fn with_part(batch: RecordBatch, part: &str) -> RecordBatch {
    let mut fields = batch.schema().fields().to_vec();
    fields.push(Arc::new(Field::new("part", DataType::Utf8, false)));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(StringArray::from(vec![part; batch.num_rows()])));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[tokio::test]
async fn test_dynamic_partition_overwrite_accepts_list_columns() {
    let dir = tempdir().unwrap();
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("chunks")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["v"])
        .with_partition_fields(["part"])
        .create()
        .await
        .unwrap();
    table
        .append([
            with_part(list_batch(&[("a", 1.0)], 1), "p1"),
            with_part(list_batch(&[("b", 2.0)], 1), "p2"),
        ])
        .await
        .unwrap();
    table
        .dynamic_partition_overwrite([with_part(fixed_batch(&[("c", 3.0)], 2), "p2")])
        .await
        .unwrap();
    assert_eq!(
        read_embeddings(&table).await,
        vec![("a".into(), 1.0), ("c".into(), 3.0)]
    );
}

/// `id`, `payload: struct<vec: list<item: float32>>` (or a fixed-size list of
/// 2 when `fixed`), `v`.
fn payload_batch(rows: &[(&str, f32)], version: i64, fixed: bool) -> RecordBatch {
    use arrow::array::StructArray;
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let values = Arc::new(embedding_values(rows));
    let (vec_type, vec): (DataType, ArrayRef) = if fixed {
        (
            DataType::FixedSizeList(item.clone(), 2),
            Arc::new(FixedSizeListArray::new(item, 2, values, None)),
        )
    } else {
        let offsets = arrow::buffer::OffsetBuffer::from_lengths(rows.iter().map(|_| 2));
        (
            DataType::List(item.clone()),
            Arc::new(ListArray::new(item, offsets, values, None)),
        )
    };
    let vec_field = Arc::new(Field::new("vec", vec_type, true));
    let payload = StructArray::from(vec![(vec_field.clone(), vec)]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("payload", DataType::Struct(vec![vec_field].into()), true),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(payload) as ArrayRef,
            Arc::new(Int64Array::from(vec![version; rows.len()])),
        ],
    )
    .unwrap()
}

/// `(id, first payload.vec value)` for every row, sorted by id, read with both
/// file group readers.
async fn read_payload_vecs(table: &Table) -> Vec<(String, f32)> {
    let mut by_version = Vec::new();
    for reader_version in ["1", "2"] {
        let options = ReadOptions::new().with_hudi_option(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            reader_version,
        );
        let mut rows = Vec::new();
        for batch in table.read(&options).await.unwrap() {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .clone();
            let payload = batch
                .column_by_name("payload")
                .unwrap()
                .as_any()
                .downcast_ref::<arrow::array::StructArray>()
                .unwrap()
                .clone();
            let vecs = payload
                .column_by_name("vec")
                .unwrap()
                .as_any()
                .downcast_ref::<ListArray>()
                .expect("payload.vec reads back as a variable-size list")
                .clone();
            for i in 0..batch.num_rows() {
                let values = vecs.value(i);
                let first = values
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap()
                    .value(0);
                rows.push((ids.value(i).to_string(), first));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        by_version.push(rows);
    }
    assert_eq!(by_version[0], by_version[1]);
    by_version.remove(0)
}

#[tokio::test]
async fn test_upsert_and_update_struct_containing_list() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let mut table = new_table(&dir, table_type).await;
        table
            .append([payload_batch(&[("a", 1.0), ("b", 2.0)], 1, false)])
            .await
            .unwrap();
        let result = table
            .upsert([payload_batch(&[("b", 20.0), ("c", 3.0)], 2, true)])
            .await
            .unwrap();
        assert_eq!((result.num_updates, result.num_inserts), (1, 1));
        let set = payload_batch(&[("ignored", 7.0)], 3, false)
            .project(&[1])
            .unwrap();
        let result = table.update("id = 'a'", set).await.unwrap();
        assert_eq!(result.num_updates, 1);
        assert_eq!(
            read_payload_vecs(&table).await,
            vec![("a".into(), 7.0), ("b".into(), 20.0), ("c".into(), 3.0)]
        );
    }
}

type MapRow = (
    &'static str,
    Option<Vec<(&'static str, Option<&'static str>)>>,
);
type ReadMapRow = (String, Option<Vec<(String, Option<String>)>>);

/// `id`, `attrs: map<utf8, utf8>`, `v`, in the shape arrow-rs's `MapBuilder`
/// produces: `entries` struct with non-null `keys` and nullable `values`.
fn map_batch(rows: &[MapRow], version: i64) -> RecordBatch {
    use arrow::array::{MapBuilder, StringBuilder};
    let mut attrs = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for (_, entries) in rows {
        let Some(entries) = entries else {
            attrs.append(false).unwrap();
            continue;
        };
        for (k, v) in entries {
            attrs.keys().append_value(k);
            attrs.values().append_option(*v);
        }
        attrs.append(true).unwrap();
    }
    let attrs = attrs.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("attrs", attrs.data_type().clone(), true),
        Field::new("v", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
            )),
            Arc::new(attrs) as ArrayRef,
            Arc::new(Int64Array::from(vec![version; rows.len()])),
        ],
    )
    .unwrap()
}

fn expected_maps(rows: &[MapRow]) -> Vec<ReadMapRow> {
    let mut expected: Vec<ReadMapRow> = rows
        .iter()
        .map(|(id, entries)| {
            let entries = entries.as_ref().map(|entries| {
                entries
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.map(str::to_string)))
                    .collect()
            });
            (id.to_string(), entries)
        })
        .collect();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    expected
}

/// Every row's `attrs` entries, sorted by id, read with both file group readers.
async fn read_maps(table: &Table) -> Vec<ReadMapRow> {
    use arrow::array::MapArray;
    let mut by_version = Vec::new();
    for reader_version in ["1", "2"] {
        let options = ReadOptions::new().with_hudi_option(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            reader_version,
        );
        let mut rows = Vec::new();
        for batch in table.read(&options).await.unwrap() {
            let ids = batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let attrs = batch
                .column_by_name("attrs")
                .unwrap()
                .as_any()
                .downcast_ref::<MapArray>()
                .expect("attrs reads back as a map");
            for i in 0..batch.num_rows() {
                let entries = attrs.is_valid(i).then(|| {
                    let entry = attrs.value(i);
                    let keys = entry.column(0).as_any().downcast_ref::<StringArray>();
                    let values = entry.column(1).as_any().downcast_ref::<StringArray>();
                    let (keys, values) = (keys.unwrap(), values.unwrap());
                    (0..entry.len())
                        .map(|j| {
                            let value = values.is_valid(j).then(|| values.value(j).to_string());
                            (keys.value(j).to_string(), value)
                        })
                        .collect()
                });
                rows.push((ids.value(i).to_string(), entries));
            }
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        by_version.push(rows);
    }
    assert_eq!(by_version[0], by_version[1]);
    by_version.remove(0)
}

/// Each base file stores `attrs` the way Spark's `HoodieRowParquetWriteSupport` does:
/// an optional MAP group over a repeated `key_value` of required `key`, optional `value`.
fn assert_parquet_map_layout(dir: &std::path::Path) {
    use parquet::basic::{LogicalType, Repetition};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    let mut files = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|ext| ext != "parquet") {
            continue;
        }
        files += 1;
        let reader = SerializedFileReader::new(std::fs::File::open(&path).unwrap()).unwrap();
        let root = reader.metadata().file_metadata().schema();
        let attrs = root
            .get_fields()
            .iter()
            .find(|f| f.name() == "attrs")
            .unwrap();
        let info = attrs.get_basic_info();
        assert_eq!(info.logical_type_ref(), Some(&LogicalType::Map));
        assert_eq!(info.repetition(), Repetition::OPTIONAL);
        let [key_value] = attrs.get_fields() else {
            panic!("attrs must have one repeated child");
        };
        assert_eq!(key_value.name(), "key_value");
        assert_eq!(
            key_value.get_basic_info().repetition(),
            Repetition::REPEATED
        );
        let shape: Vec<_> = key_value
            .get_fields()
            .iter()
            .map(|f| (f.name().to_string(), f.get_basic_info().repetition()))
            .collect();
        assert_eq!(
            shape,
            [
                ("key".to_string(), Repetition::REQUIRED),
                ("value".to_string(), Repetition::OPTIONAL)
            ]
        );
    }
    assert!(files > 0);
}

/// A null map, an empty map, and maps of one and of three entries.
fn first_maps() -> Vec<MapRow> {
    vec![
        ("a", None),
        ("b", Some(vec![])),
        ("c", Some(vec![("k1", Some("v1"))])),
        (
            "d",
            Some(vec![("k1", Some("x")), ("k2", None), ("k3", Some("z"))]),
        ),
    ]
}

#[tokio::test]
async fn test_append_map_column_and_append_again_from_a_new_handle() {
    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::CopyOnWrite).await;
    let first = first_maps();
    table.append([map_batch(&first, 1)]).await.unwrap();
    assert_eq!(read_maps(&table).await, expected_maps(&first));
    let stored = table.get_schema().await.unwrap();
    let DataType::Map(entries, false) = stored.field_with_name("attrs").unwrap().data_type() else {
        panic!("attrs must be an unsorted map");
    };
    let DataType::Struct(kv) = entries.data_type() else {
        panic!("map entries must be a struct");
    };
    let kv: Vec<_> = kv
        .iter()
        .map(|f| (f.data_type().clone(), f.is_nullable()))
        .collect();
    assert_eq!(kv, [(DataType::Utf8, false), (DataType::Utf8, true)]);
    let avro: serde_json::Value =
        serde_json::from_str(&table.get_schema_in_avro_str().await.unwrap()).unwrap();
    let attrs = avro["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == "attrs")
        .unwrap();
    assert_eq!(
        attrs["type"],
        serde_json::json!(["null", {"type": "map", "values": ["null", {"type": "string", "avro.java.string": "String"}]}])
    );
    assert_parquet_map_layout(dir.path());

    let second: Vec<MapRow> = vec![("e", Some(vec![("k9", Some("v9"))])), ("f", None)];
    let mut reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    reopened.append([map_batch(&second, 2)]).await.unwrap();
    let all: Vec<MapRow> = first.into_iter().chain(second).collect();
    assert_eq!(read_maps(&reopened).await, expected_maps(&all));
    assert_parquet_map_layout(dir.path());
}

/// `id`, `counts: map<utf8, int64>` whose values are required, and `v`.
fn required_value_map_batch(rows: &[(&str, &[(&str, i64)])], version: i64) -> RecordBatch {
    use arrow::array::{Int64Builder, MapBuilder, StringBuilder};
    let mut counts = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new())
        .with_values_field(Field::new("values", DataType::Int64, false));
    for (_, entries) in rows {
        for (k, v) in *entries {
            counts.keys().append_value(k);
            counts.values().append_value(*v);
        }
        counts.append(true).unwrap();
    }
    let counts = counts.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("counts", counts.data_type().clone(), true),
        Field::new("v", DataType::Int64, false),
    ]));
    let ids: Vec<_> = rows.iter().map(|(id, _)| *id).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ids)),
            Arc::new(counts) as ArrayRef,
            Arc::new(Int64Array::from(vec![version; rows.len()])),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn test_append_keeps_required_map_values_required() {
    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::CopyOnWrite).await;
    table
        .append([required_value_map_batch(&[("a", &[("k", 1)])], 1)])
        .await
        .unwrap();
    let avro: serde_json::Value =
        serde_json::from_str(&table.get_schema_in_avro_str().await.unwrap()).unwrap();
    let counts = avro["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["name"] == "counts")
        .unwrap();
    assert_eq!(
        counts["type"],
        serde_json::json!(["null", {"type": "map", "values": "long"}])
    );
    let stored = table.get_schema().await.unwrap();
    let DataType::Map(entries, false) = stored.field_with_name("counts").unwrap().data_type()
    else {
        panic!("counts must be an unsorted map");
    };
    let DataType::Struct(kv) = entries.data_type() else {
        panic!("map entries must be a struct");
    };
    assert_eq!(kv[1].data_type(), &DataType::Int64);
    assert!(!kv[1].is_nullable(), "a required map value stays required");

    // The same input schema still matches the table it created.
    let mut reopened = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    reopened
        .append([required_value_map_batch(&[("b", &[("k", 2), ("j", 3)])], 2)])
        .await
        .unwrap();
    let rows: usize = reopened
        .read(&ReadOptions::new())
        .await
        .unwrap()
        .iter()
        .map(RecordBatch::num_rows)
        .sum();
    assert_eq!(rows, 2);
}

#[tokio::test]
async fn test_upsert_and_update_map_column() {
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let mor = matches!(table_type, TableTypeValue::MergeOnRead);
        let dir = tempdir().unwrap();
        let mut table = new_table(&dir, table_type).await;
        let first = first_maps();
        table.append([map_batch(&first, 1)]).await.unwrap();
        let changes: Vec<MapRow> = vec![
            ("a", Some(vec![("k1", Some("now set"))])),
            ("d", None),
            ("g", Some(vec![("k2", None)])),
        ];
        let result = table.upsert([map_batch(&changes, 2)]).await.unwrap();
        assert_eq!((result.num_updates, result.num_inserts), (2, 1));
        let set: Vec<MapRow> = vec![("ignored", Some(vec![("k5", Some("v5")), ("k6", None)]))];
        let set = map_batch(&set, 3).project(&[1]).unwrap();
        let result = table.update("id = 'b'", set).await.unwrap();
        assert_eq!(result.num_updates, 1);
        let all = vec![
            changes[0].clone(),
            ("b", Some(vec![("k5", Some("v5")), ("k6", None)])),
            first[2].clone(),
            changes[1].clone(),
            changes[2].clone(),
        ];
        assert_eq!(read_maps(&table).await, expected_maps(&all));
        let logs = std::fs::read_dir(dir.path())
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .contains(".log.")
            })
            .count();
        assert_eq!(logs > 0, mor, "MOR updates go to log blocks");
        if mor {
            // Java's compaction trigger, met by any delta commit.
            let mut table = Table::new_with_options(
                dir.path().to_str().unwrap(),
                [("hoodie.compact.inline.max.delta.commits", "1")],
            )
            .await
            .unwrap();
            let result = table.compact().await.unwrap();
            assert!(result.num_log_files > 0);
            assert_eq!(read_maps(&table).await, expected_maps(&all));
        }
    }
}

/// `map<utf8, struct<x: int64>>` in the arrow-rs `entries`/`keys`/`values` shape.
fn struct_map() -> DataType {
    let value = Field::new(
        "values",
        DataType::Struct(vec![Field::new("x", DataType::Int64, true)].into()),
        true,
    );
    let entries = Field::new(
        "entries",
        DataType::Struct(vec![Field::new("keys", DataType::Utf8, false), value].into()),
        false,
    );
    DataType::Map(Arc::new(entries), false)
}

/// Every column of every row rendered by Arrow's display, keyed by id.
fn rendered_rows(batches: &[RecordBatch], columns: &[&str]) -> Vec<(String, Vec<String>)> {
    use arrow::util::display::{ArrayFormatter, FormatOptions};
    let options = FormatOptions::default();
    let mut rows = Vec::new();
    for batch in batches {
        let ids = ArrayFormatter::try_new(batch.column_by_name("id").unwrap(), &options).unwrap();
        let formatters: Vec<_> = columns
            .iter()
            .map(|name| ArrayFormatter::try_new(batch.column_by_name(name).unwrap(), &options))
            .collect::<Result<_, _>>()
            .unwrap();
        for i in 0..batch.num_rows() {
            let values = formatters.iter().map(|f| f.value(i).to_string()).collect();
            rows.push((ids.value(i).to_string(), values));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

#[tokio::test]
async fn test_append_struct_valued_maps_at_every_depth() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("a", struct_map(), true),
        Field::new("b", struct_map(), true),
        Field::new(
            "s",
            DataType::Struct(vec![Field::new("m", struct_map(), true)].into()),
            true,
        ),
        Field::new(
            "l",
            DataType::List(Arc::new(Field::new("item", struct_map(), true))),
            true,
        ),
        Field::new("v", DataType::Int64, false),
    ]));
    let json = r#"
{"id":"r1","a":{"k1":{"x":1},"k2":null},"b":{},"s":{"m":{"k3":{"x":3}}},"l":[{"k4":{"x":4}},null,{}],"v":1}
{"id":"r2","a":null,"b":{"k5":{"x":null}},"s":null,"l":null,"v":1}
{"id":"r3","a":{"k6":{"x":6}},"b":{"k7":{"x":7},"k8":{"x":8}},"s":{"m":null},"l":[],"v":1}
"#;
    let input: Vec<RecordBatch> = arrow::json::ReaderBuilder::new(schema)
        .build(std::io::Cursor::new(json))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let columns = ["a", "b", "s", "l"];
    let expected = rendered_rows(&input, &columns);
    assert_eq!(expected.len(), 3);
    assert_eq!(expected[0].1[0], "{k1: {x: 1}, k2: }");

    let dir = tempdir().unwrap();
    let mut table = new_table(&dir, TableTypeValue::CopyOnWrite).await;
    table.append(input).await.unwrap();
    for reader_version in ["1", "2"] {
        let options = ReadOptions::new().with_hudi_option(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            reader_version,
        );
        let read = table.read(&options).await.unwrap();
        assert_eq!(
            rendered_rows(&read, &columns),
            expected,
            "reader {reader_version}"
        );
    }
}

/// An upsert into a Spark-written table whose `mapField` is `map<string, struct<...>>`,
/// carrying a map with Arrow's default field names, stores that map for its key and leaves
/// every other key's map as Spark wrote it.
#[tokio::test]
async fn test_upsert_into_spark_written_map_column() {
    use arrow::array::{Int32Array, MapArray, StructArray, UInt32Array};
    use arrow::compute::{concat_batches, take};
    use hudi_test::{SampleTable, TableFormat};
    async fn read_map_field(table: &Table) -> Vec<(String, Vec<String>)> {
        let mut by_version = Vec::new();
        for reader_version in ["1", "2"] {
            let options = ReadOptions::new().with_hudi_option(
                HudiReadConfig::FileGroupReaderVersion.as_ref(),
                reader_version,
            );
            let read = table.read(&options).await.unwrap();
            by_version.push(rendered_rows(&read, &["mapField"]));
        }
        assert_eq!(by_version[0], by_version[1]);
        by_version.remove(0)
    }

    let path = SampleTable::V8Nonpartitioned.path_fresh(TableFormat::Cow);
    let mut table = Table::new(&path).await.unwrap();
    let before = read_map_field(&table).await;
    let map_of = |rows: &[(String, Vec<String>)], id: &str| {
        rows.iter().find(|(key, _)| key == id).unwrap().1.clone()
    };
    let bob = "{key3: {map_field_value_struct_f1: 234.567, map_field_value_struct_f2: true}, \
               key4: {map_field_value_struct_f1: 567.89, map_field_value_struct_f2: false}}";
    assert_eq!(before.len(), 4);
    assert_eq!(map_of(&before, "2"), [bob]);
    assert_ne!(map_of(&before, "1"), [bob]);

    let read = table.read(&ReadOptions::new()).await.unwrap();
    let read = concat_batches(&read[0].schema(), &read).unwrap();
    let ids = read
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let row = |id| ids.iter().position(|v| v == Some(id)).unwrap() as u32;
    let (target, source) = (
        UInt32Array::from(vec![row(1)]),
        UInt32Array::from(vec![row(2)]),
    );
    let (mut fields, mut columns) = (Vec::new(), Vec::new());
    for (field, column) in read.schema().fields().iter().zip(read.columns()) {
        if field.name().starts_with("_hoodie_") {
            continue;
        }
        let column = match field.name().as_str() {
            "mapField" => {
                let map = take(column, &source, None).unwrap();
                let (_, offsets, entries, nulls, sorted) = map
                    .as_any()
                    .downcast_ref::<MapArray>()
                    .unwrap()
                    .clone()
                    .into_parts();
                let (kv, columns, entry_nulls) = entries.into_parts();
                let renamed: Vec<_> = kv
                    .iter()
                    .zip(["keys", "values"])
                    .map(|(f, name)| f.as_ref().clone().with_name(name))
                    .collect();
                let entries = StructArray::new(renamed.into(), columns, entry_nulls);
                let field = Field::new("entries", entries.data_type().clone(), false);
                Arc::new(MapArray::new(
                    Arc::new(field),
                    offsets,
                    entries,
                    nulls,
                    sorted,
                ))
            }
            "longField" => {
                let long = column.as_any().downcast_ref::<Int64Array>().unwrap();
                Arc::new(Int64Array::from(vec![long.value(row(1) as usize) + 1])) as ArrayRef
            }
            _ => take(column, &target, None).unwrap(),
        };
        fields.push(
            field
                .as_ref()
                .clone()
                .with_data_type(column.data_type().clone()),
        );
        columns.push(column);
    }
    let upsert = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    table.upsert([upsert]).await.unwrap();

    let mut expected = before.clone();
    expected[0].1 = vec![bob.to_string()];
    assert_eq!(expected[0].0, "1");
    let reloaded = Table::new(&path).await.unwrap();
    assert_eq!(read_map_field(&reloaded).await, expected);
}

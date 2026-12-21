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
//! Reads of Spark-written tables with BLOB columns.
//!
//! Each table has a top-level BLOB `payload` and a BLOB `attachment.thumb` inside a
//! struct, which Hudi's schema refers to by name. Out-of-line references point at
//! files under the table base path by relative path. The MOR tables leave an upsert
//! and a delete in log files: `blob_mor_avro` in Avro blocks, `blob_mor_parquet` in
//! Parquet blocks. The expected values are the writer's inputs in the fixture's
//! `generate.py`.

use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field};
use hudi_core::table::{ReadOptions, Table};
use hudi_test::blob::{WHOLE_FILE_BYTES, blob_table_path, container_bytes};

#[derive(Debug, PartialEq)]
enum Blob {
    Inline(Vec<u8>),
    OutOfLine(String, Option<i64>, Option<i64>, bool),
}

fn inline(data: &[u8]) -> Option<Blob> {
    Some(Blob::Inline(data.to_vec()))
}

fn ranged(offset: i64, length: i64) -> Option<Blob> {
    Some(Blob::OutOfLine(
        ".hoodie_blobs/container.bin".to_string(),
        Some(offset),
        Some(length),
        true,
    ))
}

fn whole() -> Option<Blob> {
    Some(Blob::OutOfLine(
        ".hoodie_blobs/whole.bin".to_string(),
        None,
        None,
        true,
    ))
}

fn assert_blob_field(field: &Field) {
    assert_eq!(
        field.metadata().get("hudi_type").map(String::as_str),
        Some("BLOB"),
        "{field:?}"
    );
    let DataType::Struct(children) = field.data_type() else {
        panic!("BLOB is not a struct: {field:?}");
    };
    let names: Vec<_> = children.iter().map(|c| c.name().as_str()).collect();
    assert_eq!(names, ["type", "data", "reference"]);
    assert_eq!(children[0].data_type(), &DataType::Utf8);
}

fn blobs(column: &StructArray) -> Vec<Option<Blob>> {
    let types = column.column(0).as_string::<i32>();
    let data = column.column(1).as_binary::<i32>();
    let reference = column.column(2).as_struct();
    let paths = reference.column(0).as_string::<i32>();
    let offsets = reference
        .column(1)
        .as_primitive::<arrow_array::types::Int64Type>();
    let lengths = reference
        .column(2)
        .as_primitive::<arrow_array::types::Int64Type>();
    let managed = reference.column(3).as_boolean();
    let opt = |array: &dyn Array, values: &arrow_array::Int64Array, i: usize| {
        (!array.is_null(i)).then(|| values.value(i))
    };
    (0..column.len())
        .map(|i| {
            if column.is_null(i) {
                return None;
            }
            Some(match types.value(i) {
                "INLINE" => Blob::Inline(data.value(i).to_vec()),
                "OUT_OF_LINE" => Blob::OutOfLine(
                    paths.value(i).to_string(),
                    opt(offsets, offsets, i),
                    opt(lengths, lengths, i),
                    managed.value(i),
                ),
                other => panic!("unexpected blob type {other}"),
            })
        })
        .collect()
}

async fn read_sorted_with(table: &Table, options: &ReadOptions) -> RecordBatch {
    let batches = table.read(options).await.unwrap();
    let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
    let ids = arrow::compute::sort_to_indices(batch.column(0), None, None).unwrap();
    let columns = batch
        .columns()
        .iter()
        .map(|c| arrow::compute::take(c, &ids, None).unwrap())
        .collect();
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

async fn read_sorted(table: &Table, columns: &[&str]) -> RecordBatch {
    let mut projection = vec!["id"];
    projection.extend_from_slice(columns);
    read_sorted_with(table, &ReadOptions::new().with_projection(projection)).await
}

fn ids(batch: &RecordBatch) -> Vec<String> {
    batch
        .column(0)
        .as_string::<i32>()
        .iter()
        .map(|id| id.unwrap().to_string())
        .collect()
}

fn thumbs(batch: &RecordBatch) -> Vec<Option<Blob>> {
    let attachment = batch.column_by_name("attachment").unwrap().as_struct();
    let thumb = attachment.column_by_name("thumb").unwrap().as_struct();
    blobs(thumb)
        .into_iter()
        .enumerate()
        .map(|(i, blob)| if attachment.is_null(i) { None } else { blob })
        .collect()
}

fn expected_cow() -> (Vec<&'static str>, Vec<Option<Blob>>, Vec<Option<Blob>>) {
    (
        vec!["k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8"],
        vec![
            inline(b"hello"),
            inline(b""),
            ranged(0, 10),
            ranged(10, 20),
            whole(),
            None,
            ranged(0, 10),
            ranged(1000, 3000),
        ],
        vec![
            inline(b"t1"),
            None,
            ranged(100, 5),
            None,
            inline(b"t5"),
            None,
            None,
            None,
        ],
    )
}

fn expected_mor() -> (Vec<&'static str>, Vec<Option<Blob>>, Vec<Option<Blob>>) {
    (
        vec!["k1", "k2", "k3", "k4", "k5", "k7", "k8", "k9"],
        vec![
            ranged(200, 7),
            inline(b""),
            inline(b"now inline"),
            ranged(10, 20),
            whole(),
            ranged(0, 10),
            ranged(1000, 3000),
            inline(b"new row"),
        ],
        vec![
            ranged(300, 3),
            None,
            inline(b"t3"),
            None,
            inline(b"t5"),
            None,
            None,
            None,
        ],
    )
}

#[tokio::test]
async fn test_spark_blob_tables_read_tagged_blob_columns() {
    for (name, expected) in [
        ("blob_cow", expected_cow()),
        ("blob_mor_avro", expected_mor()),
        ("blob_mor_parquet", expected_mor()),
    ] {
        let table = Table::new(blob_table_path(name).to_str().unwrap())
            .await
            .unwrap();
        let schema = table.get_schema().await.unwrap();
        assert_blob_field(schema.field_with_name("payload").unwrap());
        let DataType::Struct(attachment) =
            schema.field_with_name("attachment").unwrap().data_type()
        else {
            panic!("attachment is not a struct");
        };
        assert_blob_field(attachment.find("thumb").unwrap().1);

        let batch = read_sorted(&table, &["payload", "attachment"]).await;
        assert_blob_field(batch.schema().field_with_name("payload").unwrap());
        let DataType::Struct(read_attachment) = batch
            .schema()
            .field_with_name("attachment")
            .unwrap()
            .data_type()
            .clone()
        else {
            panic!("attachment is not a struct");
        };
        assert_blob_field(read_attachment.find("thumb").unwrap().1);
        assert_eq!(ids(&batch), expected.0, "{name} ids");
        assert_eq!(
            blobs(batch.column_by_name("payload").unwrap().as_struct()),
            expected.1,
            "{name} payload"
        );
        assert_eq!(thumbs(&batch), expected.2, "{name} attachment.thumb");
    }
}

#[tokio::test]
async fn test_spark_blob_tables_read_blob_bytes() {
    let whole = Some(WHOLE_FILE_BYTES.to_vec());
    let range = |offset, length| Some(container_bytes(offset, length));
    for (name, expected) in [
        (
            "blob_cow",
            vec![
                Some(b"hello".to_vec()),
                Some(vec![]),
                range(0, 10),
                range(10, 20),
                whole.clone(),
                None,
                range(0, 10),
                range(1000, 3000),
            ],
        ),
        (
            "blob_mor_avro",
            vec![
                range(200, 7),
                Some(vec![]),
                Some(b"now inline".to_vec()),
                range(10, 20),
                whole.clone(),
                range(0, 10),
                range(1000, 3000),
                Some(b"new row".to_vec()),
            ],
        ),
        (
            "blob_mor_parquet",
            vec![
                range(200, 7),
                Some(vec![]),
                Some(b"now inline".to_vec()),
                range(10, 20),
                whole.clone(),
                range(0, 10),
                range(1000, 3000),
                Some(b"new row".to_vec()),
            ],
        ),
    ] {
        let table = Table::new(blob_table_path(name).to_str().unwrap())
            .await
            .unwrap();
        let batch = read_sorted(&table, &["payload"]).await;
        let bytes = table
            .read_blob(batch.column_by_name("payload").unwrap())
            .await
            .unwrap();
        let actual: Vec<_> = bytes.iter().map(|b| b.map(<[u8]>::to_vec)).collect();
        assert_eq!(actual, expected, "{name}");
    }
}

/// A read of only in-line and null blobs returns their bytes in the buffer the read
/// decoded them into, not in a copy.
#[tokio::test]
async fn test_read_blob_of_inline_rows_shares_the_read_buffer() {
    let table = Table::new(blob_table_path("blob_cow").to_str().unwrap())
        .await
        .unwrap();
    let options = ReadOptions::new()
        .with_filters([("id", "IN", "k1,k2,k6")])
        .unwrap()
        .with_projection(["id", "payload"]);
    let batches = table.read(&options).await.unwrap();
    assert_eq!(batches.len(), 1);
    let payload = batches[0].column_by_name("payload").unwrap();
    let bytes = table.read_blob(payload).await.unwrap();
    let data = payload
        .as_struct()
        .column_by_name("data")
        .unwrap()
        .to_data();
    assert_eq!(bytes.values().as_ptr(), data.buffers()[1].as_ptr());
    let mut actual: Vec<_> = ids(&batches[0])
        .into_iter()
        .zip(bytes.iter().map(|b| b.map(<[u8]>::to_vec)))
        .collect();
    actual.sort();
    assert_eq!(
        actual,
        vec![
            ("k1".to_string(), Some(b"hello".to_vec())),
            ("k2".to_string(), Some(vec![])),
            ("k6".to_string(), None),
        ]
    );
}

/// A sliced column, and a null row whose `data` is set, read the same way: the
/// slice's rows from the shared buffer, and the null row as null.
#[tokio::test]
async fn test_read_blob_of_inline_rows_honours_offset_and_struct_nulls() {
    use arrow_array::{BinaryArray, StringArray};
    let table = Table::new(blob_table_path("blob_cow").to_str().unwrap())
        .await
        .unwrap();
    let options = ReadOptions::new()
        .with_filters([("id", "IN", "k1,k2,k6")])
        .unwrap()
        .with_projection(["id", "payload"]);
    let batch = read_sorted_with(&table, &options).await;
    let payload = batch.column_by_name("payload").unwrap().slice(1, 2);
    let bytes = table.read_blob(&payload).await.unwrap();
    let data = payload
        .as_struct()
        .column_by_name("data")
        .unwrap()
        .to_data();
    assert_eq!(bytes.values().as_ptr(), data.buffers()[1].as_ptr());
    let actual: Vec<_> = bytes.iter().map(|b| b.map(<[u8]>::to_vec)).collect();
    assert_eq!(actual, vec![Some(vec![]), None]);

    let blob = payload.as_struct();
    let column = StructArray::new(
        blob.fields().clone(),
        vec![
            Arc::new(StringArray::from(vec!["INLINE", "INLINE"])),
            Arc::new(BinaryArray::from(vec![b"x".as_ref(), b"y".as_ref()])),
            arrow_array::new_null_array(blob.column(2).data_type(), 2),
        ],
        Some(vec![true, false].into()),
    );
    let bytes = table.read_blob(&column).await.unwrap();
    let data = column.column(1).to_data();
    assert_eq!(bytes.values().as_ptr(), data.buffers()[1].as_ptr());
    let actual: Vec<_> = bytes.iter().map(|b| b.map(<[u8]>::to_vec)).collect();
    assert_eq!(actual, vec![Some(b"x".to_vec()), None]);
}

#[tokio::test]
async fn test_read_blob_of_nested_column() {
    let table = Table::new(blob_table_path("blob_mor_parquet").to_str().unwrap())
        .await
        .unwrap();
    let batch = read_sorted(&table, &["attachment"]).await;
    let attachment = batch.column_by_name("attachment").unwrap().as_struct();
    let bytes = table
        .read_blob(attachment.column_by_name("thumb").unwrap())
        .await
        .unwrap();
    let actual: Vec<_> = bytes.iter().map(|b| b.map(<[u8]>::to_vec)).collect();
    assert_eq!(
        actual,
        vec![
            Some(container_bytes(300, 3)),
            None,
            Some(b"t3".to_vec()),
            None,
            Some(b"t5".to_vec()),
            None,
            None,
            None,
        ]
    );
}

/// A BLOB column of `(type, data, (external_path, offset, length))` rows.
fn blob_column(rows: Vec<BlobRow>) -> StructArray {
    use arrow_array::builder::{BinaryBuilder, BooleanBuilder, Int64Builder, StringBuilder};
    let reference_fields = vec![
        Field::new("external_path", DataType::Utf8, true),
        Field::new("offset", DataType::Int64, true),
        Field::new("length", DataType::Int64, true),
        Field::new("managed", DataType::Boolean, true),
    ];
    let (mut types, mut data) = (StringBuilder::new(), BinaryBuilder::new());
    let (mut paths, mut offsets, mut lengths, mut managed) = (
        StringBuilder::new(),
        Int64Builder::new(),
        Int64Builder::new(),
        BooleanBuilder::new(),
    );
    let (mut nulls, mut reference_nulls) = (vec![], vec![]);
    for row in &rows {
        let (t, d, r) = row.unwrap_or((None, None, None));
        nulls.push(row.is_some());
        types.append_option(t);
        data.append_option(d);
        reference_nulls.push(r.is_some());
        let (p, o, l) = r.unwrap_or((None, None, None));
        paths.append_option(p);
        offsets.append_option(o);
        lengths.append_option(l);
        managed.append_value(false);
    }
    let reference = StructArray::new(
        reference_fields.into(),
        vec![
            std::sync::Arc::new(paths.finish()),
            std::sync::Arc::new(offsets.finish()),
            std::sync::Arc::new(lengths.finish()),
            std::sync::Arc::new(managed.finish()),
        ],
        Some(reference_nulls.into()),
    );
    StructArray::new(
        vec![
            Field::new("type", DataType::Utf8, true),
            Field::new("data", DataType::Binary, true),
            Field::new("reference", reference.data_type().clone(), true),
        ]
        .into(),
        vec![
            std::sync::Arc::new(types.finish()),
            std::sync::Arc::new(data.finish()),
            std::sync::Arc::new(reference),
        ],
        Some(nulls.into()),
    )
}

type RefRow<'a> = (Option<&'a str>, Option<i64>, Option<i64>);
/// A BLOB row as `(type, data, reference)`, or `None` for a null row.
type BlobRow<'a> = Option<(Option<&'a str>, Option<&'a [u8]>, Option<RefRow<'a>>)>;

#[tokio::test]
async fn test_read_blob_reads_absolute_paths_and_rejects_malformed_rows() {
    let table = Table::new(blob_table_path("blob_cow").to_str().unwrap())
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("outside.bin");
    std::fs::write(&file, b"0123456789").unwrap();
    let local = file.to_str().unwrap().to_string();
    let url = url::Url::from_file_path(&file).unwrap().to_string();

    let column = blob_column(vec![
        Some((
            Some("OUT_OF_LINE"),
            None,
            Some((Some(&local), Some(2), Some(3))),
        )),
        Some((Some("OUT_OF_LINE"), None, Some((Some(&url), None, None)))),
        Some((
            Some("OUT_OF_LINE"),
            None,
            Some((Some(&url), Some(0), Some(0))),
        )),
    ]);
    let bytes = table.read_blob(&column).await.unwrap();
    let actual: Vec<_> = bytes.iter().map(|b| b.map(<[u8]>::to_vec)).collect();
    assert_eq!(
        actual,
        vec![
            Some(b"234".to_vec()),
            Some(b"0123456789".to_vec()),
            Some(vec![])
        ]
    );

    let error = |rows| async {
        table
            .read_blob(&blob_column(rows))
            .await
            .unwrap_err()
            .to_string()
    };
    let cases: Vec<(Vec<BlobRow>, &str)> = vec![
        (
            vec![Some((Some("INLINE"), None, None))],
            "INLINE blob at row 0 has no data",
        ),
        (
            vec![Some((Some("OUT_OF_LINE"), None, None))],
            "Out-of-line blob at row 0 must set reference",
        ),
        (
            vec![Some((
                Some("OUT_OF_LINE"),
                None,
                Some((Some(""), None, None)),
            ))],
            "non-empty external_path at row 0",
        ),
        (
            vec![Some((
                Some("OUT_OF_LINE"),
                None,
                Some((Some(&url), Some(1), None)),
            ))],
            "must set both offset and length, or neither",
        ),
        (
            vec![Some((Some("inline"), Some(b"x".as_ref()), None))],
            "Unsupported blob storage_type at row 0: inline",
        ),
        (
            vec![Some((
                Some("OUT_OF_LINE"),
                None,
                Some((Some(&url), Some(8), Some(5))),
            ))],
            "extends past the end of",
        ),
        (
            vec![Some((
                Some("OUT_OF_LINE"),
                None,
                Some((Some("../escape.bin"), Some(0), Some(1))),
            ))],
            "outside the table base path",
        ),
    ];
    for (rows, expected) in cases {
        let message = error(rows).await;
        assert!(
            message.contains(expected),
            "{message} should contain {expected}"
        );
    }

    let not_blob = arrow_array::StringArray::from(vec!["x"]);
    let message = table.read_blob(&not_blob).await.unwrap_err().to_string();
    assert!(
        message.contains("read_blob expects a BLOB column"),
        "{message}"
    );
}

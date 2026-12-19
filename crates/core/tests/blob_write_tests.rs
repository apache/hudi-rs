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
//! Writes of BLOB columns: the commit schema carries Java Hudi's BLOB record, and
//! the column reads back tagged, with its bytes.

use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table};
use hudi_test::blob::{
    BlobValue as Blob, WHOLE_FILE_BYTES, blob_batch, container_bytes, tagged, write_blob_files,
};

/// The BLOB record of a commit schema Spark wrote with Java Hudi, for the
/// `blob_cow` fixture.
const JAVA_BLOB_RECORD: &str = r#"{"type":"record","name":"blob","namespace":"","fields":[{"name":"type","type":{"type":"enum","name":"blob_storage_type","symbols":["INLINE","OUT_OF_LINE"]}},{"name":"data","type":["null","bytes"],"default":null},{"name":"reference","type":["null",{"type":"record","name":"reference","fields":[{"name":"external_path","type":"string"},{"name":"offset","type":["null","long"]},{"name":"length","type":["null","long"]},{"name":"managed","type":"boolean"}]}],"default":null}],"logicalType":"blob"}"#;

async fn read_sorted(table: &Table) -> RecordBatch {
    let options = ReadOptions::new().with_projection(["id", "payload", "attachment"]);
    let batches = table.read(&options).await.unwrap();
    let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
    let order = arrow::compute::sort_to_indices(batch.column(0), None, None).unwrap();
    let columns = batch
        .columns()
        .iter()
        .map(|c| arrow::compute::take(c, &order, None).unwrap())
        .collect();
    RecordBatch::try_new(batch.schema(), columns).unwrap()
}

async fn blob_bytes(table: &Table, column: &dyn Array) -> Vec<Option<Vec<u8>>> {
    let bytes = table.read_blob(column).await.unwrap();
    bytes.iter().map(|b| b.map(<[u8]>::to_vec)).collect()
}

fn assert_tagged(field: &Field) {
    assert_eq!(
        field.metadata().get("hudi_type").map(String::as_str),
        Some("BLOB"),
        "{field:?}"
    );
}

#[tokio::test]
async fn test_written_blob_columns_read_back_with_their_bytes() {
    for kind in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let mut table = Table::create(uri)
            .with_table_name("blobs")
            .with_table_type(kind.clone())
            .with_record_key_fields(["id"])
            .with_ordering_fields(["ts"])
            .create()
            .await
            .unwrap();
        write_blob_files(dir.path());
        table
            .append([blob_batch(
                "",
                &["k1", "k2", "k3", "k4"],
                1,
                &[
                    Blob::Inline(b"a"),
                    Blob::Range(0, 10),
                    Blob::Whole,
                    Blob::Null,
                ],
                &[
                    Blob::Inline(b"t"),
                    Blob::Null,
                    Blob::Range(100, 3),
                    Blob::Null,
                ],
            )])
            .await
            .unwrap();
        let mut table = Table::new(uri).await.unwrap();
        table
            .upsert([blob_batch(
                "",
                &["k1", "k2", "k5"],
                2,
                &[Blob::Range(20, 5), Blob::Inline(b"b"), Blob::Inline(b"")],
                &[Blob::Null, Blob::Inline(b"u"), Blob::Null],
            )])
            .await
            .unwrap();

        let table = Table::new(uri).await.unwrap();
        let schema = table.get_schema_in_avro_str().await.unwrap();
        assert_eq!(
            schema.matches(JAVA_BLOB_RECORD).count(),
            1,
            "{kind:?}: {schema}"
        );
        assert!(schema.contains(r#"["null","blob"]"#), "{kind:?}: {schema}");

        let batch = read_sorted(&table).await;
        let payload = batch.column_by_name("payload").unwrap();
        assert_tagged(batch.schema().field_with_name("payload").unwrap());
        assert_eq!(
            blob_bytes(&table, payload.as_ref()).await,
            vec![
                Some(container_bytes(20, 5)),
                Some(b"b".to_vec()),
                Some(WHOLE_FILE_BYTES.to_vec()),
                None,
                Some(vec![]),
            ],
            "{kind:?} payload"
        );
        let thumb = batch
            .column_by_name("attachment")
            .unwrap()
            .as_struct()
            .column_by_name("thumb")
            .unwrap()
            .clone();
        assert_eq!(
            blob_bytes(&table, thumb.as_ref()).await,
            vec![
                None,
                Some(b"u".to_vec()),
                Some(container_bytes(100, 3)),
                None,
                None
            ],
            "{kind:?} attachment.thumb"
        );
    }
}

#[tokio::test]
async fn test_append_to_a_spark_written_blob_table() {
    // A fresh copy: the cached fixture is shared with the read tests.
    let zip =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../test/data/blob/blob_cow.zip");
    let base = hudi_test::extract_test_table_fresh(&zip).join("blob_cow");
    let uri = base.to_str().unwrap();
    let mut table = Table::new(uri).await.unwrap();
    table
        .append([blob_batch(
            "",
            &["k10"],
            3,
            &[Blob::Range(7, 2)],
            &[Blob::Inline(b"z")],
        )])
        .await
        .unwrap();

    let table = Table::new(uri).await.unwrap();
    let schema = table.get_schema_in_avro_str().await.unwrap();
    assert!(schema.contains(JAVA_BLOB_RECORD), "{schema}");
    let batch = read_sorted(&table).await;
    assert_eq!(batch.num_rows(), 9);
    assert_tagged(batch.schema().field_with_name("payload").unwrap());
    let ids = batch.column(0).as_string::<i32>();
    assert_eq!(ids.value(1), "k10");
    let bytes = blob_bytes(&table, batch.column_by_name("payload").unwrap().as_ref()).await;
    assert_eq!(bytes[0], Some(b"hello".to_vec()));
    assert_eq!(bytes[1], Some(container_bytes(7, 2)));
}

#[tokio::test]
async fn test_writing_a_tagged_column_that_is_not_a_blob_fails() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("blobs")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let not_blob = StructArray::from(vec![(
        Arc::new(Field::new("x", DataType::Int64, true)),
        Arc::new(Int64Array::from(vec![1])) as ArrayRef,
    )]);
    let schema = Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        tagged("payload", not_blob.data_type().clone()),
    ]);
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        vec![Arc::new(StringArray::from(vec!["k1"])), Arc::new(not_blob)],
    )
    .unwrap();
    let error = table.append([batch]).await.unwrap_err().to_string();
    assert!(
        error.contains("BLOB column 'payload' must be a struct of type (string)"),
        "{error}"
    );
}

/// `batch` with every field's metadata dropped, as a batch built without Hudi's
/// markers (pyarrow, say) arrives.
fn unmarked(batch: &RecordBatch) -> RecordBatch {
    fn strip(field: &Field) -> Field {
        let data_type = match field.data_type() {
            DataType::Struct(children) => {
                DataType::Struct(children.iter().map(|c| strip(c)).collect::<Vec<_>>().into())
            }
            other => other.clone(),
        };
        Field::new(field.name(), data_type, field.is_nullable())
    }
    let fields: Vec<Field> = batch.schema().fields().iter().map(|f| strip(f)).collect();
    let columns = batch
        .columns()
        .iter()
        .zip(&fields)
        .map(|(column, field)| arrow::compute::cast(column, field.data_type()).unwrap())
        .collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[tokio::test]
async fn test_unmarked_blob_structs_are_written_as_blobs() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("blobs")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    write_blob_files(dir.path());
    let first = blob_batch("", &["k1"], 1, &[Blob::Inline(b"a")], &[Blob::Range(0, 2)]);
    table.append([unmarked(&first)]).await.unwrap();
    let mut table = Table::new(uri).await.unwrap();
    let second = blob_batch("", &["k2"], 1, &[Blob::Whole], &[Blob::Null]);
    table.append([unmarked(&second)]).await.unwrap();

    let table = Table::new(uri).await.unwrap();
    let schema = table.get_schema_in_avro_str().await.unwrap();
    assert_eq!(schema.matches(JAVA_BLOB_RECORD).count(), 1, "{schema}");
    let batch = read_sorted(&table).await;
    assert_tagged(batch.schema().field_with_name("payload").unwrap());
    assert_eq!(
        blob_bytes(&table, batch.column_by_name("payload").unwrap().as_ref()).await,
        vec![Some(b"a".to_vec()), Some(WHOLE_FILE_BYTES.to_vec())]
    );
}

#[tokio::test]
async fn test_writing_a_blob_type_other_than_inline_or_out_of_line_fails() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("blobs")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let batch = blob_batch("", &["k1"], 1, &[Blob::Inline(b"a")], &[Blob::Null]);
    let (schema, mut columns, _) = batch.into_parts();
    let payload = columns[2].as_struct().clone();
    let (fields, mut children, nulls) = payload.into_parts();
    children[0] = Arc::new(StringArray::from(vec!["inline"]));
    columns[2] = Arc::new(StructArray::new(fields, children, nulls));
    let batch = RecordBatch::try_new(schema, columns).unwrap();
    let error = table.append([batch]).await.unwrap_err().to_string();
    assert!(
        error.contains("has type 'inline' at row 0; expected INLINE or OUT_OF_LINE"),
        "{error}"
    );
}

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
    let bad: ArrayRef = Arc::new(StructArray::new(fields, children, nulls));
    columns[2] = bad.clone();
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let error = table.append([batch]).await.unwrap_err().to_string();
    assert!(
        error.contains("has type 'inline' at row 0; expected INLINE or OUT_OF_LINE"),
        "{error}"
    );

    // The same row inside a fixed-size list and as a map value.
    let blob_field = schema.field_with_name("payload").unwrap().clone();
    let item = Arc::new(blob_field.clone().with_name("item"));
    let list = arrow_array::FixedSizeListArray::new(item, 1, bad.clone(), None);
    let entries = Arc::new(Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Utf8, false),
                blob_field.with_name("value"),
            ]
            .into(),
        ),
        false,
    ));
    let DataType::Struct(entry_fields) = entries.data_type().clone() else {
        unreachable!()
    };
    let map = arrow_array::MapArray::new(
        entries,
        arrow_buffer::OffsetBuffer::from_lengths([1]),
        StructArray::new(
            entry_fields,
            vec![Arc::new(StringArray::from(vec!["a"])) as ArrayRef, bad],
            None,
        ),
        None,
        false,
    );
    for wrapped in [Arc::new(list) as ArrayRef, Arc::new(map) as ArrayRef] {
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("wrapped", wrapped.data_type().clone(), true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["k1"])) as ArrayRef,
                wrapped.clone(),
            ],
        )
        .unwrap();
        let error = table.append([batch]).await.unwrap_err().to_string();
        assert!(
            error.contains("has type 'inline' at row 0; expected INLINE or OUT_OF_LINE"),
            "{}: {error}",
            wrapped.data_type()
        );
    }
}

/// Asserts every base file under `root` stores the `data` leaf of both BLOB columns
/// in pages of at most 64 KiB and one blob, without a dictionary or statistics,
/// while another column keeps its statistics. Returns the files checked.
fn assert_blob_data_pages_are_small(root: &std::path::Path, blob: usize) -> usize {
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    let mut files = 0;
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_none_or(|e| e != "parquet") {
            continue;
        }
        files += 1;
        let metadata = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .parse_and_finish(&std::fs::File::open(&path).unwrap())
            .unwrap();
        let offsets = metadata.offset_index().unwrap();
        for (rg, group) in metadata.row_groups().iter().enumerate() {
            for (c, chunk) in group.columns().iter().enumerate() {
                let name = chunk.column_path().string();
                if name == "payload.data" || name == "attachment.thumb.data" {
                    assert_eq!(chunk.dictionary_page_offset(), None, "{name}");
                    assert!(chunk.statistics().is_none(), "{name}");
                    let pages = offsets[rg][c].page_locations();
                    assert!(pages.len() > 1, "{name}: {} pages", pages.len());
                    for page in pages {
                        // A page closes once it reaches the limit, so it holds at
                        // most one blob past it, plus its header.
                        let size = page.compressed_page_size as usize;
                        assert!(size <= (64 << 10) + blob + 64, "{name}: page of {size}");
                    }
                } else if name == "attachment.name" {
                    assert!(chunk.statistics().is_some(), "{name}");
                }
            }
        }
    }
    files
}

#[tokio::test]
async fn test_blob_data_is_written_in_small_plain_pages() {
    const BLOB: usize = 4096;
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("blobs")
        .with_table_type(TableTypeValue::CopyOnWrite)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    // Distinct, incompressible blobs, each in one of the payload and thumb columns.
    let blob = |i: usize| -> &'static [u8] {
        let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ i as u64;
        let bytes: Vec<u8> = (0..BLOB)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        Box::leak(bytes.into_boxed_slice())
    };
    let ids: Vec<String> = (0..64).map(|i| format!("k{i:02}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let payload: Vec<Blob> = (0..64).map(|i| Blob::Inline(blob(i))).collect();
    let thumb: Vec<Blob> = (0..64).map(|i| Blob::Inline(blob(100 + i))).collect();
    table
        .append([blob_batch("", &ids, 1, &payload, &thumb)])
        .await
        .unwrap();
    assert_eq!(assert_blob_data_pages_are_small(dir.path(), BLOB), 1);

    // The copy-on-write rewrite of an upsert writes the same way.
    let mut table = Table::new(uri).await.unwrap();
    table
        .upsert([blob_batch("", &ids[..8], 2, &payload[8..16], &thumb[8..16])])
        .await
        .unwrap();
    assert_eq!(assert_blob_data_pages_are_small(dir.path(), BLOB), 2);
    let table = Table::new(uri).await.unwrap();
    let batch = read_sorted(&table).await;
    let bytes = blob_bytes(&table, batch.column_by_name("payload").unwrap().as_ref()).await;
    assert_eq!(bytes[0].as_deref(), Some(blob(8)));
    assert_eq!(bytes[63].as_deref(), Some(blob(63)));
}

/// Local file system that counts the bytes its reads return.
#[derive(Debug)]
struct ByteCountingStore {
    inner: object_store::local::LocalFileSystem,
    bytes: std::sync::atomic::AtomicU64,
}

impl std::fmt::Display for ByteCountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ByteCountingStore")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for ByteCountingStore {
    async fn put_opts(
        &self,
        location: &object_store::path::Path,
        payload: object_store::PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &object_store::path::Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &object_store::path::Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        let result = self.inner.get_opts(location, options).await?;
        self.bytes.fetch_add(
            result.range.end - result.range.start,
            std::sync::atomic::Ordering::Relaxed,
        );
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &object_store::path::Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<bytes::Bytes>> {
        let bytes = self.inner.get_ranges(location, ranges).await?;
        let n: usize = bytes.iter().map(bytes::Bytes::len).sum();
        self.bytes
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(bytes)
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &object_store::path::Path,
        to: &object_store::path::Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// A point read of one inline blob fetches about one small page of the base file,
/// not a dictionary page and a full-size data page.
#[tokio::test]
async fn test_point_read_of_a_written_blob_fetches_one_small_page() {
    use hudi_core::table::builder::TableBuilder;
    use std::sync::atomic::Ordering::Relaxed;
    const ROWS: usize = 1024;
    const BLOB: usize = 4096;
    let blob = |i: usize| -> &'static [u8] {
        let mut state = 0x9E37_79B9_7F4A_7C15u64 ^ i as u64;
        let bytes: Vec<u8> = (0..BLOB)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        Box::leak(bytes.into_boxed_slice())
    };
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut table = Table::create(uri)
        .with_table_name("blobs")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .create()
        .await
        .unwrap();
    let ids: Vec<String> = (0..ROWS).map(|i| format!("k{i:04}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let payload: Vec<Blob> = (0..ROWS).map(|i| Blob::Inline(blob(i))).collect();
    table
        .append([blob_batch("", &ids, 1, &payload, &vec![Blob::Null; ROWS])])
        .await
        .unwrap();

    let store = Arc::new(ByteCountingStore {
        inner: object_store::local::LocalFileSystem::new(),
        bytes: 0.into(),
    });
    let table = TableBuilder::from_base_uri(uri)
        .with_object_store(store.clone())
        .build()
        .await
        .unwrap();
    // The middle row: 2 MiB of blobs from either end of the row group.
    let options = ReadOptions::new()
        .with_filters([("id", "=", "k0512")])
        .unwrap()
        .with_projection(["id", "payload"]);
    // The first read also loads the timeline and the metadata table.
    table.read(&options).await.unwrap();
    let before = store.bytes.load(Relaxed);
    let batches = table.read(&options).await.unwrap();
    let fetched = store.bytes.load(Relaxed) - before;
    let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(batch.num_rows(), 1);
    let bytes = blob_bytes(&table, batch.column_by_name("payload").unwrap().as_ref()).await;
    assert_eq!(bytes, vec![Some(blob(512).to_vec())]);
    assert!(fetched < 256 * 1024, "a point read fetched {fetched} bytes");
}

/// A BLOB column as a map value, written through the public Parquet file writer,
/// stores its bytes in small pages without a dictionary.
#[test]
fn test_blob_map_values_are_written_in_small_plain_pages() {
    use hudi_core::write::ParquetFileWriter;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    const ROWS: usize = 128;
    let blobs: Vec<Vec<u8>> = (0..ROWS)
        .map(|i| (0..4096).map(|j| ((i * 31 + j * 7) % 251) as u8).collect())
        .collect();
    let payload: Vec<Blob> = blobs
        .iter()
        .map(|b| Blob::Inline(Box::leak(b.clone().into_boxed_slice())))
        .collect();
    let ids: Vec<String> = (0..ROWS).map(|i| format!("k{i:03}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let source = blob_batch("", &ids, 1, &payload, &vec![Blob::Null; ROWS]);
    let value = source.schema().field_with_name("payload").unwrap().clone();
    let entries = Arc::new(Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("key", DataType::Utf8, false),
                value.with_name("value"),
            ]
            .into(),
        ),
        false,
    ));
    let DataType::Struct(entry_fields) = entries.data_type().clone() else {
        unreachable!()
    };
    let map = arrow_array::MapArray::new(
        entries,
        arrow_buffer::OffsetBuffer::from_lengths(vec![1; ROWS]),
        StructArray::new(
            entry_fields,
            vec![
                source.column(0).clone(),
                source.column_by_name("payload").unwrap().clone(),
            ],
            None,
        ),
        None,
        false,
    );
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "named",
            map.data_type().clone(),
            true,
        )])),
        vec![Arc::new(map) as ArrayRef],
    )
    .unwrap();
    let mut writer = ParquetFileWriter::for_log_block(batch.schema())
        .build()
        .unwrap();
    writer.write(&batch).unwrap();
    let bytes = bytes::Bytes::from(writer.finish().unwrap().into_bytes());
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&bytes)
        .unwrap();
    let (c, chunk) = metadata
        .row_group(0)
        .columns()
        .iter()
        .enumerate()
        .find(|(_, c)| c.column_path().string() == "named.entries.value.data")
        .unwrap();
    assert_eq!(chunk.dictionary_page_offset(), None);
    let pages = metadata.offset_index().unwrap()[0][c].page_locations();
    assert!(pages.len() > 1, "{} pages", pages.len());
    for page in pages {
        assert!(page.compressed_page_size as usize <= (64 << 10) + 4096 + 64);
    }
}

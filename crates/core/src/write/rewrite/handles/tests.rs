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

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, StringViewArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use super::*;
use crate::file_group::log_file::BlockType;
use crate::file_group::log_file::log_block::LogBlockContent;
use crate::file_group::log_file::reader::LogFileReader;
use crate::table::Table;
use crate::timeline::instant::{Action, Instant};
use crate::timeline::selector::InstantRange;
use crate::write::append::{generate_instant_time, timeline_dir};
use crate::write::rewrite::rows::string_column;

const URI: &str = "memory://bucket/table";
const FIRST: &str = "20261201000000001";
const SECOND: &str = "20261201000000002";
const OPTIONS: [(&str, &str); 3] = [
    ("hoodie.table.name", "test"),
    ("hoodie.table.type", "COPY_ON_WRITE"),
    ("hoodie.table.version", "9"),
];
const MOR: [(&str, &str); 5] = [
    ("hoodie.table.name", "test"),
    ("hoodie.table.type", "MERGE_ON_READ"),
    ("hoodie.table.version", "8"),
    ("hoodie.record.merge.mode", "EVENT_TIME_ORDERING"),
    ("hoodie.table.ordering.fields", "time"),
];

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("value", DataType::Int64, false),
        Field::new("time", DataType::Int64, false),
    ]))
}

fn batch(
    keys: &[&str],
    values: &[Option<i64>],
    times: &[Option<i64>],
    deletes: &[bool],
) -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(keys.to_vec())) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Int64Array::from(values.to_vec())) as ArrayRef,
        ),
        (
            "time",
            Arc::new(Int64Array::from(times.to_vec())) as ArrayRef,
        ),
        (
            "_hoodie_is_deleted",
            Arc::new(BooleanArray::from(deletes.to_vec())) as ArrayRef,
        ),
    ])
    .unwrap()
}

fn group<H>(builder: WriteHandleBuilder<H>, store: &Arc<InMemory>) -> WriteHandleBuilder<H> {
    builder
        .with_object_store(store.clone())
        .with_data_schema(schema())
        .with_partition_path("p=1")
        .with_file_id("group-0")
        .with_write_token("0-1-0")
        .with_task_partition_id(5)
}

fn create(store: &Arc<InMemory>, instant: &str) -> WriteHandleBuilder<CreateHandle> {
    group(CreateHandle::builder(URI), store)
        .with_instant_time(instant)
        .with_resolved_options(OPTIONS)
}

#[test]
fn test_staged_string_array_supports_arrow_string_representations() -> Result<()> {
    let utf8 = RecordBatch::try_from_iter([(
        "_hoodie_record_key",
        Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
    )])?;
    assert!(staged_string_array(&utf8, "_hoodie_record_key").is_err());

    let large = RecordBatch::try_from_iter([(
        "_hoodie_record_key",
        Arc::new(LargeStringArray::from(vec![Some("a"), Some("b")])) as ArrayRef,
    )])?;
    assert_eq!(
        staged_string_array(&large, "_hoodie_record_key")?
            .iter()
            .collect::<Vec<_>>(),
        [Some("a"), Some("b")]
    );

    let view = RecordBatch::try_from_iter([(
        "_hoodie_record_key",
        Arc::new(StringViewArray::from(vec![Some("a"), Some("b")])) as ArrayRef,
    )])?;
    assert_eq!(
        staged_string_array(&view, "_hoodie_record_key")?
            .iter()
            .collect::<Vec<_>>(),
        [Some("a"), Some("b")]
    );

    let missing = RecordBatch::try_from_iter([(
        "other",
        Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
    )])?;
    assert!(
        staged_string_array(&missing, "_hoodie_record_key")
            .unwrap_err()
            .to_string()
            .contains("is missing")
    );

    let unsupported = RecordBatch::try_from_iter([(
        "_hoodie_record_key",
        Arc::new(Int64Array::from(vec![1])) as ArrayRef,
    )])?;
    assert!(
        staged_string_array(&unsupported, "_hoodie_record_key")
            .unwrap_err()
            .to_string()
            .contains("Utf8, LargeUtf8, or Utf8View")
    );
    Ok(())
}

#[tokio::test]
async fn test_create_handle_refuses_unrelated_input_type_cast() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut handle = create(&store, FIRST).build()?;
    let rows = RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
        ),
        ("value", Arc::new(Float64Array::from(vec![1.7])) as ArrayRef),
        ("time", Arc::new(Int64Array::from(vec![5])) as ArrayRef),
        (
            "_hoodie_is_deleted",
            Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
        ),
    ])?;

    let error = handle.write(&rows).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("input column 'value' has type Float64, expected Int64"),
        "{error}"
    );
    assert!(handle.close().await.is_err());
    Ok(())
}

fn merge(store: &Arc<InMemory>, input: &str) -> WriteHandleBuilder<MergeHandle> {
    group(MergeHandle::builder(URI), store)
        .with_instant_time(SECOND)
        .with_resolved_options(OPTIONS)
        .with_file_slice(Some(input), &[])
}

async fn read_base(store: &InMemory, relative: &str) -> Result<RecordBatch> {
    let bytes = store
        .get(&Path::from(format!("table/{relative}")))
        .await
        .map_err(crate::storage::error::StorageError::from)?
        .bytes()
        .await
        .map_err(crate::storage::error::StorageError::from)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?.build()?;
    let schema = arrow_array::RecordBatchReader::schema(&reader);
    let batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(arrow::compute::concat_batches(&schema, &batches)?)
}

#[tokio::test]
async fn test_create_handle_ignores_null_typed_metadata() -> Result<()> {
    for label in [
        Arc::new(StringArray::from(vec!["hello"])) as ArrayRef,
        Arc::new(StringViewArray::from(vec!["hello"])) as ArrayRef,
    ] {
        let store = Arc::new(InMemory::new());
        let mut handle = create(&store, FIRST)
            .with_data_schema(schema_with(Field::new("label", DataType::Utf8, false)))
            .build()?;
        let path = handle.path().to_owned();
        let rows = RecordBatch::try_from_iter([
            (
                "_hoodie_record_key",
                Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
            ),
            ("value", Arc::new(Int64Array::from(vec![10])) as ArrayRef),
            ("time", Arc::new(Int64Array::from(vec![5])) as ArrayRef),
            ("label", label),
            (
                "_hoodie_commit_time",
                Arc::new(arrow_array::NullArray::new(1)) as ArrayRef,
            ),
        ])?;
        handle.write(&rows).await?;
        handle.close().await?;

        let saved = read_base(&store, &path).await?;
        assert_eq!(string_column(&saved, "label")?.value(0), "hello");
        assert_eq!(
            string_column(&saved, "_hoodie_commit_time")?.value(0),
            FIRST
        );
    }
    Ok(())
}

#[test]
fn test_relative_base_path_resolves_to_a_file_url_with_a_store() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let handle = group(CreateHandle::builder("lake/t"), &store)
        .with_instant_time(FIRST)
        .with_resolved_options(OPTIONS)
        .build()?;
    let base_path: String = handle
        .staged
        .configs
        .get(crate::config::table::HudiTableConfig::BasePath)?
        .into();
    assert!(base_path.starts_with("file:///"), "{base_path}");
    assert_eq!(base_path, crate::storage::util::absolute_base_uri("lake/t"));
    Ok(())
}

#[tokio::test]
async fn test_create_stages_only_the_marked_file_and_never_overwrites() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut handle = create(&store, FIRST)
        .with_resolved_options(OPTIONS.into_iter().chain([
            ("hoodie.parquet.max.file.size", "1"),
            ("hoodie.parquet.bloom.filter.enabled", "true"),
        ]))
        .build()?;
    let path = handle.path().to_owned();
    assert_eq!(path, format!("p=1/group-0_0-1-0_{FIRST}.parquet"));
    assert!(
        store
            .get(&Path::from(format!("table/{path}")))
            .await
            .is_err()
    );
    let rows = batch(&["a"], &[Some(10)], &[Some(5)], &[false]);
    handle.write(&rows).await?;
    assert!(!handle.can_write());
    let stat = handle.close().await?;
    assert_eq!(stat.stat().num_inserts, Some(1));
    assert_eq!(stat.stat().prev_commit.as_deref(), Some("null"));
    let saved = read_base(&store, &path).await?;
    assert!(saved.column_by_name(DELETE_FIELD).is_none());
    assert_eq!(
        string_column(&saved, "_hoodie_partition_path")?.value(0),
        "p=1"
    );
    assert!(
        string_column(&saved, "_hoodie_commit_seqno")?
            .value(0)
            .starts_with(&format!("{FIRST}_5_"))
    );
    let mut retry = create(&store, FIRST).build()?;
    retry.write(&rows).await?;
    assert!(retry.close().await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_create_writes_meta_columns_as_utf8_with_per_file_values() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut handle = create(&store, FIRST).build()?;
    let path = handle.path().to_owned();
    handle
        .write(&batch(
            &["a", "b"],
            &[Some(1), Some(2)],
            &[Some(1), Some(2)],
            &[false, false],
        ))
        .await?;
    handle
        .write(&batch(&["c"], &[Some(3)], &[Some(3)], &[false]))
        .await?;
    handle.close().await?;

    let saved = read_base(&store, &path).await?;
    let meta: Vec<Field> = saved.schema().fields()[..5]
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    let expected: Vec<Field> = MetaField::field_names()
        .into_iter()
        .map(|name| Field::new(name, DataType::Utf8, false))
        .collect();
    assert_eq!(meta, expected);
    let values = |name| -> Result<Vec<String>> {
        Ok(string_column(&saved, name)?
            .iter()
            .map(|value| value.unwrap_or_default().to_owned())
            .collect())
    };
    let file_name = path.rsplit('/').next().unwrap_or_default();
    assert_eq!(values("_hoodie_commit_time")?, [FIRST; 3]);
    assert_eq!(values("_hoodie_partition_path")?, ["p=1"; 3]);
    assert_eq!(values("_hoodie_file_name")?, [file_name; 3]);
    assert_eq!(values("_hoodie_record_key")?, ["a", "b", "c"]);
    let seqnos: Vec<usize> = values("_hoodie_commit_seqno")?
        .iter()
        .map(|seqno| seqno.strip_prefix(&format!("{FIRST}_5_"))?.parse().ok())
        .collect::<Option<_>>()
        .expect("sequence numbers carry the instant and task partition");
    assert_eq!(seqnos[1], seqnos[0] + 1);
    assert!(seqnos[2] > seqnos[1]);
    Ok(())
}

#[tokio::test]
async fn test_create_counts_and_skips_deletes_for_new_groups() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let key_only = batch(&["key-only"], &[None], &[None], &[true]).project(&[0, 3])?;
    let mut handle = create(&store, FIRST).build()?;
    let path = handle.path().to_owned();
    handle.write(&key_only).await?;
    handle
        .write(&batch(
            &["put", "skip"],
            &[Some(42), None],
            &[Some(2), None],
            &[false, true],
        ))
        .await?;
    let status = handle.close().await?;
    assert_eq!(status.stat().num_writes, Some(1));
    assert_eq!(status.stat().num_inserts, Some(1));
    assert_eq!(status.stat().num_deletes, Some(2));
    let rows = read_base(&store, &path).await?;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(string_column(&rows, "_hoodie_record_key")?.value(0), "put");

    let mut handle = create(&store, SECOND).build()?;
    let path = handle.path().to_owned();
    handle.write(&key_only).await?;
    let status = handle.close().await?;
    assert_eq!(status.stat().num_writes, Some(0));
    assert_eq!(status.stat().num_inserts, Some(0));
    assert_eq!(status.stat().num_deletes, Some(1));
    assert_eq!(read_base(&store, &path).await?.num_rows(), 0);
    Ok(())
}

#[tokio::test]
async fn test_merge_reports_each_flush_and_keeps_untouched_lineage() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut initial = create(&store, FIRST).build()?;
    let original = initial.path().to_owned();
    initial
        .write(&batch(
            &["a", "b", "d"],
            &[Some(10), Some(20), Some(40)],
            &[Some(1); 3],
            &[false; 3],
        ))
        .await?;
    initial.close().await?;

    let mut one = merge(&store, &original).build()?;
    let first_path = one.path().to_owned();
    one.write(&batch(
        &["a", "c"],
        &[Some(12), Some(30)],
        &[Some(7); 2],
        &[false; 2],
    ))
    .await?;
    let first = one.close().await?.unwrap();
    assert_eq!(first.stat().num_update_writes, Some(1));
    assert_eq!(first.stat().num_inserts, Some(1));
    assert_eq!(
        first.stat().prev_base_file.as_deref(),
        original.rsplit('/').next()
    );

    assert!(
        merge(&store, &first_path)
            .with_write_token("0-1-1")
            .build()
            .is_err()
    );
    let mut two = merge(&store, &first_path).build()?;
    let second_path = two.path().to_owned();
    assert_eq!(second_path, format!("p=1/group-0_0-1-0-0_{SECOND}.parquet"));
    two.write(&batch(
        &["b", "a"],
        &[None, Some(15)],
        &[None, Some(9)],
        &[true, false],
    ))
    .await?;
    let second = two.close().await?.unwrap();
    assert_eq!(second.stat().num_update_writes, Some(1));
    assert_eq!(second.stat().num_deletes, Some(1));
    assert_eq!(second.stat().num_inserts, Some(0));
    assert_eq!(
        second.stat().prev_base_file.as_deref(),
        first_path.rsplit('/').next()
    );
    assert!(
        merge(&store, &second_path)
            .build()?
            .path()
            .contains("0-1-0-1_")
    );

    let rows = read_base(&store, &second_path).await?;
    assert_eq!(rows.num_rows(), 3);
    let key = string_column(&rows, "_hoodie_record_key")?;
    let d = key.iter().position(|value| value == Some("d")).unwrap();
    assert_eq!(string_column(&rows, "_hoodie_commit_time")?.value(d), FIRST);
    assert!(
        string_column(&rows, "_hoodie_file_name")?
            .iter()
            .all(|name| name == second_path.rsplit('/').next())
    );

    let mut no_op = merge(&store, &second_path).build()?;
    no_op
        .write(&batch(&["missing"], &[None], &[None], &[true]))
        .await?;
    assert!(no_op.close().await?.is_none());

    let mut remove = merge(&store, &second_path).build()?;
    let empty_path = remove.path().to_owned();
    let only_keys_and_deletes =
        batch(&["a", "c", "d"], &[None; 3], &[None; 3], &[true; 3]).project(&[0, 3])?;
    remove.write(&only_keys_and_deletes).await?;
    assert_eq!(remove.close().await?.unwrap().stat().num_deletes, Some(3));
    assert_eq!(read_base(&store, &empty_path).await?.num_rows(), 0);
    Ok(())
}

#[tokio::test]
async fn test_append_coalesces_batches_and_preserves_ordered_tombstones() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut handle = group(AppendHandle::builder(URI), &store)
        .with_instant_time(FIRST)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .build()?;
    let path = handle.path().to_owned();
    assert_eq!(path, format!("p=1/.group-0_{FIRST}.log.1_0-1-0"));
    handle
        .write(&batch(
            &["a", "b", "c"],
            &[Some(11), None, Some(31)],
            &[Some(7), Some(1), Some(10)],
            &[false, true, false],
        ))
        .await?;
    handle
        .write(&batch(
            &["a", "b", "c", "natural"],
            &[None, Some(22), None, None],
            &[Some(8), Some(5), Some(9), None],
            &[true, false, true, true],
        ))
        .await?;
    let stat = handle.close().await?;
    assert_eq!(stat.stat().num_inserts, Some(2));
    assert_eq!(stat.stat().num_deletes, Some(2));
    assert_eq!(stat.stat().log_version, Some(1));
    assert_eq!(stat.stat().total_log_blocks, Some(2));
    assert_eq!(stat.stat().base_file.as_deref(), Some(""));
    let configs = Arc::new(HudiConfigs::new(MOR));
    let storage = Storage::new_with_object_store(
        url::Url::parse(URI).unwrap(),
        store.clone(),
        configs.clone(),
    );
    let mut log = LogFileReader::new(configs, storage, &path).await?;
    let blocks = log
        .read_all_blocks(&InstantRange::up_to(FIRST, "local"))
        .await?;
    assert_eq!(blocks[0].block_type, BlockType::ParquetData);
    assert_eq!(blocks[1].block_type, BlockType::Delete);
    let LogBlockContent::Records(data) = &blocks[0].content else {
        panic!("expected Parquet records");
    };
    let rows = &data.data_batches[0];
    assert_eq!(
        string_column(rows, "_hoodie_record_key")?
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        ["c", "b"]
    );
    assert!(rows.column_by_name(DELETE_FIELD).is_none());
    let LogBlockContent::Records(deletes) = &blocks[1].content else {
        panic!("expected delete records");
    };
    let batch = &deletes.delete_batches[0].0;
    assert_eq!(
        string_column(batch, "recordKey")?
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        ["a", "natural"]
    );
    let ordering = batch
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ordering.value(0), 8);
    assert!(ordering.is_null(1));
    let colliding = group(AppendHandle::builder(URI), &store)
        .with_instant_time(FIRST)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .with_file_slice(None, &[&path])
        .build();
    assert!(colliding.is_err());
    Ok(())
}

#[tokio::test]
async fn test_append_reads_back_against_mor_base() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut base = create(&store, FIRST).with_resolved_options(MOR).build()?;
    let base_path = base.path().to_owned();
    let physical_schema = base.staged.physical_schema();
    base.write(&batch(
        &["natural", "stale-delete", "stale-upsert"],
        &[Some(10), Some(20), Some(30)],
        &[Some(5); 3],
        &[false; 3],
    ))
    .await?;
    base.close().await?;

    let mut append = group(AppendHandle::builder(URI), &store)
        .with_instant_time(SECOND)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .with_file_slice(Some(&base_path), &[])
        .build()?;
    let log_path = append.path().to_owned();
    append
        .write(&batch(
            &["natural", "stale-delete", "stale-upsert", "fresh"],
            &[None, None, Some(300), Some(40)],
            &[None, Some(4), Some(4), Some(6)],
            &[true, true, false, false],
        ))
        .await?;
    let status = append.close().await?;
    assert_eq!(status.stat().num_inserts, Some(0));
    assert_eq!(status.stat().num_update_writes, Some(2));
    assert_eq!(status.stat().num_deletes, Some(2));

    let reader = FileGroupReader::builder(URI)
        .with_object_store(store)
        .with_resolved_options(
            MOR.into_iter()
                .chain([("hoodie.timeline.layout.version", "2")]),
        )
        .with_data_schema(physical_schema)
        .build()?;
    let rows = reader
        .read_file_slice_from_paths(&base_path, [&log_path], &ReadOptions::new())
        .await?;
    let keys = string_column(&rows, "_hoodie_record_key")?;
    let values = rows
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let mut actual: Vec<_> = keys.iter().zip(values.iter()).collect();
    actual.sort_unstable();
    assert_eq!(
        actual,
        [
            (Some("fresh"), Some(40)),
            (Some("stale-delete"), Some(20)),
            (Some("stale-upsert"), Some(30)),
        ]
    );
    Ok(())
}

fn timestamp_rows(
    keys: &[&str],
    millis: Vec<i64>,
    micros: Vec<i64>,
    deleted: bool,
) -> Result<RecordBatch> {
    use arrow_array::{TimestampMicrosecondArray, TimestampMillisecondArray};

    Ok(RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(keys.to_vec())) as ArrayRef,
        ),
        (
            "time",
            Arc::new(TimestampMillisecondArray::from(millis)) as ArrayRef,
        ),
        (
            "source_time",
            Arc::new(TimestampMicrosecondArray::from(micros)) as ArrayRef,
        ),
        (
            "_hoodie_is_deleted",
            Arc::new(BooleanArray::from(vec![deleted; keys.len()])) as ArrayRef,
        ),
    ])?)
}

async fn timestamp_delete_fixture(
    store: &Arc<InMemory>,
) -> Result<(String, SchemaRef, RecordBatch)> {
    use arrow_schema::TimeUnit;

    let timestamp = |name: &str, unit| Field::new(name, DataType::Timestamp(unit, None), false);
    let schema = Arc::new(Schema::new(vec![
        timestamp("time", TimeUnit::Millisecond),
        timestamp("source_time", TimeUnit::Microsecond),
    ]));
    let keys = &["older", "equal", "newer", "epoch"];
    let mut base = create(store, FIRST)
        .with_resolved_options(MOR)
        .with_data_schema(schema.clone())
        .build()?;
    let base_path = base.path().to_owned();
    base.write(&timestamp_rows(
        keys,
        vec![20, 20, -20, 1],
        vec![1001; 4],
        false,
    )?)
    .await?;
    base.close().await?;
    let deletes = timestamp_rows(
        keys,
        vec![19, 20, -19, 0],
        vec![1001, 1000, 1001, 1002],
        true,
    )?;
    Ok((base_path, schema, deletes))
}

fn sorted_record_keys(batch: &RecordBatch) -> Result<Vec<&str>> {
    let mut keys: Vec<_> = string_column(batch, "_hoodie_record_key")?
        .iter()
        .flatten()
        .collect();
    keys.sort_unstable();
    Ok(keys)
}

#[tokio::test]
async fn test_append_timestamp_deletes_respect_event_time_in_both_readers() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let (base_path, schema, deletes) = timestamp_delete_fixture(&store).await?;
    let mut append = group(AppendHandle::builder(URI), &store)
        .with_instant_time(SECOND)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .with_file_slice(Some(&base_path), &[])
        .with_data_schema(schema)
        .build()?;
    let log_path = append.path().to_owned();
    append.write(&deletes).await?;
    append.close().await?;

    assert_timestamp_keys(&store, &base_path, &[&log_path], &["epoch", "older"]).await
}

#[tokio::test]
async fn test_cdc_delta_compares_timestamp_deletes_in_milliseconds() -> Result<()> {
    use crate::cdc::CdcFileSplit;
    use crate::file_group::file_slice::FileSlicePaths;
    use crate::metadata::meta_field::Operation;
    use futures::TryStreamExt;

    let store = Arc::new(InMemory::new());
    let (base_path, schema, _) = timestamp_delete_fixture(&store).await?;
    // Keep both mutations for each key so CDC must merge them within the delta.
    let mut append = group(AppendHandle::builder(URI), &store)
        .with_instant_time(SECOND)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .with_file_slice(Some(&base_path), &[])
        .with_data_schema(schema)
        .with_precombine(false)
        .build()?;
    let log_file = append.path().to_owned();
    let keys = &["older", "equal"];
    append
        .write(&timestamp_rows(keys, vec![22, 22], vec![1001; 2], false)?)
        .await?;
    append
        .write(&timestamp_rows(keys, vec![21, 22], vec![1001; 2], true)?)
        .await?;
    append.close().await?;

    let reader = FileGroupReader::builder(URI)
        .with_object_store(store)
        .with_resolved_options(
            MOR.into_iter()
                .chain([("hoodie.timeline.layout.version", "2")]),
        )
        .build()?;
    for (base_file, expected) in [
        (
            Some(base_path),
            vec![
                ("older", Operation::UpdateBefore),
                ("older", Operation::UpdateAfter),
                ("equal", Operation::Delete),
            ],
        ),
        (None, vec![("older", Operation::Insert)]),
    ] {
        let split = CdcFileSplit::LogFile {
            before_file_slice: FileSlicePaths {
                base_file,
                log_files: vec![],
            },
            log_file: log_file.clone(),
        };
        let changes: Vec<_> = reader
            .read_cdc_file_split_stream(SECOND, &split, &ReadOptions::new())
            .await?
            .try_collect()
            .await?;
        let mut actual = Vec::new();
        for change in &changes {
            let keys = string_column(&change.rows, "_hoodie_record_key")?;
            for (i, op) in change.operations.values().iter().enumerate() {
                actual.push((keys.value(i), Operation::try_from(*op)?));
            }
        }
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[tokio::test]
async fn test_submillisecond_delete_beats_a_later_upsert_in_both_readers() -> Result<()> {
    use arrow_array::TimestampMicrosecondArray;

    let store = Arc::new(InMemory::new());
    let (base_path, schema, _) = timestamp_delete_fixture(&store).await?;
    let keys = &["older", "equal", "newer", "epoch"];
    // The delete block can carry finer timestamps than the data column.
    let deletes = RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(keys.to_vec())) as ArrayRef,
        ),
        (
            "time",
            Arc::new(TimestampMicrosecondArray::from(vec![
                19_999, 20_000, 20_001, 21_000,
            ])) as ArrayRef,
        ),
    ])?;
    let delete_path = format!("p=1/.group-0_{SECOND}.log.1_0-1-0");
    let block = delete_block(&deletes, &[0, 1, 2, 3], SECOND, "p=1", &["time".into()])?;
    store
        .put(&Path::from(format!("table/{delete_path}")), block.into())
        .await
        .map_err(crate::storage::error::StorageError::from)?;

    let mut append = group(AppendHandle::builder(URI), &store)
        .with_instant_time("20261201000000003")
        .with_log_version(1)
        .with_resolved_options(MOR)
        .with_file_slice(Some(&base_path), &[&delete_path])
        .with_data_schema(schema)
        .build()?;
    let log_path = append.path().to_owned();
    append
        .write(&timestamp_rows(keys, vec![20; 4], vec![1001; 4], false)?)
        .await?;
    append.close().await?;

    // Only an exact tie at 20 ms lets commit time decide the winner.
    assert_timestamp_keys(
        &store,
        &base_path,
        &[&delete_path, &log_path],
        &["equal", "older"],
    )
    .await
}

async fn assert_timestamp_keys(
    store: &Arc<InMemory>,
    base_path: &str,
    log_paths: &[&str],
    expected: &[&str],
) -> Result<()> {
    for version in ["1", "2"] {
        let reader = FileGroupReader::builder(URI)
            .with_object_store(store.clone())
            .with_resolved_options(MOR.into_iter().chain([
                ("hoodie.timeline.layout.version", "2"),
                ("hoodie.read.file.group.reader.version", version),
            ]))
            .build()?;
        let result = reader
            .read_file_slice_from_paths(base_path, log_paths, &ReadOptions::new())
            .await?;
        assert_eq!(sorted_record_keys(&result)?, expected, "reader v{version}");
    }
    Ok(())
}

#[tokio::test]
async fn test_delete_block_timestamp_ordering_compares_each_composite_field_in_v2() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let (base_path, _, deletes) = timestamp_delete_fixture(&store).await?;
    let result =
        read_composite_deletes(store, &base_path, &deletes, ["source_time", "time"]).await?;
    // A 1 µs difference decides "equal" and "epoch". For the other keys
    // the first field ties, so the millisecond field must break the tie.
    assert_eq!(sorted_record_keys(&result)?, ["equal", "older"]);
    Ok(())
}

#[tokio::test]
async fn test_composite_delete_long_wrapper_preserves_milliseconds() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let (base_path, _, _) = timestamp_delete_fixture(&store).await?;
    // Java can store native column ticks in LongWrapper. Both rows tie
    // on source_time, so only the delete at exactly 20 ms should win.
    let deletes = RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(vec!["older", "equal"])) as ArrayRef,
        ),
        ("time", Arc::new(Int64Array::from(vec![19, 20])) as ArrayRef),
        (
            "source_time",
            Arc::new(Int64Array::from(vec![1001; 2])) as ArrayRef,
        ),
    ])?;
    let result =
        read_composite_deletes(store, &base_path, &deletes, ["source_time", "time"]).await?;
    assert_eq!(sorted_record_keys(&result)?, ["epoch", "newer", "older"]);
    Ok(())
}

#[tokio::test]
async fn test_delete_block_submillisecond_difference_precedes_next_field() -> Result<()> {
    use arrow_array::TimestampMicrosecondArray;

    let store = Arc::new(InMemory::new());
    let (base_path, _, _) = timestamp_delete_fixture(&store).await?;
    // Both base rows start at (20 ms, 1001 µs). Only an exact tie on
    // the first field lets the lower second field save the row.
    let deletes = RecordBatch::try_from_iter([
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(vec!["older", "equal"])) as ArrayRef,
        ),
        (
            "time",
            Arc::new(TimestampMicrosecondArray::from(vec![20_000, 20_001])) as ArrayRef,
        ),
        (
            "source_time",
            Arc::new(TimestampMicrosecondArray::from(vec![1000; 2])) as ArrayRef,
        ),
    ])?;
    let result =
        read_composite_deletes(store, &base_path, &deletes, ["time", "source_time"]).await?;
    assert_eq!(sorted_record_keys(&result)?, ["epoch", "newer", "older"]);
    Ok(())
}

async fn read_composite_deletes(
    store: Arc<InMemory>,
    base_path: &str,
    deletes: &RecordBatch,
    fields: [&str; 2],
) -> Result<RecordBatch> {
    // Table config validation accepts only one ordering field. Exercise the
    // composite block encoder and v2 reader with an externally planned slice.
    let configs = Arc::new(HudiConfigs::new(MOR.into_iter().chain([
        ("hoodie.base.path", URI),
        ("hoodie.timeline.layout.version", "2"),
        ("hoodie.read.file.group.reader.version", "2"),
        ("hoodie.table.ordering.fields", &fields.join(",")),
    ])));
    let storage =
        Storage::new_with_object_store(url::Url::parse(URI).unwrap(), store, configs.clone());
    let log_path = format!("p=1/.group-0_{SECOND}.log.1_0-1-0");
    let block = delete_block(
        deletes,
        &(0..deletes.num_rows() as u32).collect::<Vec<_>>(),
        SECOND,
        "p=1",
        &fields.map(str::to_owned),
    )?;
    storage.put_file(&log_path, block).await?;
    FileGroupReader::from_storage(configs, storage)?
        .read_file_slice_from_paths(base_path, [&log_path], &ReadOptions::new())
        .await
}

#[tokio::test]
async fn test_append_accepts_a_slice_newer_than_its_delta_instant() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let base_path = format!("p=1/group-0_0-1-0_{SECOND}.parquet");
    let log_path = format!("p=1/.group-0_{SECOND}.log.1_0-1-0");
    let mut append = group(AppendHandle::builder(URI), &store)
        .with_instant_time(FIRST)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .with_file_slice(Some(&base_path), &[&log_path])
        .build()?;
    assert_eq!(append.path(), format!("p=1/.group-0_{FIRST}.log.1_0-1-0"));
    append
        .write(&batch(&["put"], &[Some(3)], &[Some(4)], &[false]))
        .await?;
    let status = append.close().await?;
    assert_eq!(status.stat().num_inserts, Some(0));
    assert_eq!(status.stat().num_update_writes, Some(1));
    assert!(
        merge(&store, &base_path)
            .with_instant_time(FIRST)
            .build()
            .is_err()
    );
    Ok(())
}

/// An append handle stores a CREATE marker for its log file before it writes,
/// as Java's log writers do.
#[tokio::test]
async fn test_append_create_marker_marks_log_file_as_create() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let handle = group(AppendHandle::builder(URI), &store)
        .with_instant_time(FIRST)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .build()?;
    handle.create_marker().await?;
    let marker = Path::from(format!(
        "table/.hoodie/.temp/{FIRST}/{}.marker.CREATE",
        handle.path()
    ));
    assert!(store.head(&marker).await.is_ok(), "missing {marker}");
    Ok(())
}

#[tokio::test]
async fn test_cow_event_time_stale_delete_is_a_noop() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut original = create(&store, FIRST).build()?;
    let path = original.path().to_owned();
    original
        .write(&batch(&["a"], &[Some(3)], &[Some(20)], &[false]))
        .await?;
    original.close().await?;

    let options = OPTIONS.into_iter().chain([
        ("hoodie.record.merge.mode", "EVENT_TIME_ORDERING"),
        ("hoodie.table.ordering.fields", "time"),
    ]);
    let mut rewrite = merge(&store, &path)
        .with_resolved_options(options.clone())
        .build()?;
    rewrite
        .write(&batch(&["a"], &[None], &[Some(19)], &[true]))
        .await?;
    assert!(rewrite.close().await?.is_none());

    let mut rewrite = merge(&store, &path)
        .with_resolved_options(options)
        .build()?;
    let out = rewrite.path().to_owned();
    rewrite
        .write(&batch(
            &["a", "missing", "new"],
            &[Some(9), None, Some(5)],
            &[Some(19), None, Some(1)],
            &[false, true, false],
        ))
        .await?;
    let status = rewrite.close().await?.unwrap();
    assert_eq!(status.stat().num_update_writes, Some(0));
    assert_eq!(status.stat().num_deletes, Some(0));
    assert_eq!(status.stat().num_inserts, Some(1));
    let rows = read_base(&store, &out).await?;
    let values = rows
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.values().as_ref(), &[3, 5]);
    Ok(())
}

#[tokio::test]
async fn test_invalid_input_cannot_publish_an_earlier_valid_batch() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut handle = create(&store, FIRST).build()?;
    let path = handle.path().to_owned();
    let rows = batch(&["a"], &[Some(10)], &[Some(5)], &[false]);
    handle.write(&rows).await?;
    let mut bad = rows;
    bad = RecordBatch::try_new(
        Arc::new(Schema::new(
            bad.schema()
                .fields()
                .iter()
                .cloned()
                .chain([Arc::new(Field::new(
                    "_hoodie_partition_path",
                    DataType::Utf8,
                    false,
                ))])
                .collect::<Vec<_>>(),
        )),
        bad.columns()
            .iter()
            .cloned()
            .chain([Arc::new(StringArray::from(vec!["bad"])) as ArrayRef])
            .collect(),
    )?;
    assert!(handle.write(&bad).await.is_err());
    assert!(handle.close().await.is_err());
    assert!(
        store
            .get(&Path::from(format!("table/{path}")))
            .await
            .is_err()
    );
    for option in [
        ("hoodie.populate.meta.fields", "false"),
        ("hoodie.allow.operation.metadata.field", "true"),
        ("hoodie.metadata.streaming.write.enabled", "true"),
        ("hoodie.schema.on.read.enable", "true"),
        ("hoodie.table.cdc.enabled", "true"),
        ("hoodie.record.merge.mode", "CUSTOM"),
        ("hoodie.record.merger.impls", "EngineMerger"),
        ("hoodie.table.partial.update.mode", "KEEP_VALUES"),
        ("hoodie.table.version", "6"),
    ] {
        assert!(
            create(&store, FIRST)
                .with_resolved_options(OPTIONS.into_iter().chain([option]))
                .build()
                .is_err(),
            "{option:?}"
        );
    }
    for (field, marker) in [
        (
            "hoodie.payload.delete.field",
            "hoodie.payload.delete.marker",
        ),
        (
            "hoodie.record.merge.property.hoodie.payload.delete.field",
            "hoodie.record.merge.property.hoodie.payload.delete.marker",
        ),
    ] {
        let result = create(&store, FIRST)
            .with_resolved_options(OPTIONS.into_iter().chain([(field, "op"), (marker, "D")]))
            .build();
        assert!(matches!(
            result,
            Err(CoreError::Unsupported(message)) if message.contains("custom delete marker")
        ));
    }
    Ok(())
}

/// A table on local storage without the metadata table, so the completed
/// instant alone publishes the staged files.
async fn local_table(dir: &std::path::Path, table_type: &str, ordering: bool) -> Result<Table> {
    let mut builder = Table::create(dir.to_str().unwrap())
        .with_table_name("test")
        .with_table_type(table_type.parse()?)
        .with_metadata_table_enabled(false)
        .with_record_index_enabled(false);
    if ordering {
        builder = builder.with_ordering_fields(["time"]);
    }
    builder.create().await
}

/// Request and fence an instant the way an external coordinator does
/// before its handles stage files.
async fn begin(table: &Table, action: Action) -> Result<String> {
    let instant = generate_instant_time("local").await;
    crate::write::fence_timeline_instant(
        &table.file_system_view.storage,
        &timeline_dir(table),
        &instant,
        action,
        Vec::new(),
        crate::write::inflight_commit_metadata_bytes("UPSERT", true)?,
    )
    .await?;
    Ok(instant)
}

/// Complete `instant` with the handles' statuses and return the snapshot as
/// sorted `(record key, value)` pairs.
async fn commit_and_read(
    table: &Table,
    instant: &str,
    action: Action,
    statuses: Vec<WriteStatus>,
) -> Result<Vec<(String, i64)>> {
    let bytes = crate::write::commit_metadata_bytes(
        table,
        "UPSERT",
        crate::write::stats_by_partition(statuses.into_iter().map(|s| s.stat).collect()),
        None,
        schema().as_ref(),
    )?;
    let completed =
        Instant::new_completed(instant, action, Some(generate_instant_time("local").await))?;
    table
        .file_system_view
        .storage
        .put_file_if_absent(
            &completed.relative_path_with_base(&timeline_dir(table))?,
            bytes,
        )
        .await?;
    let table = Table::new(table.base_url().as_str()).await?;
    let mut rows = Vec::new();
    for batch in table.read(&ReadOptions::new()).await? {
        let keys = string_column(&batch, "_hoodie_record_key")?;
        let values = batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        rows.extend(
            keys.iter()
                .zip(values.iter())
                .map(|(key, value)| (key.unwrap().to_owned(), value.unwrap())),
        );
    }
    rows.sort_unstable();
    Ok(rows)
}

fn local<H>(builder: WriteHandleBuilder<H>, table: &Table, instant: &str) -> WriteHandleBuilder<H> {
    builder
        .with_resolved_options(table.hudi_configs.as_options())
        .with_data_schema(schema())
        .with_instant_time(instant)
        .with_partition_path("")
        .with_file_id("group-0")
        .with_write_token("0-1-0")
        .with_task_partition_id(5)
}

#[tokio::test]
async fn test_merge_can_apply_mutations_to_a_new_cow_group() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let options = OPTIONS.into_iter().chain([
        ("hoodie.record.merge.mode", "EVENT_TIME_ORDERING"),
        ("hoodie.table.ordering.fields", "time"),
    ]);
    let empty_group = || {
        group(MergeHandle::builder(URI), &store)
            .with_instant_time(FIRST)
            .with_resolved_options(options.clone())
            .with_empty_file_group()
    };
    let mut handle = empty_group().build()?;
    let output = handle.path().to_owned();
    assert_eq!(output, format!("p=1/group-0_0-1-0_{FIRST}.parquet"));
    handle
        .write(&batch(
            &["a", "a", "b", "b", "absent"],
            &[Some(13), Some(12), Some(25), None, None],
            &[Some(3), Some(2), Some(5), Some(5), None],
            &[false, false, false, true, true],
        ))
        .await?;
    let stat = handle.close().await?.unwrap();
    assert_eq!(stat.stat().num_writes, Some(1));
    assert_eq!(stat.stat().num_inserts, Some(1));
    assert_eq!(stat.stat().num_update_writes, Some(0));
    assert_eq!(stat.stat().num_deletes, Some(2));
    assert_eq!(stat.stat().prev_commit.as_deref(), Some("null"));
    assert_eq!(stat.stat().prev_base_file, None);
    let rows = read_base(&store, &output).await?;
    assert_eq!(rows.num_rows(), 1);
    assert_eq!(string_column(&rows, "_hoodie_record_key")?.value(0), "a");
    assert_eq!(
        string_column(&rows, "_hoodie_file_name")?.value(0),
        output.rsplit('/').next().unwrap()
    );
    assert!(rows.column_by_name(DELETE_FIELD).is_none());
    assert_eq!(
        rows.column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        13
    );
    assert_eq!(
        merge(&store, &output)
            .with_instant_time(FIRST)
            .build()?
            .path(),
        format!("p=1/group-0_0-1-0-0_{FIRST}.parquet")
    );

    let mut deletes = empty_group().with_write_token("0-1-1").build()?;
    let deleted_path = deletes.path().to_owned();
    deletes
        .write(&batch(
            &["a", "a", "absent"],
            &[Some(1), None, None],
            &[Some(1), Some(2), None],
            &[false, true, true],
        ))
        .await?;
    assert!(deletes.close().await?.is_none());
    assert!(
        store
            .get(&Path::from(format!("table/{deleted_path}")))
            .await
            .is_err()
    );

    let base_supplied = empty_group()
        .with_write_token("0-1-2")
        .with_file_slice(Some(&output), &[])
        .build();
    assert!(
        matches!(base_supplied, Err(CoreError::Write(ref m)) if m.contains("takes no base file"))
    );
    assert!(matches!(
        empty_group().with_resolved_options(MOR).build(),
        Err(CoreError::Unsupported(ref m)) if m.contains("requires a COW base slice")
    ));
    Ok(())
}

/// An empty-group merge, committed, reads back one winner per key under
/// event-time and commit-time ordering.
#[tokio::test]
async fn test_empty_group_merge_commits_and_reads_back() -> Result<()> {
    for (event_time, expected) in [(true, vec![("a", 13), ("d", 40)]), (false, vec![("a", 12)])] {
        let dir = tempfile::tempdir().unwrap();
        let table = local_table(dir.path(), "COPY_ON_WRITE", event_time).await?;
        let instant = begin(&table, Action::Commit).await?;
        let mut handle = local(
            MergeHandle::builder(table.base_url().as_str()),
            &table,
            &instant,
        )
        .with_empty_file_group()
        .build()?;
        handle
            .write(&batch(
                &["a", "a", "b", "b", "absent"],
                &[Some(13), Some(12), Some(25), None, None],
                &[Some(3), Some(2), Some(5), Some(5), None],
                &[false, false, false, true, true],
            ))
            .await?;
        handle
            .write(&batch(
                &["d", "d"],
                &[Some(40), None],
                &[Some(1), Some(0)],
                &[false, true],
            ))
            .await?;
        let status = handle.close().await?.unwrap();
        let rows = commit_and_read(&table, &instant, Action::Commit, vec![status]).await?;
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect();
        assert_eq!(rows, expected, "event time: {event_time}");
    }
    Ok(())
}

#[tokio::test]
async fn test_append_can_keep_all_mutations_in_flushed_blocks() -> Result<()> {
    let store = Arc::new(InMemory::new());
    let mut handle = group(AppendHandle::builder(URI), &store)
        .with_instant_time(FIRST)
        .with_log_version(1)
        .with_resolved_options(MOR)
        .with_precombine(false)
        .build()?;
    let path = handle.path().to_owned();
    handle
        .write(&batch(
            &["a", "a", "a"],
            &[Some(13), None, Some(16)],
            &[Some(3), Some(5), Some(6)],
            &[false, true, false],
        ))
        .await?;
    handle
        .write(&batch(&["a"], &[None], &[Some(4)], &[true]))
        .await?;
    let stat = handle.close().await?;
    assert_eq!(stat.stat().num_writes, Some(2));
    assert_eq!(stat.stat().num_inserts, Some(2));
    assert_eq!(stat.stat().num_deletes, Some(2));
    assert_eq!(stat.stat().total_log_records, Some(4));
    assert_eq!(stat.stat().total_log_blocks, Some(2));
    let configs = Arc::new(HudiConfigs::new(MOR));
    let storage = Storage::new_with_object_store(
        url::Url::parse(URI).unwrap(),
        store.clone(),
        configs.clone(),
    );
    let mut log = LogFileReader::new(configs, storage, &path).await?;
    let blocks = log
        .read_all_blocks(&InstantRange::up_to(FIRST, "UTC"))
        .await?;
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0].block_type, BlockType::ParquetData);
    assert_eq!(blocks[1].block_type, BlockType::Delete);
    let LogBlockContent::Records(data) = &blocks[0].content else {
        panic!("expected Parquet records");
    };
    let rows = &data.data_batches[0];
    let values = rows
        .column_by_name("value")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.values().as_ref(), &[13, 16]);
    let LogBlockContent::Records(deletes) = &blocks[1].content else {
        panic!("expected delete records");
    };
    let deletes = &deletes.delete_batches[0].0;
    assert_eq!(
        string_column(deletes, "recordKey")?
            .iter()
            .flatten()
            .collect::<Vec<_>>(),
        ["a", "a"]
    );
    let ordering = deletes
        .column(2)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(ordering.values().as_ref(), &[5, 4]);
    Ok(())
}

/// A flush without precombine, committed, reads back with the reader's
/// merge, which applies the delete block last: under commit time its deletes
/// win, and under event time they win ties (`c`) and with no ordering value
/// (`e`). The default still reduces before writing.
#[tokio::test]
async fn test_append_without_precombine_commits_and_reads_back() -> Result<()> {
    for (event_time, precombine, writes, expected) in [
        (true, false, 6, vec![("a", 16), ("b", 20)]),
        (
            true,
            true,
            4,
            vec![("a", 16), ("b", 20), ("c", 31), ("e", 51)],
        ),
        (false, false, 6, vec![("b", 21)]),
        (
            false,
            true,
            4,
            vec![("a", 16), ("b", 21), ("c", 31), ("e", 51)],
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let table = local_table(dir.path(), "MERGE_ON_READ", event_time).await?;
        let instant = begin(&table, Action::DeltaCommit).await?;
        let mut builder = local(
            AppendHandle::builder(table.base_url().as_str()),
            &table,
            &instant,
        )
        .with_log_version(1);
        if !precombine {
            builder = builder.with_precombine(false);
        }
        let mut handle = builder.build()?;
        handle
            .write(&batch(
                &["a", "a", "a", "b", "c", "c", "e", "e"],
                &[
                    Some(13),
                    None,
                    Some(16),
                    Some(20),
                    None,
                    Some(31),
                    None,
                    Some(51),
                ],
                &[
                    Some(3),
                    Some(5),
                    Some(6),
                    Some(2),
                    Some(4),
                    Some(4),
                    None,
                    Some(9),
                ],
                &[false, true, false, false, true, false, true, false],
            ))
            .await?;
        handle
            .write(&batch(&["b"], &[Some(21)], &[Some(1)], &[false]))
            .await?;
        let status = handle.close().await?;
        assert_eq!(status.stat().num_writes, Some(writes));
        let rows = commit_and_read(&table, &instant, Action::DeltaCommit, vec![status]).await?;
        let expected: Vec<_> = expected
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect();
        assert_eq!(
            rows, expected,
            "event time: {event_time}, precombine: {precombine}"
        );
    }
    Ok(())
}

type MapRow = (
    &'static str,
    Option<Vec<(&'static str, Option<&'static str>)>>,
);

/// `id`, an `attrs` map with the field names `MapBuilder` gives it, and `v`.
fn map_rows(rows: &[MapRow], v: i64, with_key: bool) -> RecordBatch {
    use arrow_array::builder::{MapBuilder, StringBuilder};
    let mut attrs = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    for (_, entries) in rows {
        for (k, v) in entries.iter().flatten() {
            attrs.keys().append_value(k);
            attrs.values().append_option(*v);
        }
        attrs.append(entries.is_some()).unwrap();
    }
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0)));
    let mut columns = vec![
        ("id", ids.clone()),
        ("attrs", Arc::new(attrs.finish()) as ArrayRef),
        (
            "v",
            Arc::new(Int64Array::from(vec![v; rows.len()])) as ArrayRef,
        ),
    ];
    if with_key {
        columns.insert(0, ("_hoodie_record_key", ids));
    }
    RecordBatch::try_from_iter_with_nullable(
        columns
            .into_iter()
            .map(|(name, array)| (name, array, name == "attrs")),
    )
    .unwrap()
}

/// A COW table holding `rows` written by `Table::append`, and that file's path.
async fn appended_map_table(dir: &tempfile::TempDir, rows: &[MapRow]) -> Result<(Table, String)> {
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("maps")
        .with_record_key_fields(["id"])
        .with_ordering_fields(["v"])
        .create()
        .await?;
    table.append([map_rows(rows, 1, false)]).await?;
    let mut files = std::fs::read_dir(dir.path())?
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".parquet"));
    let file = files.next().unwrap();
    assert!(files.next().is_none());
    Ok((table, file))
}

fn map_handle<H>(table: &Table, builder: WriteHandleBuilder<H>) -> WriteHandleBuilder<H> {
    builder
        .with_resolved_options(table.hudi_configs.as_options())
        .with_data_schema(map_rows(&[], 1, false).schema())
        .with_instant_time("29991231000000000")
        .with_partition_path("")
        .with_write_token("0-1-0")
        .with_task_partition_id(0)
}

fn file_fields(dir: &tempfile::TempDir, file: &str) -> arrow_schema::Fields {
    let file = std::fs::File::open(dir.path().join(file)).unwrap();
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    builder.schema().fields().clone()
}

type MapEntries = Vec<(String, Option<Vec<String>>)>;

/// `(id, attrs)` of every row, read with the table's commit schema.
async fn read_map_rows(table: &Table, file: &str) -> Result<MapEntries> {
    let reader = table
        .create_file_group_reader_with_options(None, Vec::<(String, String)>::new())
        .await?;
    let rows = reader
        .read_file_slice_from_paths(file, Vec::<String>::new(), &ReadOptions::new())
        .await?;
    map_entries(&rows)
}

/// `(id, attrs)` of every row, sorted by id.
fn map_entries(rows: &RecordBatch) -> Result<MapEntries> {
    let ids = string_column(rows, "id")?;
    let attrs = rows
        .column_by_name("attrs")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::MapArray>()
        .unwrap();
    let mut out: Vec<_> = (0..rows.num_rows())
        .map(|i| {
            let entries = attrs.is_valid(i).then(|| {
                let entry = attrs.value(i);
                let keys = entry.column(0).as_any().downcast_ref::<StringArray>();
                let values = entry.column(1).as_any().downcast_ref::<StringArray>();
                let (keys, values) = (keys.unwrap(), values.unwrap());
                (0..entry.len())
                    .map(|j| format!("{}={}", keys.value(j), values.value(j)))
                    .collect()
            });
            (ids.value(i).to_owned(), entries)
        })
        .collect();
    out.sort();
    Ok(out)
}

#[tokio::test]
async fn test_create_handle_stores_map_columns_as_append_does() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (table, appended) =
        appended_map_table(&dir, &[("a", Some(vec![("k", Some("v"))]))]).await?;
    let mut handle = map_handle(&table, CreateHandle::builder(table.base_url()))
        .with_file_id("created-0")
        .build()?;
    let path = handle.path().to_owned();
    let rows: [MapRow; 3] = [
        ("b", None),
        ("c", Some(vec![])),
        ("d", Some(vec![("k1", Some("x")), ("k2", Some("y"))])),
    ];
    handle.write(&map_rows(&rows, 1, true)).await?;
    handle.close().await?;

    let expected = |pairs: &[&str]| Some(pairs.iter().map(|p| p.to_string()).collect());
    assert_eq!(
        read_map_rows(&table, &path).await?,
        [
            ("b".into(), None),
            ("c".into(), expected(&[])),
            ("d".into(), expected(&["k1=x", "k2=y"])),
        ]
    );
    assert_eq!(file_fields(&dir, &path), file_fields(&dir, &appended));
    Ok(())
}

#[tokio::test]
async fn test_merge_handle_rewrites_map_columns_as_append_stores_them() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (table, appended) =
        appended_map_table(&dir, &[("a", Some(vec![("k", Some("v"))])), ("b", None)]).await?;
    let file_id = appended.split('_').next().unwrap().to_owned();
    let mut handle = map_handle(&table, MergeHandle::builder(table.base_url()))
        .with_file_id(file_id)
        .with_file_slice(Some(&appended), &[])
        .build()?;
    let path = handle.path().to_owned();
    let rows: [MapRow; 2] = [("b", Some(vec![("k2", Some("y"))])), ("c", Some(vec![]))];
    handle.write(&map_rows(&rows, 1, true)).await?;
    handle.close().await?.unwrap();

    assert_eq!(file_fields(&dir, &path), file_fields(&dir, &appended));
    let expected = |pairs: &[&str]| Some(pairs.iter().map(|p| p.to_string()).collect());
    assert_eq!(
        read_map_rows(&table, &path).await?,
        [
            ("a".into(), expected(&["k=v"])),
            ("b".into(), expected(&["k2=y"])),
            ("c".into(), expected(&[])),
        ]
    );
    Ok(())
}

#[tokio::test]
async fn test_handles_reject_sorted_maps_as_append_does() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (mut table, _) = appended_map_table(&dir, &[("a", None)]).await?;
    let rows = map_rows(&[("b", Some(vec![("k", Some("v"))]))], 1, true);
    let sorted = |batch: &RecordBatch| -> RecordBatch {
        let schema = batch.schema();
        let (index, field) = schema.column_with_name("attrs").unwrap();
        let DataType::Map(entries, false) = field.data_type() else {
            unreachable!()
        };
        let data_type = DataType::Map(entries.clone(), true);
        let data = batch
            .column(index)
            .to_data()
            .into_builder()
            .data_type(data_type.clone());
        let mut columns = batch.columns().to_vec();
        columns[index] = arrow_array::make_array(data.build().unwrap());
        let mut fields = schema.fields().to_vec();
        fields[index] = Arc::new(field.clone().with_data_type(data_type));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
    };
    let appended = table
        .append([sorted(&rows).project(&[1, 2, 3])?])
        .await
        .unwrap_err();
    let built = map_handle(&table, CreateHandle::builder(table.base_url()))
        .with_data_schema(sorted(&rows).project(&[1, 2, 3])?.schema())
        .with_file_id("created-0")
        .build()
        .err()
        .expect("a sorted map cannot be stored, so build must refuse it");
    let shape = |error: &CoreError| {
        let message = error.to_string();
        message.split_once(" for writing: ").unwrap().0.to_owned()
    };
    assert_eq!(shape(&built), shape(&appended));
    assert!(shape(&built).contains("cannot convert column 'attrs'"));
    Ok(())
}

/// [`schema`] with `field` appended.
fn schema_with(field: Field) -> SchemaRef {
    let mut fields = schema().fields().to_vec();
    fields.push(Arc::new(field));
    Arc::new(Schema::new(fields))
}

fn variant_field(name: &str) -> Field {
    let bytes = |name| Field::new(name, DataType::Binary, false);
    Field::new(
        name,
        DataType::Struct(vec![bytes("metadata"), bytes("value")].into()),
        false,
    )
    .with_extension_type(parquet::variant::VariantType)
}

fn string_map(key: DataType, sorted: bool) -> DataType {
    let entries = Field::new(
        "entries",
        DataType::Struct(
            vec![
                Field::new("keys", key, false),
                Field::new("values", DataType::Utf8, true),
            ]
            .into(),
        ),
        false,
    );
    DataType::Map(Arc::new(entries), sorted)
}

/// Each schema `build()` refuses, with the cause its error names; `None` is a type the
/// commit schema has no Avro mapping for.
#[test]
fn test_build_refuses_schemas_a_table_cannot_store() {
    use arrow_schema::TimeUnit;
    let column = |data_type| Field::new("c", data_type, true);
    let cases = [
        (
            "8",
            variant_field("c"),
            Some("Variant writes require table version 9"),
        ),
        ("9", column(DataType::UInt8), None),
        ("9", column(DataType::UInt16), None),
        ("9", column(DataType::UInt32), None),
        ("9", column(DataType::UInt64), None),
        ("9", column(DataType::Time32(TimeUnit::Millisecond)), None),
        ("9", column(DataType::Time64(TimeUnit::Microsecond)), None),
        ("9", column(DataType::Date64), None),
        (
            "9",
            column(DataType::Timestamp(TimeUnit::Second, None)),
            Some("does not support Arrow timestamp unit Second"),
        ),
        (
            "9",
            column(DataType::Timestamp(
                TimeUnit::Nanosecond,
                Some("UTC".into()),
            )),
            Some("does not support Arrow timestamp unit Nanosecond"),
        ),
        (
            "9",
            Field::new_dictionary("c", DataType::Int32, DataType::Utf8, true),
            None,
        ),
        (
            "9",
            column(string_map(DataType::Int32, false)),
            Some("cannot map Arrow map key type Int32 to Avro"),
        ),
        (
            "9",
            column(string_map(DataType::Utf8, true)),
            Some("no cast exists"),
        ),
    ];
    let store = Arc::new(InMemory::new());
    let mut wrong = Vec::new();
    for (version, field, cause) in cases {
        let data_type = field.data_type().clone();
        let cause = cause.map_or_else(
            || format!("cannot map Arrow type {data_type:?} to Avro"),
            str::to_owned,
        );
        let error = create(&store, FIRST)
            .with_resolved_options(
                OPTIONS
                    .into_iter()
                    .chain([("hoodie.table.version", version)]),
            )
            .with_data_schema(schema_with(field))
            .build()
            .err();
        if !error
            .as_ref()
            .is_some_and(|e| e.to_string().contains(&cause))
        {
            wrong.push(format!("{data_type}: expected '{cause}', got {error:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "build must refuse each schema: {wrong:#?}"
    );
}

#[tokio::test]
async fn test_handle_rejects_invalid_variant_and_stages_nothing() -> Result<()> {
    use arrow_array::{BinaryArray, MapArray, StructArray};
    let variant = |metadata: &'static [u8], value: &'static [u8]| -> ArrayRef {
        let DataType::Struct(fields) = variant_field("v").data_type().clone() else {
            unreachable!()
        };
        Arc::new(StructArray::new(
            fields,
            vec![
                Arc::new(BinaryArray::from_vec(vec![metadata])),
                Arc::new(BinaryArray::from_vec(vec![value])),
            ],
            None,
        ))
    };
    let in_map = |values: ArrayRef| -> (Field, ArrayRef) {
        let entries = StructArray::from(vec![
            (
                Arc::new(Field::new("keys", DataType::Utf8, false)),
                Arc::new(StringArray::from(vec!["k"])) as ArrayRef,
            ),
            (Arc::new(variant_field("values")), values),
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
        (
            Field::new("v", map.data_type().clone(), false),
            Arc::new(map),
        )
    };
    // A valid null Variant over an empty dictionary, and the bytes append's Variant tests reject.
    let valid = variant(&[1, 0, 0], &[0]);
    let invalid = variant(&[255, 255], &[0]);
    let cases = [
        (
            (variant_field("v"), valid.clone()),
            (variant_field("v"), invalid.clone()),
        ),
        (in_map(valid), in_map(invalid)),
    ];
    for ((field, good), (_, bad)) in cases {
        let store = Arc::new(InMemory::new());
        let data_type = field.data_type().clone();
        let schema = schema_with(field);
        let mut handle = create(&store, FIRST)
            .with_data_schema(schema.clone())
            .build()?;
        let rows = |column: ArrayRef| {
            let mut columns = batch(&["a"], &[Some(10)], &[Some(5)], &[false])
                .project(&[0, 1, 2])?
                .columns()
                .to_vec();
            columns.push(column);
            let key = Field::new("_hoodie_record_key", DataType::Utf8, false);
            let fields = [Arc::new(key)]
                .into_iter()
                .chain(schema.fields().iter().cloned());
            RecordBatch::try_new(Arc::new(Schema::new(fields.collect::<Vec<_>>())), columns)
        };
        handle.write(&rows(good)?).await?;
        let error = handle.write(&rows(bad)?).await.unwrap_err();
        assert!(
            error.to_string().contains("invalid Variant"),
            "{data_type}: {error}"
        );
        assert!(handle.close().await.is_err(), "{data_type}");
        let staged: Vec<_> = futures::TryStreamExt::try_collect(object_store::ObjectStore::list(
            store.as_ref(),
            None,
        ))
        .await
        .map_err(crate::storage::error::StorageError::from)?;
        assert!(staged.is_empty(), "{data_type}: {staged:?}");
    }
    Ok(())
}

#[tokio::test]
async fn test_handle_refuses_shredded_variant_before_cast() -> Result<()> {
    let json: ArrayRef = Arc::new(StringArray::from(vec![r#"{"x":7,"keep":1}"#]));
    let logical = parquet::variant::json_to_variant(&json)?;
    let target = DataType::Struct(vec![Field::new("x", DataType::Int64, true)].into());
    let shredded = parquet::variant::shred_variant(&logical, &target)?;
    let shredded_field = shredded.field("v");
    let variant_values: ArrayRef = Arc::new(shredded.into_inner());

    let store = Arc::new(InMemory::new());
    let schema = schema_with(variant_field("v"));
    let mut handle = create(&store, FIRST)
        .with_data_schema(schema.clone())
        .build()?;
    let base = batch(&["a"], &[Some(10)], &[Some(5)], &[false]).project(&[0, 1, 2])?;
    let mut fields = vec![Arc::new(Field::new(
        "_hoodie_record_key",
        DataType::Utf8,
        false,
    ))];
    fields.extend(schema.fields()[..2].iter().cloned());
    fields.push(Arc::new(shredded_field));
    let mut columns = base.columns().to_vec();
    columns.push(variant_values);
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;

    let error = handle.write(&rows).await.unwrap_err();
    assert!(
        error
            .to_string()
            .contains("supply logical unshredded Variant values"),
        "{error}"
    );
    assert!(handle.close().await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_handle_accepts_variant_data_matching_declared_type_without_extension() -> Result<()> {
    use arrow_array::StructArray;

    let json: ArrayRef = Arc::new(StringArray::from(vec![r#"{"x":7,"keep":1}"#]));
    let logical = parquet::variant::json_to_variant(&json)?;
    let variant_schema = Field::new(
        "v",
        DataType::Struct(
            vec![
                Field::new("value", DataType::Binary, true),
                Field::new("metadata", DataType::Binary, true),
            ]
            .into(),
        ),
        false,
    )
    .with_extension_type(parquet::variant::VariantType);
    let array: ArrayRef = Arc::new(StructArray::try_new(
        match variant_schema.data_type() {
            DataType::Struct(fields) => fields.clone(),
            _ => unreachable!(),
        },
        vec![
            arrow::compute::cast(logical.value_column(), &DataType::Binary)?,
            arrow::compute::cast(logical.metadata_column(), &DataType::Binary)?,
        ],
        None,
    )?);
    let schema = schema_with(variant_schema.clone());
    let mut handle = create(&Arc::new(InMemory::new()), FIRST)
        .with_data_schema(schema.clone())
        .build()?;
    let base = batch(&["a"], &[Some(10)], &[Some(5)], &[false]).project(&[0, 1, 2])?;
    let mut fields = vec![Arc::new(Field::new(
        "_hoodie_record_key",
        DataType::Utf8,
        false,
    ))];
    fields.extend(schema.fields()[..2].iter().cloned());
    fields.push(Arc::new(Field::new(
        "v",
        variant_schema.data_type().clone(),
        false,
    )));
    let mut columns = base.columns().to_vec();
    columns.push(array);
    let rows = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;

    handle.write(&rows).await?;
    handle.close().await?;
    Ok(())
}

#[tokio::test]
async fn test_append_handle_logs_map_columns_as_append_stores_them() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("maps")
        .with_table_type(crate::config::table::TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["v"])
        .create()
        .await?;
    table.append([map_rows(&[("z", None)], 1, false)]).await?;
    let mut base = map_handle(&table, CreateHandle::builder(table.base_url()))
        .with_file_id("group-0")
        .build()?;
    let base_path = base.path().to_owned();
    let first: [MapRow; 2] = [("a", Some(vec![("k", Some("v"))])), ("b", None)];
    base.write(&map_rows(&first, 1, true)).await?;
    base.close().await?;

    let mut log = map_handle(&table, AppendHandle::builder(table.base_url()))
        .with_file_id("group-0")
        .with_instant_time("29991231000000001")
        .with_log_version(1)
        .with_file_slice(Some(&base_path), &[])
        .build()?;
    let log_path = log.path().to_owned();
    let second: [MapRow; 2] = [("b", Some(vec![("k2", Some("y"))])), ("c", Some(vec![]))];
    log.write(&map_rows(&second, 2, true)).await?;
    log.close().await?;

    let reader = FileGroupReader::builder(table.base_url().to_string())
        .with_resolved_options(table.hudi_configs.as_options())
        .with_data_schema(Arc::new(table.get_schema_with_meta_fields().await?))
        .build()?;
    let rows = reader
        .read_file_slice_from_paths(&base_path, [&log_path], &ReadOptions::new())
        .await?;
    let expected = |pairs: &[&str]| Some(pairs.iter().map(|p| p.to_string()).collect());
    assert_eq!(
        map_entries(&rows)?,
        [
            ("a".into(), expected(&["k=v"])),
            ("b".into(), expected(&["k2=y"])),
            ("c".into(), expected(&[])),
        ]
    );
    let storage = Storage::new(Arc::default(), table.hudi_configs.clone())?;
    let mut log = LogFileReader::new(table.hudi_configs.clone(), storage, &log_path).await?;
    let blocks = log
        .read_all_blocks(&InstantRange::up_to("30001231000000000", "UTC"))
        .await?;
    let LogBlockContent::Records(data) = &blocks[0].content else {
        panic!("expected Parquet records");
    };
    let stored = table.get_schema().await?;
    assert_eq!(
        data.data_batches[0].schema().field_with_name("attrs")?,
        stored.field_with_name("attrs")?
    );
    Ok(())
}

/// `id`, a `counts` map whose Int64 values are required, and `v`.
fn required_value_map_rows(ids: &[&str], with_key: bool) -> RecordBatch {
    use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
    let mut counts = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new())
        .with_values_field(Field::new("values", DataType::Int64, false));
    for _ in ids {
        counts.keys().append_value("k");
        counts.values().append_value(1);
        counts.append(true).unwrap();
    }
    let ids: ArrayRef = Arc::new(StringArray::from_iter_values(ids.iter().copied()));
    let v: ArrayRef = Arc::new(Int64Array::from(vec![1; ids.len()]));
    let mut columns = vec![
        ("id", ids.clone()),
        ("counts", Arc::new(counts.finish()) as ArrayRef),
        ("v", v),
    ];
    if with_key {
        columns.insert(0, ("_hoodie_record_key", ids));
    }
    RecordBatch::try_from_iter_with_nullable(
        columns
            .into_iter()
            .map(|(name, array)| (name, array, name == "counts")),
    )
    .unwrap()
}

#[tokio::test]
async fn test_handles_keep_required_map_values_required() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut table = Table::create(dir.path().to_str().unwrap())
        .with_table_name("maps")
        .with_table_type(crate::config::table::TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["v"])
        .create()
        .await?;
    table
        .append([required_value_map_rows(&["z"], false)])
        .await?;
    let required_values = serde_json::json!({"type": "map", "values": "long"});
    let counts_type = |avro: &str| {
        let avro: serde_json::Value = serde_json::from_str(avro).unwrap();
        let fields = avro["fields"].as_array().unwrap().clone();
        let counts = fields.into_iter().find(|f| f["name"] == "counts").unwrap();
        counts["type"][1].clone()
    };
    assert_eq!(
        counts_type(&table.get_schema_in_avro_str().await?),
        required_values
    );

    let schema = required_value_map_rows(&[], false).schema();
    let mut base = map_handle(&table, CreateHandle::builder(table.base_url()))
        .with_data_schema(schema.clone())
        .with_file_id("group-0")
        .build()?;
    let base_path = base.path().to_owned();
    base.write(&required_value_map_rows(&["a"], true)).await?;
    base.close().await?;
    let file = file_fields(&dir, &base_path);
    let DataType::Map(entries, _) = file.find("counts").unwrap().1.data_type() else {
        panic!("counts must be a map");
    };
    let DataType::Struct(kv) = entries.data_type() else {
        panic!("map entries must be a struct");
    };
    assert!(
        !kv[1].is_nullable(),
        "the base file keeps the value required"
    );

    let mut log = map_handle(&table, AppendHandle::builder(table.base_url()))
        .with_data_schema(schema)
        .with_file_id("group-0")
        .with_instant_time("29991231000000001")
        .with_log_version(1)
        .with_file_slice(Some(&base_path), &[])
        .build()?;
    let log_path = log.path().to_owned();
    log.write(&required_value_map_rows(&["b"], true)).await?;
    log.close().await?;
    let storage = Storage::new(Arc::default(), table.hudi_configs.clone())?;
    let mut log = LogFileReader::new(table.hudi_configs.clone(), storage, &log_path).await?;
    let blocks = log
        .read_all_blocks(&InstantRange::up_to("30001231000000000", "UTC"))
        .await?;
    let header = &blocks[0].header[&crate::file_group::log_file::BlockMetadataKey::Schema];
    assert_eq!(counts_type(header), required_values);
    Ok(())
}

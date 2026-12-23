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

use arrow_array::{Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray};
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
        .read_all_blocks(&InstantRange::up_to(FIRST, "UTC"))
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

/// A second flush in the instant merges over the empty-group output. As with
/// Flink's coordinator, the commit keeps the group's latest path and marker
/// reconciliation removes the superseded same-instant file.
#[tokio::test]
async fn test_empty_group_output_feeds_a_same_instant_merge() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let table = local_table(dir.path(), "COPY_ON_WRITE", true).await?;
    let instant = begin(&table, Action::Commit).await?;
    let base_uri = table.base_url().to_string();
    let mut first = local(MergeHandle::builder(base_uri.as_str()), &table, &instant)
        .with_empty_file_group()
        .build()?;
    let first_path = first.path().to_owned();
    first
        .write(&batch(
            &["a", "b", "c"],
            &[Some(10), Some(20), Some(30)],
            &[Some(1); 3],
            &[false; 3],
        ))
        .await?;
    let first = first.close().await?.unwrap();
    let mut second = local(MergeHandle::builder(base_uri.as_str()), &table, &instant)
        .with_file_slice(Some(&first_path), &[])
        .build()?;
    assert_eq!(second.path(), format!("group-0_0-1-0-0_{instant}.parquet"));
    second
        .write(&batch(
            &["a", "b", "d"],
            &[Some(11), None, Some(40)],
            &[Some(2), Some(2), Some(2)],
            &[false, true, false],
        ))
        .await?;
    let second = second.close().await?.unwrap();
    assert_eq!(second.stat().num_update_writes, Some(1));
    assert_eq!(second.stat().num_inserts, Some(1));
    assert_eq!(second.stat().num_deletes, Some(1));
    assert_eq!(
        second.stat().prev_base_file.as_deref(),
        Some(first_path.as_str())
    );
    assert_eq!(first.stat().num_inserts, Some(3));
    table
        .file_system_view
        .storage
        .delete_file(&first_path)
        .await?;
    let rows = commit_and_read(&table, &instant, Action::Commit, vec![second]).await?;
    assert_eq!(
        rows,
        [
            ("a".to_owned(), 11),
            ("c".to_owned(), 30),
            ("d".to_owned(), 40)
        ]
    );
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

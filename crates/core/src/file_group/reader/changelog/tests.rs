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
use std::collections::HashMap;

use crate::cdc::CdcFileSplit;
use crate::write::build_delete_log_block;
use apache_avro::types::Value;
use arrow_array::{ArrayRef, Int64Array};
use parquet::arrow::ArrowWriter;

use super::*;
use crate::file_group::log_file::writer::LogFileWriter;
use crate::file_group::reader_v2::reader_context::CONFIG_MERGE_TYPE;

const FIRST: &str = "20261201000000001";
const ROLLED_BACK: &str = "20261201000000002";
const SECOND: &str = "20261201000000003";
const FIRST_LOG: &str = ".group-0_20261201000000001.log.1_0-1-0";
const SECOND_LOG: &str = ".group-0_20261201000000003.log.1_0-1-0";
const OLD_BASE: &str = "group-0_0-1-0_20261201000000001.parquet";
const NEW_BASE: &str = "group-0_0-1-0_20261201000000003.parquet";
const INLINE_CDC: &str = ".group-0_20261201000000003.log.1_0-1-0.cdc";
const NATIVE_CDC: &str = ".group-0_20261201000000003.log.1_0-1-0.cdc.parquet";

fn projected() -> ReadOptions {
    ReadOptions::new().with_projection(["value"])
}

fn unmerged() -> ReadOptions {
    projected().with_hudi_option(CONFIG_MERGE_TYPE, "skip_merge")
}

fn value_rows(changes: &[ChangelogBatch]) -> Vec<(u8, i64)> {
    changes
        .iter()
        .flat_map(|batch| {
            let values = batch
                .rows
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            batch
                .operations
                .values()
                .iter()
                .copied()
                .zip(values.values().iter().copied())
        })
        .collect()
}

fn test_reader(dir: &tempfile::TempDir, table_type: &str) -> Result<FileGroupReader> {
    let base_uri = url::Url::from_directory_path(dir.path())
        .unwrap()
        .to_string();
    FileGroupReader::builder(base_uri)
        .with_resolved_options([
            ("hoodie.table.name", "changes"),
            ("hoodie.table.type", table_type),
            ("hoodie.table.version", "9"),
            ("hoodie.timeline.layout.version", "2"),
            ("hoodie.table.recordkey.fields", "id"),
            ("hoodie.record.merge.mode", "COMMIT_TIME_ORDERING"),
        ])
        .build()
}

fn avro_block(kind: BlockType, instant: &str, json: &str, records: Vec<Value>) -> Vec<u8> {
    let schema = apache_avro::Schema::parse_str(json).unwrap();
    let mut data = Vec::new();
    data.extend(3u32.to_be_bytes());
    data.extend((records.len() as u32).to_be_bytes());
    for record in records {
        let value = apache_avro::to_avro_datum(&schema, record).unwrap();
        data.extend((value.len() as u32).to_be_bytes());
        data.extend(value);
    }
    LogFileWriter::write_log_block(
        kind,
        HashMap::from([
            (BlockMetadataKey::InstantTime, instant.into()),
            (BlockMetadataKey::Schema, json.into()),
        ]),
        &data,
    )
}

fn string(value: &str) -> Value {
    Value::String(value.to_owned())
}

fn intermediate_block(instant: &str, records: &[(&str, &str, i64)]) -> Vec<u8> {
    let json = r#"{"type":"record","name":"mutation","fields":[
        {"name":"_hoodie_commit_time","type":"string"},
        {"name":"_hoodie_record_key","type":"string"},
        {"name":"_hoodie_operation","type":"string"},
        {"name":"id","type":"string"},
        {"name":"value","type":"long"}]}"#;
    let records = records
        .iter()
        .map(|(key, kind, value)| {
            Value::Record(vec![
                ("_hoodie_commit_time".into(), string(instant)),
                ("_hoodie_record_key".into(), string(key)),
                ("_hoodie_operation".into(), string(kind)),
                ("id".into(), string(key)),
                ("value".into(), Value::Long(*value)),
            ])
        })
        .collect();
    avro_block(BlockType::AvroData, instant, json, records)
}

fn parquet_file(dir: &tempfile::TempDir, name: &str, batch: &RecordBatch) {
    let file = std::fs::File::create(dir.path().join(name)).unwrap();
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

fn base_file(dir: &tempfile::TempDir, name: &str, instant: &str, keys: &[&str], vals: &[i64]) {
    base_file_of_commits(dir, name, &vec![instant; keys.len()], keys, vals);
}

fn base_file_of_commits(
    dir: &tempfile::TempDir,
    name: &str,
    instants: &[&str],
    keys: &[&str],
    vals: &[i64],
) {
    let batch = RecordBatch::try_from_iter([
        (
            "_hoodie_commit_time",
            Arc::new(StringArray::from(instants.to_vec())) as ArrayRef,
        ),
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(keys.to_vec())) as ArrayRef,
        ),
        ("id", Arc::new(StringArray::from(keys.to_vec())) as ArrayRef),
        (
            "value",
            Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef,
        ),
    ])
    .unwrap();
    parquet_file(dir, name, &batch);
}

#[tokio::test]
async fn test_intermediate_changelog_keeps_all_operations_and_admits_only_selected_instants()
-> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let mut log = intermediate_block(FIRST, &[("a", "I", 10)]);
    let flagged_record = Value::Record(vec![
        ("_hoodie_is_deleted".into(), Value::Boolean(true)),
        ("value".into(), Value::Long(9)),
    ]);
    log.extend(avro_block(
        BlockType::AvroData,
        FIRST,
        r#"{"type":"record","name":"flagged","fields":[
        {"name":"_hoodie_is_deleted","type":"boolean"},
        {"name":"value","type":"long"}]}"#,
        vec![flagged_record],
    ));
    log.extend(intermediate_block(ROLLED_BACK, &[("a", "U", 999)]));
    std::fs::write(dir.path().join(FIRST_LOG), log).unwrap();

    let mut log = LogFileWriter::write_log_block(
        BlockType::Command,
        HashMap::from([
            (BlockMetadataKey::InstantTime, SECOND.to_owned()),
            (BlockMetadataKey::TargetInstantTime, ROLLED_BACK.to_owned()),
            (BlockMetadataKey::CommandBlockType, "0".to_owned()),
        ]),
        &[],
    );
    log.extend(intermediate_block(
        SECOND,
        &[("a", "-U", 10), ("a", "U", 20), ("a", "D", 20)],
    ));
    log.extend(build_delete_log_block(SECOND, &[("a", "")], 0)?);
    std::fs::write(dir.path().join(SECOND_LOG), log).unwrap();

    let cfg = test_reader(&dir, "MERGE_ON_READ")?;
    let slice = FileSlicePaths {
        base_file: None,
        log_files: vec![FIRST_LOG.to_owned(), SECOND_LOG.to_owned()],
    };
    let mut polled = Vec::new();
    for instant in [FIRST, SECOND] {
        let batch: Vec<_> = cfg
            .clone()
            .with_incremental_instant_times([instant])?
            .read_changelog_stream(&slice, &unmerged())
            .await?
            .try_collect()
            .await?;
        polled.extend(value_rows(&batch));
    }
    let bounded: Vec<_> = cfg
        .read_changelog_stream(&slice, &unmerged())
        .await?
        .try_collect()
        .await?;
    let expected = [(0, 10), (0, 9), (1, 10), (2, 20), (3, 20)];
    assert_eq!(value_rows(&bounded), expected);
    assert_eq!(polled, expected);
    Ok(())
}

#[tokio::test]
async fn test_skip_merge_file_slice_reads_base_then_log_rows() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(&dir, OLD_BASE, FIRST, &["a", "b"], &[5, 6]);
    let mut log = intermediate_block(SECOND, &[("a", "-U", 5), ("a", "U", 10), ("b", "D", 6)]);
    log.extend(build_delete_log_block(SECOND, &[("missing", "")], 0)?);
    std::fs::write(dir.path().join(SECOND_LOG), log).unwrap();

    let slice = FileSlicePaths {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![SECOND_LOG.into()],
    };
    let reader = test_reader(&dir, "MERGE_ON_READ")?;
    let options = unmerged();
    let eager = reader
        .read_file_slice_from_paths(slice.base_path(), &slice.log_files, &options)
        .await?;
    let values = |batch: &RecordBatch| {
        arrow_array::cast::as_primitive_array::<arrow_array::types::Int64Type>(batch.column(0))
            .values()
            .to_vec()
    };
    assert_eq!(values(&eager), [5, 6, 5, 10, 6]);

    let streamed: Vec<_> = reader
        .read_file_slice_from_paths_stream(slice.base_path(), &slice.log_files, &options)
        .await?
        .try_collect()
        .await?;
    assert_eq!(
        streamed.iter().flat_map(values).collect::<Vec<_>>(),
        [5, 6, 5, 10, 6]
    );

    let changes: Vec<_> = reader
        .read_changelog_stream(&slice, &options)
        .await?
        .try_collect()
        .await?;
    assert_eq!(
        value_rows(&changes),
        [(0, 5), (0, 6), (1, 5), (2, 10), (3, 6)]
    );
    let changes: Vec<_> = reader
        .with_incremental_instant_times([SECOND])?
        .read_changelog_stream(&slice, &options)
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&changes), [(1, 5), (2, 10), (3, 6)]);
    Ok(())
}

/// Without meta fields a start timestamp is refused, not answered with every row.
#[tokio::test]
async fn changelog_refuses_a_start_timestamp_without_meta_fields() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(&dir, OLD_BASE, FIRST, &["a", "b"], &[5, 6]);
    let slice = FileSlicePaths {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![],
    };
    let mut reader = test_reader(&dir, "COPY_ON_WRITE")?;
    let mut configs = reader.hudi_configs.as_options();
    configs.insert("hoodie.populate.meta.fields".into(), "false".into());
    reader.hudi_configs = Arc::new(crate::config::HudiConfigs::new(configs));

    let all: Vec<_> = reader
        .read_changelog_stream(&slice, &projected())
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&all), [(0, 5), (0, 6)]);

    let refused = |err: CoreError| {
        assert!(
            matches!(&err, CoreError::Unsupported(msg) if msg.contains("hoodie.populate.meta.fields")),
            "{err:?}"
        );
    };
    let bounded = projected().with_hudi_option("hoodie.read.start.timestamp", FIRST);
    let Err(err) = reader.read_changelog_stream(&slice, &bounded).await else {
        panic!("a start timestamp must be refused");
    };
    refused(err);

    // A `skip_merge` read is refused for its base file; log files alone still read.
    let log = intermediate_block(SECOND, &[("a", "U", 10)]);
    std::fs::write(dir.path().join(SECOND_LOG), log).unwrap();
    let mut slice = FileSlicePaths {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![SECOND_LOG.into()],
    };
    let bounded = unmerged().with_hudi_option("hoodie.read.start.timestamp", FIRST);
    let Err(err) = reader.read_changelog_stream(&slice, &bounded).await else {
        panic!("a start timestamp must be refused");
    };
    refused(err);
    slice.base_file = None;
    let logs: Vec<_> = reader
        .read_changelog_stream(&slice, &bounded)
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&logs), [(2, 10)]);
    Ok(())
}

#[tokio::test]
async fn test_cdc_inline_before_after_expands_update_into_two_ordered_images() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let json = r#"{"type":"record","name":"CDC","fields":[
        {"name":"op","type":"string"},
        {"name":"before","type":["null",{"type":"record","name":"Row","fields":[{"name":"value","type":"long"}]}]},
        {"name":"after","type":["null","Row"]}]}"#;
    fn image(value: Option<i64>) -> Value {
        match value {
            None => Value::Union(0, Box::new(Value::Null)),
            Some(value) => Value::Union(
                1,
                Box::new(Value::Record(vec![("value".into(), Value::Long(value))])),
            ),
        }
    }
    let records = [
        ("i", None, Some(1)),
        ("u", Some(1), Some(2)),
        ("d", Some(3), None),
    ]
    .into_iter()
    .map(|(op, before, after)| {
        Value::Record(vec![
            ("op".into(), string(op)),
            ("before".into(), image(before)),
            ("after".into(), image(after)),
        ])
    })
    .collect();
    std::fs::write(
        dir.path().join(INLINE_CDC),
        avro_block(BlockType::CdcData, SECOND, json, records),
    )
    .unwrap();
    let cfg = test_reader(&dir, "COPY_ON_WRITE")?;
    let changes: Vec<_> = cfg
        .read_cdc_file_split_stream(
            SECOND,
            &CdcFileSplit::AsIs {
                cdc_files: vec![INLINE_CDC.to_owned()],
                before_file_slice: None,
                after_file_slice: None,
            },
            &projected(),
        )
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&changes), [(0, 1), (1, 1), (2, 2), (3, 3)]);
    Ok(())
}

#[tokio::test]
async fn test_cdc_key_only_native_files_resolve_images_from_both_slices() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(
        &dir,
        OLD_BASE,
        FIRST,
        &["updated", "deleted", "updated"],
        &[0, 30, 10],
    );
    base_file(&dir, NEW_BASE, SECOND, &["updated", "inserted"], &[20, 40]);
    let rows = RecordBatch::try_from_iter([
        (
            "op",
            Arc::new(StringArray::from(vec!["u", "d", "i"])) as ArrayRef,
        ),
        (
            "record_key",
            Arc::new(StringArray::from(vec!["updated", "deleted", "inserted"])) as ArrayRef,
        ),
    ])?;
    parquet_file(&dir, NATIVE_CDC, &rows);
    let cfg = test_reader(&dir, "COPY_ON_WRITE")?.with_incremental_instant_times([SECOND])?;
    let changes: Vec<_> = cfg
        .read_cdc_file_split_stream(
            SECOND,
            &CdcFileSplit::AsIs {
                cdc_files: vec![NATIVE_CDC.to_owned()],
                before_file_slice: Some(FileSlicePaths {
                    base_file: Some(OLD_BASE.to_owned()),
                    log_files: vec![],
                }),
                after_file_slice: Some(FileSlicePaths {
                    base_file: Some(NEW_BASE.to_owned()),
                    log_files: vec![],
                }),
            },
            &projected(),
        )
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&changes), [(1, 10), (2, 20), (3, 30), (0, 40)]);
    Ok(())
}

#[tokio::test]
async fn test_cdc_infers_mor_images_in_delta_order_including_stale_delete() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(
        &dir,
        OLD_BASE,
        FIRST,
        &["updated", "untouched", "deleted"],
        &[10, 30, 40],
    );
    let mut delta = build_delete_log_block(SECOND, &[("deleted", ""), ("missing", "")], 1)?;
    delta.extend(intermediate_block(
        SECOND,
        &[
            ("updated", "U", 12),
            ("updated", "U", 20),
            ("new", "I", 50),
            ("untouched", "U", 5),
        ],
    ));
    std::fs::write(dir.path().join(SECOND_LOG), delta).unwrap();
    let mut reader = test_reader(&dir, "MERGE_ON_READ")?;
    let mut config = reader.hudi_configs.as_options();
    config.insert(
        "hoodie.record.merge.mode".into(),
        "EVENT_TIME_ORDERING".into(),
    );
    config.insert("hoodie.table.ordering.fields".into(), "value".into());
    reader.hudi_configs = Arc::new(crate::config::HudiConfigs::new(config));
    let slice = FileSlicePaths {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![SECOND_LOG.into()],
    };
    let changes: Vec<_> = reader
        .read_cdc_file_split_stream(
            SECOND,
            &CdcFileSplit::LogFile {
                before_file_slice: slice.clone(),
                log_file: SECOND_LOG.into(),
            },
            &projected(),
        )
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&changes), [(3, 40), (1, 10), (2, 20), (0, 50)]);
    Ok(())
}

#[tokio::test]
async fn merged_changelog_emits_key_only_deletes_and_preserves_update_before() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(
        &dir,
        OLD_BASE,
        FIRST,
        &["updated", "deleted", "before", "untouched"],
        &[10, 30, 40, 50],
    );
    let mut delta = build_delete_log_block(SECOND, &[("deleted", ""), ("unmatched", "")], 0)?;
    delta.extend(intermediate_block(
        SECOND,
        &[
            ("updated", "U", 20),
            ("before", "-U", 40),
            ("inserted", "I", 60),
        ],
    ));
    std::fs::write(dir.path().join(SECOND_LOG), delta).unwrap();
    let reader = test_reader(&dir, "MERGE_ON_READ")?.with_incremental_instant_times([SECOND])?;
    let paths = FileSlicePaths {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![SECOND_LOG.into()],
    };
    let options = ReadOptions::new()
        .with_projection(["_hoodie_record_key", "id", "value"])
        .with_batch_size(1)?;
    let changes: Vec<_> = reader
        .clone()
        .with_emit_delete(true)
        .read_changelog_stream(&paths, &options)
        .await?
        .try_collect()
        .await?;
    let mut actual = Vec::new();
    for batch in &changes {
        assert_eq!(batch.rows.num_rows(), 1);
        let key = arrow_array::cast::as_string_array(batch.rows.column(0)).value(0);
        assert_eq!(
            arrow_array::cast::as_string_array(batch.rows.column(1)).value(0),
            key
        );
        let values = arrow_array::cast::as_primitive_array::<arrow_array::types::Int64Type>(
            batch.rows.column(2),
        );
        actual.push((
            key,
            Operation::try_from(batch.operations.value(0))?,
            values.is_valid(0).then(|| values.value(0)),
        ));
    }
    actual.sort_by_key(|row| row.0);
    assert_eq!(
        actual,
        [
            ("before", Operation::UpdateBefore, Some(40)),
            ("deleted", Operation::Delete, None),
            ("inserted", Operation::Insert, Some(60)),
            ("unmatched", Operation::Delete, None),
            ("updated", Operation::UpdateAfter, Some(20)),
        ]
    );
    let without_key: Vec<_> = reader
        .clone()
        .with_emit_delete(true)
        .read_changelog_stream(&paths, &projected())
        .await?
        .try_collect()
        .await?;
    let mut values = value_rows(&without_key);
    values.sort();
    assert_eq!(values, [(0, 60), (1, 40), (2, 20)]);

    let mut no_configured_key = reader.clone().with_emit_delete(true);
    let mut configs = no_configured_key.hudi_configs.as_options();
    configs.remove(super::super::HudiTableConfig::RecordKeyFields.as_ref());
    no_configured_key.hudi_configs = Arc::new(crate::config::HudiConfigs::new(configs));
    let changes: Vec<_> = no_configured_key
        .read_changelog_stream(&paths, &options)
        .await?
        .try_collect()
        .await?;
    assert_eq!(changes.len(), 3);
    assert!(
        changes
            .iter()
            .all(|batch| batch.operations.value(0) != Operation::Delete as u8)
    );

    let without_deletes: Vec<_> = reader
        .read_changelog_stream(&paths, &projected())
        .await?
        .try_collect()
        .await?;
    let mut values = value_rows(&without_deletes)
        .into_iter()
        .map(|(_, value)| value)
        .collect::<Vec<_>>();
    values.sort();
    assert_eq!(values, [20, 60]);
    Ok(())
}

#[tokio::test]
async fn cdc_reads_insert_delete_and_replace_variants_with_projection() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(&dir, OLD_BASE, FIRST, &["a", "b"], &[10, 20]);
    base_file(&dir, NEW_BASE, SECOND, &["c", "d"], &[30, 40]);
    let reader = test_reader(&dir, "COPY_ON_WRITE")?;
    let before = FileSlicePaths {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![],
    };
    let options = projected().with_batch_size(1)?;
    let cases = [
        (
            CdcFileSplit::BaseFileInsert(NEW_BASE.into()),
            [(0, 30), (0, 40)],
        ),
        (
            CdcFileSplit::BaseFileDelete(before.clone()),
            [(3, 10), (3, 20)],
        ),
        (CdcFileSplit::ReplaceCommit(before), [(3, 10), (3, 20)]),
    ];
    for (split, expected) in cases {
        let changes: Vec<_> = reader
            .read_cdc_file_split_stream(SECOND, &split, &options)
            .await?
            .try_collect()
            .await?;
        assert_eq!(value_rows(&changes), expected);
        assert!(
            changes
                .iter()
                .all(|batch| batch.rows.num_rows() == 1 && batch.rows.num_columns() == 1)
        );
    }
    Ok(())
}

#[tokio::test]
async fn cdc_data_before_loads_after_image_and_rejects_missing_image() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(&dir, NEW_BASE, SECOND, &["present"], &[20]);
    let json = r#"{"type":"record","name":"CDC","fields":[
        {"name":"op","type":"string"},
        {"name":"record_key","type":"string"},
        {"name":"before","type":{"type":"record","name":"Row","fields":[{"name":"value","type":"long"}]}}
    ]}"#;
    let make_change = |key| {
        Value::Record(vec![
            ("op".into(), string("u")),
            ("record_key".into(), string(key)),
            (
                "before".into(),
                Value::Record(vec![("value".into(), Value::Long(10))]),
            ),
        ])
    };
    let write_split = |key| {
        std::fs::write(
            dir.path().join(INLINE_CDC),
            avro_block(BlockType::CdcData, SECOND, json, vec![make_change(key)]),
        )
        .unwrap()
    };
    let split = CdcFileSplit::AsIs {
        cdc_files: vec![INLINE_CDC.into()],
        before_file_slice: None,
        after_file_slice: Some(FileSlicePaths {
            base_file: Some(NEW_BASE.into()),
            log_files: vec![],
        }),
    };
    write_split("present");
    let reader = test_reader(&dir, "COPY_ON_WRITE")?;
    let changes: Vec<_> = reader
        .read_cdc_file_split_stream(SECOND, &split, &projected())
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&changes), [(1, 10), (2, 20)]);
    write_split("missing");
    let error = reader
        .read_cdc_file_split_stream(SECOND, &split, &projected())
        .await?
        .try_next()
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("has no image for key Some(\"missing\")"),
        "{error}"
    );
    Ok(())
}

/// With concurrent writers, a later commit can have written the base file of an
/// image, so the file holds rows newer than the change. The image keeps them.
#[tokio::test]
async fn cdc_images_keep_every_row_of_a_base_file_a_later_commit_wrote() -> Result<()> {
    const THIRD: &str = "20261201000000005";
    const LATER_BASE: &str = "group-0_0-1-0_20261201000000005.parquet";
    let dir = tempfile::tempdir().unwrap();
    base_file_of_commits(
        &dir,
        LATER_BASE,
        &[FIRST, SECOND, THIRD],
        &["a", "b", "c"],
        &[10, 20, 30],
    );
    std::fs::write(
        dir.path().join(FIRST_LOG),
        intermediate_block(FIRST, &[("a", "U", 11)]),
    )
    .unwrap();
    std::fs::write(
        dir.path().join(SECOND_LOG),
        intermediate_block(SECOND, &[("c", "U", 31)]),
    )
    .unwrap();
    let rows = RecordBatch::try_from_iter([
        ("op", Arc::new(StringArray::from(vec!["d"])) as ArrayRef),
        (
            "record_key",
            Arc::new(StringArray::from(vec!["c"])) as ArrayRef,
        ),
    ])?;
    parquet_file(&dir, NATIVE_CDC, &rows);

    let slice = |log_files: &[&str]| FileSlicePaths {
        base_file: Some(LATER_BASE.into()),
        log_files: log_files.iter().map(|path| path.to_string()).collect(),
    };
    let cases = [
        (
            CdcFileSplit::ReplaceCommit(slice(&[])),
            vec![(3, 10), (3, 20), (3, 30)],
        ),
        (
            CdcFileSplit::BaseFileDelete(slice(&[FIRST_LOG])),
            vec![(3, 11), (3, 20), (3, 30)],
        ),
        (
            CdcFileSplit::AsIs {
                cdc_files: vec![NATIVE_CDC.into()],
                before_file_slice: Some(slice(&[])),
                after_file_slice: None,
            },
            vec![(3, 30)],
        ),
        (
            CdcFileSplit::LogFile {
                before_file_slice: slice(&[]),
                log_file: SECOND_LOG.into(),
            },
            vec![(1, 30), (2, 31)],
        ),
    ];
    for version in ["1", "2"] {
        let mut reader = test_reader(&dir, "MERGE_ON_READ")?;
        let mut configs = reader.hudi_configs.as_options();
        configs.insert(
            HudiReadConfig::FileGroupReaderVersion.as_ref().into(),
            version.into(),
        );
        reader.hudi_configs = Arc::new(crate::config::HudiConfigs::new(configs));
        for (split, expected) in &cases {
            // Version 1 cannot merge this log block, which has a column more than the base file.
            if version == "1" && matches!(split, CdcFileSplit::BaseFileDelete(_)) {
                continue;
            }
            let changes: Vec<_> = reader
                .read_cdc_file_split_stream(SECOND, split, &projected())
                .await?
                .try_collect()
                .await?;
            let mut changes = value_rows(&changes);
            changes.sort();
            assert_eq!(&changes, expected, "version {version}, {split:?}");
        }
    }
    Ok(())
}

/// Both reach the merge stream through a file slice with a log file.
#[tokio::test]
async fn merged_changelog_and_cdc_streams_end_with_none_when_polled_again() -> Result<()> {
    async fn drain_then_poll_twice(
        mut stream: BoxStream<'static, Result<ChangelogBatch>>,
    ) -> Result<Vec<(u8, i64)>> {
        let mut changes = Vec::new();
        while let Some(batch) = stream.try_next().await? {
            changes.push(batch);
        }
        assert!(stream.next().await.is_none());
        assert!(stream.next().await.is_none());
        Ok(value_rows(&changes))
    }

    let dir = tempfile::tempdir().unwrap();
    base_file(&dir, OLD_BASE, FIRST, &["a", "b"], &[5, 6]);
    std::fs::write(
        dir.path().join(SECOND_LOG),
        intermediate_block(SECOND, &[("a", "U", 10), ("c", "I", 30)]),
    )
    .unwrap();
    let slice = FileSlicePaths {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![SECOND_LOG.into()],
    };
    let reader = test_reader(&dir, "MERGE_ON_READ")?;

    let mut merged = drain_then_poll_twice(
        reader
            .clone()
            .with_incremental_instant_times([SECOND])?
            .read_changelog_stream(&slice, &projected())
            .await?,
    )
    .await?;
    merged.sort();
    assert_eq!(merged, [(0, 30), (2, 10)]);

    let deleted = drain_then_poll_twice(
        reader
            .read_cdc_file_split_stream(SECOND, &CdcFileSplit::BaseFileDelete(slice), &projected())
            .await?,
    )
    .await?;
    assert_eq!(deleted, [(3, 5), (3, 6)]);
    Ok(())
}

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

use apache_avro::types::Value;
use arrow_array::{ArrayRef, Int64Array};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;

use super::*;
use crate::file_group::log_file::writer::LogFileWriter;

const FIRST: &str = "20261201000000001";
const ROLLED_BACK: &str = "20261201000000002";
const SECOND: &str = "20261201000000003";
const FIRST_LOG: &str = ".group-0_20261201000000001.log.1_0-1-0";
const SECOND_LOG: &str = ".group-0_20261201000000003.log.1_0-1-0";
const OLD_BASE: &str = "group-0_0-1-0_20261201000000001.parquet";
const NEW_BASE: &str = "group-0_0-1-0_20261201000000003.parquet";
const INLINE_CDC: &str = ".group-0_20261201000000003.log.1_0-1-0.cdc";
const NATIVE_CDC: &str = ".group-0_20261201000000003.log.1_0-1-0.cdc.parquet";

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        false,
    )]))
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
                .kinds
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
        {"name":"value","type":"long"}]}"#;
    let records = records
        .iter()
        .map(|(key, kind, value)| {
            Value::Record(vec![
                ("_hoodie_commit_time".into(), string(instant)),
                ("_hoodie_record_key".into(), string(key)),
                ("_hoodie_operation".into(), string(kind)),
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
    let rows = keys.len();
    let batch = RecordBatch::try_from_iter([
        (
            "_hoodie_commit_time",
            Arc::new(StringArray::from(vec![instant; rows])) as ArrayRef,
        ),
        (
            "_hoodie_record_key",
            Arc::new(StringArray::from(keys.to_vec())) as ArrayRef,
        ),
        (
            "_hoodie_operation",
            Arc::new(StringArray::from(vec![None::<&str>; rows])) as ArrayRef,
        ),
        (
            "value",
            Arc::new(Int64Array::from(vals.to_vec())) as ArrayRef,
        ),
    ])
    .unwrap();
    parquet_file(dir, name, &batch);
}

#[tokio::test]
async fn test_intermediate_changelog_keeps_all_kinds_and_admits_only_selected_instants()
-> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(&dir, OLD_BASE, FIRST, &["base"], &[9]);
    let mut log = intermediate_block(FIRST, &[("a", "I", 10)]);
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
    std::fs::write(dir.path().join(SECOND_LOG), log).unwrap();

    let cfg = test_reader(&dir, "MERGE_ON_READ")?;
    let slice = ChangelogFileSlice {
        base_file: Some(OLD_BASE.to_owned()),
        log_files: vec![FIRST_LOG.to_owned(), SECOND_LOG.to_owned()],
    };
    let mut polled = Vec::new();
    for instant in [FIRST, SECOND] {
        let batch: Vec<_> = cfg
            .clone()
            .with_incremental_instant_times([instant])?
            .read_intermediate_changelog(&slice, schema())
            .await?
            .try_collect()
            .await?;
        polled.extend(value_rows(&batch));
    }
    let bounded: Vec<_> = cfg
        .read_intermediate_changelog(&slice, schema())
        .await?
        .try_collect()
        .await?;
    let expected = [(0, 9), (0, 10), (1, 10), (2, 20), (3, 20)];
    assert_eq!(value_rows(&bounded), expected);
    assert_eq!(polled, expected);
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
        .read_cdc_file_split(
            SECOND,
            CdcFileSplit::Supplemental {
                files: vec![INLINE_CDC.to_owned()],
                before: None,
                after: None,
            },
            schema(),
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
        .read_cdc_file_split(
            SECOND,
            CdcFileSplit::Supplemental {
                files: vec![NATIVE_CDC.to_owned()],
                before: Some(ChangelogFileSlice {
                    base_file: Some(OLD_BASE.to_owned()),
                    log_files: vec![],
                }),
                after: Some(ChangelogFileSlice {
                    base_file: Some(NEW_BASE.to_owned()),
                    log_files: vec![],
                }),
            },
            schema(),
        )
        .await?
        .try_collect()
        .await?;
    assert_eq!(value_rows(&changes), [(1, 10), (2, 20), (3, 30), (0, 40)]);
    Ok(())
}

#[tokio::test]
async fn test_cdc_infers_mor_images_and_keeps_untouched_records_out() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    base_file(
        &dir,
        OLD_BASE,
        FIRST,
        &["updated", "untouched", "deleted"],
        &[10, 30, 40],
    );
    let delta = intermediate_block(
        SECOND,
        &[("updated", "U", 20), ("new", "I", 50), ("deleted", "D", 0)],
    );
    std::fs::write(dir.path().join(SECOND_LOG), delta).unwrap();
    let reader = test_reader(&dir, "MERGE_ON_READ")?;
    let slice = ChangelogFileSlice {
        base_file: Some(OLD_BASE.into()),
        log_files: vec![SECOND_LOG.into()],
    };
    let changes: Vec<_> = reader
        .read_cdc_file_split(
            SECOND,
            CdcFileSplit::LogChanges {
                before: slice.clone(),
                log_file: SECOND_LOG.into(),
            },
            schema(),
        )
        .await?
        .try_collect()
        .await?;
    let values = value_rows(&changes);
    assert_eq!(values.len(), 4, "{values:?}");
    assert!(values.windows(2).any(|pair| pair == [(1, 10), (2, 20)]));
    assert!(values.contains(&(0, 50)));
    assert!(values.contains(&(3, 40)));
    Ok(())
}

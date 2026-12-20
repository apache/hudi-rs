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

//! What an engine plans before it writes with the staged write handles: where
//! keys live, new file IDs, write tokens and partition paths, checked against
//! what Java writers produce.

use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array, StringArray};
use arrow::compute::{cast, concat_batches};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;
use arrow_schema::{Field, Schema};
use hudi_core::config::HudiConfigs;
use hudi_core::error::CoreError;
use hudi_core::file_group::base_file::BaseFile;
use hudi_core::index::{HoodieIndex, HoodieKey, RecordLocation, TableIndex, for_table_checked};
use hudi_core::keygen::partition_path_column;
use hudi_core::table::{ReadOptions, Table};
use hudi_core::write::{CreateHandle, make_write_token, new_file_id};
use hudi_test::{QuickstartTripsTable, SampleTable};

async fn read_snapshot(table: &Table) -> RecordBatch {
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    concat_batches(&batches[0].schema(), &batches).unwrap()
}

fn strings(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    let column = cast(batch.column_by_name(name).unwrap(), &DataType::Utf8).unwrap();
    let column = column.as_any().downcast_ref::<StringArray>().unwrap();
    column.iter().map(|v| v.map(str::to_string)).collect()
}

fn values(batch: &RecordBatch, name: &str) -> Vec<String> {
    strings(batch, name)
        .into_iter()
        .map(Option::unwrap)
        .collect()
}

fn key(record_key: &str, partition_path: &str) -> HoodieKey {
    HoodieKey {
        record_key: record_key.to_string(),
        partition_path: partition_path.to_string(),
    }
}

/// A location as `(file ID, instant time, partition path)`.
type Location = (String, String, String);

fn location(file_id: &str, instant_time: &str, partition_path: &str) -> Location {
    (
        file_id.to_string(),
        instant_time.to_string(),
        partition_path.to_string(),
    )
}

fn tagged(location: &Option<RecordLocation>) -> Option<Location> {
    location.as_ref().map(|location| {
        (
            location.file_id.clone(),
            location.instant_time.clone(),
            location.partition_path.clone(),
        )
    })
}

/// Each row's key, and the location Java tags it with, from the meta fields the
/// Java writer stamped: `_hoodie_file_name` is the row's latest base file,
/// `{file id}_{write token}_{commit time}.parquet`.
fn java_base_file_locations(snapshot: &RecordBatch) -> Vec<(HoodieKey, Location)> {
    let record_keys = values(snapshot, "_hoodie_record_key");
    let partitions = values(snapshot, "_hoodie_partition_path");
    let file_names = values(snapshot, "_hoodie_file_name");
    record_keys
        .into_iter()
        .zip(partitions)
        .zip(file_names)
        .map(|((record_key, partition_path), file_name)| {
            let stem = file_name.strip_suffix(".parquet").unwrap();
            let mut parts = stem.splitn(3, '_');
            let file_id = parts.next().unwrap();
            let instant_time = parts.nth(1).unwrap();
            (
                key(&record_key, &partition_path),
                location(file_id, instant_time, &partition_path),
            )
        })
        .collect()
}

/// The table's index tags each key with the location Java's index returns
/// (`HoodieIndex#tagLocation`): the simple index with the latest base file's
/// file ID and commit time, also when the slice carries logs, and the global
/// record index wherever the key is stored. A key only in the log of a
/// log-only file group, which Java's simple index does not tag since it reads
/// base files only, is tagged with the earliest log's instant, Java
/// `FileSlice#getBaseInstantTime`.
#[tokio::test]
async fn test_tag_location_returns_java_record_locations() {
    // Simple index over a Java-written table whose file groups were rewritten
    // by later commits and clustering, so base instants are not the latest.
    let table = Table::new(&SampleTable::V9TxnsSimpleNometa.path_to_cow())
        .await
        .unwrap();
    let index = for_table_checked(&table).await;
    assert!(matches!(index, TableIndex::Simple(_)));
    let snapshot = read_snapshot(&table).await;
    let expected = java_base_file_locations(&snapshot);
    let latest = table.timeline.get_latest_commit_timestamp().unwrap();
    assert!(
        expected
            .iter()
            .any(|(_, (_, instant, _))| *instant != latest),
        "every base file is from the latest commit {latest}"
    );
    let mut keys: Vec<HoodieKey> = expected.iter().map(|(key, _)| key.clone()).collect();
    let missing = key("missing", "region=us");
    keys.push(missing.clone());
    let locations = index.tag_location(&table, &keys).await.unwrap();
    for (key, java) in &expected {
        assert_eq!(tagged(&locations[key]).as_ref(), Some(java), "{key:?}");
    }
    assert_eq!(locations[&missing], None);

    // Merge-on-read file groups whose base files are from the first commit and
    // whose logs, written by the latest commit, update half the keys: the
    // instant is still the base file's.
    let table = Table::new(&QuickstartTripsTable::V9Mor8I4UCommitTime.path_to_mor_avro())
        .await
        .unwrap();
    let index = for_table_checked(&table).await;
    assert!(matches!(index, TableIndex::Simple(_)));
    assert_eq!(
        table.timeline.get_latest_commit_timestamp().unwrap(),
        "20260408053037787"
    );
    let file_ids = [
        ("city=chi", "8fb566bd-0f0d-45ee-9f4b-391c1ceb9dda-0"),
        ("city=la", "31d2005b-4c79-46f4-aca5-6519809b2503-0"),
        ("city=nyc", "cae699a1-42f7-4226-9bd3-7f0e49496028-0"),
        ("city=sf", "fee86b18-67b1-4479-b517-075683aeb2d1-0"),
    ];
    let snapshot = read_snapshot(&table).await;
    let mut keys: Vec<HoodieKey> = values(&snapshot, "_hoodie_record_key")
        .iter()
        .zip(values(&snapshot, "_hoodie_partition_path"))
        .map(|(record_key, partition_path)| key(record_key, &partition_path))
        .collect();
    assert_eq!(keys.len(), 8);
    let missing = key("missing", "city=sf");
    keys.push(missing.clone());
    let locations = index.tag_location(&table, &keys).await.unwrap();
    for key in &keys[..keys.len() - 1] {
        let (_, file_id) = file_ids
            .iter()
            .find(|(partition, _)| *partition == key.partition_path)
            .unwrap();
        assert_eq!(
            tagged(&locations[key]),
            Some(location(file_id, "20260408053032350", &key.partition_path)),
            "{key:?}"
        );
    }
    assert_eq!(locations[&missing], None);

    // A merge-on-read file group with no base file.
    let table = Table::new(&QuickstartTripsTable::MorLayoutLogOnly.path_to_mor_avro())
        .await
        .unwrap();
    let index = for_table_checked(&table).await;
    assert!(matches!(index, TableIndex::Simple(_)));
    let snapshot = read_snapshot(&table).await;
    let mut keys: Vec<HoodieKey> = values(&snapshot, "_hoodie_record_key")
        .iter()
        .map(|record_key| key(record_key, ""))
        .collect();
    assert!(!keys.is_empty());
    let missing = key("missing", "");
    keys.push(missing.clone());
    let locations = index.tag_location(&table, &keys).await.unwrap();
    let log_only = location(
        "7787bafe-f674-4382-85f7-a94177194136-0",
        "20260409030525348",
        "",
    );
    for key in &keys[..keys.len() - 1] {
        assert_eq!(tagged(&locations[key]).as_ref(), Some(&log_only), "{key:?}");
    }
    assert_eq!(locations[&missing], None);

    // The global record index tags a key in the partition holding it, whatever
    // partition the lookup names.
    let table = Table::new(&SampleTable::V9TxnsSimpleMeta.path_to_cow())
        .await
        .unwrap();
    let index = for_table_checked(&table).await;
    assert!(matches!(index, TableIndex::Record(_)));
    let snapshot = read_snapshot(&table).await;
    let expected = java_base_file_locations(&snapshot);
    let mut keys: Vec<HoodieKey> = expected
        .iter()
        .map(|(stored, _)| key(&stored.record_key, "region=elsewhere"))
        .collect();
    keys.push(missing.clone());
    let locations = index.tag_location(&table, &keys).await.unwrap();
    for ((stored, (file_id, _, partition_path)), key) in expected.iter().zip(&keys) {
        let location = locations[key].as_ref().unwrap();
        assert_eq!(
            (&location.file_id, &location.partition_path),
            (file_id, partition_path),
            "{stored:?}"
        );
    }
    assert_eq!(locations[&missing], None);
}

/// A new file ID has the shape of the IDs Java's create handles mint, and a
/// handle built with it and a Java write token names its file as Java does.
#[tokio::test]
async fn test_new_file_id_and_write_token_name_files_as_java() {
    // A Java-written file ID: `FSUtils.createNewFileIdPfx()` (a random UUID)
    // with `-0` from `FSUtils.createNewFileId(prefix, 0)`.
    let java_file_id = "859bcb77-dfd4-4b44-9ead-ed0ba8abe35a-0";
    let file_id = new_file_id();
    let shape = |id: &str| {
        id.chars()
            .map(|c| if c.is_ascii_hexdigit() { 'h' } else { c })
            .collect::<String>()
    };
    assert_eq!(shape(&file_id), shape(java_file_id));
    assert!(!file_id.chars().any(|c| c.is_ascii_uppercase()));
    let uuid = file_id.strip_suffix("-0").unwrap();
    assert_eq!(uuid.as_bytes()[14], b'4', "a version 4 UUID: {uuid}");
    assert_ne!(new_file_id(), file_id);

    // Java `FSUtils.makeWriteToken(taskPartitionId, stageId, taskAttemptId)`,
    // as in the Java-written `859bcb77-..._2-3-8_20260307135657661.parquet`.
    assert_eq!(make_write_token(2, 3, 8), "2-3-8");
    assert_eq!(make_write_token(0, 0, 0), "0-0-0");
    assert_eq!(
        make_write_token(i32::MAX as u32, i32::MAX as u32, i64::MAX as u64),
        "2147483647-2147483647-9223372036854775807"
    );

    let instant = "20261201000000001";
    let token = make_write_token(2, 3, 8);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int32,
        false,
    )]));
    let handle = CreateHandle::builder("memory://engine/table")
        .with_resolved_options([
            ("hoodie.table.name", "events"),
            ("hoodie.table.version", "9"),
            ("hoodie.table.type", "COPY_ON_WRITE"),
        ])
        .with_object_store(Arc::new(object_store::memory::InMemory::new()))
        .with_data_schema(schema)
        .with_instant_time(instant)
        .with_partition_path("")
        .with_file_id(file_id.clone())
        .with_write_token(token.clone())
        .with_task_partition_id(2)
        .build()
        .unwrap();
    assert_eq!(handle.path(), format!("{file_id}_2-3-8_{instant}.parquet"));
    let base = BaseFile::from_str(handle.path()).unwrap();
    assert_eq!(
        (base.file_id, base.write_token, base.commit_timestamp),
        (file_id, token, instant.to_string())
    );
}

/// The partition path of every row of a Java-written table, rebuilt from its
/// data columns, equals the `_hoodie_partition_path` Java stored; tables whose
/// key generator the writer does not reproduce are refused.
#[tokio::test]
async fn test_partition_path_column_matches_java_written_tables() {
    for table in [
        SampleTable::V9TxnsSimpleNometa,
        SampleTable::V9TxnsComplexMeta,
        SampleTable::V8ComplexkeygenHivestyle,
        SampleTable::V8SimplekeygenNonhivestyle,
    ] {
        let table = Table::new(&table.path_to_cow()).await.unwrap();
        let snapshot = read_snapshot(&table).await;
        let paths = partition_path_column(&table.hudi_configs, &snapshot).unwrap();
        assert_eq!(
            paths
                .iter()
                .map(|p| p.unwrap().to_string())
                .collect::<Vec<_>>(),
            values(&snapshot, "_hoodie_partition_path")
        );
    }

    // Java stores formatted timestamps for these (`region=eu/ts_str=2024-03-01`
    // and `yyyy/MM/dd/HH` paths), which the writer does not reproduce.
    for (table, setting) in [
        (
            SampleTable::V9CustomkeygenHivestyle,
            "hoodie.table.keygenerator.type=CUSTOM",
        ),
        (
            SampleTable::V9TimebasedkeygenNonhivestyle,
            "hoodie.table.keygenerator.type=TIMESTAMP",
        ),
    ] {
        let table = Table::new(&table.path_to_cow()).await.unwrap();
        let snapshot = read_snapshot(&table).await;
        let error = partition_path_column(&table.hudi_configs, &snapshot).unwrap_err();
        assert!(
            matches!(&error, CoreError::Unsupported(message) if message.contains(setting)),
            "{error}"
        );
    }
}

/// Java `KeyGenUtils.getRecordPartitionPath` for the simple, complex and
/// non-partitioned key generators, with hive-style partitioning and URL
/// encoding each on and off.
#[test]
fn test_partition_path_column_hive_style_and_url_encoding() {
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ),
        (
            "region",
            Arc::new(StringArray::from(vec![
                Some("us/west"),
                None,
                Some(""),
                Some("a:b=c d%"),
            ])) as ArrayRef,
        ),
        (
            "day",
            Arc::new(Int32Array::from(vec![20240101, 20240102, -1, 0])) as ArrayRef,
        ),
    ])
    .unwrap();
    let default = "__HIVE_DEFAULT_PARTITION__";
    type Case<'a> = (&'a str, &'a str, bool, bool, [&'a str; 4]);
    let cases: &[Case] = &[
        (
            "SIMPLE",
            "region",
            false,
            false,
            ["us/west", default, default, "a:b=c d%"],
        ),
        (
            "SIMPLE",
            "region",
            false,
            true,
            ["us%2Fwest", default, default, "a%3Ab%3Dc d%25"],
        ),
        (
            "SIMPLE",
            "region",
            true,
            false,
            [
                "region=us/west",
                "region=__HIVE_DEFAULT_PARTITION__",
                "region=__HIVE_DEFAULT_PARTITION__",
                "region=a:b=c d%",
            ],
        ),
        (
            "SIMPLE",
            "region",
            true,
            true,
            [
                "region=us%2Fwest",
                "region=__HIVE_DEFAULT_PARTITION__",
                "region=__HIVE_DEFAULT_PARTITION__",
                "region=a%3Ab%3Dc d%25",
            ],
        ),
        (
            "COMPLEX",
            "region,day",
            false,
            false,
            [
                "us/west/20240101",
                "__HIVE_DEFAULT_PARTITION__/20240102",
                "__HIVE_DEFAULT_PARTITION__/-1",
                "a:b=c d%/0",
            ],
        ),
        (
            "COMPLEX",
            "region,day",
            false,
            true,
            [
                "us%2Fwest/20240101",
                "__HIVE_DEFAULT_PARTITION__/20240102",
                "__HIVE_DEFAULT_PARTITION__/-1",
                "a%3Ab%3Dc d%25/0",
            ],
        ),
        (
            "COMPLEX",
            "region,day",
            true,
            false,
            [
                "region=us/west/day=20240101",
                "region=__HIVE_DEFAULT_PARTITION__/day=20240102",
                "region=__HIVE_DEFAULT_PARTITION__/day=-1",
                "region=a:b=c d%/day=0",
            ],
        ),
        (
            "COMPLEX",
            "region,day",
            true,
            true,
            [
                "region=us%2Fwest/day=20240101",
                "region=__HIVE_DEFAULT_PARTITION__/day=20240102",
                "region=__HIVE_DEFAULT_PARTITION__/day=-1",
                "region=a%3Ab%3Dc d%25/day=0",
            ],
        ),
        ("NON_PARTITION", "", true, true, ["", "", "", ""]),
    ];
    for (key_generator, fields, hive_style, url_encode, expected) in cases {
        let configs = HudiConfigs::new([
            ("hoodie.table.recordkey.fields", "id".to_string()),
            ("hoodie.table.keygenerator.type", key_generator.to_string()),
            ("hoodie.table.partition.fields", fields.to_string()),
            (
                "hoodie.datasource.write.hive_style_partitioning",
                hive_style.to_string(),
            ),
            (
                "hoodie.datasource.write.partitionpath.urlencode",
                url_encode.to_string(),
            ),
        ]);
        let paths = partition_path_column(&configs, &batch).unwrap();
        assert_eq!(paths.null_count(), 0);
        assert_eq!(
            paths.iter().map(Option::unwrap).collect::<Vec<_>>(),
            expected,
            "{key_generator} {fields} hive_style={hive_style} url_encode={url_encode}"
        );
        assert_eq!(
            partition_path_column(&configs, &batch.slice(0, 0))
                .unwrap()
                .len(),
            0
        );
    }

    let configs = HudiConfigs::new([
        ("hoodie.table.recordkey.fields", "id"),
        ("hoodie.table.partition.fields", "region,country"),
    ]);
    let error = partition_path_column(&configs, &batch).unwrap_err();
    assert!(
        matches!(&error, CoreError::Schema(message) if message.contains("'country' is missing")),
        "{error}"
    );
}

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

//! A snapshot read as of an instant uses the table schema at that instant.

use std::fs;
use std::sync::Arc;

use arrow::array::AsArray;
use arrow::datatypes::{Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Schema};
use futures::TryStreamExt;
use hudi_core::error::CoreError;
use hudi_core::table::{QueryType, ReadOptions, Table};
use hudi_test::QuickstartTripsTable;
use parquet::arrow::ArrowWriter;
use tempfile::TempDir;

/// The batches of every way to read one snapshot, each merged into one batch.
async fn read_all_ways(table: &Table, options: &ReadOptions) -> Vec<RecordBatch> {
    let concat = |batches: Vec<RecordBatch>| {
        arrow::compute::concat_batches(&batches[0].schema(), &batches).unwrap()
    };
    let eager = table.read(options).await.unwrap();
    let streamed: Vec<_> = table
        .read_stream(options)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let reader = table
        .create_file_group_reader_with_options(Some(options), std::iter::empty::<(&str, &str)>())
        .await
        .unwrap();
    let mut by_slice = Vec::new();
    for slice in table.get_file_slices(options).await.unwrap() {
        by_slice.push(reader.read_file_slice(&slice, options).await.unwrap());
    }
    [eager, streamed, by_slice]
        .into_iter()
        .map(concat)
        .collect()
}

fn names(schema: &Schema) -> Vec<&str> {
    schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .filter(|name| !name.starts_with("_hoodie_"))
        .collect()
}

fn commit_times(table: &Table) -> Vec<String> {
    table
        .get_timeline()
        .completed_commits
        .iter()
        .map(|commit| commit.requested_time.clone())
        .collect()
}

/// `num` is an int and `fnum` a float in the first two commits, and a long and
/// a double from the third, which writes a value past the int range.
#[tokio::test]
async fn time_travel_reads_the_types_before_a_promotion() {
    let table = Table::new(&QuickstartTripsTable::MorEvoPromotion.path_to_mor_avro())
        .await
        .unwrap();
    let [first, second, third] = commit_times(&table).try_into().unwrap();

    for (instant, expected) in [(first, [1, 2, 3, 4]), (second, [2, 3, 4, 11])] {
        let options = ReadOptions::new().with_as_of_timestamp(&instant);
        let declared = table.get_read_schema(&options).await.unwrap();
        for batch in read_all_ways(&table, &options).await {
            assert_eq!(batch.schema().as_ref(), &declared, "as of {instant}");
            let mut num = batch["num"].as_primitive::<Int32Type>().values().to_vec();
            num.sort_unstable();
            assert_eq!(num, expected, "as of {instant}");
            let fnum = batch["fnum"].as_primitive::<Float32Type>();
            assert!(fnum.values().contains(&3.75));
        }
    }

    let options = ReadOptions::new().with_as_of_timestamp(&third);
    for batch in read_all_ways(&table, &options).await {
        let num = batch["num"].as_primitive::<Int64Type>();
        assert!(num.values().contains(&5_000_000_000));
        let fnum = batch["fnum"].as_primitive::<Float64Type>();
        assert!(fnum.values().contains(&2.25));
    }
}

#[tokio::test]
async fn time_travel_leaves_out_a_column_added_later() {
    let table = Table::new(&QuickstartTripsTable::MorEvoAddCol.path_to_mor_avro())
        .await
        .unwrap();
    let instants = commit_times(&table);
    // The third instant is the ALTER TABLE.
    assert_eq!(instants.len(), 4);

    let before = [
        ReadOptions::new().with_as_of_timestamp(&instants[1]),
        ReadOptions::new().with_as_of_version(1),
    ];
    for options in before {
        for batch in read_all_ways(&table, &options).await {
            assert_eq!(names(&batch.schema()), ["key", "ts", "val"]);
            assert_eq!(batch.num_rows(), 4);
        }
        let extra = options.with_projection(["extra"]);
        assert!(matches!(
            table.get_read_schema(&extra).await.unwrap_err(),
            CoreError::Schema(_)
        ));
    }

    for options in [
        ReadOptions::new(),
        ReadOptions::new().with_as_of_timestamp(&instants[3]),
        ReadOptions::new().with_as_of_version(3),
    ] {
        for batch in read_all_ways(&table, &options).await {
            assert_eq!(names(&batch.schema()), ["key", "ts", "val", "extra"]);
        }
    }
}

type Edit<'a> = &'a dyn Fn(&mut serde_json::Value);

/// A version 6 table with two appended rows, see [`commits`].
async fn two_commits(
    edit_first: impl Fn(&mut serde_json::Value),
    edit_last: impl Fn(&mut serde_json::Value),
) -> (TempDir, Table, [String; 2]) {
    let (dir, table, instants) = commits("", &[&edit_first, &edit_last]).await;
    (dir, table, instants.try_into().unwrap())
}

/// A version 6 table, whose commit metadata is JSON, with a row appended for
/// each of `edits`, which change what the commits recorded. `properties` are
/// added to the table's own.
async fn commits(properties: &str, edits: &[Edit<'_>]) -> (TempDir, Table, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    fs::create_dir(dir.path().join(".hoodie")).unwrap();
    fs::write(
        dir.path().join(".hoodie/hoodie.properties"),
        format!(
            "hoodie.table.name=t\nhoodie.table.type=COPY_ON_WRITE\nhoodie.table.version=6\n\
             hoodie.timeline.layout.version=1\nhoodie.populate.meta.fields=false\n{properties}"
        ),
    )
    .unwrap();
    let mut table = Table::new(uri).await.unwrap();
    for (id, name) in (1..).zip(["a", "b", "c"]).take(edits.len()) {
        let id: ArrayRef = Arc::new(Int32Array::from(vec![id]));
        let name: ArrayRef = Arc::new(StringArray::from(vec![name]));
        let batch = RecordBatch::try_from_iter([("id", id), ("name", name)]).unwrap();
        table.append([batch]).await.unwrap();
    }
    let instants = commit_times(&table);
    for (instant, edit) in instants.iter().zip(edits) {
        let path = dir.path().join(format!(".hoodie/{instant}.commit"));
        let mut commit = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        edit(&mut commit);
        fs::write(&path, serde_json::to_vec(&commit).unwrap()).unwrap();
    }
    let table = Table::new(uri).await.unwrap();
    (dir, table, instants)
}

fn drop_name(commit: &mut serde_json::Value) {
    let recorded = &mut commit["extraMetadata"]["schema"];
    let mut schema: serde_json::Value = serde_json::from_str(recorded.as_str().unwrap()).unwrap();
    schema["fields"]
        .as_array_mut()
        .unwrap()
        .retain(|field| field["name"] != "name");
    *recorded = schema.to_string().into();
}

#[tokio::test]
async fn time_travel_reads_and_filters_a_column_dropped_later() {
    let (_dir, table, [first, last]) = two_commits(|_| {}, drop_name).await;

    let options = ReadOptions::new()
        .with_as_of_timestamp(&first)
        .with_projection(["name"]);
    let filtered = options.clone().with_filters([("name", "=", "a")]).unwrap();
    for options in [&options, &filtered] {
        for batch in read_all_ways(&table, options).await {
            assert_eq!(batch["name"].as_string::<i32>().value(0), "a");
            assert_eq!(batch.num_rows(), 1);
        }
        let slices: Vec<_> = table
            .get_file_slices_stream(options)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(slices.len(), 1);
    }
    let missed = ReadOptions::new()
        .with_as_of_timestamp(&first)
        .with_filters([("name", "=", "z")])
        .unwrap();
    assert!(table.get_file_slices(&missed).await.unwrap().is_empty());

    // Reads of the latest commit, and incremental ones, keep the current schema.
    for options in [
        ReadOptions::new(),
        ReadOptions::new().with_as_of_timestamp(&last),
    ] {
        for batch in read_all_ways(&table, &options).await {
            assert_eq!(names(&batch.schema()), ["id"]);
            assert_eq!(batch.num_rows(), 2);
        }
    }
    let incremental = ReadOptions::new()
        .with_query_type(QueryType::Incremental)
        .with_end_timestamp(&first);
    let schema = table.get_read_schema(&incremental).await.unwrap();
    assert_eq!(names(&schema), ["id"]);
}

#[tokio::test]
async fn time_travel_to_a_commit_without_a_schema() {
    let forget_schema = |commit: &mut serde_json::Value| {
        commit["extraMetadata"]
            .as_object_mut()
            .unwrap()
            .remove("schema");
    };

    let empty_schema = |commit: &mut serde_json::Value| {
        commit["extraMetadata"]["schema"] = "".into();
    };
    // The first write stats name a log file and a data file that is gone.
    let later_file = |commit: &mut serde_json::Value| {
        forget_schema(commit);
        for stats in commit["partitionToWriteStats"]
            .as_object_mut()
            .unwrap()
            .values_mut()
        {
            let stats = stats.as_array_mut().unwrap();
            for path in [".f1_0.log.1_0-0-0", "gone_0-0-0_0.parquet"] {
                let mut stat = stats[0].clone();
                stat["path"] = path.into();
                stats.insert(0, stat);
            }
        }
    };

    // The commit's data file still has the column.
    let edits: [&dyn Fn(&mut serde_json::Value); 3] = [&forget_schema, &empty_schema, &later_file];
    for edit in edits {
        let (_dir, table, [first, _]) = two_commits(edit, drop_name).await;
        let options = ReadOptions::new().with_as_of_timestamp(&first);
        for reader in [
            table.get_read_schema(&options).await.unwrap(),
            table.read(&options).await.unwrap()[0]
                .schema()
                .as_ref()
                .clone(),
        ] {
            assert_eq!(names(&reader), ["id", "name"]);
        }
    }

    // Without a data file to look at, the read uses the current schema.
    let forget_all = |commit: &mut serde_json::Value| {
        forget_schema(commit);
        commit["partitionToWriteStats"] = serde_json::json!({});
    };
    let (_dir, table, [first, _]) = two_commits(forget_all, drop_name).await;
    let options = ReadOptions::new().with_as_of_timestamp(&first);
    let schema = table.get_read_schema(&options).await.unwrap();
    assert_eq!(names(&schema), ["id"]);
    assert_eq!(
        schema.field_with_name("id").unwrap().data_type(),
        &DataType::Int32
    );
}

#[tokio::test]
async fn time_travel_ignores_the_schema_of_a_base_file_the_commit_updated() {
    // The first write stat is an update of a base file an earlier commit wrote.
    let update_first = |commit: &mut serde_json::Value| {
        commit["extraMetadata"]["schema"] = "".into();
        for stats in commit["partitionToWriteStats"]
            .as_object_mut()
            .unwrap()
            .values_mut()
        {
            let stats = stats.as_array_mut().unwrap();
            let mut stat = stats[0].clone();
            stat["path"] = ".old_0.log.1_0-0-0".into();
            stat["baseFile"] = "old_0-0-0_0.parquet".into();
            stats.insert(0, stat);
        }
    };
    let update_only = |commit: &mut serde_json::Value| {
        update_first(commit);
        for stats in commit["partitionToWriteStats"]
            .as_object_mut()
            .unwrap()
            .values_mut()
        {
            stats.as_array_mut().unwrap().truncate(1);
        }
    };

    let edits: [&dyn Fn(&mut serde_json::Value); 2] = [&update_first, &update_only];
    for edit in edits {
        let (dir, table, [first, _]) = two_commits(edit, |_| {}).await;
        let id: ArrayRef = Arc::new(Int32Array::from(vec![1]));
        let old = RecordBatch::try_from_iter([("id", id)]).unwrap();
        let file = fs::File::create(dir.path().join("old_0-0-0_0.parquet")).unwrap();
        let mut writer = ArrowWriter::try_new(file, old.schema(), None).unwrap();
        writer.write(&old).unwrap();
        writer.close().unwrap();

        let options = ReadOptions::new().with_as_of_timestamp(&first);
        let schema = table.get_read_schema(&options).await.unwrap();
        assert_eq!(names(&schema), ["id", "name"]);
    }
}

#[tokio::test]
async fn time_travel_to_a_commit_that_only_drops_partitions() {
    // Java's partition TTL job commits an empty schema and no data files.
    let drop_partitions = |commit: &mut serde_json::Value| {
        commit["extraMetadata"]["schema"] = "".into();
        commit["partitionToWriteStats"] = serde_json::json!({});
    };
    let keep = |_: &mut serde_json::Value| {};
    let create_schema = r#"hoodie.table.create.schema={"type":"record","name":"t","fields":[{"name":"id","type":"int"}]}"#;

    // The schema of the commit before it, not the create or the current one.
    // Without such a commit, the create schema.
    let cases: [([Edit; 3], &[&str]); 2] = [
        ([&keep, &drop_partitions, &drop_name], &["id", "name"]),
        ([&drop_partitions, &drop_partitions, &keep], &["id"]),
    ];
    for (edits, expected) in cases {
        let (_dir, table, instants) = commits(create_schema, &edits).await;
        let options = ReadOptions::new().with_as_of_timestamp(&instants[1]);
        for batch in read_all_ways(&table, &options).await {
            assert_eq!(names(&batch.schema()), expected);
            assert_eq!(batch.num_rows(), 2);
        }
        let schema = table.get_read_schema(&options).await.unwrap();
        assert_eq!(names(&schema), expected);
    }
}

#[tokio::test]
async fn time_travel_to_a_damaged_commit_is_an_error() {
    let damage = |commit: &mut serde_json::Value| {
        commit["extraMetadata"]
            .as_object_mut()
            .unwrap()
            .remove("schema");
        commit["partitionToWriteStats"] = "damaged".into();
    };
    let (dir, table, [first, _]) = two_commits(damage, |_| {}).await;
    let options = ReadOptions::new().with_as_of_timestamp(&first);
    assert!(matches!(
        table.get_read_schema(&options).await.unwrap_err(),
        CoreError::CommitMetadata(_)
    ));

    fs::write(dir.path().join(format!(".hoodie/{first}.commit")), "{").unwrap();
    let table = Table::new(dir.path().to_str().unwrap()).await.unwrap();
    assert!(table.get_read_schema(&options).await.is_err());
}

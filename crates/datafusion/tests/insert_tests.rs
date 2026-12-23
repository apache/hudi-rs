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

//! DataFusion `INSERT INTO` and `INSERT OVERWRITE` on Hudi tables.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BinaryViewArray, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use datafusion::catalog::TableProvider;
use datafusion::common::stats::Precision;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::TableType;
use datafusion::logical_expr::dml::InsertOp;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{Partitioning, collect, replace_children_if_necessary};
use datafusion::prelude::{SessionConfig, SessionContext};
use hudi_core::config::read::HudiReadConfig;
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table};
use hudi_datafusion::HudiDataSource;
use hudi_test::util::str_values;

/// Creates a table keyed by `id`, partitioned by `city` when `partitioned`,
/// holding `a|sf|1` and `b|nyc|2`.
async fn create_table(base_uri: &str, table_type: TableTypeValue, partitioned: bool) {
    let mut builder = Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(table_type)
        .with_record_key_fields(["id"]);
    if partitioned {
        builder = builder.with_partition_fields(["city"]);
    }
    let mut table = builder.create().await.unwrap();
    table
        .append([batch(&[("a", "sf", 1), ("b", "nyc", 2)])])
        .await
        .unwrap();
}

fn batch(rows: &[(&str, &str, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("seq", DataType::Int64, false),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

/// A session with a provider for `base_uri` registered as `t`.
async fn session(base_uri: &str) -> SessionContext {
    let ctx = SessionContext::new();
    let provider = HudiDataSource::new(base_uri).await.unwrap();
    ctx.register_table("t", Arc::new(provider)).unwrap();
    ctx
}

/// Every row of `t` as `id|city|seq`, ordered by `id` and `seq`.
async fn rows(ctx: &SessionContext) -> Vec<String> {
    query_rows(
        ctx,
        "SELECT id, city, CAST(seq AS VARCHAR) AS seq_text FROM t ORDER BY id, seq",
    )
    .await
}

/// The string columns of each row `sql` returns, joined by `|`.
async fn query_rows(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let columns: Vec<Vec<&str>> = batch.columns().iter().map(|c| str_values(c)).collect();
        rows.extend((0..batch.num_rows()).map(|i| {
            columns
                .iter()
                .map(|column| column[i])
                .collect::<Vec<_>>()
                .join("|")
        }));
    }
    rows
}

/// The row count an `INSERT` statement reports.
async fn insert(ctx: &SessionContext, sql: &str) -> u64 {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    assert_eq!(batches.len(), 1, "{sql}");
    written_rows(&batches)
}

/// The row count a write reports in its single result batch.
fn written_rows(batches: &[RecordBatch]) -> u64 {
    let count = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    count.value(0)
}

async fn latest_commit(base_uri: &str) -> String {
    Table::new(base_uri)
        .await
        .unwrap()
        .timeline
        .get_latest_commit_timestamp()
        .unwrap()
}

/// `INSERT INTO ... VALUES`, `INSERT INTO ... SELECT` from the table itself,
/// and an insert of a key the table already holds, which adds a second row as
/// an append does rather than replacing the first, read back through the
/// provider that ran them (whose earlier scan cached the table's file slices),
/// through a clone of it, and through a provider opened afterwards.
async fn assert_insert_into_reads_back(table_type: TableTypeValue, partitioned: bool) {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, table_type, partitioned).await;
    let provider = HudiDataSource::new(base_uri).await.unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone())).unwrap();
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2"]);

    let sql = "INSERT INTO t (id, city, seq) VALUES ('c', 'sf', 3), ('d', 'la', 4)";
    assert_eq!(insert(&ctx, sql).await, 2);
    let sql = "INSERT INTO t (id, city, seq) SELECT concat(id, 'x'), city, seq * 10 FROM t WHERE id = 'a'";
    assert_eq!(insert(&ctx, sql).await, 1);
    let sql = "INSERT INTO t (id, city, seq) VALUES ('a', 'sf', 9)";
    assert_eq!(insert(&ctx, sql).await, 1);

    let expected = [
        "a|sf|1", "a|sf|9", "ax|sf|10", "b|nyc|2", "c|sf|3", "d|la|4",
    ];
    assert_eq!(rows(&ctx).await, expected);
    let clone_ctx = SessionContext::new();
    clone_ctx.register_table("t", Arc::new(provider)).unwrap();
    assert_eq!(rows(&clone_ctx).await, expected);
    assert_eq!(rows(&session(base_uri).await).await, expected);
}

#[tokio::test]
async fn insert_into_values_and_select_cow_partitioned() {
    assert_insert_into_reads_back(TableTypeValue::CopyOnWrite, true).await;
}

#[tokio::test]
async fn insert_into_values_and_select_cow_unpartitioned() {
    assert_insert_into_reads_back(TableTypeValue::CopyOnWrite, false).await;
}

#[tokio::test]
async fn insert_into_values_and_select_mor_partitioned() {
    assert_insert_into_reads_back(TableTypeValue::MergeOnRead, true).await;
}

#[tokio::test]
async fn insert_into_values_and_select_mor_unpartitioned() {
    assert_insert_into_reads_back(TableTypeValue::MergeOnRead, false).await;
}

/// `INSERT OVERWRITE` without a partition clause replaces the whole table, as
/// Hudi Spark SQL does by default, so partitions absent from the input are
/// emptied too.
#[tokio::test]
async fn insert_overwrite_replaces_every_partition() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let ctx = session(base_uri).await;
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2"]);

    let sql = "INSERT OVERWRITE t (id, city, seq) VALUES ('e', 'sf', 5), ('f', 'la', 6)";
    assert_eq!(insert(&ctx, sql).await, 2);

    assert_eq!(rows(&ctx).await, ["e|sf|5", "f|la|6"]);
    assert_eq!(rows(&session(base_uri).await).await, ["e|sf|5", "f|la|6"]);
}

#[tokio::test]
async fn insert_overwrite_replaces_an_unpartitioned_table() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::MergeOnRead, false).await;
    let ctx = session(base_uri).await;
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2"]);

    let sql = "INSERT OVERWRITE t (id, city, seq) SELECT id, city, seq + 100 FROM t WHERE id = 'b'";
    assert_eq!(insert(&ctx, sql).await, 1);

    assert_eq!(rows(&ctx).await, ["b|nyc|102"]);
    assert_eq!(rows(&session(base_uri).await).await, ["b|nyc|102"]);
}

/// A `DataFrame` written with only the data columns, as `Utf8` and `Int32`
/// where the provider declares `Utf8View` and `Int64`.
#[tokio::test]
async fn insert_data_columns_through_write_table() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let ctx = session(base_uri).await;
    let input = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("seq", DataType::Int32, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["g"])),
            Arc::new(StringArray::from(vec!["nyc"])),
            Arc::new(Int32Array::from(vec![7])),
        ],
    )
    .unwrap();

    let written = ctx
        .read_batch(input)
        .unwrap()
        .write_table("t", DataFrameWriteOptions::new())
        .await
        .unwrap();

    let count = written[0]
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    assert_eq!(count.value(0), 1);
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2", "g|nyc|7"]);
}

/// The error a `DataFrame` write of `input` with `insert_op` fails with,
/// after checking that it committed nothing.
async fn rejected_write(base_uri: &str, input: RecordBatch, insert_op: InsertOp) -> String {
    let before = latest_commit(base_uri).await;
    let ctx = session(base_uri).await;
    let options = DataFrameWriteOptions::new().with_insert_operation(insert_op);
    let error = ctx
        .read_batch(input)
        .unwrap()
        .write_table("t", options)
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(latest_commit(base_uri).await, before, "{error}");
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2"], "{error}");
    error
}

#[tokio::test]
async fn insert_replace_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;

    let before = latest_commit(base_uri).await;
    let error = rejected_write(base_uri, batch(&[("h", "sf", 8)]), InsertOp::Replace).await;
    assert!(
        error.contains("REPLACE INTO is not supported for Hudi tables"),
        "{error}"
    );

    let ctx = session(base_uri).await;
    let sql = "INSERT OR REPLACE INTO t (id, city, seq) VALUES ('h', 'sf', 8)";
    let error = ctx
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("REPLACE INTO is not supported for Hudi tables"),
        "{error}"
    );
    assert_eq!(latest_commit(base_uri).await, before);
}

/// A value that does not cast to the table's type fails the write rather
/// than landing as a null.
#[tokio::test]
async fn insert_rejects_a_value_that_does_not_cast() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let input = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("seq", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["h"])),
            Arc::new(StringArray::from(vec!["sf"])),
            Arc::new(StringArray::from(vec!["eight"])),
        ],
    )
    .unwrap();

    let error = rejected_write(base_uri, input, InsertOp::Append).await;

    assert!(
        error.contains("Cannot cast string 'eight' to value of Int64 type"),
        "{error}"
    );
}

#[tokio::test]
async fn insert_rejects_a_mismatched_schema() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let renamed = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("town", DataType::Utf8, false),
            Field::new("seq", DataType::Int64, false),
        ])),
        batch(&[("h", "sf", 8)]).columns().to_vec(),
    )
    .unwrap();
    let missing = batch(&[("h", "sf", 8)]).project(&[0, 1]).unwrap();

    let error = rejected_write(base_uri, renamed, InsertOp::Append).await;
    assert!(
        error.contains("Expected table field 'city'") && error.contains("got 'town'"),
        "{error}"
    );
    let error = rejected_write(base_uri, missing, InsertOp::Append).await;
    assert!(
        error.contains("Expected table schema length: 3, got: 2"),
        "{error}"
    );
}

/// An insert of no rows, through SQL or a `DataFrame`, reports zero and
/// commits nothing; an overwrite with no rows fails rather than leaving the
/// table as it was.
#[tokio::test]
async fn insert_of_no_rows_commits_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let before = latest_commit(base_uri).await;
    let ctx = session(base_uri).await;

    let sql = "INSERT INTO t (id, city, seq) SELECT id, city, seq FROM t WHERE seq < 0";
    assert_eq!(insert(&ctx, sql).await, 0);
    let sql = "INSERT OVERWRITE t (id, city, seq) SELECT id, city, seq FROM t WHERE seq < 0";
    let error = ctx
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();

    assert!(
        error.contains("INSERT OVERWRITE of a Hudi table needs at least one row"),
        "{error}"
    );
    let empty = batch(&[]);
    let written = ctx
        .read_batch(empty.clone())
        .unwrap()
        .write_table("t", DataFrameWriteOptions::new())
        .await
        .unwrap();
    assert_eq!(written_rows(&written), 0);
    let error = rejected_write(base_uri, empty, InsertOp::Overwrite).await;
    assert!(
        error.contains("INSERT OVERWRITE of a Hudi table needs at least one row"),
        "{error}"
    );
    assert_eq!(latest_commit(base_uri).await, before);
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2"]);
}

/// The insert plan writes every partition of its input when no optimizer
/// merges them first, as across the FFI boundary, including after a consumer
/// replaces its input with a repartitioned one.
#[tokio::test]
async fn insert_writes_every_input_partition_without_the_optimizer() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, false).await;
    let ctx = session(base_uri).await;
    let provider = HudiDataSource::new(base_uri).await.unwrap();
    let partitions = |ids: [&str; 3]| {
        let batches = ids.map(|id| vec![batch(&[(id, "sf", 3)])]);
        MemorySourceConfig::try_new_exec(&batches, batch(&[]).schema(), None).unwrap()
    };

    let three = provider
        .insert_into(&ctx.state(), partitions(["c", "d", "e"]), InsertOp::Append)
        .await
        .unwrap();
    let rewritten = provider
        .insert_into(&ctx.state(), partitions(["f", "g", "h"]), InsertOp::Append)
        .await
        .unwrap();
    let input = Arc::clone(rewritten.children()[0]);
    let repartitioned = RepartitionExec::try_new(input, Partitioning::RoundRobinBatch(4)).unwrap();
    let rewritten =
        replace_children_if_necessary(rewritten, vec![Arc::new(repartitioned)]).unwrap();

    // The plan has one output partition; any other would write the input again.
    assert!(three.execute(1, ctx.task_ctx()).is_err());
    for plan in [three, rewritten] {
        assert_eq!(
            written_rows(&collect(plan, ctx.task_ctx()).await.unwrap()),
            3
        );
    }
    let read = query_rows(&session(base_uri).await, "SELECT id FROM t ORDER BY id").await;
    assert_eq!(read, ["a", "b", "c", "d", "e", "f", "g", "h"]);
}

/// `INSERT INTO t SELECT * FROM t` carries the meta columns of the rows it
/// reads, which the writer replaces with its own.
#[tokio::test]
async fn insert_into_select_star_from_the_table_itself() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let before = latest_commit(base_uri).await;
    let ctx = session(base_uri).await;

    assert_eq!(insert(&ctx, "INSERT INTO t SELECT * FROM t").await, 2);

    let expected = ["a|sf|1", "a|sf|1", "b|nyc|2", "b|nyc|2"];
    assert_eq!(rows(&ctx).await, expected);
    let sql = format!("SELECT count(*) FROM t WHERE _hoodie_commit_time > '{before}'");
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    let newer = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(newer.value(0), 2);
}

/// Separate providers for one table, inserting at the same time, write one
/// after the other: neither write's eager rollback of pending instants
/// removes the files of the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_inserts_through_separate_providers_all_commit() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let mut expected = vec!["a|sf|1".to_string(), "b|nyc|2".to_string()];
    let mut tasks = Vec::new();
    for seq in 10..16 {
        let ctx = session(base_uri).await;
        let city = if seq % 2 == 0 { "sf" } else { "la" };
        expected.push(format!("k{seq}|{city}|{seq}"));
        let sql = format!("INSERT INTO t (id, city, seq) VALUES ('k{seq}', '{city}', {seq})");
        tasks.push(tokio::spawn(async move { insert(&ctx, &sql).await }));
    }

    for task in tasks {
        assert_eq!(task.await.unwrap(), 1);
    }

    let table = Table::new(base_uri).await.unwrap();
    let slices = table.get_file_slices(&ReadOptions::new()).await.unwrap();
    assert_eq!(slices.len(), expected.len());
    for slice in &slices {
        let path = slice.base_file_relative_path().unwrap().unwrap();
        assert!(
            dir.path().join(&path).exists(),
            "{path} is planned but missing"
        );
    }
    expected.sort();
    assert_eq!(rows(&session(base_uri).await).await, expected);
}

/// Large and view strings and binaries, and a binary literal through SQL,
/// written to a table whose provider declares `Utf8View` and `BinaryView`.
#[tokio::test]
async fn insert_casts_every_string_and_binary_type() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let binary_batch = |id: ArrayRef, payload: ArrayRef| {
        let schema = Schema::new(vec![
            Field::new("id", id.data_type().clone(), false),
            Field::new("payload", payload.data_type().clone(), false),
        ]);
        RecordBatch::try_new(Arc::new(schema), vec![id, payload]).unwrap()
    };
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([binary_batch(
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(BinaryArray::from(vec![&[0x01u8][..]])),
        )])
        .await
        .unwrap();
    let ctx = session(base_uri).await;
    let declared = ctx.table("t").await.unwrap().schema().as_arrow().clone();
    assert_eq!(
        declared.field_with_name("payload").unwrap().data_type(),
        &DataType::BinaryView
    );

    let inputs = [
        binary_batch(
            Arc::new(LargeStringArray::from(vec!["b"])),
            Arc::new(LargeBinaryArray::from(vec![&[0x02u8, 0x03][..]])),
        ),
        binary_batch(
            Arc::new(StringViewArray::from(vec!["c"])),
            Arc::new(BinaryViewArray::from(vec![&[0xffu8][..]])),
        ),
    ];
    for input in inputs {
        let written = ctx
            .read_batch(input)
            .unwrap()
            .write_table("t", DataFrameWriteOptions::new())
            .await
            .unwrap();
        assert_eq!(written_rows(&written), 1);
    }
    let sql = "INSERT INTO t (id, payload) VALUES ('d', X'0A0B')";
    assert_eq!(insert(&ctx, sql).await, 1);

    let sql = "SELECT id, encode(payload, 'hex') FROM t ORDER BY id";
    let expected = ["a|01", "b|0203", "c|ff", "d|0a0b"];
    assert_eq!(query_rows(&ctx, sql).await, expected);
    assert_eq!(query_rows(&session(base_uri).await, sql).await, expected);
}

/// `EXPLAIN` names the write verb each statement runs, and commits nothing.
#[tokio::test]
async fn explain_insert_names_the_write_verb() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let before = latest_commit(base_uri).await;
    let ctx = session(base_uri).await;

    for (statement, verb) in [("INSERT INTO", "append"), ("INSERT OVERWRITE", "overwrite")] {
        let sql = format!("EXPLAIN {statement} t (id, city, seq) VALUES ('h', 'sf', 8)");
        let plan = query_rows(&ctx, &sql).await.join("\n");
        assert!(plan.contains(&format!("HudiSink: verb={verb}")), "{plan}");
    }

    assert_eq!(latest_commit(base_uri).await, before);
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2"]);
}

/// A write reads the table configs as they are when it starts, not as the
/// provider loaded them: a metadata partition another writer added after the
/// provider opened, which this writer cannot maintain, refuses the write.
#[tokio::test]
async fn insert_reads_the_table_configs_another_writer_changed() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let before = latest_commit(base_uri).await;
    let ctx = session(base_uri).await;
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let text = std::fs::read_to_string(&properties).unwrap();
    let key = "hoodie.table.metadata.partitions=";
    assert!(text.contains(key), "{text}");
    let text = text.replace(key, &format!("{key}secondary_index_city,"));
    std::fs::write(&properties, text).unwrap();

    let sql = "INSERT INTO t (id, city, seq) VALUES ('h', 'sf', 8)";
    let error = ctx
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();

    assert!(
        error.contains("'secondary_index_city' partition"),
        "{error}"
    );
    assert_eq!(latest_commit(base_uri).await, before);
}

/// A write charges the input it holds to the session's memory pool as it
/// accumulates: one batch fits the pool and commits, while many batches that
/// each fit but together exceed it fail before anything is committed.
#[tokio::test]
async fn insert_over_the_memory_limit_commits_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_limit(64 * 1024, 1.0)
        .build_arc()
        .unwrap();
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_batch_size(256);
    let ctx = SessionContext::new_with_config_rt(config, runtime);
    let provider = HudiDataSource::new(base_uri).await.unwrap();
    ctx.register_table("t", Arc::new(provider)).unwrap();
    let sql = |rows: usize| {
        format!(
            "INSERT INTO t (id, city, seq) SELECT concat('k', CAST(value AS VARCHAR)), 'sf', value \
             FROM generate_series(1, {rows})"
        )
    };

    assert_eq!(insert(&ctx, &sql(256)).await, 256);
    let before = latest_commit(base_uri).await;
    let error = ctx
        .sql(&sql(100_000))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();

    assert!(
        error.contains("Resources exhausted") && error.contains("HudiSink"),
        "{error}"
    );
    assert_eq!(latest_commit(base_uri).await, before);
}

/// A write that cannot open the table reports it and commits nothing.
#[tokio::test]
async fn insert_reports_a_table_it_cannot_open() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let before = latest_commit(base_uri).await;
    let ctx = session(base_uri).await;
    let properties = dir.path().join(".hoodie/hoodie.properties");
    let moved = dir.path().join("hoodie.properties.moved");
    std::fs::rename(&properties, &moved).unwrap();

    let sql = "INSERT INTO t (id, city, seq) VALUES ('h', 'sf', 8)";
    let error = ctx
        .sql(sql)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap_err()
        .to_string();
    std::fs::rename(&moved, &properties).unwrap();

    assert!(
        error.contains("Failed to open the Hudi table to write"),
        "{error}"
    );
    assert_eq!(latest_commit(base_uri).await, before);
    assert_eq!(rows(&ctx).await, ["a|sf|1", "b|nyc|2"]);
}

/// The provider's location, options, table type, debug form and statistics
/// read through the snapshot an insert replaces.
#[tokio::test]
async fn provider_accessors_follow_the_refreshed_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    create_table(base_uri, TableTypeValue::CopyOnWrite, true).await;
    let key = HudiReadConfig::InputPartitions.as_ref();
    let provider = HudiDataSource::new_with_options(base_uri, [(key, "2")])
        .await
        .unwrap();
    let ctx = SessionContext::new();
    ctx.register_table("t", Arc::new(provider.clone())).unwrap();
    let num_rows = |provider: &HudiDataSource| provider.statistics().map(|s| s.num_rows);
    assert_eq!(num_rows(&provider), Some(Precision::Inexact(2)));

    let sql = "INSERT INTO t (id, city, seq) VALUES ('h', 'sf', 8)";
    assert_eq!(insert(&ctx, sql).await, 1);

    let location = url::Url::parse(&provider.base_uri())
        .unwrap()
        .to_file_path()
        .unwrap();
    assert_eq!(
        location.canonicalize().unwrap(),
        dir.path().canonicalize().unwrap()
    );
    assert_eq!(provider.options().len(), 1);
    assert_eq!(provider.options()[key], "2");
    assert_eq!(provider.table_type(), TableType::Base);
    assert_eq!(num_rows(&provider), Some(Precision::Inexact(3)));
    let debug = format!("{provider:?}");
    assert!(debug.starts_with("HudiDataSource { table: "), "{debug}");
    assert!(
        debug.ends_with(r#"partition_columns: ["city"] }"#),
        "{debug}"
    );
}

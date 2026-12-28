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
//! Spark-in-the-loop parity harness.
//!
//! Gated behind `HUDI_SPARK_PARITY=1` (needs a local Spark + Hudi bundle; see
//! `scripts/parity/README.md`). Run with `make parity`.
//!
//! Scenarios: hudi-rs writes → Spark reads; Spark writes → rs reads;
//! Spark table services on rs-written tables; interleaved writers; Java index
//! lookups and Spark SQL DML on rs-written tables.
//!
//! MDT HFile interop is exercised here too: whenever Spark reads or compacts
//! an rs-written table with metadata enabled, its native HFile reader parses
//! the rs-written MDT base files and log blocks.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::index::HoodieKey;
use hudi_core::metadata::commit::HoodieCommitMetadata;
use hudi_core::metadata::compaction::{CompactionOperation, CompactionPlan};
use hudi_core::metadata::replace_commit::HoodieRequestedReplaceMetadata;
use hudi_core::table::{QueryType, ReadOptions, Table};
use tempfile::tempdir;

/// Harness row: (id, part, ts, value); `part` empty for unpartitioned tables.
type Row = (String, Option<String>, i64, i64);

fn enabled() -> bool {
    std::env::var("HUDI_SPARK_PARITY")
        .map(|v| v == "1")
        .unwrap_or(false)
}

struct SparkEnv {
    spark_submit: PathBuf,
    bundle_jar: PathBuf,
    scripts_dir: PathBuf,
}

fn spark_env() -> SparkEnv {
    let spark_home = std::env::var("SPARK_HOME").expect("SPARK_HOME must be set for parity runs");
    let bundle_jar = std::env::var("HUDI_SPARK_BUNDLE")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            let home = std::env::var("HOME").expect("HOME");
            PathBuf::from(home).join(
                ".m2/repository/org/apache/hudi/hudi-spark3.5-bundle_2.12/1.1.1/hudi-spark3.5-bundle_2.12-1.1.1.jar",
            )
        });
    assert!(
        bundle_jar.is_file(),
        "Hudi Spark bundle not found at {bundle_jar:?}; set HUDI_SPARK_BUNDLE"
    );
    let scripts_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/parity");
    SparkEnv {
        spark_submit: PathBuf::from(spark_home).join("bin/spark-submit"),
        bundle_jar,
        scripts_dir,
    }
}

fn run_spark(env: &SparkEnv, script: &str, args: &[&str]) {
    let mut command = Command::new(&env.spark_submit);
    command
        .arg("--master")
        .arg("local[2]")
        .arg("--jars")
        .arg(&env.bundle_jar)
        .arg("--conf")
        .arg("spark.serializer=org.apache.spark.serializer.KryoSerializer")
        .arg("--conf")
        .arg("spark.ui.enabled=false")
        // Pin the driver to loopback so parity runs survive offline /
        // hostname-changing environments (laptop off Wi-Fi, VPN flips).
        .arg("--conf")
        .arg("spark.driver.bindAddress=127.0.0.1")
        .arg("--conf")
        .arg("spark.driver.host=127.0.0.1")
        .arg("--driver-memory")
        .arg("2g")
        .arg(env.scripts_dir.join(script))
        .args(args);
    if let Ok(java_home) = std::env::var("HUDI_PARITY_JAVA_HOME") {
        command.env("JAVA_HOME", java_home);
    }
    let output = command.output().expect("failed to launch spark-submit");
    assert!(
        output.status.success(),
        "spark-submit {script} failed (status {:?})\n--- stdout ---\n{}\n--- stderr (tail) ---\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        {
            let err = String::from_utf8_lossy(&output.stderr).to_string();
            let lines: Vec<&str> = err.lines().collect();
            lines[lines.len().saturating_sub(60)..].join("\n")
        }
    );
}

fn rows_json(rows: &[Row]) -> String {
    let items: Vec<String> = rows
        .iter()
        .map(|(id, part, ts, value)| {
            let part = part
                .as_ref()
                .map(|p| format!("\"{p}\""))
                .unwrap_or_else(|| "null".to_string());
            format!("{{\"id\":\"{id}\",\"part\":{part},\"ts\":{ts},\"value\":{value}}}")
        })
        .collect();
    format!("[{}]", items.join(","))
}

fn spark_write(
    env: &SparkEnv,
    path: &Path,
    op: &str,
    table_type: &str,
    partitioned: bool,
    rows: &[Row],
) {
    spark_write_with(env, path, op, table_type, partitioned, rows, &[]);
}

fn spark_write_with(
    env: &SparkEnv,
    path: &Path,
    op: &str,
    table_type: &str,
    partitioned: bool,
    rows: &[Row],
    extra_args: &[&str],
) {
    let mut args = vec![
        "--path".to_string(),
        path.to_string_lossy().to_string(),
        "--op".to_string(),
        op.to_string(),
        "--table-type".to_string(),
        table_type.to_string(),
        "--rows".to_string(),
        rows_json(rows),
    ];
    if partitioned {
        args.push("--partitioned".to_string());
    }
    args.extend(extra_args.iter().map(|s| s.to_string()));
    let args_ref: Vec<&str> = args.iter().map(String::as_str).collect();
    run_spark(env, "spark_write.py", &args_ref);
}

fn spark_read_mode(env: &SparkEnv, path: &Path, extra_args: &[&str]) -> Vec<Row> {
    let out = path.with_extension("spark_read.json");
    let path_str = path.to_string_lossy().to_string();
    let out_str = out.to_string_lossy().to_string();
    let mut args = vec!["--path", path_str.as_str(), "--out", out_str.as_str()];
    args.extend_from_slice(extra_args);
    run_spark(env, "spark_read.py", &args);
    let text = std::fs::read_to_string(&out).expect("spark_read output");
    let parsed: serde_json::Value = serde_json::from_str(&text).expect("spark_read json");
    let mut rows: Vec<Row> = parsed
        .as_array()
        .expect("array")
        .iter()
        .map(|r| {
            (
                r["id"].as_str().expect("id").to_string(),
                r["part"].as_str().map(str::to_string),
                r["ts"].as_i64().expect("ts"),
                r["value"].as_i64().expect("value"),
            )
        })
        .collect();
    rows.sort();
    rows
}

fn spark_read(env: &SparkEnv, path: &Path) -> Vec<Row> {
    spark_read_mode(env, path, &[])
}

fn spark_read_as_of(env: &SparkEnv, path: &Path, instant: &str) -> Vec<Row> {
    spark_read_mode(env, path, &["--mode", "timetravel", "--as-of", instant])
}

fn spark_read_incremental(env: &SparkEnv, path: &Path, begin: &str, end: Option<&str>) -> Vec<Row> {
    let mut args = vec!["--mode", "incremental", "--begin", begin];
    if let Some(end) = end {
        args.extend_from_slice(&["--end", end]);
    }
    spark_read_mode(env, path, &args)
}

/// Latest completed data-timeline instant's request timestamp.
fn latest_completed_instant(path: &Path) -> String {
    let timeline = path.join(".hoodie").join("timeline");
    let mut instants: Vec<String> = std::fs::read_dir(&timeline)
        .expect("timeline dir")
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().to_string();
            let (stem, action) = name.rsplit_once('.')?;
            if !matches!(action, "commit" | "deltacommit" | "replacecommit") {
                return None;
            }
            let (request, completion) = stem.split_once('_')?;
            if request.chars().all(|c| c.is_ascii_digit())
                && completion.chars().all(|c| c.is_ascii_digit())
            {
                Some(request.to_string())
            } else {
                None
            }
        })
        .collect();
    instants.sort();
    instants.pop().expect("at least one completed instant")
}

fn spark_service(env: &SparkEnv, path: &Path, service: &str) {
    run_spark(
        env,
        "spark_service.py",
        &["--path", &path.to_string_lossy(), "--service", service],
    );
}

fn harness_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("part", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, false),
        Field::new("value", DataType::Int64, false),
    ]))
}

fn batch(rows: &[Row]) -> RecordBatch {
    RecordBatch::try_new(
        harness_schema(),
        vec![
            Arc::new(StringArray::from(
                rows.iter().map(|r| r.0.as_str()).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|r| r.1.as_deref())
                    .collect::<Vec<Option<&str>>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.2).collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                rows.iter().map(|r| r.3).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

async fn rs_create(path: &Path, table_type: TableTypeValue, partitioned: bool) -> Table {
    rs_create_with(path, table_type, partitioned, &[]).await
}

async fn rs_create_with(
    path: &Path,
    table_type: TableTypeValue,
    partitioned: bool,
    options: &[(&str, &str)],
) -> Table {
    let mut builder = Table::create(path.to_str().unwrap())
        .with_table_name("parity")
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"]);
    if partitioned {
        builder = builder.with_partition_fields(["part"]);
    }
    for (key, value) in options {
        builder = builder.with_option(key, *value);
    }
    builder.create().await.unwrap()
}

/// Java's bloom index reads the record-key bloom filter from each base file
/// footer, which rs writes only when asked to.
const BLOOM_FOOTER: (&str, &str) = ("hoodie.parquet.bloom.filter.enabled", "true");

async fn rs_read(path: &Path) -> Vec<Row> {
    rs_read_with(path, ReadOptions::new()).await
}

async fn rs_read_as_of(path: &Path, instant: &str) -> Vec<Row> {
    rs_read_with(path, ReadOptions::new().with_as_of_timestamp(instant)).await
}

async fn rs_read_incremental(path: &Path, begin: &str, end: Option<&str>) -> Vec<Row> {
    let mut options = ReadOptions::new()
        .with_query_type(QueryType::Incremental)
        .with_start_timestamp(begin);
    if let Some(end) = end {
        options = options.with_end_timestamp(end);
    }
    rs_read_with(path, options).await
}

async fn rs_read_with(path: &Path, options: ReadOptions) -> Vec<Row> {
    let table = Table::new(path.to_str().unwrap()).await.unwrap();
    let batches = table.read(&options).await.unwrap();
    let mut rows: Vec<Row> = batches
        .iter()
        .flat_map(|b| {
            let ids = b
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let parts = b
                .column_by_name("part")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>());
            let ts = b
                .column_by_name("ts")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            let values = b
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            (0..b.num_rows())
                .map(|i| {
                    (
                        ids.value(i).to_string(),
                        parts.and_then(|p| (!p.is_null(i)).then(|| p.value(i).to_string())),
                        ts.value(i),
                        values.value(i),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    rows
}

fn row(id: &str, part: Option<&str>, ts: i64, value: i64) -> Row {
    (id.to_string(), part.map(str::to_string), ts, value)
}

// ---------------------------------------------------------------------------
// Scenario A: hudi-rs writes → Spark reads.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_a_rs_writes_spark_reads() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (table_type, type_name) in [
        (TableTypeValue::CopyOnWrite, "cow"),
        (TableTypeValue::MergeOnRead, "mor"),
    ] {
        for partitioned in [false, true] {
            let dir = tempdir().unwrap();
            let path = dir.path();
            let part = |p: &str| partitioned.then(|| p.to_string());
            let mut table = rs_create(path, table_type.clone(), partitioned).await;
            table
                .append([batch(&[
                    row("a", part("sf").as_deref(), 1, 10),
                    row("b", part("nyc").as_deref(), 1, 20),
                ])])
                .await
                .unwrap();
            table
                .upsert([batch(&[
                    row("a", part("sf").as_deref(), 2, 11),
                    row("c", part("sf").as_deref(), 1, 30),
                ])])
                .await
                .unwrap();
            table.delete("id = 'b'").await.unwrap();

            let expected = vec![
                row("a", part("sf").as_deref(), 2, 11),
                row("c", part("sf").as_deref(), 1, 30),
            ];
            assert_eq!(
                rs_read(path).await,
                expected,
                "[{type_name} partitioned={partitioned}] rs self-read"
            );
            assert_eq!(
                spark_read(&env, path),
                expected,
                "[{type_name} partitioned={partitioned}] spark must read the rs-written table"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Scenario B: Spark writes → hudi-rs reads.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_b_spark_writes_rs_reads() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for type_name in ["cow", "mor"] {
        for partitioned in [false, true] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("t");
            let part = |p: &str| partitioned.then(|| p.to_string());
            spark_write(
                &env,
                &path,
                "upsert",
                type_name,
                partitioned,
                &[
                    row("a", part("sf").as_deref(), 1, 10),
                    row("b", part("nyc").as_deref(), 1, 20),
                ],
            );
            spark_write(
                &env,
                &path,
                "upsert",
                type_name,
                partitioned,
                &[
                    row("a", part("sf").as_deref(), 2, 11),
                    row("c", part("sf").as_deref(), 1, 30),
                ],
            );
            spark_write(
                &env,
                &path,
                "delete",
                type_name,
                partitioned,
                &[row("b", part("nyc").as_deref(), 3, 20)],
            );

            let expected = vec![
                row("a", part("sf").as_deref(), 2, 11),
                row("c", part("sf").as_deref(), 1, 30),
            ];
            assert_eq!(
                spark_read(&env, &path),
                expected,
                "[{type_name} partitioned={partitioned}] spark self-read"
            );
            assert_eq!(
                rs_read(&path).await,
                expected,
                "[{type_name} partitioned={partitioned}] rs must read the spark-written table"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Scenario C: Spark table services on hudi-rs-written tables.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_c_spark_services_on_rs_tables() {
    if !enabled() {
        return;
    }
    let env = spark_env();

    // MOR + compaction.
    {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create(path, TableTypeValue::MergeOnRead, true).await;
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("sf"), 1, 20),
            ])])
            .await
            .unwrap();
        table
            .upsert([batch(&[row("a", Some("sf"), 2, 11)])])
            .await
            .unwrap();
        let expected = vec![row("a", Some("sf"), 2, 11), row("b", Some("sf"), 1, 20)];

        spark_service(&env, path, "compact");
        assert_eq!(
            spark_read(&env, path),
            expected,
            "spark read after compacting the rs-written MOR table"
        );
        assert_eq!(
            rs_read(path).await,
            expected,
            "rs read after spark compacted the rs-written MOR table"
        );

        // rs writes on top of the compaction commit.
        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        table
            .upsert([batch(&[
                row("a", Some("sf"), 3, 12),
                row("c", Some("nyc"), 1, 30),
            ])])
            .await
            .unwrap();
        table.delete("id = 'b'").await.unwrap();
        let expected = vec![row("a", Some("sf"), 3, 12), row("c", Some("nyc"), 1, 30)];
        assert_eq!(
            rs_read(path).await,
            expected,
            "rs read after rs writes on the compacted table"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "spark read after rs writes on the compacted table"
        );
    }

    // COW + clustering, then clean.
    {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create(path, TableTypeValue::CopyOnWrite, true).await;
        table
            .append([batch(&[row("a", Some("sf"), 1, 10)])])
            .await
            .unwrap();
        table
            .append([batch(&[row("b", Some("sf"), 1, 20)])])
            .await
            .unwrap();
        table
            .upsert([batch(&[row("a", Some("sf"), 2, 11)])])
            .await
            .unwrap();
        let expected = vec![row("a", Some("sf"), 2, 11), row("b", Some("sf"), 1, 20)];

        spark_service(&env, path, "cluster");
        assert_eq!(
            spark_read(&env, path),
            expected,
            "spark read after clustering"
        );
        assert_eq!(
            rs_read(path).await,
            expected,
            "rs read after spark clustering"
        );

        // rs writes on top of the clustering replacecommit: updates must land
        // in the clustered file groups (replaced groups stay dead).
        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        table
            .upsert([batch(&[
                row("b", Some("sf"), 2, 21),
                row("c", Some("nyc"), 1, 30),
            ])])
            .await
            .unwrap();
        let expected = vec![
            row("a", Some("sf"), 2, 11),
            row("b", Some("sf"), 2, 21),
            row("c", Some("nyc"), 1, 30),
        ];
        assert_eq!(
            rs_read(path).await,
            expected,
            "rs read after rs upsert on the clustered table"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "spark read after rs upsert on the clustered table"
        );

        spark_service(&env, path, "clean");
        assert_eq!(rs_read(path).await, expected, "rs read after spark clean");
    }
}

// ---------------------------------------------------------------------------
// Scenario M: rs writes while a Spark clustering is pending, then Spark runs it.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_m_rs_writes_around_a_pending_spark_clustering() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let mor = table_type == TableTypeValue::MergeOnRead;
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create(path, table_type, true).await;
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("sf"), 1, 20),
            ])])
            .await
            .unwrap();
        table
            .append([batch(&[
                row("c", Some("nyc"), 1, 30),
                row("d", Some("nyc"), 1, 40),
            ])])
            .await
            .unwrap();
        if mor {
            // A log file in each group.
            table
                .upsert([batch(&[
                    row("a", Some("sf"), 2, 11),
                    row("c", Some("nyc"), 2, 33),
                ])])
                .await
                .unwrap();
        }
        let a = if mor {
            row("a", Some("sf"), 2, 11)
        } else {
            row("a", Some("sf"), 1, 10)
        };

        run_spark(
            &env,
            "spark_service.py",
            &[
                "--path",
                &path.to_string_lossy(),
                "--service",
                "cluster-schedule",
                "--partitions",
                // rs writes hive-style partition paths by default.
                "part=sf",
            ],
        );
        let timeline: Vec<String> = std::fs::read_dir(path.join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        let clustering = timeline
            .iter()
            .find_map(|name| name.strip_suffix(".clustering.requested"))
            .unwrap_or_else(|| panic!("mor={mor}: spark scheduled no clustering: {timeline:?}"))
            .to_string();

        // Writes into the planned `sf` group are refused; the rest go ahead.
        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        for refused in [
            table
                .upsert([batch(&[row("a", Some("sf"), 3, 12)])])
                .await
                .map(|_| ()),
            table.delete("id = 'b'").await.map(|_| ()),
        ] {
            let error = refused.unwrap_err().to_string();
            assert!(error.contains("pending clustering"), "mor={mor}: {error}");
        }
        table
            .upsert([batch(&[
                row("e", Some("sf"), 1, 50),
                row("c", Some("nyc"), 3, 31),
            ])])
            .await
            .unwrap();
        if mor {
            let mut compactor =
                Table::new_with_options(path.to_str().unwrap(), [(COMPACT_EVERY, "1")])
                    .await
                    .unwrap();
            assert_eq!(compactor.compact().await.unwrap().num_file_groups, 1);
        }

        run_spark(
            &env,
            "spark_service.py",
            &[
                "--path",
                &path.to_string_lossy(),
                "--service",
                "cluster-execute",
            ],
        );
        let completed = std::fs::read_dir(path.join(".hoodie/timeline"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .any(|name| {
                name.starts_with(&format!("{clustering}_")) && name.ends_with(".replacecommit")
            });
        assert!(
            completed,
            "mor={mor}: spark did not complete clustering {clustering}"
        );
        // Every write rs made survives the clustering.
        let expected = vec![
            a,
            row("b", Some("sf"), 1, 20),
            row("c", Some("nyc"), 3, 31),
            row("d", Some("nyc"), 1, 40),
            row("e", Some("sf"), 1, 50),
        ];
        assert_eq!(
            spark_read(&env, path),
            expected,
            "mor={mor}: spark read after the clustering"
        );
        assert_eq!(
            rs_read(path).await,
            expected,
            "mor={mor}: rs read after the clustering"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario D: interleaved writers.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_d_interleaved_writers() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (table_type, type_name) in [
        (TableTypeValue::CopyOnWrite, "cow"),
        (TableTypeValue::MergeOnRead, "mor"),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create(path, table_type, true).await;
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("sf"), 1, 20),
            ])])
            .await
            .unwrap();

        // Spark upserts on the rs-created table.
        spark_write(
            &env,
            path,
            "upsert",
            type_name,
            true,
            &[row("a", Some("sf"), 2, 11), row("c", Some("nyc"), 1, 30)],
        );

        // rs upserts on top of the spark commit.
        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        table
            .upsert([batch(&[row("b", Some("sf"), 2, 21)])])
            .await
            .unwrap();

        let expected = vec![
            row("a", Some("sf"), 2, 11),
            row("b", Some("sf"), 2, 21),
            row("c", Some("nyc"), 1, 30),
        ];
        assert_eq!(
            rs_read(path).await,
            expected,
            "[{type_name}] rs read after interleaved writes"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "[{type_name}] spark read after interleaved writes"
        );

        // rs upserts twice on a Spark-created table, so the second write and
        // the reads merge Spark's metadata table base files with rs log blocks.
        let dir = tempdir().unwrap();
        let path = dir.path().join("t");
        spark_write(
            &env,
            &path,
            "upsert",
            type_name,
            true,
            &[row("a", Some("sf"), 1, 10), row("b", Some("nyc"), 1, 20)],
        );
        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        table
            .upsert([batch(&[row("a", Some("sf"), 2, 11)])])
            .await
            .unwrap();
        table
            .upsert([batch(&[row("c", Some("sf"), 1, 30)])])
            .await
            .unwrap();

        let expected = vec![
            row("a", Some("sf"), 2, 11),
            row("b", Some("nyc"), 1, 20),
            row("c", Some("sf"), 1, 30),
        ];
        assert_eq!(
            rs_read(&path).await,
            expected,
            "[{type_name}] rs read after rs writes on a spark-created table"
        );
        assert_eq!(
            spark_read(&env, &path),
            expected,
            "[{type_name}] spark read after rs writes on a spark-created table"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario G: Spark data skipping over column_stats / partition_stats that rs
// wrote, alone and mixed with Spark's own stats in one partition.
// ---------------------------------------------------------------------------
fn spark_read_where(env: &SparkEnv, path: &Path, filter: &str) -> Vec<Row> {
    spark_read_mode(env, path, &["--where", filter])
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_g_data_skipping_on_rs_stats() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (label, spark_table_version) in [
        ("spark-created tv9", Some("9")),
        ("spark-created tv8", Some("8")),
        ("rs-created", None),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let spark_rows = [row("a", Some("sf"), 1, 10), row("b", Some("sf"), 1, 20)];
        if let Some(version) = spark_table_version {
            let table_version = format!("hoodie.write.table.version={version}");
            let options = [
                "--write-option",
                "hoodie.metadata.index.column.stats.enable=true",
                "--write-option",
                "hoodie.metadata.index.partition.stats.enable=true",
                "--write-option",
                table_version.as_str(),
            ];
            spark_write_with(&env, path, "insert", "cow", true, &spark_rows, &options);
        } else {
            let mut table = rs_create(path, TableTypeValue::CopyOnWrite, true).await;
            table.append([batch(&spark_rows)]).await.unwrap();
        }
        // rs appends values outside the partition's earlier range, so a stale
        // or unread survivor bound would prune rows that match.
        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        table
            .append([batch(&[
                row("c", Some("sf"), 1, 900),
                row("d", Some("nyc"), 1, 15),
            ])])
            .await
            .unwrap();

        for (filter, expected) in [
            ("value = 900", vec![row("c", Some("sf"), 1, 900)]),
            ("value = 20", vec![row("b", Some("sf"), 1, 20)]),
            (
                "value > 12",
                vec![
                    row("b", Some("sf"), 1, 20),
                    row("c", Some("sf"), 1, 900),
                    row("d", Some("nyc"), 1, 15),
                ],
            ),
            ("value > 1000", vec![]),
        ] {
            assert_eq!(
                spark_read_where(&env, path, filter),
                expected,
                "[{label}] spark read where {filter}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Scenario E: mixed-operation workload with enough commits for timeline
// archival, 5 partitions, tens of file groups — verified across snapshot,
// time-travel, and incremental queries in both engines.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_e_mixed_workload_archival_and_query_types() {
    use std::collections::BTreeMap;

    if !enabled() {
        return;
    }
    let env = spark_env();
    let parts = ["p0", "p1", "p2", "p3", "p4"];

    for (table_type, type_name) in [
        (TableTypeValue::CopyOnWrite, "cow"),
        (TableTypeValue::MergeOnRead, "mor"),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create(path, table_type.clone(), true).await;

        // Expected table state keyed by record key.
        let mut expected: BTreeMap<String, Row> = BTreeMap::new();
        let mut next_id: usize = 0;
        let mut clock: i64 = 0;
        // (instant, snapshot-at-instant) checkpoints taken late in the
        // workload so they stay in the active timeline after archival.
        let mut checkpoints: Vec<(String, Vec<Row>)> = Vec::new();

        let snapshot = |m: &BTreeMap<String, Row>| -> Vec<Row> {
            let mut rows: Vec<Row> = m.values().cloned().collect();
            rows.sort();
            rows
        };

        // 6 rounds x 6 ops = 36 commits; archival (keeps 20-30 active)
        // must kick in on the data timeline.
        for round in 0..6 {
            // 1. append: 10 new rows, 2 per partition (new file groups).
            let mut rows = Vec::new();
            for (i, part) in parts.iter().enumerate() {
                for _ in 0..2 {
                    clock += 1;
                    let id = format!("id-{next_id:04}");
                    next_id += 1;
                    let r = row(&id, Some(part), clock, (round * 100 + i) as i64);
                    expected.insert(id, r.clone());
                    rows.push(r);
                }
            }
            table.append([batch(&rows)]).await.unwrap();

            // 2. update: bump 5 existing rows via upsert.
            let keys: Vec<String> = expected.keys().take(5).cloned().collect();
            let mut rows = Vec::new();
            for id in keys {
                clock += 1;
                let old = expected.get(&id).unwrap().clone();
                let r = (id.clone(), old.1.clone(), clock, old.3 + 1000);
                expected.insert(id, r.clone());
                rows.push(r);
            }
            table.upsert([batch(&rows)]).await.unwrap();

            // 3. insert: 5 new rows via upsert.
            let mut rows = Vec::new();
            for (i, part) in parts.iter().enumerate() {
                clock += 1;
                let id = format!("id-{next_id:04}");
                next_id += 1;
                let r = row(&id, Some(part), clock, (round * 100 + 50 + i) as i64);
                expected.insert(id, r.clone());
                rows.push(r);
            }
            table.upsert([batch(&rows)]).await.unwrap();

            // 4. delete: drop 2 existing rows.
            let doomed: Vec<String> = expected.keys().skip(7).take(2).cloned().collect();
            let filter = format!("id IN ('{}', '{}')", doomed[0], doomed[1]);
            for id in &doomed {
                expected.remove(id);
            }
            table.delete(&filter).await.unwrap();

            // 5. update again: 3 rows.
            let keys: Vec<String> = expected.keys().rev().take(3).cloned().collect();
            let mut rows = Vec::new();
            for id in keys {
                clock += 1;
                let old = expected.get(&id).unwrap().clone();
                let r = (id.clone(), old.1.clone(), clock, old.3 + 5000);
                expected.insert(id, r.clone());
                rows.push(r);
            }
            table.upsert([batch(&rows)]).await.unwrap();

            // 6. append again: 5 more rows, one per partition.
            let mut rows = Vec::new();
            for part in parts.iter() {
                clock += 1;
                let id = format!("id-{next_id:04}");
                next_id += 1;
                let r = row(&id, Some(part), clock, 7 + clock);
                expected.insert(id, r.clone());
                rows.push(r);
            }
            table.append([batch(&rows)]).await.unwrap();

            // Take checkpoints late in the workload (rounds 4 and 5) so the
            // checkpoint instants survive archival in the active timeline.
            if round >= 4 {
                checkpoints.push((latest_completed_instant(path), snapshot(&expected)));
            }
        }

        // Archival must have kicked in on the data timeline.
        let manifest_dir = path.join(".hoodie").join("timeline").join("history");
        let archived: Vec<_> = std::fs::read_dir(&manifest_dir)
            .expect("timeline history dir must exist after 36 commits")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().to_string())
            .collect();
        assert!(
            archived.iter().any(|n| n.starts_with("manifest_")),
            "[{type_name}] archival should have produced an LSM manifest, saw {archived:?}"
        );

        // Snapshot parity.
        let expected_rows = snapshot(&expected);
        assert!(expected_rows.len() > 50, "workload should retain 50+ rows");
        assert_eq!(
            rs_read(path).await,
            expected_rows,
            "[{type_name}] rs snapshot after mixed workload"
        );
        assert_eq!(
            spark_read(&env, path),
            expected_rows,
            "[{type_name}] spark snapshot after mixed workload (MDT-checked)"
        );

        // Time-travel parity at each checkpoint.
        for (i, (instant, rows_at)) in checkpoints.iter().enumerate() {
            assert_eq!(
                &rs_read_as_of(path, instant).await,
                rows_at,
                "[{type_name}] rs time-travel at checkpoint {i} ({instant})"
            );
            assert_eq!(
                &spark_read_as_of(&env, path, instant),
                rows_at,
                "[{type_name}] spark time-travel at checkpoint {i} ({instant})"
            );
        }

        // Incremental parity: cross-engine agreement from the first
        // checkpoint (open-ended) and between the two checkpoints.
        let begin = &checkpoints[0].0;
        let end = &checkpoints[1].0;
        let rs_inc = rs_read_incremental(path, begin, None).await;
        let spark_inc = spark_read_incremental(&env, path, begin, None);
        assert!(!rs_inc.is_empty(), "[{type_name}] rs incremental non-empty");
        assert_eq!(
            rs_inc, spark_inc,
            "[{type_name}] incremental from {begin} must agree across engines"
        );
        let rs_inc_bounded = rs_read_incremental(path, begin, Some(end)).await;
        let spark_inc_bounded = spark_read_incremental(&env, path, begin, Some(end));
        assert_eq!(
            rs_inc_bounded, spark_inc_bounded,
            "[{type_name}] bounded incremental ({begin}, {end}] must agree across engines"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario F: CDC-enabled Spark table — rs snapshot reads must tolerate CDC
// artifacts; Spark CDC read sanity-checked. (rs-side CDC-format incremental
// queries are not yet implemented.)
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_f_cdc_enabled_spark_table() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let dir = tempdir().unwrap();
    let path = dir.path().join("t");

    let cdc_opt = &["--write-option", "hoodie.table.cdc.enabled=true"];
    spark_write_with(
        &env,
        &path,
        "upsert",
        "cow",
        true,
        &[row("a", Some("sf"), 1, 10), row("b", Some("nyc"), 1, 20)],
        cdc_opt,
    );
    let begin = latest_completed_instant(&path);
    spark_write_with(
        &env,
        &path,
        "upsert",
        "cow",
        true,
        &[row("a", Some("sf"), 2, 11)],
        cdc_opt,
    );
    spark_write_with(
        &env,
        &path,
        "delete",
        "cow",
        true,
        &[row("b", Some("nyc"), 3, 20)],
        cdc_opt,
    );

    let expected = vec![row("a", Some("sf"), 2, 11)];
    assert_eq!(
        spark_read(&env, &path),
        expected,
        "spark snapshot on CDC table"
    );
    assert_eq!(
        rs_read(&path).await,
        expected,
        "rs snapshot must tolerate CDC artifacts"
    );

    // Spark CDC read sanity: the raw CDC dump must be non-empty (update +
    // delete after `begin`). Row shape differs from the harness Row type, so
    // only presence is asserted here.
    let out = path.with_extension("spark_cdc.json");
    run_spark(
        &env,
        "spark_read.py",
        &[
            "--path",
            &path.to_string_lossy(),
            "--out",
            &out.to_string_lossy(),
            "--mode",
            "cdc",
            "--begin",
            &begin,
        ],
    );
    let text = std::fs::read_to_string(&out).expect("cdc output");
    let parsed: serde_json::Value = serde_json::from_str(&text).expect("cdc json");
    assert!(
        !parsed.as_array().expect("array").is_empty(),
        "spark CDC read should surface changes after {begin}"
    );
}

// ---------------------------------------------------------------------------
// Scenario H: append on a table version 6 table (timeline layout v1) →
// Spark reads.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_h_append_table_version_6_spark_reads() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let dir = tempdir().unwrap();
    let path = dir.path().join("t");
    let hoodie_dir = path.join(".hoodie");
    std::fs::create_dir_all(&hoodie_dir).unwrap();
    std::fs::write(
        hoodie_dir.join("hoodie.properties"),
        [
            "hoodie.table.name=parity",
            "hoodie.table.type=COPY_ON_WRITE",
            "hoodie.table.version=6",
            "hoodie.timeline.layout.version=1",
            "hoodie.populate.meta.fields=false",
            "hoodie.base.file.format=parquet",
        ]
        .join("\n"),
    )
    .unwrap();

    let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
    table
        .append([batch(&[row("a", None, 1, 10), row("b", None, 1, 20)])])
        .await
        .unwrap();
    table
        .append([batch(&[row("c", None, 2, 30)])])
        .await
        .unwrap();

    let expected = vec![
        row("a", None, 1, 10),
        row("b", None, 1, 20),
        row("c", None, 2, 30),
    ];
    assert_eq!(rs_read(&path).await, expected, "rs self-read");
    assert_eq!(
        spark_read(&env, &path),
        expected,
        "spark must read the table version 6 table append wrote"
    );
}

// ---------------------------------------------------------------------------
// Scenario I: Java index lookups on rs-written tables. Spark upserts with each
// index type must find every key rs wrote (base files, rs inserts, rs updates)
// and re-insert a key rs deleted, without duplicating any of them.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_i_java_index_lookups_on_rs_tables() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (table_type, type_name) in [
        (TableTypeValue::CopyOnWrite, "cow"),
        (TableTypeValue::MergeOnRead, "mor"),
    ] {
        for index in ["SIMPLE", "BLOOM", "GLOBAL_BLOOM"] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("t");
            let mut table = rs_create_with(&path, table_type.clone(), true, &[BLOOM_FOOTER]).await;
            table
                .append([batch(&[
                    row("a", Some("sf"), 1, 10),
                    row("b", Some("sf"), 1, 20),
                    row("c", Some("nyc"), 1, 30),
                ])])
                .await
                .unwrap();
            table
                .upsert([batch(&[
                    row("b", Some("sf"), 2, 21),
                    row("d", Some("nyc"), 2, 40),
                ])])
                .await
                .unwrap();
            table
                .delete_keys([HoodieKey {
                    record_key: "c".to_string(),
                    partition_path: "part=nyc".to_string(),
                }])
                .await
                .unwrap();

            let index_type = format!("hoodie.index.type={index}");
            spark_write_with(
                &env,
                &path,
                "upsert",
                type_name,
                true,
                &[
                    row("a", Some("sf"), 3, 11),
                    row("b", Some("sf"), 3, 22),
                    row("c", Some("nyc"), 3, 31),
                    row("d", Some("nyc"), 3, 41),
                    row("e", Some("sf"), 3, 50),
                ],
                &[
                    "--write-option",
                    &index_type,
                    "--write-option",
                    "hoodie.metadata.record.index.enable=true",
                ],
            );

            let expected = vec![
                row("a", Some("sf"), 3, 11),
                row("b", Some("sf"), 3, 22),
                row("c", Some("nyc"), 3, 31),
                row("d", Some("nyc"), 3, 41),
                row("e", Some("sf"), 3, 50),
            ];
            assert_eq!(
                rs_read(&path).await,
                expected,
                "[{type_name} {index}] rs read after Spark upsert"
            );
            assert_eq!(
                spark_read(&env, &path),
                expected,
                "[{type_name} {index}] spark read after Spark upsert"
            );
        }
    }

    // Java's bloom index tests a key against the footer range with
    // String.compareTo; these keys sort differently in UTF-8. With small-file
    // packing off, a missed lookup writes a duplicate instead of merging.
    let dir = tempdir().unwrap();
    let path = dir.path().join("t");
    let mut table = rs_create_with(&path, TableTypeValue::CopyOnWrite, true, &[BLOOM_FOOTER]).await;
    table
        .append([batch(&[
            row("\u{FF21}", Some("sf"), 1, 10),
            row("\u{1F600}", Some("sf"), 1, 20),
        ])])
        .await
        .unwrap();
    spark_write_with(
        &env,
        &path,
        "upsert",
        "cow",
        true,
        &[row("\u{FF21}", Some("sf"), 2, 11)],
        &[
            "--write-option",
            "hoodie.index.type=BLOOM",
            "--write-option",
            "hoodie.parquet.small.file.limit=0",
        ],
    );
    let expected = vec![
        row("\u{FF21}", Some("sf"), 2, 11),
        row("\u{1F600}", Some("sf"), 1, 20),
    ];
    assert_eq!(rs_read(&path).await, expected, "rs read after bloom upsert");
    assert_eq!(
        spark_read(&env, &path),
        expected,
        "spark read after bloom upsert"
    );
}

// ---------------------------------------------------------------------------
// Scenario J: Spark SQL UPDATE, DELETE and INSERT on rs-written tables from a
// non-default database, then rs writes on top of Spark's commits.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_j_spark_sql_dml_on_rs_tables() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (table_type, type_name) in [
        (TableTypeValue::CopyOnWrite, "cow"),
        (TableTypeValue::MergeOnRead, "mor"),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("t");
        let warehouse = dir.path().join("warehouse");
        let mut table = rs_create(&path, table_type, true).await;
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("sf"), 1, 20),
                row("c", Some("nyc"), 1, 30),
            ])])
            .await
            .unwrap();
        // On MOR the update lands in a log file, which Spark SQL must map back
        // to its file group.
        table
            .upsert([batch(&[row("b", Some("sf"), 2, 21)])])
            .await
            .unwrap();

        run_spark(
            &env,
            "spark_sql.py",
            &[
                "--path",
                &path.to_string_lossy(),
                "--db",
                "parity_db",
                "--table",
                &format!("parity_{type_name}"),
                "--warehouse",
                &warehouse.to_string_lossy(),
                "--sql",
                "update {table} set value = 99, ts = 9 where id = 'b'",
                "--sql",
                "delete from {table} where id = 'a'",
                "--sql",
                "insert into {table} (id, ts, value, part) values ('d', 1, 40, 'nyc')",
            ],
        );
        let expected = vec![
            row("b", Some("sf"), 9, 99),
            row("c", Some("nyc"), 1, 30),
            row("d", Some("nyc"), 1, 40),
        ];
        assert_eq!(
            rs_read(&path).await,
            expected,
            "[{type_name}] rs read after Spark SQL"
        );
        assert_eq!(
            spark_read(&env, &path),
            expected,
            "[{type_name}] spark read after Spark SQL"
        );

        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        table
            .upsert([batch(&[
                row("c", Some("nyc"), 2, 31),
                row("d", Some("nyc"), 2, 41),
            ])])
            .await
            .unwrap();
        let expected = vec![
            row("b", Some("sf"), 9, 99),
            row("c", Some("nyc"), 2, 31),
            row("d", Some("nyc"), 2, 41),
        ];
        assert_eq!(
            rs_read(&path).await,
            expected,
            "[{type_name}] rs read after rs upsert on Spark SQL commits"
        );
        assert_eq!(
            spark_read(&env, &path),
            expected,
            "[{type_name}] spark read after rs upsert on Spark SQL commits"
        );
    }
}

// ---------------------------------------------------------------------------
// Scenario K: rs compaction of rs-written MOR tables, read and written by
// Spark; a compaction plan rs left inflight is readable by Spark, and the
// next rs compaction rolls back what it wrote and runs it.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_k_rs_compaction_spark_interop() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let dir = tempdir().unwrap();
    let path = dir.path();
    rs_create(path, TableTypeValue::MergeOnRead, true).await;
    // rs handles compact the metadata table every two delta commits, so the
    // Spark reads below, which run with and without the metadata table, read
    // rs-compacted metadata base files.
    let open = || async {
        Table::new_with_options(
            path.to_str().unwrap(),
            [(MDT_COMPACT_EVERY, "2"), (COMPACT_EVERY, "1")],
        )
        .await
        .unwrap()
    };
    let mut table = open().await;
    table
        .append([batch(&[
            row("a", Some("sf"), 1, 10),
            row("b", Some("sf"), 1, 20),
            row("c", Some("nyc"), 1, 30),
        ])])
        .await
        .unwrap();
    table
        .upsert([batch(&[
            row("a", Some("sf"), 2, 11),
            row("c", Some("nyc"), 2, 31),
        ])])
        .await
        .unwrap();
    let delete = table.delete("id = 'b'").await.unwrap();
    let expected = vec![row("a", Some("sf"), 2, 11), row("c", Some("nyc"), 2, 31)];

    let result = table.compact().await.unwrap();
    assert_eq!((result.num_file_groups, result.num_log_files), (2, 3));
    assert!(
        metadata_compactions(path) >= 2,
        "rs compacted the metadata table inline"
    );
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after rs compaction"
    );
    assert_eq!(rs_read(path).await, expected, "rs read after rs compaction");
    assert_eq!(
        spark_read_as_of(&env, path, delete.requested_time.as_deref().unwrap()),
        expected,
        "spark time travel to the delta commit before the compaction"
    );

    // Spark writes log files onto the rs-compacted base files.
    spark_write(
        &env,
        path,
        "upsert",
        "mor",
        true,
        &[row("a", Some("sf"), 3, 12), row("e", Some("sf"), 1, 50)],
    );
    let expected = vec![
        row("a", Some("sf"), 3, 12),
        row("c", Some("nyc"), 2, 31),
        row("e", Some("sf"), 1, 50),
    ];
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after spark upsert on the compacted table"
    );
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after its upsert on the compacted table"
    );

    // rs compacts Spark's log files along with its own. A file slice without
    // log files is a small-file candidate Spark rewrites as a new base file,
    // so rs logs to the sf group first and Spark's update then appends a log.
    let mut table = open().await;
    table
        .upsert([batch(&[row("a", Some("sf"), 4, 13)])])
        .await
        .unwrap();
    spark_write(
        &env,
        path,
        "upsert",
        "mor",
        true,
        &[row("e", Some("sf"), 2, 51)],
    );
    let mut table = open().await;
    table.delete("id = 'c'").await.unwrap();
    let logs_by_group: Vec<(String, usize)> = table
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap()
        .into_iter()
        .filter(|slice| slice.has_log_file())
        .map(|slice| (slice.partition_path.clone(), slice.log_files.len()))
        .collect();
    assert!(
        logs_by_group
            .iter()
            .any(|(partition, logs)| partition.ends_with("sf") && *logs >= 2),
        "rs and spark logs on the sf group: {logs_by_group:?}"
    );
    let result = table.compact().await.unwrap();
    assert_eq!(
        (result.num_file_groups, result.num_log_files),
        (
            logs_by_group.len(),
            logs_by_group.iter().map(|(_, logs)| logs).sum()
        ),
        "every slice with logs, spark's included"
    );
    let expected = vec![row("a", Some("sf"), 4, 13), row("e", Some("sf"), 2, 51)];
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after compacting spark's logs"
    );
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after rs compacted its logs"
    );

    // A compaction rs requested and never completed, as a crash leaves it:
    // Spark reads through the pending plan, and the next rs compaction rolls
    // back what it wrote and runs it at its instant.
    table
        .upsert([batch(&[row("e", Some("sf"), 3, 52)])])
        .await
        .unwrap();
    let expected = vec![row("a", Some("sf"), 4, 13), row("e", Some("sf"), 3, 52)];
    let slice = table
        .get_file_slices(&ReadOptions::new())
        .await
        .unwrap()
        .into_iter()
        .find(|slice| slice.has_log_file())
        .unwrap();
    let plan = CompactionPlan {
        operations: Some(vec![CompactionOperation {
            base_instant_time: Some(slice.base_instant_time().to_string()),
            delta_file_paths: Some(slice.log_files.iter().map(|log| log.file_name()).collect()),
            data_file_path: slice.base_file.as_ref().map(|base| base.file_name()),
            file_id: Some(slice.file_id().to_string()),
            partition_path: Some(slice.partition_path.clone()),
            metrics: None,
            bootstrap_file_path: None,
        }]),
        extra_metadata: Some(std::collections::HashMap::new()),
        version: Some(CompactionPlan::LATEST_VERSION),
        strategy: None,
        preserve_hoodie_metadata: Some(false),
        missing_schedule_partitions: None,
    };
    let pending = chrono::Utc::now().format("%Y%m%d%H%M%S%3f").to_string();
    let timeline = path.join(".hoodie/timeline");
    std::fs::write(
        timeline.join(format!("{pending}.compaction.requested")),
        plan.to_avro_bytes().unwrap(),
    )
    .unwrap();
    std::fs::write(timeline.join(format!("{pending}.compaction.inflight")), b"").unwrap();
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read with an rs compaction pending"
    );
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read with an rs compaction pending"
    );

    let mut table = open().await;
    let result = table.compact().await.unwrap();
    assert_eq!(result.num_file_groups, 1);
    let names: Vec<String> = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
        .collect();
    assert!(
        names
            .iter()
            .any(|name| name.starts_with(&pending) && name.ends_with(".commit")),
        "the pending plan ran at its instant: {names:?}"
    );
    assert!(
        names.iter().any(|name| name.ends_with(".rollback")),
        "{names:?}"
    );
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after rs reverted and ran the pending plan"
    );
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after rs reverted and ran the pending plan"
    );
}

const MDT_COMPACT_EVERY: &str = "hoodie.metadata.compact.max.delta.commits";
/// Java's compaction trigger, which `Table::compact` follows.
const COMPACT_EVERY: &str = "hoodie.compact.inline.max.delta.commits";

/// Requested times of the compactions on the timeline with no completed
/// commit, oldest first.
fn pending_compactions(path: &Path) -> Vec<String> {
    let names = timeline_names(path);
    let mut pending: Vec<String> = names
        .iter()
        .filter_map(|name| name.strip_suffix(".compaction.requested"))
        .filter(|instant| !is_active_commit(path, instant))
        .map(str::to_string)
        .collect();
    pending.sort();
    pending
}

/// Compactions scheduled by one engine and run by the other: rs runs a plan
/// Spark scheduled, Spark runs a plan rs scheduled, and each engine reads and
/// writes on top of what the other completed.
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_o_compactions_scheduled_by_one_engine_run_by_the_other() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let dir = tempdir().unwrap();
    let path = dir.path();
    rs_create(path, TableTypeValue::MergeOnRead, true).await;
    let open = || async {
        Table::new_with_options(path.to_str().unwrap(), [(COMPACT_EVERY, "1")])
            .await
            .unwrap()
    };
    let mut table = open().await;
    table
        .append([batch(&[
            row("a", Some("sf"), 1, 10),
            row("b", Some("nyc"), 1, 20),
        ])])
        .await
        .unwrap();
    table
        .upsert([batch(&[row("a", Some("sf"), 2, 11)])])
        .await
        .unwrap();

    run_spark(
        &env,
        "spark_service.py",
        &[
            "--path",
            &path.to_string_lossy(),
            "--service",
            "compact-schedule",
        ],
    );
    let pending = pending_compactions(path);
    assert_eq!(
        pending.len(),
        1,
        "spark scheduled one compaction: {pending:?}"
    );
    let result = open().await.run_compaction(&pending[0]).await.unwrap();
    assert_eq!(result.requested_time.as_deref(), Some(pending[0].as_str()));
    assert!(
        is_active_commit(path, &pending[0]),
        "rs completed spark's plan"
    );
    let expected = vec![row("a", Some("sf"), 2, 11), row("b", Some("nyc"), 1, 20)];
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after rs ran its plan"
    );
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after rs ran spark's plan"
    );

    spark_write(
        &env,
        path,
        "upsert",
        "mor",
        true,
        &[row("b", Some("nyc"), 2, 21), row("c", Some("sf"), 1, 30)],
    );
    let expected = vec![
        row("a", Some("sf"), 2, 11),
        row("b", Some("nyc"), 2, 21),
        row("c", Some("sf"), 1, 30),
    ];
    assert_eq!(rs_read(path).await, expected, "rs read after spark upsert");

    let instant = open()
        .await
        .schedule_compaction()
        .await
        .unwrap()
        .expect("rs plans a compaction of spark's log file");
    run_spark(
        &env,
        "spark_service.py",
        &[
            "--path",
            &path.to_string_lossy(),
            "--service",
            "compact-execute",
            "--instant",
            &instant,
        ],
    );
    assert!(
        is_active_commit(path, &instant),
        "spark completed rs's plan"
    );
    assert!(pending_compactions(path).is_empty());
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after it ran rs's plan"
    );
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after spark ran its plan"
    );

    open()
        .await
        .upsert([batch(&[row("c", Some("sf"), 2, 31)])])
        .await
        .unwrap();
    let expected = vec![
        row("a", Some("sf"), 2, 11),
        row("b", Some("nyc"), 2, 21),
        row("c", Some("sf"), 2, 31),
    ];
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after rs upsert"
    );
    assert_eq!(rs_read(path).await, expected, "rs read after rs upsert");
}

/// Pending clusterings on the data timeline, oldest first.
fn pending_clusterings(path: &Path) -> Vec<String> {
    let names = timeline_names(path);
    let mut pending: Vec<String> = names
        .iter()
        .filter_map(|name| name.strip_suffix(".clustering.requested"))
        .filter(|instant| completed_replacecommit(path, instant).is_none())
        .map(str::to_string)
        .collect();
    pending.sort();
    pending
}

fn completed_replacecommit(path: &Path, instant: &str) -> Option<PathBuf> {
    timeline_names(path)
        .into_iter()
        .find(|name| name.starts_with(&format!("{instant}_")) && name.ends_with(".replacecommit"))
        .map(|name| path.join(".hoodie/timeline").join(name))
}

/// `(partition, file id)` of every slice the clustering plan of `instant` reads.
fn planned_clustering_groups(path: &Path, instant: &str) -> BTreeSet<(String, String)> {
    let bytes =
        std::fs::read(path.join(format!(".hoodie/timeline/{instant}.clustering.requested")))
            .unwrap();
    let metadata = HoodieRequestedReplaceMetadata::from_avro_bytes(&bytes).unwrap();
    metadata
        .clustering_plan
        .unwrap()
        .input_groups
        .unwrap()
        .into_iter()
        .flat_map(|group| group.slices.unwrap())
        .map(|slice| (slice.partition_path.unwrap(), slice.file_id.unwrap()))
        .collect()
}

/// `(partition, file id)` of every group the completed replacecommit of
/// `instant` replaced.
fn replaced_clustering_groups(path: &Path, instant: &str) -> BTreeSet<(String, String)> {
    let completed = completed_replacecommit(path, instant).expect("completed replacecommit");
    let metadata = HoodieCommitMetadata::from_avro_bytes(&std::fs::read(completed).unwrap())
        .expect("avro replacecommit");
    metadata
        .partition_to_replace_file_ids
        .unwrap_or_default()
        .into_iter()
        .flat_map(|(partition, ids)| ids.into_iter().map(move |id| (partition.clone(), id)))
        .collect()
}

/// Clusterings scheduled by one engine and run by the other, on a hudi-rs
/// table: Spark runs a plan hudi-rs scheduled, hudi-rs refuses an upsert into
/// a group of a plan Spark scheduled and then runs that plan, and each engine
/// reads and writes on top of what the other completed.
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_q_clusterings_across_engines() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (table_type, spark_type) in [
        (TableTypeValue::CopyOnWrite, "cow"),
        (TableTypeValue::MergeOnRead, "mor"),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let path_str = path.to_string_lossy().to_string();
        // Every insert opens a new file group, so each partition holds
        // several small ones to cluster.
        let no_small_files = [("hoodie.parquet.small.file.limit", "0")];
        rs_create_with(path, table_type, true, &no_small_files).await;
        let open = || async {
            Table::new_with_options(path.to_str().unwrap(), no_small_files)
                .await
                .unwrap()
        };
        let mut table = open().await;
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("nyc"), 1, 20),
            ])])
            .await
            .unwrap();
        table
            .append([batch(&[
                row("c", Some("sf"), 1, 30),
                row("d", Some("nyc"), 1, 40),
            ])])
            .await
            .unwrap();
        table
            .upsert([batch(&[row("a", Some("sf"), 2, 11)])])
            .await
            .unwrap();
        let mut expected = vec![
            row("a", Some("sf"), 2, 11),
            row("b", Some("nyc"), 1, 20),
            row("c", Some("sf"), 1, 30),
            row("d", Some("nyc"), 1, 40),
        ];

        let instant = open()
            .await
            .schedule_clustering()
            .await
            .unwrap()
            .expect("rs plans a clustering of the small file groups");
        let planned = planned_clustering_groups(path, &instant);
        assert_eq!(planned.len(), 4, "{spark_type}: {planned:?}");
        run_spark(
            &env,
            "spark_service.py",
            &[
                "--path",
                &path_str,
                "--service",
                "cluster-execute",
                "--instant",
                &instant,
            ],
        );
        assert!(
            pending_clusterings(path).is_empty(),
            "{spark_type}: spark completed rs's plan"
        );
        assert_eq!(
            replaced_clustering_groups(path, &instant),
            planned,
            "{spark_type}: spark replaced the groups rs planned"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "{spark_type}: spark read after it ran rs's plan"
        );
        assert_eq!(
            rs_read(path).await,
            expected,
            "{spark_type}: rs read after spark ran its plan"
        );

        open()
            .await
            .append([batch(&[row("e", Some("sf"), 1, 50)])])
            .await
            .unwrap();
        expected.push(row("e", Some("sf"), 1, 50));
        expected.sort();
        run_spark(
            &env,
            "spark_service.py",
            &[
                "--path",
                &path_str,
                "--service",
                "cluster-schedule",
                "--partitions",
                "part=sf",
            ],
        );
        let pending = pending_clusterings(path);
        assert_eq!(
            pending.len(),
            1,
            "{spark_type}: spark scheduled one: {pending:?}"
        );
        let instant = pending[0].clone();
        let planned = planned_clustering_groups(path, &instant);
        assert!(
            planned.len() >= 2 && planned.iter().all(|(partition, _)| partition == "part=sf"),
            "{spark_type}: {planned:?}"
        );
        let heartbeats = || -> BTreeSet<String> {
            std::fs::read_dir(path.join(".hoodie/.heartbeat"))
                .map(|entries| {
                    entries
                        .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
                        .collect()
                })
                .unwrap_or_default()
        };
        let (timeline_before, heartbeats_before) = (timeline_names(path), heartbeats());
        let error = open()
            .await
            .upsert([batch(&[row("e", Some("sf"), 2, 51)])])
            .await
            .unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("pending clustering") && message.contains(&instant),
            "{spark_type}: {error}"
        );
        assert_eq!(
            timeline_names(path).into_iter().collect::<BTreeSet<_>>(),
            timeline_before.into_iter().collect::<BTreeSet<_>>(),
            "{spark_type}: the refused upsert leaves no pending commit"
        );
        assert_eq!(
            heartbeats(),
            heartbeats_before,
            "{spark_type}: the refused upsert leaves no heartbeat"
        );
        let result = open().await.run_clustering(&instant).await.unwrap();
        assert_eq!(result.requested_time.as_deref(), Some(instant.as_str()));
        assert!(pending_clusterings(path).is_empty(), "{spark_type}");
        assert_eq!(
            replaced_clustering_groups(path, &instant),
            planned,
            "{spark_type}: rs replaced the groups spark planned"
        );
        assert_eq!(
            rs_read(path).await,
            expected,
            "{spark_type}: rs read after it ran spark's plan"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "{spark_type}: spark read after rs ran its plan"
        );

        // Spark must not compact the metadata table inline: with the 1.2.1
        // Hudi bundle specifically, the write that does fails, on a Spark-only
        // table too.
        spark_write_with(
            &env,
            path,
            "upsert",
            spark_type,
            true,
            &[row("b", Some("nyc"), 2, 21), row("f", Some("sf"), 1, 60)],
            &[
                "--write-option",
                "hoodie.metadata.compact.max.delta.commits=1000",
            ],
        );
        open()
            .await
            .upsert([batch(&[
                row("c", Some("sf"), 2, 31),
                row("e", Some("sf"), 2, 51),
            ])])
            .await
            .unwrap();
        let expected = vec![
            row("a", Some("sf"), 2, 11),
            row("b", Some("nyc"), 2, 21),
            row("c", Some("sf"), 2, 31),
            row("d", Some("nyc"), 1, 40),
            row("e", Some("sf"), 2, 51),
            row("f", Some("sf"), 1, 60),
        ];
        assert_eq!(
            spark_read(&env, path),
            expected,
            "{spark_type}: spark read after both engines wrote"
        );
        assert_eq!(
            rs_read(path).await,
            expected,
            "{spark_type}: rs read after both engines wrote"
        );
    }
}

/// Completed compactions on the metadata table's timeline.
/// Whether `{instant}_*.clean` is on the active timeline.
fn is_completed_clean(path: &Path, instant: &str) -> bool {
    timeline_names(path)
        .iter()
        .any(|name| name.starts_with(&format!("{instant}_")) && name.ends_with(".clean"))
}

/// Cleans across engines: Spark reads and writes after an rs clean, Spark
/// runs a clean rs scheduled, and rs cleans after Spark's clean.
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_p_cleans_across_engines() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let dir = tempdir().unwrap();
    let path = dir.path();
    rs_create(path, TableTypeValue::CopyOnWrite, true).await;
    let retain = [("hoodie.clean.commits.retained", "1")];
    let open = || async {
        Table::new_with_options(path.to_str().unwrap(), retain)
            .await
            .unwrap()
    };
    for ts in 1..=3 {
        open()
            .await
            .upsert([batch(&[row("a", Some("sf"), ts, 10 + ts)])])
            .await
            .unwrap();
    }
    let result = open().await.clean().await.unwrap();
    assert!(result.num_files_deleted > 0, "{result:?}");
    let instant = result.requested_time.clone().unwrap();
    assert!(is_completed_clean(path, &instant));
    let expected = vec![row("a", Some("sf"), 3, 13)];
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after rs clean"
    );
    assert_eq!(rs_read(path).await, expected, "rs read after rs clean");

    // Spark must not compact the metadata table inline: with the 1.2.1 bundle
    // the write that does fails (`ArrayIndexOutOfBoundsException` in
    // `HoodieMetadataPayload`), on a Spark-only table too.
    let retain_option = [
        "--write-option",
        "hoodie.clean.commits.retained=1",
        "--write-option",
        "hoodie.metadata.compact.max.delta.commits=1000",
    ];
    for ts in 4..=5 {
        spark_write_with(
            &env,
            path,
            "upsert",
            "cow",
            true,
            &[row("a", Some("sf"), ts, 10 + ts)],
            &[
                retain_option.as_slice(),
                &["--write-option", "hoodie.clean.automatic=false"],
            ]
            .concat(),
        );
    }
    let expected = vec![row("a", Some("sf"), 5, 15)];
    assert_eq!(rs_read(path).await, expected, "rs read after spark upserts");

    let scheduled = open()
        .await
        .schedule_clean()
        .await
        .unwrap()
        .expect("rs plans a clean of spark's old file versions");
    run_spark(
        &env,
        "spark_service.py",
        &[
            "--path",
            &path.to_string_lossy(),
            "--service",
            "clean-pending",
        ],
    );
    assert!(
        is_completed_clean(path, &scheduled),
        "spark ran rs's clean plan"
    );
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after it ran rs's plan"
    );
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after spark ran its plan"
    );

    spark_write_with(
        &env,
        path,
        "upsert",
        "cow",
        true,
        &[row("b", Some("nyc"), 1, 20)],
        &retain_option,
    );
    spark_service(&env, path, "clean");
    open()
        .await
        .upsert([batch(&[row("a", Some("sf"), 6, 16)])])
        .await
        .unwrap();
    open().await.clean().await.unwrap();
    let expected = vec![row("a", Some("sf"), 6, 16), row("b", Some("nyc"), 1, 20)];
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after both engines cleaned"
    );
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after both engines cleaned"
    );
}

fn metadata_compactions(path: &Path) -> usize {
    std::fs::read_dir(path.join(".hoodie/metadata/.hoodie/timeline"))
        .unwrap()
        .filter(|entry| {
            let name = entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .to_string();
            name.contains('_') && name.ends_with(".commit")
        })
        .count()
}

#[path = "common/variant_write.rs"]
mod variant_write;

#[tokio::test]
#[ignore = "requires Spark 4.1+ and a matching Hudi bundle"]
async fn rs_writes_spark_reads_variant() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let temp = tempdir().unwrap();
    variant_write::write_table(temp.path(), TableTypeValue::CopyOnWrite, false).await;
    run_spark(
        &env,
        "spark_read_variant.py",
        &[temp.path().to_str().unwrap()],
    );
}

// ---------------------------------------------------------------------------
// Scenario L: rs archives on a table that Spark compacts the metadata table
// of, then Spark archives the metadata timeline.
// ---------------------------------------------------------------------------
#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_l_rs_archival_keeps_commits_the_metadata_table_needs() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let dir = tempdir().unwrap();
    let path = dir.path().join("t");
    let archival = [
        "hoodie.clean.commits.retained=1",
        "hoodie.keep.min.commits=2",
        "hoodie.keep.max.commits=3",
    ];
    let mut spark_options = Vec::new();
    for option in archival {
        spark_options.extend(["--write-option", option]);
    }
    let compact_metadata = [
        spark_options.as_slice(),
        &[
            "--write-option",
            "hoodie.metadata.compact.max.delta.commits=1",
        ],
    ]
    .concat();

    // Spark compacts the metadata table inside its second commit, so the
    // compacted base files do not hold that commit's file.
    let mut expected = vec![row("a", Some("sf"), 1, 10), row("b", Some("nyc"), 1, 20)];
    for written in &expected {
        let written = std::slice::from_ref(written);
        spark_write_with(
            &env,
            &path,
            "upsert",
            "cow",
            true,
            written,
            &compact_metadata,
        );
    }
    let requested = latest_completed_instant(&path);
    let completed = completion_time(&path.join(".hoodie/timeline"), &requested).unwrap();
    let metadata_timeline = path.join(".hoodie/metadata/.hoodie/timeline");
    let compacted = std::fs::read_dir(&metadata_timeline)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".commit"))
        .map(|name| name.split_once('_').unwrap().0.to_string())
        .max()
        .unwrap();
    assert!(
        requested < compacted && compacted < completed,
        "commit {requested}_{completed}, metadata compaction {compacted}"
    );

    for i in 0..5 {
        let mut table = Table::new_with_options(path.to_str().unwrap(), archival.map(split_option))
            .await
            .unwrap();
        let written = row(&format!("r{i}"), Some(&format!("p{i}")), 1, i);
        table
            .upsert([batch(std::slice::from_ref(&written))])
            .await
            .unwrap();
        expected.push(written);
    }
    assert!(
        completion_time(&path.join(".hoodie/timeline"), &requested).is_some(),
        "rs archived the commit"
    );
    let last = row("z", Some("z"), 1, 90);
    spark_write_with(
        &env,
        &path,
        "upsert",
        "cow",
        true,
        std::slice::from_ref(&last),
        &spark_options,
    );
    expected.push(last);
    expected.sort();

    assert_eq!(spark_read(&env, &path), expected, "spark read");
    assert_eq!(rs_read(&path).await, expected, "rs read");
}

fn split_option(option: &str) -> (&str, &str) {
    option.split_once('=').unwrap()
}

/// The completion time of the instant requested at `requested`, while it is on
/// the active timeline.
fn completion_time(timeline: &Path, requested: &str) -> Option<String> {
    std::fs::read_dir(timeline).unwrap().find_map(|entry| {
        let name = entry.unwrap().file_name().into_string().unwrap();
        let (time, _) = name
            .strip_prefix(requested)?
            .strip_prefix('_')?
            .split_once('.')?;
        Some(time.to_string())
    })
}

// ---------------------------------------------------------------------------
// Scenario N: savepoints across engines. N2: rs lists a Spark savepoint and
// its archival stops at it.
// ---------------------------------------------------------------------------

fn spark_savepoint(env: &SparkEnv, path: &Path, op: &str, args: &[&str]) {
    let path = path.to_string_lossy().to_string();
    let mut all = vec!["--path", path.as_str(), "--op", op];
    all.extend_from_slice(args);
    run_spark(env, "spark_savepoint.py", &all);
}

fn timeline_names(path: &Path) -> Vec<String> {
    std::fs::read_dir(path.join(".hoodie/timeline"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
        .collect()
}

fn is_active_commit(path: &Path, instant: &str) -> bool {
    timeline_names(path).iter().any(|name| {
        name.starts_with(&format!("{instant}_"))
            && (name.ends_with(".commit") || name.ends_with(".deltacommit"))
    })
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_n2_spark_savepoint_rs_honours() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    let dir = tempdir().unwrap();
    let path = dir.path();
    let upsert = |fare| {
        let rows = [row("a", Some("sf"), 1, fare)];
        spark_write(&env, path, "upsert", "cow", true, &rows);
        latest_completed_instant(path)
    };
    let before = upsert(9);
    let instant = upsert(10);
    spark_savepoint(
        &env,
        path,
        "create",
        &[
            "--instant",
            instant.as_str(),
            "--user",
            "spark_user",
            "--comments",
            "tag=from_spark",
        ],
    );

    let mut table = Table::new_with_options(
        path.to_str().unwrap(),
        [
            ("hoodie.keep.min.commits", "2"),
            ("hoodie.keep.max.commits", "3"),
            // Archival waits for the metadata table to compact.
            (MDT_COMPACT_EVERY, "2"),
        ],
    )
    .await
    .unwrap();
    let listed = table.savepoints().await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].requested_time, instant);
    assert_eq!(listed[0].user, "spark_user");
    assert_eq!(listed[0].comments, "tag=from_spark");
    assert!(listed[0].completion_time.is_some());

    let mut expected = vec![row("a", Some("sf"), 1, 10)];
    for i in 0..5 {
        let key = format!("k{i}");
        table
            .append([batch(&[row(&key, Some("nyc"), 1, i)])])
            .await
            .unwrap();
        expected.push(row(&key, Some("nyc"), 1, i));
    }
    expected.sort();
    assert!(!is_active_commit(path, &before), "rs archival ran");
    assert!(
        is_active_commit(path, &instant),
        "rs archival stopped at the spark savepoint"
    );
    assert_eq!(rs_read(path).await, expected);
    assert_eq!(spark_read(&env, path), expected);
}

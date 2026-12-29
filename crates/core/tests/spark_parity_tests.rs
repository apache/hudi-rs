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

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::index::HoodieKey;
use hudi_core::metadata::compaction::{CompactionOperation, CompactionPlan};
use hudi_core::table::{QueryType, ReadOptions, SavepointOptions, Table};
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

async fn rs_create_version(path: &Path, table_type: TableTypeValue, version: isize) -> Table {
    Table::create(path.to_str().unwrap())
        .with_table_name("parity")
        .with_table_version(version)
        .with_table_type(table_type)
        .with_record_key_fields(["id"])
        .with_ordering_fields(["ts"])
        .with_partition_fields(["part"])
        .create()
        .await
        .unwrap()
}

fn table_version(path: &Path) -> String {
    table_property(path, "hoodie.table.version")
}

fn table_property(path: &Path, key: &str) -> String {
    let properties = std::fs::read_to_string(path.join(".hoodie/hoodie.properties")).unwrap();
    let mut entries = properties.lines().filter_map(|line| line.split_once('='));
    let (_, value) = entries.find(|(name, _)| *name == key).unwrap();
    value.to_string()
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
            assert_eq!(table.compact().await.unwrap().num_file_groups, 1);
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
// Spark; a compaction plan rs left pending is readable by Spark and rolled
// back by the next rs compaction.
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
        Table::new_with_options(path.to_str().unwrap(), [(MDT_COMPACT_EVERY, "2")])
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
    // it back before compacting.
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
        extra_metadata: Some(std::collections::HashMap::from([(
            CompactionPlan::COMPACTOR_KEY.to_string(),
            CompactionPlan::HUDI_RS_COMPACTOR.to_string(),
        )])),
        version: Some(CompactionPlan::LATEST_VERSION),
        strategy: None,
        preserve_hoodie_metadata: Some(true),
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
        names.iter().all(|name| !name.starts_with(&pending)),
        "{names:?}"
    );
    assert!(
        names.iter().any(|name| name.ends_with(".rollback")),
        "{names:?}"
    );
    assert_eq!(
        spark_read(&env, path),
        expected,
        "spark read after rs rolled back and compacted"
    );
    assert_eq!(
        rs_read(path).await,
        expected,
        "rs read after rs rolled back and compacted"
    );
}

const MDT_COMPACT_EVERY: &str = "hoodie.metadata.compact.max.delta.commits";

/// Completed compactions on the metadata table's timeline.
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
// Scenario N: savepoints across engines. N1: Spark lists an rs savepoint, its
// cleaner keeps what the savepoint pins, and Spark restores the table to it.
// N2: rs lists a Spark savepoint and its archival stops at it, and Spark sees
// an rs delete. N3: Spark's restore also takes the metadata table rs wrote back
// to the savepoint, and both engines read what rs writes next. Each runs on table
// versions 8 and 9, and the table keeps its version. N4: Spark's restore upgrades
// a version 8 table to 9, as it does by default, and rs goes on with that table.
// N5: an rs savepoint of an older commit names the files Spark's names, and Spark
// keeps them and restores the table to it. N6: Spark's restore deletes and rebuilds a
// metadata table that rs compacted after the savepoint, and both engines go on.
// ---------------------------------------------------------------------------

fn spark_savepoint(env: &SparkEnv, path: &Path, op: &str, args: &[&str]) {
    let path = path.to_string_lossy().to_string();
    let mut all = vec!["--path", path.as_str(), "--op", op];
    all.extend_from_slice(args);
    run_spark(env, "spark_savepoint.py", &all);
}

fn spark_show_savepoints(env: &SparkEnv, path: &Path) -> Vec<String> {
    let out = path.with_extension("savepoints.json");
    let out_str = out.to_string_lossy().to_string();
    spark_savepoint(env, path, "show", &["--out", out_str.as_str()]);
    serde_json::from_str(&std::fs::read_to_string(&out).unwrap()).unwrap()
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

/// Every file `instant`'s savepoint pins, as `partition/file` paths.
fn savepointed_files(path: &Path, instant: &str) -> Vec<PathBuf> {
    let timeline = path.join(".hoodie/timeline");
    let name = timeline_names(path)
        .into_iter()
        .find(|n| n.starts_with(&format!("{instant}_")) && n.ends_with(".savepoint"))
        .expect("completed savepoint");
    let metadata = hudi_core::metadata::savepoint::SavepointMetadata::from_avro_bytes(
        &std::fs::read(timeline.join(name)).unwrap(),
    )
    .unwrap();
    metadata
        .partition_metadata
        .values()
        .flat_map(|p| {
            p.savepoint_data_file
                .iter()
                .map(|f| path.join(&p.partition_path).join(f))
        })
        .collect()
}

/// Cleaning and archival as tight as Java allows, and a compaction of a
/// merge-on-read table on every delta commit. The metadata table is off: Spark
/// 1.2.1 fails a write after such a clean on an rs-created table with or without
/// a savepoint (`HoodieMetadataPayload` column_stats
/// `ArrayIndexOutOfBoundsException`).
fn tight_table_services(type_name: &str) -> Vec<&'static str> {
    let mut services = vec![
        "--write-option",
        "hoodie.metadata.enable=false",
        "--write-option",
        "hoodie.clean.commits.retained=1",
        "--write-option",
        "hoodie.keep.min.commits=2",
        "--write-option",
        "hoodie.keep.max.commits=3",
    ];
    if type_name == "mor" {
        services.extend([
            "--write-option",
            "hoodie.compact.inline=true",
            "--write-option",
            "hoodie.compact.inline.max.delta.commits=1",
        ]);
    }
    services
}

fn copy_table(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_table(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

/// The files the savepoint of `instant` names, relative to the table.
fn savepointed_names(path: &Path, instant: &str) -> Vec<PathBuf> {
    let files = savepointed_files(path, instant).into_iter();
    let mut names: Vec<PathBuf> = files
        .map(|file| file.strip_prefix(path).unwrap().to_path_buf())
        .collect();
    names.sort();
    names
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_n1_rs_savepoint_spark_honours() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (version, table_type, type_name) in [
        (8, TableTypeValue::CopyOnWrite, "cow"),
        (8, TableTypeValue::MergeOnRead, "mor"),
        (9, TableTypeValue::CopyOnWrite, "cow"),
        (9, TableTypeValue::MergeOnRead, "mor"),
    ] {
        let write_version = format!("hoodie.write.table.version={version}");
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create_version(path, table_type, version).await;
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("nyc"), 1, 20),
            ])])
            .await
            .unwrap();
        let before_savepoint = latest_completed_instant(path);
        table
            .upsert([batch(&[row("a", Some("sf"), 2, 11)])])
            .await
            .unwrap();
        let savepoint = table
            .create_savepoint(SavepointOptions::default())
            .await
            .unwrap();
        let at_savepoint = rs_read(path).await;
        let instant = savepoint.requested_time;
        assert_eq!(
            spark_show_savepoints(&env, path),
            vec![instant.clone()],
            "[{type_name} v{version}] spark lists the rs savepoint"
        );

        // Spark writes on with its table services as tight as Java allows.
        let mut services = vec!["--write-option", write_version.as_str()];
        services.extend(tight_table_services(type_name));
        for ts in 3..7 {
            spark_write_with(
                &env,
                path,
                "upsert",
                type_name,
                true,
                &[
                    row("a", Some("sf"), ts, 100 + ts),
                    row("b", Some("nyc"), ts, 200 + ts),
                ],
                &services,
            );
        }
        assert!(
            timeline_names(path).iter().any(|n| n.ends_with(".clean")),
            "[{type_name} v{version}] spark cleaned"
        );
        assert!(
            !is_active_commit(path, &before_savepoint),
            "[{type_name} v{version}] spark archived the commit before the savepoint"
        );
        for file in savepointed_files(path, &instant) {
            assert!(
                file.is_file(),
                "[{type_name} v{version}] spark clean kept {file:?}"
            );
        }
        assert!(
            is_active_commit(path, &instant),
            "[{type_name} v{version}] spark archival stopped at the rs savepoint"
        );
        assert_eq!(
            rs_read(path).await,
            vec![row("a", Some("sf"), 6, 106), row("b", Some("nyc"), 6, 206)]
        );

        spark_savepoint(&env, path, "rollback", &["--instant", instant.as_str()]);
        assert_eq!(
            rs_read(path).await,
            at_savepoint,
            "[{type_name} v{version}] rs reads the table spark restored to the rs savepoint"
        );
        assert_eq!(
            spark_read(&env, path),
            at_savepoint,
            "[{type_name} v{version}] spark read"
        );

        spark_savepoint(&env, path, "delete", &["--instant", instant.as_str()]);
        assert!(
            !timeline_names(path)
                .iter()
                .any(|n| n.contains(".savepoint")),
            "[{type_name} v{version}] spark deleted the rs savepoint"
        );
        assert_eq!(table_version(path), version.to_string(), "[{type_name}]");
    }
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_n3_spark_restores_a_table_with_an_rs_metadata_table() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (version, table_type) in [
        (8, TableTypeValue::CopyOnWrite),
        (8, TableTypeValue::MergeOnRead),
        (9, TableTypeValue::CopyOnWrite),
        (9, TableTypeValue::MergeOnRead),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create_version(path, table_type.clone(), version).await;
        let upsert = |ts, fare| [batch(&[row("a", Some("sf"), ts, fare)])];
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("nyc"), 1, 20),
            ])])
            .await
            .unwrap();
        table.upsert(upsert(2, 11)).await.unwrap();
        let savepoint = table
            .create_savepoint(SavepointOptions::default())
            .await
            .unwrap();
        let at_savepoint = rs_read(path).await;
        table.upsert(upsert(3, 12)).await.unwrap();
        table
            .append([batch(&[row("c", Some("sf"), 4, 30)])])
            .await
            .unwrap();

        let instant = savepoint.requested_time;
        spark_savepoint(&env, path, "rollback", &["--instant", instant.as_str()]);
        assert!(
            path.join(".hoodie/metadata").exists(),
            "[{table_type:?} v{version}] the restore kept the metadata table"
        );
        assert_eq!(
            rs_read(path).await,
            at_savepoint,
            "[{table_type:?} v{version}] rs read"
        );
        assert_eq!(
            spark_read(&env, path),
            at_savepoint,
            "[{table_type:?} v{version}] spark read"
        );

        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        table.upsert(upsert(5, 13)).await.unwrap();
        let expected = vec![row("a", Some("sf"), 5, 13), row("b", Some("nyc"), 1, 20)];
        assert_eq!(
            rs_read(path).await,
            expected,
            "[{table_type:?} v{version}] rs read"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "[{table_type:?} v{version}] spark read"
        );
        assert_eq!(table_version(path), version.to_string(), "[{table_type:?}]");
    }
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_n4_rs_goes_on_after_a_spark_restore_upgrades_the_table() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for table_type in [TableTypeValue::CopyOnWrite, TableTypeValue::MergeOnRead] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let metadata_table = path.join(".hoodie/metadata");
        let mut table = rs_create_version(path, table_type.clone(), 8).await;
        let upsert = |ts, fare| [batch(&[row("a", Some("sf"), ts, fare)])];
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("nyc"), 1, 20),
            ])])
            .await
            .unwrap();
        table.upsert(upsert(2, 11)).await.unwrap();
        let savepoint = table
            .create_savepoint(SavepointOptions::default())
            .await
            .unwrap();
        let at_savepoint = rs_read(path).await;
        table.upsert(upsert(3, 12)).await.unwrap();
        assert_eq!(table_version(path), "8", "[{table_type:?}]");
        assert_eq!(table_version(&metadata_table), "8", "[{table_type:?}]");

        let instant = savepoint.requested_time.clone();
        let restore = ["--instant", instant.as_str(), "--auto-upgrade"];
        spark_savepoint(&env, path, "rollback", &restore);
        assert_eq!(table_version(path), "9", "[{table_type:?}]");
        assert_eq!(table_version(&metadata_table), "9", "[{table_type:?}]");
        assert_eq!(
            table_property(&metadata_table, "hoodie.table.initial.version"),
            "8",
            "[{table_type:?}] spark upgraded the metadata table and did not rebuild it"
        );
        assert_eq!(
            rs_read(path).await,
            at_savepoint,
            "[{table_type:?}] rs read after the restore"
        );
        assert_eq!(
            spark_read(&env, path),
            at_savepoint,
            "[{table_type:?}] spark read after the restore"
        );

        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        assert_eq!(
            table.savepoints().await.unwrap(),
            [savepoint],
            "[{table_type:?}] rs lists its savepoint"
        );
        table.upsert(upsert(5, 13)).await.unwrap();
        table
            .append([batch(&[row("c", Some("sf"), 5, 30)])])
            .await
            .unwrap();
        let expected = vec![
            row("a", Some("sf"), 5, 13),
            row("b", Some("nyc"), 1, 20),
            row("c", Some("sf"), 5, 30),
        ];
        assert_eq!(rs_read(path).await, expected, "[{table_type:?}] rs read");
        assert_eq!(
            spark_read(&env, path),
            expected,
            "[{table_type:?}] spark read"
        );

        // The upgrade keeps the column stats at their version 8 layout, and Spark
        // prunes files by the stats rs adds to them.
        for (filter, matching) in [
            ("value = 13", &expected[..1]),
            ("value = 30", &expected[2..]),
        ] {
            assert_eq!(
                spark_read_where(&env, path, filter),
                matching,
                "[{table_type:?}] spark read where {filter}"
            );
        }

        let latest = table
            .create_savepoint(SavepointOptions::default())
            .await
            .unwrap();
        assert_eq!(latest.requested_time, latest_completed_instant(path));
        table.delete_savepoint(&instant).await.unwrap();
        assert_eq!(
            spark_show_savepoints(&env, path),
            vec![latest.requested_time],
            "[{table_type:?}] spark lists the savepoint rs created on version 9"
        );
    }
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_n5_rs_savepoint_of_an_older_commit_spark_honours() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (table_type, type_name) in [
        (TableTypeValue::CopyOnWrite, "cow"),
        (TableTypeValue::MergeOnRead, "mor"),
    ] {
        let dir = tempdir().unwrap();
        let path = &dir.path().join("rs");
        let mut table = rs_create(path, table_type, true).await;
        let upsert = |key, part, ts, fare| [batch(&[row(key, Some(part), ts, fare)])];
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("nyc"), 1, 20),
            ])])
            .await
            .unwrap();
        table.upsert(upsert("a", "sf", 2, 11)).await.unwrap();
        let older = latest_completed_instant(path);
        let at_older = rs_read(path).await;
        table.upsert(upsert("a", "sf", 3, 12)).await.unwrap();
        table.upsert(upsert("b", "nyc", 4, 21)).await.unwrap();

        let spark_path = &dir.path().join("spark");
        copy_table(path, spark_path);
        spark_savepoint(
            &env,
            spark_path,
            "create",
            &["--instant", older.as_str(), "--user", "spark_user"],
        );
        let options = SavepointOptions {
            instant_time: Some(older.clone()),
            ..Default::default()
        };
        let savepoint = table.create_savepoint(options).await.unwrap();
        assert_eq!(savepoint.requested_time, older, "[{type_name}]");
        let names = savepointed_names(path, &older);
        assert!(!names.is_empty(), "[{type_name}]");
        assert_eq!(
            names,
            savepointed_names(spark_path, &older),
            "[{type_name}] rs and spark name the same files"
        );
        assert_eq!(
            spark_show_savepoints(&env, path),
            vec![older.clone()],
            "[{type_name}] spark lists the rs savepoint"
        );

        for ts in 5..9 {
            spark_write_with(
                &env,
                path,
                "upsert",
                type_name,
                true,
                &[
                    row("a", Some("sf"), ts, 100 + ts),
                    row("b", Some("nyc"), ts, 200 + ts),
                ],
                &tight_table_services(type_name),
            );
        }
        assert!(
            timeline_names(path).iter().any(|n| n.ends_with(".clean")),
            "[{type_name}] spark cleaned"
        );
        for file in savepointed_files(path, &older) {
            assert!(file.is_file(), "[{type_name}] spark clean kept {file:?}");
        }
        spark_savepoint(&env, path, "rollback", &["--instant", older.as_str()]);
        assert_eq!(rs_read(path).await, at_older, "[{type_name}] rs read");
        assert_eq!(spark_read(&env, path), at_older, "[{type_name}] spark read");
    }
}

/// Requested times of the metadata table's completed compactions.
fn metadata_compaction_times(path: &Path) -> Vec<String> {
    let metadata_table = path.join(".hoodie/metadata");
    if !metadata_table.exists() {
        return Vec::new();
    }
    let names = timeline_names(&metadata_table).into_iter();
    names
        .filter(|name| name.ends_with(".commit"))
        .filter_map(|name| Some(name.split_once('_')?.0.to_string()))
        .collect()
}

fn has_record_index(path: &Path) -> bool {
    let partitions = table_property(path, "hoodie.table.metadata.partitions");
    partitions.split(',').any(|name| name == "record_index")
}

/// Completed delta commits of the metadata table, with their completion times.
fn metadata_delta_commits(path: &Path) -> Vec<String> {
    let names = timeline_names(&path.join(".hoodie/metadata")).into_iter();
    names
        .filter(|name| name.ends_with(".deltacommit"))
        .collect()
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_n6_spark_restore_rebuilds_a_compacted_metadata_table() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for (table_type, type_name, record_index) in [
        (TableTypeValue::CopyOnWrite, "cow", false),
        (TableTypeValue::CopyOnWrite, "cow", true),
        (TableTypeValue::MergeOnRead, "mor", false),
        (TableTypeValue::MergeOnRead, "mor", true),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let mut table = rs_create(path, table_type, true).await;
        let upsert = |ts, fare| [batch(&[row("a", Some("sf"), ts, fare)])];
        table
            .append([batch(&[
                row("a", Some("sf"), 1, 10),
                row("b", Some("nyc"), 1, 20),
            ])])
            .await
            .unwrap();
        table.upsert(upsert(2, 11)).await.unwrap();
        let savepoint = table
            .create_savepoint(SavepointOptions::default())
            .await
            .unwrap();
        let instant = savepoint.requested_time.clone();
        let at_savepoint = rs_read(path).await;
        assert!(
            metadata_compaction_times(path).is_empty(),
            "[{type_name} index={record_index}]"
        );

        let mut table = Table::new_with_options(path.to_str().unwrap(), [(MDT_COMPACT_EVERY, "2")])
            .await
            .unwrap();
        for ts in 3..6 {
            table.upsert(upsert(ts, 100 + ts)).await.unwrap();
        }
        let compactions = metadata_compaction_times(path);
        assert!(
            !compactions.is_empty() && compactions.iter().all(|time| *time >= instant),
            "[{type_name} index={record_index}] rs compacted the metadata table after {instant}: {compactions:?}"
        );

        // A metadata table that was only rolled back would keep the delta commits
        // rs created it with; a new one has its own.
        let before = metadata_delta_commits(path);
        let mut restore = vec!["--instant", instant.as_str()];
        if record_index {
            restore.push("--record-index");
        }
        assert!(has_record_index(path), "[{type_name} index={record_index}]");
        spark_savepoint(&env, path, "rollback", &restore);
        let after = metadata_delta_commits(path);
        assert!(
            !after.is_empty() && after.iter().all(|name| !before.contains(name)),
            "[{type_name} index={record_index}] spark rebuilt the metadata table: {before:?} {after:?}"
        );
        assert_eq!(
            has_record_index(path),
            record_index,
            "[{type_name} index={record_index}] the record index is kept only if the session enables it"
        );
        assert_eq!(
            rs_read(path).await,
            at_savepoint,
            "[{type_name} index={record_index}] rs read"
        );
        assert_eq!(
            spark_read(&env, path),
            at_savepoint,
            "[{type_name} index={record_index}] spark read"
        );

        let mut table = Table::new(path.to_str().unwrap()).await.unwrap();
        assert_eq!(table.savepoints().await.unwrap(), [savepoint]);
        let written = table
            .upsert([batch(&[
                row("a", Some("sf"), 6, 13),
                row("b", Some("nyc"), 6, 22),
                row("c", Some("sf"), 6, 30),
            ])])
            .await
            .unwrap();
        // A key the index lookup misses counts as an insert.
        assert_eq!(
            (written.num_updates, written.num_inserts),
            (2, 1),
            "[{type_name} index={record_index}]"
        );
        assert_eq!(
            has_record_index(path),
            record_index,
            "[{type_name} index={record_index}]"
        );
        let mut expected = vec![
            row("a", Some("sf"), 6, 13),
            row("b", Some("nyc"), 6, 22),
            row("c", Some("sf"), 6, 30),
        ];
        assert_eq!(
            rs_read(path).await,
            expected,
            "[{type_name} index={record_index}] rs read after an rs write"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "[{type_name} index={record_index}] spark read after an rs write"
        );

        let rows = [row("b", Some("nyc"), 7, 21)];
        spark_write(&env, path, "upsert", type_name, true, &rows);
        expected[1] = row("b", Some("nyc"), 7, 21);
        assert!(
            !has_record_index(path),
            "[{type_name} index={record_index}] a spark write without the setting drops the record index"
        );
        assert_eq!(
            rs_read(path).await,
            expected,
            "[{type_name} index={record_index}] rs read after a spark write"
        );
        assert_eq!(
            spark_read(&env, path),
            expected,
            "[{type_name} index={record_index}] spark read after a spark write"
        );
    }
}

#[tokio::test]
#[ignore = "Spark parity: run via `make parity` (needs SPARK_HOME)"]
async fn parity_n2_spark_savepoint_rs_honours() {
    if !enabled() {
        return;
    }
    let env = spark_env();
    for version in [8, 9] {
        let dir = tempdir().unwrap();
        let path = dir.path();
        let write_version = format!("hoodie.write.table.version={version}");
        let write_version = ["--write-option", write_version.as_str()];
        let upsert = |fare| {
            let rows = [row("a", Some("sf"), 1, fare)];
            spark_write_with(&env, path, "upsert", "cow", true, &rows, &write_version);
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
        assert_eq!(listed.len(), 1, "[v{version}]");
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
        assert!(
            !is_active_commit(path, &before),
            "[v{version}] rs archived nothing"
        );
        assert!(
            is_active_commit(path, &instant),
            "[v{version}] rs archived the savepointed commit"
        );
        assert_eq!(rs_read(path).await, expected, "[v{version}] rs read");
        assert_eq!(spark_read(&env, path), expected, "[v{version}] spark read");

        table.delete_savepoint(&instant).await.unwrap();
        assert!(spark_show_savepoints(&env, path).is_empty());
        assert_eq!(table_version(path), version.to_string());
    }
}

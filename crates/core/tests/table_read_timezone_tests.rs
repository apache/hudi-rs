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

//! A table without `hoodie.table.timeline.timezone` has local-time instants. The test has a
//! binary of its own because it fixes the process timezone through `TZ`.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Local, NaiveDateTime, SecondsFormat, TimeZone};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{QueryType, ReadOptions, Table};
use hudi_core::timeline::InstantRange;
use hudi_core::timeline::instant::Instant;
use tempfile::tempdir;

fn batch(id: &str, value: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![id])),
            Arc::new(Int64Array::from(vec![value])),
        ],
    )
    .unwrap()
}

fn rows(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let mut rows: Vec<(String, i64)> = batches
        .iter()
        .flat_map(|batch| {
            let ids = batch.column_by_name("id").unwrap();
            let ids = ids.as_any().downcast_ref::<StringArray>().unwrap();
            let values = batch.column_by_name("value").unwrap();
            let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
            (0..batch.num_rows())
                .map(|i| (ids.value(i).to_string(), values.value(i)))
                .collect::<Vec<_>>()
        })
        .collect();
    rows.sort();
    rows
}

/// Drops `hoodie.table.timeline.timezone` from the table's properties, as Spark leaves it.
fn unset_timezone(dir: &std::path::Path) {
    let properties = dir.join(".hoodie/hoodie.properties");
    let text = std::fs::read_to_string(&properties).unwrap();
    assert!(text.contains("hoodie.table.timeline.timezone=LOCAL"));
    let text: String = text
        .lines()
        .filter(|line| !line.starts_with("hoodie.table.timeline.timezone="))
        .map(|line| format!("{line}\n"))
        .collect();
    std::fs::write(&properties, text).unwrap();
}

/// `instant`, a local wall-clock time, as an RFC 3339 instant in UTC.
fn local_rfc3339(instant: &str) -> String {
    let naive = NaiveDateTime::parse_from_str(instant, "%Y%m%d%H%M%S%3f").unwrap();
    Local
        .from_local_datetime(&naive)
        .unwrap()
        .to_utc()
        .to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Writes a row, then a second version of it, and reads the table as of the first write
/// with a datetime bound: only the first version may come back.
async fn assert_as_of_reads_local(table_type: TableTypeValue) {
    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap();
    let mut table = Table::create(path)
        .with_table_name("trips")
        .with_table_type(table_type.clone())
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    let first = table.upsert([batch("a", 1)]).await.unwrap();
    table.upsert([batch("a", 2)]).await.unwrap();
    unset_timezone(dir.path());

    let table = Table::new(path).await.unwrap();
    let completion = first.completion_time.unwrap();
    let as_of = local_rfc3339(&completion);
    let batches = table
        .read(&ReadOptions::new().with_as_of_timestamp(&as_of))
        .await
        .unwrap();
    assert_eq!(
        rows(&batches),
        vec![("a".to_string(), 1)],
        "{table_type:?} as of {as_of} ({completion} local)"
    );

    // An incremental read up to the first commit: the readers bound log blocks in the table's
    // zone too.
    let batches = table
        .read(
            &ReadOptions::new()
                .with_query_type(QueryType::Incremental)
                .with_start_timestamp("19700101000000000")
                .with_end_timestamp(&completion),
        )
        .await
        .unwrap();
    assert_eq!(
        rows(&batches),
        vec![("a".to_string(), 1)],
        "{table_type:?} incremental through {completion}"
    );
    assert_eq!(table.timezone(), "local");
}

// Windows ignores `TZ`, so local time cannot be fixed there.
#[cfg(not(windows))]
#[tokio::test]
async fn test_unset_timezone_reads_instants_as_local_time() {
    // SAFETY: the only test in this binary, so nothing reads the environment concurrently.
    // US Pacific time as a POSIX rule, which needs no tzdata: UTC-8 in December, so a bound
    // read in the wrong zone lands hours away, with the 2026 daylight saving transitions.
    unsafe { std::env::set_var("TZ", "PST8PDT,M3.2.0,M11.1.0") };
    assert_eq!(
        Local
            .with_ymd_and_hms(2026, 12, 1, 0, 0, 0)
            .unwrap()
            .offset()
            .local_minus_utc(),
        -8 * 3600
    );

    // Copy-on-write resolves the bound to a file slice; merge-on-read also filters log blocks.
    assert_as_of_reads_local(TableTypeValue::CopyOnWrite).await;
    assert_as_of_reads_local(TableTypeValue::MergeOnRead).await;

    // Wall-clock times that a clock change skips or repeats still name one moment, as in
    // Java: a skipped time is read with the offset before the gap, a repeated one as the
    // earlier of its two moments. Failing to parse them would drop their commits.
    for (instant, utc) in [
        ("20260308023000000", "2026-03-08T10:30:00Z"),
        ("20261101013000000", "2026-11-01T08:30:00Z"),
    ] {
        let parsed = Instant::parse_datetime(instant, "local").unwrap();
        let expected: DateTime<chrono::Utc> = utc.parse().unwrap();
        assert_eq!(parsed, expected, "{instant}");
    }

    // A skipped 02:50 maps past 03:05, the moment after the gap, but its commit still sorts
    // first: instants order by their time strings, as in Java.
    let commit = |name: &str| Instant::try_from_file_name_and_timezone(name, "local").unwrap();
    let mut commits = [
        commit("20260308030500000.commit"),
        commit("20260308025000000.commit"),
        commit("20260308015900000.commit"),
    ];
    assert!(commits[1].epoch_millis > commits[0].epoch_millis);
    commits.sort();
    let order: Vec<&str> = commits.iter().map(|c| c.requested_time.as_str()).collect();
    assert_eq!(
        order,
        [
            "20260308015900000",
            "20260308025000000",
            "20260308030500000"
        ]
    );

    // The range that decides which log blocks a read takes keeps a block from the skipped
    // hour inside a read that ends at 03:05, as its commit is.
    let range = InstantRange::up_to("20260308030500000", "local");
    assert!(range.is_in_range("20260308025000000", "local").unwrap());
    assert!(!range.is_in_range("20260308031000000", "local").unwrap());
}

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

//! Writes in the hour repeated when clocks go back, on tables whose timeline time zone is local,
//! set or not. A binary of its own: it sets `TZ`.
#![cfg(not(windows))]

use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{Datelike, Duration, Local, LocalResult, TimeZone, Timelike, Utc};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{ReadOptions, Table};
use hudi_core::timeline::instant::Instant;

fn batch(ids: &[&str], value: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(ids.to_vec())),
            Arc::new(Int64Array::from(vec![value; ids.len()])),
        ],
    )
    .unwrap()
}

/// chrono rereads `TZ` once its per-thread cache is a second old.
async fn set_tz(tz: &str) {
    // SAFETY: the only test in this binary, on a single-threaded runtime.
    unsafe { std::env::set_var("TZ", tz) };
    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
}

/// A UTC-7 summer time that ends, back to UTC-8, 30 minutes from now, so the current local
/// time is inside the repeated hour.
///
/// `None` when the rule cannot be written that way: `J` days cannot name February 29, and an end
/// early on January 1 leaves the current time before the summer time that starts the year.
fn overlap_tz() -> Option<String> {
    let end = Utc::now().naive_utc() - Duration::hours(7) + Duration::minutes(30);
    let leap = end.date().leap_year();
    if (leap && end.ordinal() == 60) || (end.ordinal() == 1 && end.hour() < 2) {
        return None;
    }
    let day = end.ordinal() - u32::from(leap && end.ordinal() > 60);
    Some(format!(
        "<-08>8<-07>,J1/0,J{day}/{}",
        end.format("%H:%M:%S")
    ))
}

const PATHS: [(&str, TableTypeValue); 4] = [
    ("cow_upsert", TableTypeValue::CopyOnWrite),
    ("insert_overwrite", TableTypeValue::CopyOnWrite),
    ("mor_upsert", TableTypeValue::MergeOnRead),
    ("mor_delete", TableTypeValue::MergeOnRead),
];

#[tokio::test]
async fn test_writes_in_the_repeated_local_hour() {
    // Seed every table two hours earlier in local time, outside the repeated hour.
    set_tz("<-09>9").await;
    let mut cases = Vec::new();
    for zone in ["unset", "LOCAL"] {
        for index in [false, true] {
            for (path, table_type) in PATHS {
                let dir = tempfile::tempdir().unwrap();
                let base = dir.path().to_str().unwrap().to_string();
                let mut table = Table::create(&base)
                    .with_table_name("trips")
                    .with_table_type(table_type)
                    .with_record_key_fields(["id"])
                    .with_record_index_enabled(index)
                    .create()
                    .await
                    .unwrap();
                table.append([batch(&["a", "b"], 1)]).await.unwrap();
                if zone == "unset" {
                    // As Spark leaves it: the property is not written.
                    let file = dir.path().join(".hoodie/hoodie.properties");
                    let text = std::fs::read_to_string(&file).unwrap();
                    let kept: Vec<_> = text
                        .lines()
                        .filter(|l| !l.starts_with("hoodie.table.timeline.timezone"))
                        .collect();
                    assert!(kept.len() < text.lines().count());
                    std::fs::write(&file, kept.join("\n") + "\n").unwrap();
                }
                cases.push((zone, index, path, dir, base));
            }
        }
    }

    let Some(tz) = overlap_tz() else {
        eprintln!("skipped: no repeated hour can be simulated at this time of year");
        return;
    };
    set_tz(&tz).await;
    let now = Local::now().naive_local();
    let ambiguous = matches!(Local.from_local_datetime(&now), LocalResult::Ambiguous(..));
    assert!(ambiguous, "{now} is not in the repeated hour");

    let mut broken = Vec::new();
    for (zone, index, path, _dir, base) in &cases {
        let mut table = Table::new(base).await.unwrap();
        let write = match *path {
            "cow_upsert" | "mor_upsert" => table.upsert([batch(&["a", "c"], 2)]).await,
            "insert_overwrite" => table.overwrite([batch(&["d"], 3)]).await,
            _ => table.delete("id = 'a'").await,
        };
        let expected = match *path {
            "cow_upsert" | "mor_upsert" => 3,
            _ => 1,
        };
        let outcome = match write {
            Err(error) => format!("WRITE FAILED: {error}"),
            Ok(_) => match Table::new(base).await {
                Err(error) => format!("written, REOPEN FAILED: {error}"),
                Ok(table) => match table.read(&ReadOptions::new()).await {
                    Err(error) => format!("written, READ FAILED: {error}"),
                    Ok(b) => {
                        let rows: usize = b.iter().map(RecordBatch::num_rows).sum();
                        if rows == expected {
                            format!("ok, {rows} rows")
                        } else {
                            format!("written, READ RETURNED {rows} rows, expected {expected}")
                        }
                    }
                },
            },
        };
        if !outcome.starts_with("ok") {
            broken.push(format!(
                "zone={zone} record_index={index} {path}: {outcome}"
            ));
        }
    }
    assert!(broken.is_empty(), "{broken:#?}");

    // The second pass of the repeated hour: local time goes back. A fixed offset a few
    // seconds ahead of the next one stands in for the change, so the next write's local
    // time sorts below the commits just written. Instants order by their time strings, so
    // its instant must still sort after them, or reads miss it. Both offsets are east of
    // the summer time the writes above used, so only these 5 seconds have to pass.
    set_tz("<-065955>6:59:55").await;
    let dir = tempfile::tempdir().unwrap();
    let base = dir.path().to_str().unwrap();
    let mut table = Table::create(base)
        .with_table_name("trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table.append([batch(&["a"], 1)]).await.unwrap();
    let before = table.upsert([batch(&["a"], 2)]).await.unwrap();
    set_tz("<-07>7").await;
    // Bounded, so a mint that waits for the clock in the wrong zone fails rather than hangs.
    let after = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        table.upsert([batch(&["a"], 3)]),
    )
    .await
    .expect("the write after the clock went back waited more than a minute")
    .unwrap();
    let (before, after) = (
        before.completion_time.unwrap(),
        after.requested_time.unwrap(),
    );
    assert!(after > before, "{after} must sort after {before}");
    let batches = Table::new(base)
        .await
        .unwrap()
        .read(&ReadOptions::new())
        .await
        .unwrap();
    let values: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            let column = b.column_by_name("value").unwrap();
            let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
            column.values().to_vec()
        })
        .collect();
    assert_eq!(values, [3]);

    // A clock never shows a skipped hour, so only its parse is checked; a commit minted
    // by a writer in another zone can still carry one.
    set_tz("PST8PDT,M3.2.0,M11.1.0").await;
    for instant in ["20261101013000000", "20260308023000000"] {
        assert!(
            Instant::parse_datetime(instant, "LOCAL").is_ok(),
            "{instant}: {:?}",
            Instant::parse_datetime(instant, "LOCAL")
        );
    }
}

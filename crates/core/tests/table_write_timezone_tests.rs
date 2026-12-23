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

//! Instant times follow each table's `hoodie.table.timeline.timezone`. The test has a binary of
//! its own because it fixes the process timezone through `TZ`, which every local-time instant
//! minted in the process reads.

use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{Local, NaiveDateTime, Utc};
use hudi_core::table::Table;
use tempfile::tempdir;

fn batch(id: String) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("value", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec![id])),
            Arc::new(Int64Array::from(vec![1])),
        ],
    )
    .unwrap()
}

/// Minutes between `instant` and `now`, the current time read in the zone the instant must use.
fn minutes_from(instant: &str, now: NaiveDateTime) -> i64 {
    let time = NaiveDateTime::parse_from_str(instant, "%Y%m%d%H%M%S%3f").unwrap();
    (time - now).num_minutes().abs()
}

// Windows ignores `TZ`, so local time cannot be fixed there.
#[cfg(not(windows))]
#[tokio::test]
async fn test_tables_written_together_mint_instants_in_their_own_timezones() {
    // SAFETY: the only test in this binary, so nothing reads the environment concurrently.
    // UTC-5 as a POSIX rule, which needs no tzdata, puts local and UTC instants five hours apart.
    unsafe { std::env::set_var("TZ", "<-05>5") };
    assert_eq!(Local::now().offset().local_minus_utc(), -5 * 3600);
    let (utc_dir, local_dir) = (tempdir().unwrap(), tempdir().unwrap());
    let mut utc = Table::create(utc_dir.path().to_str().unwrap())
        .with_table_name("utc_trips")
        .with_record_key_fields(["id"])
        .with_option("hoodie.table.timeline.timezone", "utc")
        .create()
        .await
        .unwrap();
    let mut local = Table::create(local_dir.path().to_str().unwrap())
        .with_table_name("local_trips")
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();

    let dirs = [("utc", utc_dir.path()), ("local", local_dir.path())];
    for round in 0..3 {
        let (utc_write, local_write) = tokio::join!(
            utc.append([batch(format!("u{round}"))]),
            local.append([batch(format!("l{round}"))]),
        );
        for (zone, write, now) in [
            ("utc", utc_write.unwrap(), Utc::now().naive_utc()),
            ("local", local_write.unwrap(), Local::now().naive_local()),
        ] {
            for instant in [write.requested_time, write.completion_time] {
                let instant = instant.unwrap();
                assert!(
                    minutes_from(&instant, now) < 60,
                    "round {round}: the {zone} table minted {instant}, {zone} time is {now}"
                );
            }
        }
    }

    // The metadata table's delta commits complete in the data table's zone too.
    for (zone, dir) in dirs {
        let now = if zone == "utc" {
            Utc::now().naive_utc()
        } else {
            Local::now().naive_local()
        };
        let timeline = dir.join(".hoodie/metadata/.hoodie/timeline");
        let completions: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter_map(|name| {
                let (instants, action) = name.split_once('.')?;
                let (requested, completion) = instants.split_once('_')?;
                // Skip the bootstrap delta commits, whose instants are fixed sentinels.
                (action == "deltacommit" && !requested.starts_with("0000"))
                    .then(|| completion.to_string())
            })
            .collect();
        assert!(!completions.is_empty(), "{zone}: no metadata delta commits");
        for completion in completions {
            assert!(
                minutes_from(&completion, now) < 60,
                "the {zone} table's metadata table completed at {completion}, {zone} time is {now}"
            );
        }
    }
}

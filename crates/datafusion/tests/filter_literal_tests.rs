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

//! Filters whose literals Hudi's text-based filters cannot express.

use std::sync::Arc;

use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch, TimestampMicrosecondArray};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use datafusion::prelude::SessionContext;
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::Table;
use hudi_datafusion::HudiDataSource;

/// 2024-01-01T00:00:00 in microseconds.
const START_2024: i64 = 1_704_067_200_000_000;

fn batch(rows: &[(i64, &[u8], i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("b", DataType::Binary, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
        Arc::new(BinaryArray::from_iter_values(rows.iter().map(|r| r.1))),
        Arc::new(TimestampMicrosecondArray::from_iter_values(
            rows.iter().map(|r| r.2),
        )),
    ];
    RecordBatch::try_new(schema, columns).unwrap()
}

async fn ids(ctx: &SessionContext, predicate: &str) -> Vec<i64> {
    let sql = format!("SELECT id FROM t WHERE {predicate} ORDER BY id");
    let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
            ids.unwrap().values().to_vec()
        })
        .collect()
}

#[tokio::test]
async fn binary_and_timestamp_filters_on_merge_on_read_table() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_table_type(TableTypeValue::MergeOnRead)
        .with_record_key_fields(["id"])
        .create()
        .await
        .unwrap();
    table
        .append([batch(&[
            (1, &[1, 2], START_2024 - 1),
            (2, &[3, 4], START_2024 + 1),
        ])])
        .await
        .unwrap();
    // Updates id 2 through a log file.
    table
        .upsert([batch(&[(2, &[1, 2], START_2024 + 2)])])
        .await
        .unwrap();

    let ctx = SessionContext::new();
    let provider = HudiDataSource::new(base_uri).await.unwrap();
    ctx.register_table("t", Arc::new(provider)).unwrap();

    assert_eq!(ids(&ctx, "b = X'0102'").await, [1, 2]);
    let four = "b IN (X'0102', X'0909', X'0808', X'0707')";
    assert_eq!(ids(&ctx, four).await, [1, 2]);
    assert_eq!(ids(&ctx, "id IN (1, 2, 3, NULL)").await, [1, 2]);
    assert_eq!(ids(&ctx, "ts > TIMESTAMP '2024-01-01 00:00:00'").await, [2]);
    assert_eq!(
        ids(
            &ctx,
            "ts BETWEEN TIMESTAMP '2023-01-01 00:00:00' AND TIMESTAMP '2024-01-01 00:00:00'"
        )
        .await,
        [1]
    );
}

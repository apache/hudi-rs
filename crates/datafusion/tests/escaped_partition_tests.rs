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

//! Partition values that are percent-encoded in a file URL.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::prelude::SessionContext;
use hudi_core::table::Table;
use hudi_datafusion::HudiDataSource;

async fn ids(ctx: &SessionContext, sql: &str) -> Vec<i64> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            let ids = batch.column(0).as_any().downcast_ref::<Int64Array>();
            ids.unwrap().values().to_vec()
        })
        .collect()
}

#[tokio::test]
async fn copy_on_write_partitions_with_spaces_and_percent_signs() {
    let dir = tempfile::tempdir().unwrap();
    let base_uri = dir.path().to_str().unwrap();
    let mut table = Table::create(base_uri)
        .with_table_name("t")
        .with_record_key_fields(["id"])
        .with_partition_fields(["city"])
        .create()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
        Arc::new(StringArray::from(vec![
            "sf",
            "san francisco",
            "100%",
            "10%3A30",
        ])),
    ];
    table
        .append([RecordBatch::try_new(schema, columns).unwrap()])
        .await
        .unwrap();

    let ctx = SessionContext::new();
    let provider = HudiDataSource::new(base_uri).await.unwrap();
    ctx.register_table("t", Arc::new(provider)).unwrap();

    assert_eq!(
        ids(&ctx, "SELECT id FROM t ORDER BY id").await,
        [1, 2, 3, 4]
    );
    let spaced = "SELECT id FROM t WHERE city = 'san francisco'";
    assert_eq!(ids(&ctx, spaced).await, [2]);
    assert_eq!(ids(&ctx, "SELECT id FROM t WHERE city = '100%'").await, [3]);
    let encoded = "SELECT id FROM t WHERE city = '10%3A30'";
    assert_eq!(ids(&ctx, encoded).await, [4]);
}

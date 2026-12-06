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
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::table::TableTypeValue;
use hudi_core::table::{AppendOptions, Table, WriteResult};
use parquet::variant::json_to_variant;
use std::{path::Path, sync::Arc};

pub(super) fn batch(ids: Vec<i32>, values: Vec<Option<&str>>) -> RecordBatch {
    let strings: ArrayRef = Arc::new(StringArray::from(values));
    let variants = json_to_variant(&strings).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        variants.field("v"),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(variants.into_inner()),
        ],
    )
    .unwrap()
}

pub async fn write_table(
    path: &Path,
    kind: TableTypeValue,
    partitioned: bool,
) -> (Table, WriteResult, WriteResult) {
    let uri = path.to_str().unwrap();
    let mut create = Table::create(uri)
        .with_table_name("variants")
        .with_option("hoodie.parquet.compression.codec", "snappy")
        .with_table_type(kind)
        .with_record_key_fields(["id"]);
    if partitioned {
        create = create.with_partition_fields(["id"]);
    }
    let mut table = create.create().await.unwrap();
    let first = table
        .append([batch(
            vec![1, 2, 3],
            vec![
                None,
                Some("null"),
                Some(r#"{"key":"first","n":1,"a":[1,null]}"#),
            ],
        )])
        .await
        .unwrap();
    let mut table = Table::new(uri).await.unwrap();
    let options = AppendOptions {
        variant_shredding: [(
            "v".into(),
            DataType::Struct(
                vec![
                    Field::new("key", DataType::Utf8, true),
                    Field::new("n", DataType::Int64, true),
                ]
                .into(),
            ),
        )]
        .into(),
    };
    let second = table
        .append_with(
            [batch(
                vec![4, 5],
                vec![
                    Some(r#"{"key":"second","n":"fallback"}"#),
                    Some(r#"["x",null]"#),
                ],
            )],
            options,
        )
        .await
        .unwrap();
    (table, first, second)
}

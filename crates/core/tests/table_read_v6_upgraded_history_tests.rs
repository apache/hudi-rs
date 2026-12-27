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
//! Reads of a table upgraded from table version 6, whose history holds a file
//! named by its first and last rows, newer first.

use arrow_array::{Float64Array, Int64Array, StringArray};
use hudi_core::table::{ReadOptions, Table};
use hudi_test::v6_upgraded_history_table;

#[tokio::test]
async fn test_read_table_with_reversed_history_file_name() {
    let path = v6_upgraded_history_table();
    let table = Table::new(path.to_str().unwrap()).await.unwrap();
    let batches = table.read(&ReadOptions::new()).await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        let column = |name: &str| batch.column_by_name(name).unwrap().clone();
        let (ids, ts, fares) = (column("id"), column("ts"), column("fare"));
        let ids = ids.as_any().downcast_ref::<StringArray>().unwrap();
        let ts = ts.as_any().downcast_ref::<Int64Array>().unwrap();
        let fares = fares.as_any().downcast_ref::<Float64Array>().unwrap();
        for row in 0..batch.num_rows() {
            rows.push((ids.value(row).to_string(), ts.value(row), fares.value(row)));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    let expected = [
        ("k0", 209, 209.0),
        ("k1", 207, 207.0),
        ("k2", 208, 208.0),
        ("k9", 100, 9.0),
    ]
    .map(|(id, ts, fare)| (id.to_string(), ts, fare));
    assert_eq!(rows, expected);
}

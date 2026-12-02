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
//! `BaseFileReadOptions` as code outside the crate builds it.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use hudi_core::config::HudiConfigs;
use hudi_core::config::table::HudiTableConfig;
use hudi_core::file_group::base_file::parquet::ParquetBaseFileReader;
use hudi_core::file_group::base_file::reader::{BaseFileReadOptions, BaseFileReader};
use hudi_core::storage::Storage;
use parquet::arrow::ArrowWriter;
use url::Url;

/// Every field of `BaseFileReadOptions` is public and the struct is not
/// `#[non_exhaustive]`, so a caller may build it with a literal that names
/// them all. A field added to the struct, public or private, stops this test
/// compiling, as it would that caller.
#[tokio::test]
async fn a_literal_naming_every_field_builds_read_options() {
    let options = BaseFileReadOptions {
        batch_size: Some(2),
        projection: Some(vec!["name".to_string()]),
        known_file_size: None,
        row_filter: None,
        key_predicate: None,
        row_index_column: None,
        row_group_selector: None,
    };

    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let file = std::fs::File::create(dir.path().join("base.parquet")).unwrap();
    let mut writer = ArrowWriter::try_new(file, schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let base_url = Url::from_directory_path(dir.path()).unwrap();
    let storage = Storage::new(
        Arc::new(HashMap::new()),
        Arc::new(HudiConfigs::new([(
            HudiTableConfig::BasePath,
            base_url.as_str(),
        )])),
    )
    .unwrap();
    let read = ParquetBaseFileReader::new(storage)
        .read_data("base.parquet", options)
        .await
        .unwrap();
    assert_eq!(read.num_rows(), 3);
    assert_eq!(read.num_columns(), 1);
    assert_eq!(read.schema().field(0).name(), "name");
}

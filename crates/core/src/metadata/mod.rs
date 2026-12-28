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
pub mod clean;
pub mod clustering;
pub mod commit;
pub mod compaction;
pub mod merger;
pub mod meta_field;
pub mod payload_merger;
pub mod replace_commit;
pub mod rollback;
pub mod savepoint;
pub mod table;
pub use table::records as table_record;

use std::io::Cursor;

use serde::Deserialize;

use crate::Result;
use crate::error::CoreError;

pub const HUDI_METADATA_DIR: &str = ".hoodie";
pub const DELTALAKE_METADATA_DIR: &str = "_delta_log";
pub const ICEBERG_METADATA_DIR: &str = "metadata";

pub const LAKE_FORMAT_METADATA_DIRS: &[&str; 3] = &[
    HUDI_METADATA_DIR,
    DELTALAKE_METADATA_DIR,
    ICEBERG_METADATA_DIR,
];

/// Decode the one record of an instant file stored as an Avro object container;
/// `what` names it in errors.
pub(crate) fn decode_first_record<T: for<'de> Deserialize<'de>>(
    bytes: &[u8],
    what: &str,
) -> Result<T> {
    let mut records = apache_avro::Reader::new(Cursor::new(bytes)).map_err(|e| {
        CoreError::CommitMetadata(format!("Failed to create Avro reader for {what}: {e}"))
    })?;
    let value = records
        .next()
        .ok_or_else(|| CoreError::CommitMetadata(format!("The {what} contains no records")))?
        .map_err(|e| CoreError::CommitMetadata(format!("Failed to read the {what} record: {e}")))?;
    apache_avro::from_value::<T>(&value)
        .map_err(|e| CoreError::CommitMetadata(format!("Failed to deserialize the {what}: {e}")))
}

/// The virtual partition field name used in metadata tables.
pub const METADATA_TABLE_PARTITION_FIELD: &str = "partition";

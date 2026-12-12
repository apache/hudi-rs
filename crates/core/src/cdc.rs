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
//! Change data capture splits and results for caller-planned reads.

use arrow_array::{RecordBatch, UInt8Array};

use crate::file_group::file_slice::FileSlicePaths;

/// Arrow row images and one operation byte per row, in the same order.
#[derive(Debug)]
pub struct ChangelogBatch {
    /// Row images in the requested schema.
    pub rows: RecordBatch,
    /// Byte values defined by [`Operation`](crate::metadata::meta_field::Operation).
    pub operations: UInt8Array,
}

/// A CDC split for one completed instant, as selected from Hudi commit metadata.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum CdcFileSplit {
    /// A base file consisting entirely of inserts.
    BaseFileInsert(String),
    /// A file slice removed by a delete.
    BaseFileDelete(FileSlicePaths),
    /// A file slice removed by a replace commit.
    ReplaceCommit(FileSlicePaths),
    /// Supplemental CDC files. The caller supplies snapshots for omitted images.
    AsIs {
        /// Inline `.cdc` logs or standalone `.cdc.parquet` files in scan order.
        cdc_files: Vec<String>,
        /// Image source for `OP_KEY_ONLY`.
        before_file_slice: Option<FileSlicePaths>,
        /// Image source for `OP_KEY_ONLY` or `DATA_BEFORE`.
        after_file_slice: Option<FileSlicePaths>,
    },
    /// A MOR change inferred from a delta and its preceding slice.
    LogFile {
        /// Slice immediately before the delta. Empty for a new log-only group.
        before_file_slice: FileSlicePaths,
        /// The delta log for the selected instant, relative to the table.
        log_file: String,
    },
}

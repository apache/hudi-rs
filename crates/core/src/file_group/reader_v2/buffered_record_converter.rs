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

//! Conversion of engine records (`RecordBatch`) to [`BufferedRecord`].
//! Mirrors `org.apache.hudi.common.table.read.BufferedRecordConverter<T>`.

use crate::Result;
use crate::file_group::reader_v2::buffered_record::BufferedRecord;
use arrow_array::RecordBatch;

/// Converter from engine records to [`BufferedRecord`]. Nothing implements it yet.
pub trait BufferedRecordConverter: Send + Sync + std::fmt::Debug {
    /// Mirrors Java's `BufferedRecord<T> convert(T record)`.
    #[expect(
        dead_code,
        reason = "Java's `BufferedRecordConverter.convert`; the engine installs no converter yet, and the output converter does this conversion"
    )]
    fn convert(&self, record: RecordBatch) -> Result<BufferedRecord>;
}

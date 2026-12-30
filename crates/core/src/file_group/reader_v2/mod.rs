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

//! File group reader version 2, which merges log records over the base file. Mirrors Java's
//! `org.apache.hudi.common.table.read` package.

/// Stands in for "no upper bound". Instants compare as text, and every real one sorts before it.
pub(crate) const MAX_INSTANT_TIME: &str = "99991231235959999";

pub(crate) mod adapter;
pub(crate) mod buffer;
pub(crate) mod buffered_record;
pub(crate) mod buffered_record_converter;
pub(crate) mod delete_context;
pub(crate) mod engine;
pub(crate) mod gaps;
#[cfg(test)]
mod harness;
#[cfg(test)]
mod harness_tests;
pub(crate) mod input_split;
pub(crate) mod iterator_mode;
pub(crate) mod log_record_reader;
#[cfg(test)]
mod memory_limit_tests;
#[cfg(test)]
mod merge_cpu_bench;
pub(crate) mod merge_iterator;
pub(crate) mod merged_log_record_reader;
// The one module here that names something outside the reader: the metadata table's payload.
pub(crate) mod metadata_merger;
pub(crate) mod output_converter;
pub(crate) mod profiling;
pub(crate) mod read_stats;
pub(crate) mod reader_context;
pub(crate) mod reader_parameters;
pub(crate) mod record_context;
pub(crate) mod record_merger;
pub(crate) mod resolver;
/// Arrow IPC serialization for the spill tier, its only user.
#[cfg(feature = "spill-rocksdb")]
pub(crate) mod row_serde;
pub(crate) mod schema_handler;
pub(crate) mod update_processor;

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
//! Savepoints (Java `SavepointActionExecutor` and `SavepointHelpers`).
//!
//! A savepoint of commit `T` is `{T}.savepoint.inflight` (empty) followed by
//! `{T}_{completion}.savepoint`, which holds `HoodieSavepointMetadata`: every
//! file of the latest file slice at or before `T`, by partition. Java's
//! cleaner keeps any slice holding a listed file, its archiver stops at the
//! first completed savepoint unless `hoodie.archive.beyond.savepoint` is set,
//! and its restore, without that config, rolls the table back to one.

use crate::Result;
use crate::error::CoreError;
use crate::metadata::savepoint::SavepointMetadata;
use crate::table::Table;
use crate::timeline::instant::Instant;
use crate::util::concurrency::{TIMELINE_READ_CONCURRENCY, bounded_in_order};

/// A completed savepoint on the active timeline.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Savepoint {
    /// Requested time of the savepointed commit, which the savepoint instant
    /// shares.
    pub requested_time: String,
    /// When the savepoint instant completed; `None` on timeline layout 1,
    /// which records no completion times.
    pub completion_time: Option<String>,
    /// Who made the savepoint (Java `savepointedBy`).
    pub user: String,
    /// Epoch milliseconds when the savepoint was made.
    pub created_at_millis: i64,
    /// Free-text comments the savepoint was made with.
    pub comments: String,
}

impl Savepoint {
    fn new(instant: &Instant, metadata: SavepointMetadata) -> Self {
        Self {
            requested_time: instant.requested_time.clone(),
            completion_time: instant.completion_time.clone(),
            user: metadata.savepointed_by,
            created_at_millis: metadata.savepointed_at,
            comments: metadata.comments,
        }
    }
}

/// The completed savepoints on the timeline `table` listed when it opened or
/// last wrote, oldest commit first.
pub(crate) async fn list_savepoints(table: &Table) -> Result<Vec<Savepoint>> {
    let instants = &table.timeline.listed.savepoints;
    // Each read keeps the summary alone: the file lists of every savepoint
    // together can outgrow memory.
    bounded_in_order(instants, TIMELINE_READ_CONCURRENCY, |instant| async move {
        let bytes = table.timeline.load_instant_bytes(instant).await?;
        let metadata = SavepointMetadata::from_avro_bytes(&bytes).map_err(|e| {
            CoreError::Timeline(format!(
                "Failed to read savepoint {}: {e}",
                instant.file_name()
            ))
        })?;
        Ok(Savepoint::new(instant, metadata))
    })
    .await
}

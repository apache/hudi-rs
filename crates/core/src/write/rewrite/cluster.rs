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

//! Clustering in the steps of Java's table service client.
//!
//! [`schedule_clustering`] plans with Java's default plan strategy under the
//! table lock and stores the plan in a `.clustering.requested` instant, as
//! Java's `ClusteringPlanActionExecutor` does on timeline layout 2.

use super::*;
use crate::write::clustering::{ClusteringPlanConfig, ClusteringSnapshot, build_clustering_plan};

/// Refuse a clustering this crate cannot run on `table`.
fn ensure_clusterable(table: &Table) -> Result<()> {
    if table.is_mor() {
        ensure_mor_merge_supported(table)?;
        ensure_merging_reader_version(table, "clustering")?;
    }
    // The rewrite keeps each row's meta fields, as Java's plans ask
    // (`preserveHoodieMetadata`); a table that does not populate them has
    // none to keep and keys its rows another way.
    if !populates_meta_fields(&table.hudi_configs) {
        return Err(CoreError::Unsupported(
            "clustering a table with hoodie.populate.meta.fields=false is not yet implemented"
                .to_string(),
        ));
    }
    Ok(())
}

/// [`Table::schedule_clustering`].
pub(crate) async fn schedule_clustering(table: &mut Table) -> Result<Option<String>> {
    ensure_clusterable(table)?;
    table.reload_timeline_for_clustering().await?;
    let scheduled = schedule(table).await?;
    // Nothing runs the plan yet, and a live heartbeat would hold off the run
    // that takes it up; Java keeps none for a requested clustering.
    if let Some(instant) = &scheduled {
        table.heartbeats.stop(instant).await;
    }
    Ok(scheduled)
}

/// Java `ClusteringPlanActionExecutor`: under the table lock, mint the
/// instant, plan for it from the timeline listed now and store the plan.
/// `None`, with no instant stored, when the strategy plans nothing.
///
/// The plan leaves out the file groups of pending compactions and
/// clusterings, and its incremental window ends at the instant, so both the
/// listing and the minting happen under the lock: a plan made from an older
/// listing could read a file group another service planned since.
pub(super) async fn schedule(table: &mut Table) -> Result<Option<String>> {
    let config = ClusteringPlanConfig::from_table(table)?;
    let schedule = crate::write::table_service::lock_for_schedule(table).await?;
    let instant = schedule.new_instant_time(table).await;
    let snapshot = ClusteringSnapshot::from_table(table, &config, Some(&instant)).await?;
    let Some(plan) = build_clustering_plan(&snapshot, &config) else {
        return Ok(None);
    };
    schedule
        .request(
            table,
            &instant,
            Action::Clustering,
            plan.to_requested_avro_bytes()?,
        )
        .await?;
    Ok(Some(instant))
}

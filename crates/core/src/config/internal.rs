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
//! Hudi internal configurations.

use std::collections::HashMap;
use std::fmt::Display;
use std::str::FromStr;

use strum_macros::EnumIter;

use crate::config::Result;
use crate::config::error::ConfigError::{NotFound, ParseBool};
use crate::config::{ConfigParser, HudiConfigValue};

/// Configurations for internal use.
///
/// **Example**
///
/// ```rust
/// use hudi_core::config::internal::HudiInternalConfig::SkipConfigValidation;
/// use hudi_core::table::Table as HudiTable;
///
/// # #[tokio::main]
/// # async fn main() {
/// let options = [(SkipConfigValidation, "true")];
/// HudiTable::new_with_options("/tmp/hudi_data", options).await;
/// # }
/// ```
///
#[derive(Clone, Debug, PartialEq, Eq, Hash, EnumIter)]
pub enum HudiInternalConfig {
    /// Skip validating table configs when a table is opened. Defaults to `false`.
    SkipConfigValidation,
    /// Enable reading the archived timeline. Defaults to `false`, which reads only the active
    /// timeline.
    ///
    /// When enabled, on timeline layout 1, `Timeline::get_archived_instants` lists the archived
    /// instants, `Timeline::get_instant_metadata_in_json` falls back to the archive, and
    /// timeline queries with a time range filter include archived instants, unless they select
    /// only commit, delta commit, replace commit or compaction instants and the range starts at
    /// or above the earliest active commit. Queries without a time range (e.g.,
    /// `get_completed_commits()`) never load archived instants. Layout 2's LSM history is not
    /// read yet.
    TimelineArchivedReadEnabled,
    /// The instant times an incremental read admits, comma-separated.
    ///
    /// Set by table-level incremental reads and externally planned file-group
    /// reads. It filters log blocks before merging and result rows after merging.
    /// It exists because
    /// the window and the row filter key off *different* timestamps: a layout-v2
    /// window bounds **completion** times, while `_hoodie_commit_time` on a row
    /// holds the **requested** time. Comparing the row's requested time against
    /// completion-time bounds is simply a different question, so the resolved
    /// instant times are passed down and rows are matched by membership instead.
    ///
    /// Mirrors Hudi 1.x, where `IncrementalQueryAnalyzer` resolves the window to a
    /// list of instant times and the reader filters on that list.
    ///
    /// Absent means "fall back to the start/end range comparison", which is what
    /// layout v1 needs — it records no completion times, so its window already
    /// bounds requested times.
    IncrementalInstantTimes,
    /// The end of an incremental read's window as the caller gave it: a
    /// completion time on layout v2, a requested time on layout v1.
    ///
    /// Set by [`Table::read`](crate::table::Table::read) on the incremental path
    /// next to [`Self::IncrementalInstantTimes`], and consumed by its file-slice
    /// planning, which takes each slice from the table as it stood at this
    /// point. The start and end timestamps cannot stand in for it: they are
    /// re-expressed over requested times by then, and a commit requested
    /// before that end can still have completed after the window.
    IncrementalWindowEnd,
    /// The version a snapshot read as of a version plans its file slices at:
    /// the commits up to it in version order count as completed, and no other.
    ///
    /// Set by [`Table::read`](crate::table::Table::read) when
    /// [`ReadOptions::as_of_version`](crate::table::ReadOptions::as_of_version)
    /// is set. The as-of timestamp cannot stand in for it: it bounds requested
    /// times, and on timeline layout v2 a commit requested before it can
    /// complete after the version.
    AsOfVersion,
}

impl AsRef<str> for HudiInternalConfig {
    fn as_ref(&self) -> &str {
        match self {
            Self::SkipConfigValidation => "hoodie.internal.skip.config.validation",
            Self::TimelineArchivedReadEnabled => "hoodie.internal.timeline.archived.enabled",
            Self::IncrementalInstantTimes => "hoodie.internal.read.incremental.instant.times",
            Self::IncrementalWindowEnd => "hoodie.internal.read.incremental.window.end",
            Self::AsOfVersion => "hoodie.internal.read.as.of.version",
        }
    }
}

impl Display for HudiInternalConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_ref())
    }
}

impl ConfigParser for HudiInternalConfig {
    type Output = HudiConfigValue;

    fn default_value(&self) -> Option<HudiConfigValue> {
        match self {
            Self::SkipConfigValidation => Some(HudiConfigValue::Boolean(false)),
            Self::TimelineArchivedReadEnabled => Some(HudiConfigValue::Boolean(false)),
            // No default: absent means "range on start/end instead", which is a
            // different code path rather than an empty list (an empty list would
            // correctly admit nothing).
            Self::IncrementalInstantTimes => None,
            Self::IncrementalWindowEnd => None,
            Self::AsOfVersion => None,
        }
    }

    fn parse_value(&self, configs: &HashMap<String, String>) -> Result<Self::Output> {
        let get_result = configs
            .get(self.as_ref())
            .map(|v| v.as_str())
            .ok_or(NotFound(self.key()));

        match self {
            Self::SkipConfigValidation => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::TimelineArchivedReadEnabled => get_result
                .and_then(|v| {
                    bool::from_str(v).map_err(|e| ParseBool(self.key(), v.to_string(), e))
                })
                .map(HudiConfigValue::Boolean),
            Self::IncrementalInstantTimes | Self::IncrementalWindowEnd | Self::AsOfVersion => {
                get_result.map(|v| HudiConfigValue::String(v.to_string()))
            }
        }
    }
}

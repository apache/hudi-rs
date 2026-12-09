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
//! The requested instants selected by an incremental read.

use std::collections::HashMap;

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::internal::HudiInternalConfig;
use crate::config::table::HudiTableConfig;
use crate::error::CoreError;
use crate::timeline::selector::InstantRange;

pub(crate) fn require_commit_metadata(configs: &HudiConfigs) -> Result<()> {
    if !bool::from(configs.get_or_default(HudiTableConfig::PopulatesMetaFields)) {
        return Err(CoreError::Unsupported(
            "Incremental queries are not supported when meta fields are disabled \
             (hoodie.populate.meta.fields=false)"
                .to_string(),
        ));
    }
    Ok(())
}

pub(crate) fn set_instants<'a>(
    configs: &HudiConfigs,
    options: &mut HashMap<String, String>,
    instants: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    require_commit_metadata(configs)?;
    options.insert(
        HudiInternalConfig::IncrementalInstantTimes
            .as_ref()
            .to_string(),
        instants.into_iter().collect::<Vec<_>>().join(","),
    );
    Ok(())
}

pub(crate) fn exact_instant_range(configs: &HudiConfigs) -> Result<Option<InstantRange>> {
    let Some(instants) = configs.try_get(HudiInternalConfig::IncrementalInstantTimes)? else {
        return Ok(None);
    };
    let instants: String = instants.into();
    let timezone: String = configs
        .get_or_default(HudiTableConfig::TimelineTimezone)
        .into();
    Ok(Some(InstantRange::exact_match(
        instants.split(',').map(str::trim).filter(|s| !s.is_empty()),
        &timezone,
    )))
}

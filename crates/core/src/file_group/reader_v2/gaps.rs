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
//! Reads that succeed but may differ from what another reader returns. Each is logged as a
//! warning. A read that this reader cannot serve is an error and does not belong here.

use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::reader_parameters::ReaderParameters;

/// A reader whose behavior this one is compared with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ComparedWith {
    /// Hudi's own reader.
    Jvm,
    /// File group reader version 1, the reader this one is replacing.
    #[expect(
        dead_code,
        reason = "named so a gap entry added later picks its comparison target; only `Jvm` is in use"
    )]
    VersionOne,
    /// Both.
    #[expect(
        dead_code,
        reason = "named so a gap entry added later picks its comparison target; only `Jvm` is in use"
    )]
    Both,
}

/// Something another reader does that this one does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gap {
    /// The read asked for a merge by position, and this slice is merged by record key instead.
    PositionBasedMergeDeclined,
    /// A merge by position went over to record keys during the scan, because a log block had no
    /// usable positions.
    PositionBasedMergeAbandonedMidScan,
}

impl Gap {
    /// Which reader this differs from.
    pub(crate) fn compared_with(&self) -> ComparedWith {
        match self {
            // Version 1 has no position-based merge at all, so it is not the
            // reader this is measured against.
            Gap::PositionBasedMergeDeclined => ComparedWith::Jvm,
            // Hudi's reader falls back too. Reported because repeated keys change the rows.
            Gap::PositionBasedMergeAbandonedMidScan => ComparedWith::Jvm,
        }
    }

    /// What a reader would see, said plainly enough to act on.
    pub(crate) fn describe(&self) -> &'static str {
        match self {
            Gap::PositionBasedMergeDeclined => {
                "this read asked to merge by record position but the base file's instant or \
                 format could not support it; merging by record key instead, which differs only \
                 where a file group holds duplicate keys"
            }
            Gap::PositionBasedMergeAbandonedMidScan => {
                "this read began merging by record position and stopped partway through, because \
                 a log block's positions were not usable; the rest of the scan merged by record \
                 key, which differs only where a file group holds duplicate keys"
            }
        }
    }
}

/// Log a warning for every gap of this read. Called after the log scan, where a merge by position
/// can end: chosen at the start, but not still in use.
pub(crate) fn report_for_read(
    context: &ReaderContext,
    parameters: &ReaderParameters,
    chose_position_merge: bool,
    still_merging_by_position: bool,
) {
    for gap in applicable(
        context,
        parameters,
        chose_position_merge,
        still_merging_by_position,
    ) {
        log::warn!(
            "{} (differs from: {:?})",
            gap.describe(),
            gap.compared_with()
        );
    }
}

/// The gaps that apply to a read, given how it was set up and what it did.
fn applicable(
    context: &ReaderContext,
    parameters: &ReaderParameters,
    chose_position_merge: bool,
    still_merging_by_position: bool,
) -> Vec<Gap> {
    let mut gaps = Vec::new();
    // The context flag is what the engine acts on; the parameter is what the
    // caller asked for. Either one means the read expected position merging.
    let asked = parameters.use_record_position || context.should_merge_use_record_position;
    // With no log files there is nothing to merge, so the two strategies cannot
    // disagree — reporting there would fire on every base-only read.
    if !asked || !context.has_log_files {
        return gaps;
    }
    if !chose_position_merge {
        gaps.push(Gap::PositionBasedMergeDeclined);
    } else if !still_merging_by_position {
        gaps.push(Gap::PositionBasedMergeAbandonedMidScan);
    }
    gaps
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mor_context() -> ReaderContext {
        let mut context = ReaderContext::empty();
        context.has_log_files = true;
        context
    }

    fn asked_for_positions() -> ReaderParameters {
        ReaderParameters {
            use_record_position: true,
            ..Default::default()
        }
    }

    /// A read that does not ask for anything missing reports nothing. Without
    /// this the warning could fire on every read and be tuned out.
    #[test]
    fn test_an_ordinary_read_has_no_gaps() {
        let gaps = applicable(&mor_context(), &ReaderParameters::default(), false, false);

        assert!(gaps.is_empty());
    }

    /// A read that asked for position merge and got it is not a gap — this is
    /// what closes the entry, and what would start failing if the wiring broke.
    #[test]
    fn test_merging_by_position_is_not_reported() {
        let gaps = applicable(&mor_context(), &asked_for_positions(), true, true);

        assert!(gaps.is_empty());
    }

    #[test]
    fn test_declining_to_merge_by_position_is_reported() {
        let gaps = applicable(&mor_context(), &asked_for_positions(), false, false);

        assert_eq!(gaps, vec![Gap::PositionBasedMergeDeclined]);
        assert_eq!(gaps[0].compared_with(), ComparedWith::Jvm);
        assert!(gaps[0].describe().contains("record position"));
    }

    /// The same when it is the context carrying the request rather than the
    /// caller's parameters — the engine reads the context, so both have to count.
    #[test]
    fn test_a_context_asking_for_position_merge_is_reported() {
        let mut context = mor_context();
        context.should_merge_use_record_position = true;

        let gaps = applicable(&context, &ReaderParameters::default(), false, false);

        assert_eq!(gaps, vec![Gap::PositionBasedMergeDeclined]);
    }

    #[test]
    fn test_abandoning_position_merge_mid_scan_is_reported() {
        let gaps = applicable(&mor_context(), &asked_for_positions(), true, false);

        assert_eq!(gaps, vec![Gap::PositionBasedMergeAbandonedMidScan]);
        assert!(
            gaps[0].describe().contains("partway"),
            "the description must distinguish this from declining up front, got: {}",
            gaps[0].describe()
        );
    }

    #[test]
    fn test_a_slice_with_no_log_files_is_not_reported() {
        let gaps = applicable(
            &ReaderContext::empty(),
            &asked_for_positions(),
            false,
            false,
        );

        assert!(gaps.is_empty());
    }

    /// Reporting is what makes a silent fallback observable, so the reporting
    /// entry point is exercised rather than only the decision behind it.
    #[test]
    fn test_report_for_read_walks_every_applicable_gap() {
        // A gap to report, and a read with none — both paths through the loop.
        report_for_read(&mor_context(), &asked_for_positions(), true, false);
        report_for_read(&mor_context(), &ReaderParameters::default(), false, false);
    }
}

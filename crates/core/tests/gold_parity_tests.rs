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
//! Reads every fixture with both file group reader versions and compares the rows with the
//! snapshot Spark produced, for the full read and for each read-option case the fixture ships.

use std::collections::HashMap;
use std::path::Path;

use arrow::compute::concat_batches;
use arrow_array::RecordBatch;
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use hudi_core::config::read::HudiReadConfig;
use hudi_core::table::{QueryType, ReadOptions, Table};
use hudi_test::gold_options::{OptionCase, has_option_manifest, read_option_manifest};
use hudi_test::{QuickstartTripsTable, SampleTable, TableFormat};
use strum::IntoEnumIterator;

/// The file group reader versions under comparison. Version 1 is what served
/// every read before this port.
const READER_VERSIONS: [&str; 2] = ["1", "2"];

/// Text a NULL renders to at any depth, so it differs from an empty string also inside a list,
/// map or struct.
const NULL_TOKEN: &str = "<null>";

/// Fixtures with no `gold_data/`, asserted so that none is skipped unnoticed. Each entry or group
/// says why it has none.
const EXPECTED_WITHOUT_GOLD: &[&str] = &[
    // `harness_hfile_log_block_merges` asserts its rows, decoded from the input files.
    "table_hfile_log_block [MorAvro]",
    // Partition-pruning fixture, like the timestamp ones below.
    "v6_customkeygen_hivestyle [Cow]",
    // Asserted in `table_read_tests`.
    "v6_schema_on_read_add_column [Cow]",
    // A schema-on-read rename is refused, so there is no read to compare.
    "v6_schema_on_read_rename [Cow]",
    "v6_schema_on_read_rename [MorAvro]",
    // Partition path fixtures: `table_read_tests` asserts what their key generators produce.
    "v6_timebasedkeygen_hivestyle_day [Cow]",
    "v6_timebasedkeygen_hivestyle_hour [Cow]",
    "v9_customkeygen_hivestyle [Cow]",
    // No Spark snapshot exists for the Lance fixtures.
    "v9_lance_nonhivestyle [MorAvro]",
    "v9_lance_nonpartitioned [Cow]",
    "v9_lance_txns_nonpart [Cow]",
    "v9_lance_txns_simple [Cow]",
    // Skeleton slices of a metadata-only bootstrap are refused; `table_read_tests` asserts it.
    "v9_metadata_only_bootstrap [Cow]",
    "v9_metadata_only_bootstrap [MorAvro]",
    // Lance, as above.
    "v9_trips_lance [Cow]",
    "v9_trips_lance [MorAvro]",
];

/// Fixtures shipping a `gold_options/` manifest: merge-on-read tables only.
const EXPECTED_OPTION_FIXTURES: &[&str] = &[
    "table_all_data_types [MorAvro]",
    "table_column_projection [MorAvro]",
    "table_corrupt_tail_block [MorAvro]",
    "table_delete_ord_decimal [MorAvro]",
    "table_delete_ord_double [MorAvro]",
    "table_delete_ord_int [MorAvro]",
    "table_delete_ord_long [MorAvro]",
    "table_delete_ord_string [MorAvro]",
    "table_delete_ord_timestamp [MorAvro]",
    "table_event_time_stale [MorAvro]",
    "table_evo_add_col [MorAvro]",
    "table_evo_promotion [MorAvro]",
    "table_log_compaction [MorAvro]",
    "table_log_only [MorAvro]",
    "table_null_containers [MorAvro]",
    "table_parquet_log_block [MorAvro]",
    "table_partial_update [MorAvro]",
    "table_uncommitted_log_v6 [MorAvro]",
    "table_uncommitted_log_v9 [MorAvro]",
    "v6_trips_8i1u [MorAvro]",
    "v6_trips_8i3d [MorAvro]",
    "v8_mor_boundary_windows [MorAvro]",
    "v8_trips_8i3u1d [MorAvro]",
    "v9_mor_8i4u_commit_time [MorAvro]",
    "v9_mor_compacted_incremental [MorAvro]",
    "v9_mor_nonpart_3commits [MorAvro]",
];

/// One fixture in one on-disk format.
struct Fixture {
    name: String,
    format: TableFormat,
    table_path: String,
    gold_dir_owned: String,
    options_dir_owned: String,
    /// What Hudi returns when merging by record position; `None` when it is the same as
    /// `gold_dir_owned`.
    gold_positions_dir: Option<String>,
}

impl Fixture {
    fn label(&self) -> String {
        format!("{} [{:?}]", self.name, self.format)
    }

    /// The snapshot to compare against for one way of merging.
    fn gold_dir(&self, merge_by_position: bool) -> String {
        match (merge_by_position, &self.gold_positions_dir) {
            (true, Some(dir)) => dir.clone(),
            _ => self.gold_dir_owned.clone(),
        }
    }

    fn has_gold(&self) -> bool {
        Path::new(&self.gold_dir_owned).is_dir()
    }

    fn has_option_cases(&self) -> bool {
        has_option_manifest(&self.options_dir_owned)
    }
}

/// Every fixture on disk, in every format it ships in.
fn all_fixtures() -> Vec<Fixture> {
    let mut fixtures = Vec::new();
    for table in SampleTable::iter() {
        for &format in table.available_formats() {
            fixtures.push(Fixture {
                name: table.as_ref().to_string(),
                format,
                table_path: table.path(format),
                gold_dir_owned: table.gold_dir(format),
                options_dir_owned: table.option_cases_dir(format),
                gold_positions_dir: None,
            });
        }
    }
    for table in QuickstartTripsTable::iter() {
        for &format in table.available_formats() {
            fixtures.push(Fixture {
                name: table.as_ref().to_string(),
                format,
                table_path: table.path(format),
                gold_dir_owned: table.gold_dir(format),
                options_dir_owned: table.option_cases_dir(format),
                gold_positions_dir: table.gold_positions_dir(format),
            });
        }
    }
    fixtures
}

/// Build the read for a case: the reader version under test, how it merges, plus
/// whichever options the case sets. `None` is the full `SELECT *` read.
fn options_for(
    reader_version: &str,
    merge_by_position: bool,
    case: Option<&OptionCase>,
) -> ReadOptions {
    let mut options = ReadOptions::new()
        .with_hudi_option(
            HudiReadConfig::FileGroupReaderVersion.as_ref(),
            reader_version,
        )
        .with_hudi_option(
            HudiReadConfig::MergeUseRecordPositions.as_ref(),
            merge_by_position.to_string(),
        );
    let Some(case) = case else { return options };
    if let Some(columns) = &case.projection {
        options = options.with_projection(columns.clone());
    }
    if case.read_optimized {
        options = options.with_hudi_option(HudiReadConfig::UseReadOptimizedMode.as_ref(), "true");
    }
    if let (Some(start), Some(end)) = (&case.start_timestamp, &case.end_timestamp) {
        options = options
            .with_query_type(QueryType::Incremental)
            .with_start_timestamp(start)
            .with_end_timestamp(end);
    }
    options
}

async fn read_with(
    reader_version: &str,
    merge_by_position: bool,
    table_path: &str,
    case: Option<&OptionCase>,
) -> Result<RecordBatch, String> {
    let table = Table::new(table_path)
        .await
        .map_err(|e| format!("open failed: {e}"))?;
    let options = options_for(reader_version, merge_by_position, case);
    let batches = table
        .read(&options)
        .await
        .map_err(|e| format!("read failed: {e}"))?;
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(std::sync::Arc::new(
            arrow_schema::Schema::empty(),
        )));
    }
    // `concat_batches` panics on a batch with fewer columns than the schema, so report batches
    // of differing shape as an error first.
    let schema = batches[0].schema();
    let shape = |s: &arrow_schema::Schema| -> Vec<(String, arrow_schema::DataType)> {
        s.fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect()
    };
    let first = shape(&schema);
    if let Some(odd) = batches.iter().find(|b| shape(&b.schema()) != first) {
        let diffs: Vec<String> = first
            .iter()
            .zip(shape(&odd.schema()))
            .filter(|(a, b)| *a != b)
            .map(|(a, b)| format!("{}: {:?} vs {:?}", a.0, a.1, b.1))
            .collect();
        return Err(format!(
            "reader returned batches of differing shape: {}",
            diffs.join("; ")
        ));
    }
    concat_batches(&schema, &batches).map_err(|e| format!("concat failed: {e}"))
}

/// Compare one fixture's full read under one reader version. Rows compare as a sorted multiset,
/// since record keys can repeat.
async fn compare_owned(
    table_path: &str,
    gold_dir: &str,
    reader_version: &str,
    merge_by_position: bool,
) -> Result<(), String> {
    let actual = read_with(reader_version, merge_by_position, table_path, None).await?;
    let gold = match hudi_test::gold::read_gold_parquet(gold_dir) {
        Ok(gold) => gold,
        // Spark writes no row groups for an empty table, so the gold reader finds no batches.
        Err(e) if e.contains("produced no batches") && actual.num_rows() == 0 => return Ok(()),
        Err(e) => return Err(e),
    };

    let columns: Vec<String> = gold
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .filter(|n| !n.starts_with("_hoodie_"))
        .collect();

    compare_rows(&actual, &gold, &columns)
}

/// Compare one read-option case under one reader version. With a projection both sides must have
/// exactly those columns in that order, so an internal column that leaks into the output fails.
async fn compare_option_case_owned(
    table_path: &str,
    options_dir: String,
    case: OptionCase,
    reader_version: &str,
) -> Result<(), String> {
    let actual = read_with(reader_version, false, table_path, Some(&case)).await?;
    let gold_dir = hudi_test::gold_options::case_gold_dir(&options_dir, &case.name);
    let gold = match hudi_test::gold::read_gold_parquet(&gold_dir) {
        Ok(gold) => gold,
        Err(e) if e.contains("produced no batches") && actual.num_rows() == 0 => return Ok(()),
        Err(e) => return Err(e),
    };

    let Some(projection) = &case.projection else {
        let columns: Vec<String> = gold
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .filter(|n| !n.starts_with("_hoodie_"))
            .collect();
        return compare_rows(&actual, &gold, &columns);
    };

    exact_columns(&gold, projection, "gold")?;
    exact_columns(&actual, projection, "actual")?;
    compare_rows(&actual, &gold, projection)
}

/// Fail unless `batch` has exactly `expected` columns, in order.
fn exact_columns(batch: &RecordBatch, expected: &[String], side: &str) -> Result<(), String> {
    let schema = batch.schema();
    let actual: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    if actual != expected {
        return Err(format!(
            "{side} columns mismatch: {side}={actual:?} projection={expected:?}"
        ));
    }
    Ok(())
}

/// Render both sides and compare them row for row.
fn compare_rows(
    actual: &RecordBatch,
    gold: &RecordBatch,
    columns: &[String],
) -> Result<(), String> {
    let gold_rows = render_rows(gold, columns, "gold")?;
    let actual_rows = render_rows(actual, columns, "actual")?;

    if gold_rows.len() != actual_rows.len() {
        // Show the rows themselves: a bare count leaves no way to tell a
        // dropped row from a duplicated one without rerunning by hand.
        let sample = |rows: &[String]| {
            rows.iter()
                .take(6)
                .map(|r| format!("\n        {r}"))
                .collect::<String>()
        };
        return Err(format!(
            "row count mismatch: actual={} gold={}\n      actual rows:{}\n      gold rows:{}",
            actual_rows.len(),
            gold_rows.len(),
            sample(&actual_rows),
            sample(&gold_rows)
        ));
    }
    for (actual_row, gold_row) in actual_rows.iter().zip(gold_rows.iter()) {
        if actual_row != gold_row {
            return Err(format!(
                "row differs:\n      actual {actual_row}\n      gold   {gold_row}"
            ));
        }
    }
    Ok(())
}

/// Every row rendered to a comparable string, sorted.
fn render_rows(batch: &RecordBatch, columns: &[String], side: &str) -> Result<Vec<String>, String> {
    // The explicit null token keeps a NULL apart from an empty value, also inside a container.
    let format_options = FormatOptions::new().with_null(NULL_TOKEN);
    let mut formatters = Vec::with_capacity(columns.len());
    for name in columns {
        let idx = batch.schema().index_of(name).map_err(|_| {
            format!("column '{name}' present in gold but missing from {side} output")
        })?;
        formatters.push(
            ArrayFormatter::try_new(batch.column(idx).as_ref(), &format_options)
                .map_err(|e| format!("build {side} formatter for '{name}': {e}"))?,
        );
    }
    let mut rows = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let mut cells = Vec::with_capacity(formatters.len());
        for formatter in &formatters {
            let rendered = formatter.value(row).to_string();
            // A timestamp with a zone renders with a trailing `Z`; the zone is schema metadata.
            cells.push(rendered.strip_suffix('Z').unwrap_or(&rendered).to_string());
        }
        rows.push(cells.join(" | "));
    }
    rows.sort();
    Ok(rows)
}

/// One comparison that disagreed with Hudi.
struct Failure {
    fixture: String,
    /// The option case, or `None` for the full `SELECT *` read.
    case: Option<String>,
    reader_version: &'static str,
    /// Whether the read merged by record position rather than by record key.
    merge_by_position: bool,
    message: String,
}

impl Failure {
    /// The reader version as the sweep reports it, distinguishing the two merges.
    fn version_label(&self) -> String {
        if self.merge_by_position {
            format!("{}+positions", self.reader_version)
        } else {
            self.reader_version.to_string()
        }
    }

    fn describe(&self, format: TableFormat) -> String {
        let version = self.version_label();
        match &self.case {
            Some(case) => format!(
                "{} [{format:?}] case '{case}' reader version '{version}': {}",
                self.fixture, self.message
            ),
            None => format!(
                "{} [{format:?}] reader version '{version}': {}",
                self.fixture, self.message
            ),
        }
    }
}

/// Which comparisons a [`Known`] entry speaks for.
enum CaseScope {
    /// The full `SELECT *` read only. An option case on the same fixture is
    /// still held to account.
    SelectStar,
    /// One named option case.
    Case(&'static str),
    /// Every comparison for this fixture. Use it only when the reader fails whatever is asked of
    /// it: it would hide a later regression in a case that passes.
    Any,
}

/// A disagreement with a known cause. It names the reader version, so an entry for version 1
/// does not hide a version 2 regression.
struct Known {
    fixture: &'static str,
    scope: CaseScope,
    reader_version: &'static str,
    reason: &'static str,
}

impl Known {
    fn covers(&self, failure: &Failure) -> bool {
        if self.fixture != failure.fixture || self.reader_version != failure.reader_version {
            return false;
        }
        match self.scope {
            CaseScope::Any => true,
            CaseScope::SelectStar => failure.case.is_none(),
            CaseScope::Case(name) => failure.case.as_deref() == Some(name),
        }
    }
}

/// Known disagreements, each with a cause. The sweep fails on a disagreement that is not listed
/// and on an entry that matches nothing.
const KNOWN: &[Known] = &[
    // Version 1 returns rows that were never committed, accepted because version 2 is the default.
    // On version 9 the log file is dropped when the slice is built, so only version 6 differs.
    Known {
        fixture: "table_uncommitted_log_v6",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 admits blocks from an instant that never completed",
    },
    // Version 1 reads the partition column as Utf8 from one file slice and Int64 from another.
    Known {
        fixture: "v9_timebasedkeygen_epochmillis",
        scope: CaseScope::SelectStar,
        reader_version: "1",
        reason: "batches of differing shape",
    },
    Known {
        fixture: "v9_timebasedkeygen_unixtimestamp",
        scope: CaseScope::SelectStar,
        reader_version: "1",
        reason: "batches of differing shape",
    },
    // Version 1 concatenates a partial-update log block onto a wider base batch and panics.
    Known {
        fixture: "table_partial_update",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 panics on a partial-update block",
    },
    // Version 1 concatenates the partial block's narrower schema by position, so the key column
    // meets the ordering column.
    Known {
        fixture: "table_partial_update_event_time",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 concatenates a partial-update block onto a wider base batch",
    },
    Known {
        fixture: "table_all_data_types",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 models an avro map's entries field",
    },
    Known {
        fixture: "table_column_projection",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 models an avro map's entries field",
    },
    Known {
        fixture: "table_null_containers",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 models an avro map's entries field",
    },
    Known {
        fixture: "table_evo_promotion",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 cannot widen a promoted column",
    },
    // Version 1 never sees `extra`, the column a later writer added. Entries name single cases
    // because a projection without `extra` reads correctly.
    Known {
        fixture: "table_evo_add_col",
        scope: CaseScope::SelectStar,
        reader_version: "1",
        reason: "version 1 drops a column added by a later writer",
    },
    Known {
        fixture: "table_evo_add_col",
        scope: CaseScope::Case("drop_key"),
        reader_version: "1",
        reason: "version 1 cannot project a column added by a later writer",
    },
    Known {
        fixture: "table_evo_add_col",
        scope: CaseScope::Case("drop_ordering"),
        reader_version: "1",
        reason: "version 1 cannot project a column added by a later writer",
    },
    Known {
        fixture: "table_evo_add_col",
        scope: CaseScope::Case("reordered"),
        reader_version: "1",
        reason: "version 1 cannot project a column added by a later writer",
    },
    // Same cause again — the column is simply absent from what version 1 returns,
    // whatever query type asks for it.
    Known {
        fixture: "table_evo_add_col",
        scope: CaseScope::Case("read_optimized"),
        reader_version: "1",
        reason: "version 1 drops a column added by a later writer",
    },
    Known {
        fixture: "table_evo_add_col",
        scope: CaseScope::Case("incr_all"),
        reader_version: "1",
        reason: "version 1 drops a column added by a later writer",
    },
    Known {
        fixture: "table_evo_add_col",
        scope: CaseScope::Case("incr_through_penultimate"),
        reader_version: "1",
        reason: "version 1 drops a column added by a later writer",
    },
    Known {
        fixture: "v9_mor_nonpart_3commits",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 returns a stale row",
    },
    // Version 1 merges by de-duplicating on the record key, so repeated keys collapse to one row.
    // Hudi keeps every base row.
    Known {
        fixture: "table_duplicate_keys",
        scope: CaseScope::Any,
        reader_version: "1",
        reason: "version 1 collapses duplicate record keys",
    },
];

/// Run one comparison on its own task, so that a reader that panics is reported as a failure and
/// the sweep goes on.
async fn record<F>(failures: &mut Vec<Failure>, compared: &mut usize, failure: Failure, work: F)
where
    F: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    match tokio::spawn(work).await {
        Ok(Ok(())) => *compared += 1,
        Ok(Err(message)) => failures.push(Failure { message, ..failure }),
        Err(join) if join.is_panic() => failures.push(Failure {
            message: "PANICKED during read".to_string(),
            ..failure
        }),
        Err(join) => failures.push(Failure {
            message: join.to_string(),
            ..failure
        }),
    }
}

/// If both rendered the same, the container fixtures would pass on a null-vs-empty difference.
#[test]
fn a_null_list_element_renders_differently_from_an_empty_one() {
    use arrow_array::Array;
    use arrow_array::builder::{ListBuilder, StringBuilder};

    let list_batch = |empty_instead_of_null: bool| {
        let mut builder = ListBuilder::new(StringBuilder::new());
        builder.values().append_value("a");
        if empty_instead_of_null {
            builder.values().append_value("");
        } else {
            builder.values().append_null();
        }
        builder.append(true);
        let array = builder.finish();
        let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "arr",
            array.data_type().clone(),
            true,
        )]);
        RecordBatch::try_new(
            std::sync::Arc::new(schema),
            vec![std::sync::Arc::new(array)],
        )
        .unwrap()
    };

    let columns = vec!["arr".to_string()];
    let with_null = render_rows(&list_batch(false), &columns, "test").unwrap();
    let with_empty = render_rows(&list_batch(true), &columns, "test").unwrap();

    assert!(
        with_null[0].contains(NULL_TOKEN),
        "a null element must render as the null token, got {:?}",
        with_null[0]
    );
    assert_ne!(
        with_null, with_empty,
        "a null list element and an empty one rendered identically, so a \
         null-vs-empty divergence inside a container would compare equal"
    );
}

/// What one pass over the corpus found: the disagreements no [`KNOWN`] entry
/// explains, which entries did explain something, and what was skipped.
struct SweepResult {
    reported: Vec<String>,
    entry_used: Vec<bool>,
    without_gold: Vec<String>,
    with_options: Vec<String>,
}

/// Read every fixture that ships gold under each `(reader version, merge by position)` pair.
/// Option cases run only when merging by key: their gold was taken without record positions.
async fn sweep(reader_versions: &[(&'static str, bool)]) -> SweepResult {
    let fixtures = all_fixtures();
    let mut without_gold: Vec<String> = Vec::new();
    let mut with_options: Vec<String> = Vec::new();
    let mut all_failures: Vec<(TableFormat, Failure)> = Vec::new();
    let mut compared: HashMap<String, usize> = HashMap::new();
    let mut case_compared: HashMap<&str, usize> = HashMap::new();

    for fixture in &fixtures {
        if !fixture.has_gold() {
            without_gold.push(fixture.label());
            continue;
        }

        let mut failures: Vec<Failure> = Vec::new();

        for &(reader_version, merge_by_position) in reader_versions {
            let label = if merge_by_position {
                format!("{reader_version}+positions")
            } else {
                reader_version.to_string()
            };
            let path = fixture.table_path.clone();
            let gold_dir = fixture.gold_dir(merge_by_position);
            let counter = compared.entry(label).or_default();
            record(
                &mut failures,
                counter,
                Failure {
                    fixture: fixture.name.clone(),
                    case: None,
                    reader_version,
                    merge_by_position,
                    message: String::new(),
                },
                async move { compare_owned(&path, &gold_dir, reader_version, merge_by_position).await },
            )
            .await;
        }

        // The option snapshots were taken without record positions.
        if fixture.has_option_cases() && reader_versions.iter().any(|&(_, positions)| !positions) {
            with_options.push(fixture.label());
            let manifest = match read_option_manifest(&fixture.options_dir_owned) {
                Ok(manifest) => manifest,
                Err(e) => {
                    // A malformed manifest is not a comparison failure that can
                    // be explained away; it means the fixture is wrong.
                    panic!("{}: {e}", fixture.label());
                }
            };
            for case in &manifest.cases {
                for &(reader_version, positions) in reader_versions {
                    if positions {
                        continue;
                    }
                    let path = fixture.table_path.clone();
                    let options_dir = fixture.options_dir_owned.clone();
                    let case = case.clone();
                    let case_name = case.name.clone();
                    let counter = case_compared.entry(reader_version).or_default();
                    record(
                        &mut failures,
                        counter,
                        Failure {
                            fixture: fixture.name.clone(),
                            case: Some(case_name),
                            reader_version,
                            merge_by_position: false,
                            message: String::new(),
                        },
                        async move {
                            compare_option_case_owned(&path, options_dir, case, reader_version)
                                .await
                        },
                    )
                    .await;
                }
            }
        }

        all_failures.extend(failures.into_iter().map(|f| (fixture.format, f)));
    }

    // An entry that matches nothing describes a disagreement that is gone, so it has to go too.
    let mut entry_used = vec![false; KNOWN.len()];
    let mut reported: Vec<String> = Vec::new();
    for (format, failure) in &all_failures {
        match KNOWN.iter().position(|known| known.covers(failure)) {
            Some(index) => entry_used[index] = true,
            None => reported.push(failure.describe(*format)),
        }
    }

    let counts: Vec<String> = reader_versions
        .iter()
        .map(|&(reader_version, positions)| {
            let label = if positions {
                format!("{reader_version}+positions")
            } else {
                reader_version.to_string()
            };
            let n = compared.get(&label).copied().unwrap_or(0);
            format!("{label} {n}")
        })
        .collect();
    println!(
        "compared {} fixtures — {}; {} without gold",
        fixtures.len() - without_gold.len(),
        counts.join(", "),
        without_gold.len(),
    );
    println!(
        "option cases on {} fixtures — version 1 {}, version 2 {}",
        with_options.len(),
        case_compared.get("1").copied().unwrap_or(0),
        case_compared.get("2").copied().unwrap_or(0),
    );

    SweepResult {
        reported,
        entry_used,
        without_gold,
        with_options,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_fixture_matches_hudi_on_both_reader_versions() {
    let versions: Vec<(&str, bool)> = READER_VERSIONS.iter().map(|&v| (v, false)).collect();
    let SweepResult {
        reported,
        entry_used,
        mut without_gold,
        mut with_options,
    } = sweep(&versions).await;

    // Coverage first: a fixture that silently stopped being compared would
    // otherwise look like a pass.
    without_gold.sort();
    let without_gold: Vec<&str> = without_gold.iter().map(String::as_str).collect();
    assert_eq!(
        without_gold, EXPECTED_WITHOUT_GOLD,
        "the set of fixtures shipping no gold_data changed; update \
         EXPECTED_WITHOUT_GOLD with the reason"
    );
    with_options.sort();
    let with_options: Vec<&str> = with_options.iter().map(String::as_str).collect();
    assert_eq!(
        with_options, EXPECTED_OPTION_FIXTURES,
        "the set of fixtures shipping a gold_options manifest changed; update \
         EXPECTED_OPTION_FIXTURES"
    );

    assert!(
        reported.is_empty(),
        "{} comparison(s) disagree with Hudi for a reason not on the known list:\n  {}",
        reported.len(),
        reported.join("\n  ")
    );

    let stale: Vec<String> = KNOWN
        .iter()
        .zip(&entry_used)
        .filter(|(_, used)| !**used)
        .map(|(known, _)| {
            format!(
                "{} reader version '{}': {}",
                known.fixture, known.reader_version, known.reason
            )
        })
        .collect();
    assert!(
        stale.is_empty(),
        "{} known-disagreement entr(ies) matched nothing — the disagreement is \
         gone, so remove them:\n  {}",
        stale.len(),
        stale.join("\n  ")
    );
}

/// The fixture that tells the two merges apart: without it the position sweep would still pass
/// if position merge fell back to key merge. Both expected answers are Hudi's own.
#[tokio::test(flavor = "multi_thread")]
async fn merging_by_position_and_by_key_disagree_on_duplicate_record_keys() {
    let fixture = QuickstartTripsTable::MorLayoutDuplicateKeys;
    let table_path = fixture.path(TableFormat::MorAvro);
    let by_key = fixture.gold_dir(TableFormat::MorAvro);
    let by_position = fixture
        .gold_positions_dir(TableFormat::MorAvro)
        .expect("the duplicate-key fixture ships a position-merge snapshot");

    let rows = |gold: &str| {
        let batch = hudi_test::gold::read_gold_parquet(gold).expect("gold readable");
        let columns = vec!["id".to_string(), "val".to_string()];
        render_rows(&batch, &columns, "gold").expect("gold renderable")
    };
    assert_eq!(
        rows(&by_key),
        vec![
            "k1 | k1-row-b",
            "k1 | k1-updated",
            "k2 | k2-row-b",
            "k2 | k2-row-c",
            "k3 | k3-row-a",
        ],
        "merging by key leaves a stale k1 row and two undeleted k2 rows"
    );
    assert_eq!(
        rows(&by_position),
        vec!["k1 | k1-updated", "k1 | k1-updated", "k3 | k3-row-a"],
        "merging by position reaches every duplicate"
    );

    // And the reader lands on whichever of the two it was asked for.
    compare_owned(&table_path, &by_key, "2", false)
        .await
        .expect("version 2 merging by key must match Hudi merging by key");
    compare_owned(&table_path, &by_position, "2", true)
        .await
        .expect("version 2 merging by position must match Hudi merging by position");
}

/// Only version 2 runs, since version 1 has no position-based merge. The duplicate-key fixture
/// compares with its `gold_positions/` snapshot, every other one with `gold_data/`.
#[tokio::test(flavor = "multi_thread")]
async fn every_fixture_matches_hudi_when_merging_by_record_position() {
    // No entry on the known list describes a position-merged read, so anything
    // this reports is unexplained by construction.
    let SweepResult { reported, .. } = sweep(&[("2", true)]).await;

    assert!(
        reported.is_empty(),
        "{} comparison(s) disagree with Hudi under position-based merge:\n  {}",
        reported.len(),
        reported.join("\n  ")
    );
}

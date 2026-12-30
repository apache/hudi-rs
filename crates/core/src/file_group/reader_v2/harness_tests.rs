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

//! End-to-end tests for `HoodieFileGroupReader`, driven by the declarative harness in
//! `harness.rs`. Every case checks the full output; `crates/test/data/` describes the fixtures.

use super::harness as fg_harness;
use crate::config::table::HudiTableConfig;
use crate::error::Result;
use crate::fg_case_test;
use crate::file_group::reader_v2::MAX_INSTANT_TIME;
use crate::file_group::reader_v2::engine::HoodieFileGroupReader;
use crate::file_group::reader_v2::input_split::InputSplit;
use crate::file_group::reader_v2::read_stats::HoodieReadStats;
use crate::file_group::reader_v2::reader_context::ReaderContext;
use crate::file_group::reader_v2::reader_parameters::ReaderParameters;
use crate::file_group::reader_v2::schema_handler::FileGroupReaderSchemaHandler;
use crate::timeline::selector::InstantRange;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use fg_harness::{Expected, FgReaderCase, FilterPredicate, RowFilterSpec, SchemaSpec};
use hudi_test::QuickstartTripsTable;
use std::sync::Arc;

/// city=sf merge case — the template other cases follow; also reused by the
/// harness self-test below.
fn case_sf_merge() -> FgReaderCase {
    FgReaderCase {
        name: "v9_mor_commit_time_sf_merge",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73"],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"], &["2", "Bob", "25"]],
        },
        ..Default::default()
    }
}

fg_case_test!(harness_v9_mor_commit_time_sf_merge, case_sf_merge());

/// Harness self-test: a poisoned expectation MUST be rejected. This proves
/// the harness can fail — guarding against a runner that vacuously passes.
#[tokio::test]
async fn harness_self_test_detects_wrong_expectation() {
    let mut case = case_sf_merge();
    case.name = "self_test_poisoned";
    case.expected = Expected::Rows {
        sort_key: "id",
        columns: &["id", "name", "age"],
        rows: &[&["1", "Alice", "30"], &["2", "Bob", "25"]], // wrong: claims id=1 not updated
    };
    let result = fg_harness::try_run_case(&case).await;
    let err = result.expect_err("poisoned case must fail");
    assert!(
        err.contains("mismatch"),
        "error should pinpoint the cell mismatch, got: {err}"
    );
}

fg_case_test!(
    harness_v9_mor_commit_time_nyc_merge,
    FgReaderCase {
        name: "v9_mor_commit_time_nyc_merge",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=nyc",
        base_file: "cae699a1-42f7-4226-9bd3-7f0e49496028-0_3-13-36_20260408053032350.parquet",
        log_files: &[".cae699a1-42f7-4226-9bd3-7f0e49496028-0_20260408053037787.log.1_3-27-76"],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["3", "Carol-V2", "36"], &["4", "Dave", "28"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_v9_mor_commit_time_chi_merge,
    FgReaderCase {
        name: "v9_mor_commit_time_chi_merge",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=chi",
        base_file: "8fb566bd-0f0d-45ee-9f4b-391c1ceb9dda-0_2-13-35_20260408053032350.parquet",
        log_files: &[".8fb566bd-0f0d-45ee-9f4b-391c1ceb9dda-0_20260408053037787.log.1_2-27-75"],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["5", "Eve-V2", "33"], &["6", "Frank", "40"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_v9_mor_commit_time_la_merge,
    FgReaderCase {
        name: "v9_mor_commit_time_la_merge",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=la",
        base_file: "31d2005b-4c79-46f4-aca5-6519809b2503-0_1-13-34_20260408053032350.parquet",
        log_files: &[".31d2005b-4c79-46f4-aca5-6519809b2503-0_20260408053037787.log.1_1-27-74"],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["7", "Grace-V2", "28"], &["8", "Hank", "45"]],
        },
        ..Default::default()
    }
);

/// The hard cap on merge memory, spelled as an operator sets it.
const MERGE_MAX_PEAK_SIZE_KEY: &str = "hoodie.memory.merge.max.peak.size";

// The first log file deletes ids 0-2. A delete has no source batch to evict, so spilling cannot
// free it.
const CAP_FIXTURE_BASE: &str =
    "960a29a0-0f78-401d-85b1-1cbc44b34121-0_0-846-1597_20260409002001492.parquet";
const CAP_FIXTURE_LOGS: &[&str] = &[
    ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002002957.log.1_0-868-1644",
    ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002003963.log.1_0-890-1691",
];

// 100 bytes is less than the resident deletes take.
fg_case_test!(
    harness_v9_mor_peak_cap_fires_loud,
    FgReaderCase {
        name: "v9_mor_peak_cap_fires_loud",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: CAP_FIXTURE_BASE,
        log_files: CAP_FIXTURE_LOGS,
        reader_config: &[(MERGE_MAX_PEAK_SIZE_KEY, "100")],
        expected: Expected::ErrContains(MERGE_MAX_PEAK_SIZE_KEY),
        ..Default::default()
    }
);

fg_case_test!(
    harness_v9_mor_peak_cap_unset_is_noop,
    FgReaderCase {
        name: "v9_mor_peak_cap_unset_is_noop",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: CAP_FIXTURE_BASE,
        log_files: CAP_FIXTURE_LOGS,
        reader_config: &[],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[
                &["3", "C", "30.0"],
                &["4", "D2", "45.0"],
                &["5", "E2", "55.0"],
                &["6", "F2", "65.0"],
            ],
        },
        ..Default::default()
    }
);

// Base-file-only (no-merge) path: `log_files: &[]` bypasses merge entirely;
// original inserted values must come back unchanged.
fg_case_test!(
    harness_v9_mor_base_only_read,
    FgReaderCase {
        name: "v9_mor_base_only_read",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice", "30"], &["2", "Bob", "25"]],
        },
        ..Default::default()
    }
);

// The projection narrows the decode of the Avro data block to the merge columns.
fn requested_name() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new("name", DataType::Utf8, true)]))
}

fg_case_test!(
    harness_v9_mor_nonpart_multi_log_projected,
    FgReaderCase {
        name: "v9_mor_nonpart_multi_log_projected",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: "960a29a0-0f78-401d-85b1-1cbc44b34121-0_0-846-1597_20260409002001492.parquet",
        log_files: &[
            ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002002957.log.1_0-868-1644",
            ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002003963.log.1_0-890-1691",
        ],
        schema: SchemaSpec::Projection(requested_name()),
        expect_output_columns: Some(&["name"]),
        expected: Expected::Rows {
            sort_key: "name",
            columns: &["name"],
            rows: &[&["C"], &["D2"], &["E2"], &["F2"]],
        },
        ..Default::default()
    }
);

// The projection leaves out the ordering field, which the merge still needs: `a`'s update and
// `c`'s delete are stale and lose to the base rows.
fn requested_uuid_rider() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("uuid", DataType::Utf8, true),
        Field::new("rider", DataType::Utf8, true),
    ]))
}

fg_case_test!(
    harness_v9_mor_event_time_stale_projected,
    FgReaderCase {
        name: "v9_mor_event_time_stale_projected",
        fixture: QuickstartTripsTable::MorEventTimeStale,
        partition: "",
        base_file: "f976acb5-35fb-4fad-b5c4-c3a67fc999b1-0_0-3-6_20260815150804768.parquet",
        log_files: &[
            ".f976acb5-35fb-4fad-b5c4-c3a67fc999b1-0_20260815150808127.log.1_0-8-11",
            ".f976acb5-35fb-4fad-b5c4-c3a67fc999b1-0_20260815150810419.log.1_0-13-16",
            ".f976acb5-35fb-4fad-b5c4-c3a67fc999b1-0_20260815150811648.log.1_0-27-26",
            ".f976acb5-35fb-4fad-b5c4-c3a67fc999b1-0_20260815150812795.log.1_0-41-36",
        ],
        schema: SchemaSpec::Projection(requested_uuid_rider()),
        expect_output_columns: Some(&["uuid", "rider"]),
        merge_mode: Some("EVENT_TIME_ORDERING"),
        expected: Expected::Rows {
            sort_key: "uuid",
            columns: &["uuid", "rider"],
            rows: &[&["a", "rider-A"], &["b", "fresh-B"], &["c", "rider-C"]],
        },
        ..Default::default()
    }
);

// Log 1 is a delete block for ids 0-2, log 2 an Avro data block that updates ids 4-6.
fg_case_test!(
    harness_v9_mor_nonpart_multi_log,
    FgReaderCase {
        name: "v9_mor_nonpart_multi_log",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: "960a29a0-0f78-401d-85b1-1cbc44b34121-0_0-846-1597_20260409002001492.parquet",
        log_files: &[
            ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002002957.log.1_0-868-1644",
            ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002003963.log.1_0-890-1691",
        ],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[
                &["3", "C", "30.0"],
                &["4", "D2", "45.0"],
                &["5", "E2", "55.0"],
                &["6", "F2", "65.0"],
            ],
        },
        // id=3 exists only in the base file, so it is not counted.
        expect_stats: Some(|s| {
            if s.num_deletes != 3 {
                return Err(format!("expected num_deletes=3, got {}", s.num_deletes));
            }
            if s.num_updates != 3 {
                return Err(format!("expected num_updates=3, got {}", s.num_updates));
            }
            if s.num_inserts != 0 {
                return Err(format!("expected num_inserts=0, got {}", s.num_inserts));
            }
            Ok(())
        }),
        ..Default::default()
    }
);

// Log compaction layout: 1 file group, NO base file, 5 log files including a
// compacted log block. Validated against gold (Spark SELECT * snapshot).
fg_case_test!(
    harness_log_compaction,
    FgReaderCase {
        name: "log_compaction",
        fixture: QuickstartTripsTable::MorLayoutLogCompaction,
        partition: "",
        base_file: "",
        log_files: &[
            ".7483a08a-02f1-4510-bc1d-1317924f4189-0_20260409030511461.log.1_0-16-23",
            ".7483a08a-02f1-4510-bc1d-1317924f4189-0_20260409030518232.log.1_0-30-49",
            ".7483a08a-02f1-4510-bc1d-1317924f4189-0_20260409030519923.log.1_0-44-78",
            ".7483a08a-02f1-4510-bc1d-1317924f4189-0_20260409030521407.log.1_0-58-110",
            ".7483a08a-02f1-4510-bc1d-1317924f4189-0_20260409030522412.log.1_0-67-128",
        ],
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

// Log-only layout: NO base file, 3 log files (insert + update + delete block);
// k3 deleted. Validated against gold.
fg_case_test!(
    harness_log_only,
    FgReaderCase {
        name: "log_only",
        fixture: QuickstartTripsTable::MorLayoutLogOnly,
        partition: "",
        base_file: "",
        log_files: &[
            ".7787bafe-f674-4382-85f7-a94177194136-0_20260409030525348.log.1_0-102-176",
            ".7787bafe-f674-4382-85f7-a94177194136-0_20260409030527298.log.1_0-116-202",
            ".7787bafe-f674-4382-85f7-a94177194136-0_20260409030528554.log.1_0-130-231",
        ],
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

// Mixed column types (int/string/double/array/map/...): base + 2 logs
// (update + delete); k3 deleted. Validated against gold.
fg_case_test!(
    harness_mixed_column_types,
    FgReaderCase {
        name: "mixed_column_types",
        fixture: QuickstartTripsTable::MorLayoutColumnProjection,
        partition: "",
        base_file: "78076137-b2c4-410d-8473-3d6366ae0985-0_0-165-279_20260409030530945.parquet",
        log_files: &[
            ".78076137-b2c4-410d-8473-3d6366ae0985-0_20260409030532996.log.1_0-179-305",
            ".78076137-b2c4-410d-8473-3d6366ae0985-0_20260409030534379.log.1_0-193-334",
        ],
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

// All data types incl. logical types: base + 3 logs (update + delete + update);
// k4 deleted. Validated against gold.
fg_case_test!(
    harness_all_data_types,
    FgReaderCase {
        name: "all_data_types",
        fixture: QuickstartTripsTable::MorLayoutAllDataTypes,
        partition: "",
        base_file: "c887c1e8-5fb9-475e-8171-769c5cf10c61-0_0-240-395_20260409030537482.parquet",
        log_files: &[
            ".c887c1e8-5fb9-475e-8171-769c5cf10c61-0_20260409030539332.log.1_0-254-421",
            ".c887c1e8-5fb9-475e-8171-769c5cf10c61-0_20260409030540482.log.1_0-268-450",
            ".c887c1e8-5fb9-475e-8171-769c5cf10c61-0_20260409030541620.log.1_0-282-482",
        ],
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

fn requested_id_name() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
    ]))
}

// The data schema comes from the base file's footer.
fg_case_test!(
    harness_projection_via_schema_handler,
    FgReaderCase {
        name: "projection_via_schema_handler",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73"],
        schema: SchemaSpec::Projection(requested_id_name()),
        expect_output_columns: Some(&["id", "name"]),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name"],
            rows: &[&["1", "Alice-V2"], &["2", "Bob"]],
        },
        ..Default::default()
    }
);

// The schemas are on `ReaderContext.schema_handler`, and the reader gets no explicit ones.
fg_case_test!(
    harness_projection_via_builder,
    FgReaderCase {
        name: "projection_via_builder",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73"],
        schema: SchemaSpec::BuilderProjection(requested_id_name()),
        expect_output_columns: Some(&["id", "name"]),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name"],
            rows: &[&["1", "Alice-V2"], &["2", "Bob"]],
        },
        ..Default::default()
    }
);

// COW path (no log files) through the builder: `generate_required_schema`
// returns requested as-is; output must be exactly [id, age], original values.
fg_case_test!(
    harness_cow_projection_via_builder,
    FgReaderCase {
        name: "cow_projection_via_builder",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[],
        schema: SchemaSpec::BuilderProjection(Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("age", DataType::Int32, true),
        ]))),
        expect_output_columns: Some(&["id", "age"]),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "age"],
            rows: &[&["1", "30"], &["2", "25"]],
        },
        ..Default::default()
    }
);

// Minimal projection: single user column; merge-internal fields
// (_hoodie_record_key etc.) added internally must be stripped from output.
fg_case_test!(
    harness_mor_single_column_projection_via_builder,
    FgReaderCase {
        name: "mor_single_column_projection_via_builder",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73"],
        schema: SchemaSpec::BuilderProjection(Arc::new(Schema::new(vec![Field::new(
            "name",
            DataType::Utf8,
            true
        ),]))),
        expect_output_columns: Some(&["name"]),
        expected: Expected::Rows {
            sort_key: "name",
            columns: &["name"],
            rows: &[&["Alice-V2"], &["Bob"]],
        },
        ..Default::default()
    }
);

#[test]
fn test_component_required_schema_is_pruned_not_full() {
    let table_schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("_hoodie_commit_time", DataType::Utf8, true),
        Field::new("_hoodie_commit_seqno", DataType::Utf8, true),
        Field::new("_hoodie_record_key", DataType::Utf8, true),
        Field::new("_hoodie_partition_path", DataType::Utf8, true),
        Field::new("_hoodie_file_name", DataType::Utf8, true),
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int32, true),
        Field::new("ts", DataType::Utf8, true),
    ]));

    let requested_schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
    ]));

    let mut handler = FileGroupReaderSchemaHandler::new()
        .with_table_schema(table_schema.clone())
        .with_data_schema(table_schema)
        .with_requested_schema(requested_schema);

    let mut props = std::collections::HashMap::new();
    props.insert(
        "hoodie.table.precombine.field".to_string(),
        "ts".to_string(),
    );
    props.insert(
        "hoodie.table.recordkey.fields".to_string(),
        "_hoodie_record_key".to_string(),
    );

    handler
        .prepare_required_schema(
            true, // has_log_files (MOR)
            &["_hoodie_record_key".to_string()],
            &[], // no ordering fields for COMMIT_TIME_ORDERING
            &props,
            false,
            "COMMIT_TIME_ORDERING",
        )
        .unwrap();

    let required = handler
        .required_schema
        .as_ref()
        .expect("required_schema should be computed");
    let required_cols: Vec<&str> = required
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();

    // Must include user-requested columns.
    assert!(required_cols.contains(&"id"), "must include requested 'id'");
    assert!(
        required_cols.contains(&"name"),
        "must include requested 'name'"
    );

    // Must include merge-mandatory field.
    assert!(
        required_cols.contains(&"_hoodie_record_key"),
        "must include _hoodie_record_key for merge"
    );

    // Must NOT include columns that are neither requested nor mandatory.
    assert!(
        !required_cols.contains(&"age"),
        "should NOT include 'age' — not requested and not mandatory"
    );
    assert!(
        !required_cols.contains(&"ts"),
        "should NOT include 'ts' — not requested, not mandatory \
         (COMMIT_TIME_ORDERING does not require ordering fields)"
    );
    assert!(
        !required_cols.contains(&"_hoodie_commit_seqno"),
        "should NOT include _hoodie_commit_seqno — not mandatory"
    );
    assert!(
        !required_cols.contains(&"_hoodie_partition_path"),
        "should NOT include _hoodie_partition_path — not mandatory"
    );
    assert!(
        !required_cols.contains(&"_hoodie_file_name"),
        "should NOT include _hoodie_file_name — not mandatory"
    );

    // output_converter should exist because required ≠ requested.
    assert!(
        handler.get_output_converter().is_some(),
        "output_converter should be Some because required_schema has more \
         columns than requested_schema"
    );
}

#[test]
fn test_component_cow_required_equals_requested() {
    let table_schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("_hoodie_commit_time", DataType::Utf8, true),
        Field::new("_hoodie_record_key", DataType::Utf8, true),
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int32, true),
    ]));

    let requested_schema: SchemaRef =
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));

    let mut handler = FileGroupReaderSchemaHandler::new()
        .with_table_schema(table_schema.clone())
        .with_data_schema(table_schema)
        .with_requested_schema(requested_schema.clone());

    handler
        .prepare_required_schema(
            false, // no log files (COW)
            &["_hoodie_record_key".to_string()],
            &[],
            &std::collections::HashMap::new(),
            false,
            "COMMIT_TIME_ORDERING",
        )
        .unwrap();

    let required = handler.required_schema.as_ref().unwrap();
    assert_eq!(
        required, &requested_schema,
        "COW: required_schema should equal requested_schema exactly"
    );

    // No output converter needed (required == requested).
    assert!(
        handler.get_output_converter().is_none(),
        "COW: no output converter when required == requested"
    );
}

#[tokio::test]
async fn test_component_builder_uses_reader_context_schema_handler() -> Result<()> {
    let table_path = QuickstartTripsTable::V9Mor8I4UCommitTime.path_to_mor_avro();
    let (_hudi_configs, storage) = fg_harness::create_configs_and_storage(&table_path).await?;

    let base_file =
        "city=sf/fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet";

    // Read the full parquet schema.
    let full_schema: SchemaRef = Arc::new(
        crate::file_group::base_file::parquet::ParquetBaseFileReader::new(storage.clone())
            .get_schema(base_file)
            .await?,
    );
    let full_col_count = full_schema.fields().len();

    // Request only 2 columns.
    let requested_schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
    ]));

    let schema_handler = FileGroupReaderSchemaHandler::new()
        .with_table_schema(full_schema.clone())
        .with_data_schema(full_schema)
        .with_requested_schema(requested_schema);

    let mut reader_context = ReaderContext::empty();
    reader_context.latest_commit_time = MAX_INSTANT_TIME.to_string();
    reader_context.merge_mode = "COMMIT_TIME_ORDERING".to_string();
    reader_context.table_config.insert(
        HudiTableConfig::OrderingFields.as_ref().to_string(),
        "ts".to_string(),
    );
    reader_context.rebuild_record_context("city=sf".to_string());
    reader_context.schema_handler = schema_handler;

    // COW path (no log files) — simplest case.
    let input_split = InputSplit::new(
        Some(base_file.to_string()),
        None,
        Vec::new(),
        "city=sf".to_string(),
    );

    // Build via builder — no explicit schemas.
    let mut reader = HoodieFileGroupReader::builder()
        .with_reader_context(Arc::new(reader_context))
        .with_storage(storage)
        .with_input_split(input_split)
        .with_reader_parameters(ReaderParameters::default())
        .build()?;

    let result = reader.read().await?;

    // The base parquet has many columns, but output should have only 2.
    assert!(
        full_col_count > 2,
        "parquet should have more than 2 columns (has {full_col_count})"
    );
    assert_eq!(
        result.num_columns(),
        2,
        "builder path with schema_handler: output should have only 2 columns, \
         not all {full_col_count} parquet columns"
    );

    let schema = result.schema();
    let output_col_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(output_col_names, vec!["id", "name"]);

    Ok(())
}

/// Table Avro schema of the `table_null_containers` fixture, verbatim from the
/// `parquet.avro.schema` entry of the base file's footer.
const NULL_CONTAINERS_AVRO_JSON: &str = r#"{"type":"record","name":"h2_record","namespace":"hoodie.h2","fields":[{"name":"_hoodie_commit_time","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_commit_seqno","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_record_key","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_partition_path","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_file_name","type":["null","string"],"doc":"","default":null},{"name":"id","type":["null","int"],"default":null},{"name":"arr_null_elem","type":["null",{"type":"array","items":["null","int"]}],"default":null},{"name":"map_null_val","type":["null",{"type":"map","values":["null","int"]}],"default":null},{"name":"st_null_field","type":["null",{"type":"record","name":"st_null_field","namespace":"hoodie.h2.h2_record","fields":[{"name":"a","type":["null","int"],"default":null},{"name":"b","type":["null","string"],"default":null}]}],"default":null},{"name":"arr_empty","type":["null",{"type":"array","items":["null","string"]}],"default":null},{"name":"map_empty","type":["null",{"type":"map","values":["null","int"]}],"default":null},{"name":"emptyinit_arr","type":["null",{"type":"array","items":["null","int"]}],"default":null},{"name":"ts","type":["null","long"],"default":null}]}"#;

/// `(id, values)` of an int array column, sorted by id. Panics on a missing or mistyped column.
fn id_to_int_array(
    batch: &arrow_array::RecordBatch,
    col_name: &str,
) -> Vec<(i32, Vec<Option<i32>>)> {
    use arrow_array::{Array, Int32Array, ListArray};
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let arrs = batch
        .column_by_name(col_name)
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap_or_else(|| panic!("{col_name} must be a ListArray"));
    let mut rows: Vec<(i32, Vec<Option<i32>>)> = (0..batch.num_rows())
        .map(|row| {
            let values = arrs.value(row);
            let values = values.as_any().downcast_ref::<Int32Array>().unwrap();
            (ids.value(row), values.iter().collect())
        })
        .collect();
    rows.sort_by_key(|(id, _)| *id);
    rows
}

/// `(id, list-of-nullable-strings)` rows, keyed and sorted by id.
type IdStrListRows = Vec<(i32, Vec<Option<String>>)>;
/// `(id, map entries as (key, nullable-value))` rows, keyed and sorted by id.
type IdIntMapRows = Vec<(i32, Vec<(String, Option<i32>)>)>;
/// `(id, struct {a, b} as nullable fields)` rows, keyed and sorted by id.
type IdStructAbRows = Vec<(i32, (Option<i32>, Option<String>))>;

/// Extract (id -> Vec<Option<String>>) for a STRING-array (`list<utf8>`) column,
/// sorted by id. Same narrow contract as [`id_to_int_array`].
fn id_to_str_array(batch: &arrow_array::RecordBatch, col_name: &str) -> IdStrListRows {
    use arrow_array::{Array, Int32Array, ListArray, StringArray};
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let arrs = batch
        .column_by_name(col_name)
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap_or_else(|| panic!("{col_name} must be a ListArray"));
    let mut rows: IdStrListRows = (0..batch.num_rows())
        .map(|row| {
            let values = arrs.value(row);
            let values = values.as_any().downcast_ref::<StringArray>().unwrap();
            (
                ids.value(row),
                values.iter().map(|v| v.map(str::to_string)).collect(),
            )
        })
        .collect();
    rows.sort_by_key(|(id, _)| *id);
    rows
}

/// `(id, entries)` of a `map<string, int>` column, sorted by id. A null value is `None`.
fn id_to_int_map(batch: &arrow_array::RecordBatch, col_name: &str) -> IdIntMapRows {
    use arrow_array::{Array, Int32Array, MapArray, StringArray};
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let maps = batch
        .column_by_name(col_name)
        .unwrap()
        .as_any()
        .downcast_ref::<MapArray>()
        .unwrap_or_else(|| panic!("{col_name} must be a MapArray"));
    let mut rows: IdIntMapRows = (0..batch.num_rows())
        .map(|row| {
            let entries = maps.value(row);
            let keys = entries
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let vals = entries
                .column(1)
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            let pairs = (0..entries.len())
                .map(|i| {
                    (
                        keys.value(i).to_string(),
                        (!vals.is_null(i)).then(|| vals.value(i)),
                    )
                })
                .collect();
            (ids.value(row), pairs)
        })
        .collect();
    rows.sort_by_key(|(id, _)| *id);
    rows
}

/// `(id, (a, b))` of the `st_null_field` struct column, sorted by id. A null field is `None`.
fn id_to_struct_ab(batch: &arrow_array::RecordBatch, col_name: &str) -> IdStructAbRows {
    use arrow_array::{Array, Int32Array, StringArray, StructArray};
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let st = batch
        .column_by_name(col_name)
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap_or_else(|| panic!("{col_name} must be a StructArray"));
    let a = st
        .column_by_name("a")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let b = st
        .column_by_name("b")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let mut rows: IdStructAbRows = (0..batch.num_rows())
        .map(|row| {
            let av = (!a.is_null(row)).then(|| a.value(row));
            let bv = (!b.is_null(row)).then(|| b.value(row).to_string());
            (ids.value(row), (av, bv))
        })
        .collect();
    rows.sort_by_key(|(id, _)| *id);
    rows
}

fn validate_null_containers(batch: &arrow_array::RecordBatch) -> std::result::Result<(), String> {
    // Row count is enforced by the harness (Expected::Custom { rows: 12, .. }).
    // arr_null_elem: id=1 updated via log to [1, NULL, 3]; others keep [id, id+1].
    let mut expected: Vec<(i32, Vec<Option<i32>>)> = vec![(1, vec![Some(1), None, Some(3)])];
    expected.extend((2..=12).map(|id| (id, vec![Some(id), Some(id + 1)])));
    let actual = id_to_int_array(batch, "arr_null_elem");
    if actual != expected {
        return Err(format!(
            "arr_null_elem mismatch:\n actual={actual:?}\n expected={expected:?}"
        ));
    }
    // emptyinit_arr stays an empty (non-null) array on every row.
    let expected_empty: Vec<(i32, Vec<Option<i32>>)> = (1..=12).map(|id| (id, vec![])).collect();
    let actual_empty = id_to_int_array(batch, "emptyinit_arr");
    if actual_empty != expected_empty {
        return Err(format!("emptyinit_arr mismatch: {actual_empty:?}"));
    }
    // ts: id=1 bumped to 101 by the update; all others keep ts=id.
    let ids = batch
        .column_by_name("id")
        .ok_or("no id column")?
        .as_any()
        .downcast_ref::<arrow_array::Int32Array>()
        .ok_or("id not Int32")?;
    let tss = batch
        .column_by_name("ts")
        .ok_or("no ts column")?
        .as_any()
        .downcast_ref::<arrow_array::Int64Array>()
        .ok_or("ts not Int64")?;
    let mut ts_rows: Vec<(i32, i64)> = ids
        .iter()
        .zip(tss.iter())
        .map(|(id, ts)| (id.unwrap(), ts.unwrap()))
        .collect();
    ts_rows.sort_by_key(|(id, _)| *id);
    let expected_ts: Vec<(i32, i64)> = std::iter::once((1, 101i64))
        .chain((2..=12).map(|id| (id, id as i64)))
        .collect();
    if ts_rows != expected_ts {
        return Err(format!("ts mismatch: {ts_rows:?}"));
    }
    // map_null_val and map_empty: each row id carries the single entry
    // {"k{id}": id} (the id=1 update keeps the same entry — see decoded log).
    let expected_map: IdIntMapRows = (1..=12)
        .map(|id| (id, vec![(format!("k{id}"), Some(id))]))
        .collect();
    let actual_map_null = id_to_int_map(batch, "map_null_val");
    if actual_map_null != expected_map {
        return Err(format!(
            "map_null_val mismatch:\n actual={actual_map_null:?}\n expected={expected_map:?}"
        ));
    }
    let actual_map_empty = id_to_int_map(batch, "map_empty");
    if actual_map_empty != expected_map {
        return Err(format!(
            "map_empty mismatch:\n actual={actual_map_empty:?}\n expected={expected_map:?}"
        ));
    }
    // arr_empty: each row id carries the single-element list ["v{id}"].
    let expected_arr_empty: IdStrListRows = (1..=12)
        .map(|id| (id, vec![Some(format!("v{id}"))]))
        .collect();
    let actual_arr_empty = id_to_str_array(batch, "arr_empty");
    if actual_arr_empty != expected_arr_empty {
        return Err(format!(
            "arr_empty mismatch:\n actual={actual_arr_empty:?}\n expected={expected_arr_empty:?}"
        ));
    }
    // st_null_field: each row id carries the struct {a: id, b: "b{id}"}.
    let expected_st: IdStructAbRows = (1..=12)
        .map(|id| (id, (Some(id), Some(format!("b{id}")))))
        .collect();
    let actual_st = id_to_struct_ab(batch, "st_null_field");
    if actual_st != expected_st {
        return Err(format!(
            "st_null_field mismatch:\n actual={actual_st:?}\n expected={expected_st:?}"
        ));
    }
    Ok(())
}

// The log update carries `[1, NULL, 3]`, and no array in the base file holds a NULL.
fn case_null_containers() -> FgReaderCase {
    let avro_derived: SchemaRef = Arc::new(
        crate::schema::resolver::avro_json_to_arrow_schema(NULL_CONTAINERS_AVRO_JSON)
            .expect("fixture avro schema must parse"),
    );
    FgReaderCase {
        name: "null_container_elements",
        fixture: QuickstartTripsTable::MorLayoutNullContainers,
        partition: "",
        base_file: "11e826d2-dd6e-4463-b65a-2924f2faf501-0_0-290-1002_20260602220651604.parquet",
        log_files: &[".11e826d2-dd6e-4463-b65a-2924f2faf501-0_20260602220652266.log.1_0-299-1016"],
        schema: SchemaSpec::Explicit {
            data: avro_derived.clone(),
            requested: avro_derived,
        },
        expected: Expected::Custom {
            rows: 12,
            validate: validate_null_containers,
        },
        ..Default::default()
    }
}

fg_case_test!(harness_null_container_elements, case_null_containers());

// Unhappy path: a log file that does not exist must surface a loud read
// error (storage-level), never an empty/partial result.
fg_case_test!(
    harness_missing_log_file_errors,
    FgReaderCase {
        name: "missing_log_file_errors",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".does-not-exist-0000.log.1_0-0-0"],
        expected: Expected::ErrContains("does-not-exist"),
        ..Default::default()
    }
);

// V9MorNonpart3Commits: c1 inserts ids 0-6, c2 deletes ids 0-2, c3 updates ids 4-6.
// V9Mor8I4UCommitTime, city=sf: the base file holds ids 1 and 2, and the log updates id 1.

const NONPART_C1: &str = "20260409002001492";
const NONPART_C2: &str = "20260409002002957";
const I8I4U_BASE: &str = "20260408053032350";
const I8I4U_LOG: &str = "20260408053037787";

const NONPART_BASE_FILE: &str =
    "960a29a0-0f78-401d-85b1-1cbc44b34121-0_0-846-1597_20260409002001492.parquet";
const NONPART_LOG_FILES: &[&str] = &[
    ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002002957.log.1_0-868-1644",
    ".960a29a0-0f78-401d-85b1-1cbc44b34121-0_20260409002003963.log.1_0-890-1691",
];
const I8I4U_SF_BASE: &str =
    "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet";
const I8I4U_SF_LOG: &str =
    ".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73";

// The c3 block is after the watermark. The c2 delete block still applies.
fg_case_test!(
    harness_watermark_excludes_future_blocks,
    FgReaderCase {
        name: "watermark_excludes_future_blocks",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: NONPART_BASE_FILE,
        log_files: NONPART_LOG_FILES,
        latest_commit_time: Some(NONPART_C2),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[
                &["3", "C", "30.0"],
                &["4", "D", "40.0"],
                &["5", "E", "50.0"],
                &["6", "F", "60.0"],
            ],
        },
        ..Default::default()
    }
);

// (b) Watermark = c1: BOTH log blocks (c2 delete, c3 update) are future blocks
// and excluded. => original 7 base rows ids 0-6, unchanged.
fg_case_test!(
    harness_watermark_excludes_all_logs,
    FgReaderCase {
        name: "watermark_excludes_all_logs",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: NONPART_BASE_FILE,
        log_files: NONPART_LOG_FILES,
        latest_commit_time: Some(NONPART_C1),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[
                &["0", "X", "20.0"],
                &["1", "A", "10.0"],
                &["2", "B", "20.0"],
                &["3", "C", "30.0"],
                &["4", "D", "40.0"],
                &["5", "E", "50.0"],
                &["6", "F", "60.0"],
            ],
        },
        ..Default::default()
    }
);

// The end of the range is inclusive, so the c2 delete block applies and the c3 block does not.
fn instant_range_up_to_c2() -> InstantRange {
    InstantRange::up_to(NONPART_C2, "local")
}

fg_case_test!(
    harness_instant_range_up_to_c2,
    FgReaderCase {
        name: "instant_range_up_to_c2",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: NONPART_BASE_FILE,
        log_files: NONPART_LOG_FILES,
        instant_range: Some(instant_range_up_to_c2),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[
                &["3", "C", "30.0"],
                &["4", "D", "40.0"],
                &["5", "E", "50.0"],
                &["6", "F", "60.0"],
            ],
        },
        ..Default::default()
    }
);

// The open start leaves out the base commit, so id=2, which has no log record, disappears.
fn instant_range_excludes_base() -> InstantRange {
    InstantRange::within_open_closed(I8I4U_BASE, I8I4U_LOG, "local")
}

fg_case_test!(
    harness_instant_range_excludes_base,
    FgReaderCase {
        name: "instant_range_excludes_base",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG],
        instant_range: Some(instant_range_excludes_base),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"]],
        },
        ..Default::default()
    }
);

// The log commit is outside the range, and the base commit is its inclusive end.
fn instant_range_up_to_base() -> InstantRange {
    InstantRange::up_to(I8I4U_BASE, "local")
}

fg_case_test!(
    harness_instant_range_up_to_base,
    FgReaderCase {
        name: "instant_range_up_to_base",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG],
        instant_range: Some(instant_range_up_to_base),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice", "30"], &["2", "Bob", "25"]],
        },
        ..Default::default()
    }
);

// The updates in this fixture carry the latest ordering value, so the rows are the same as in
// `case_sf_merge`.
fg_case_test!(
    harness_v9_mor_event_time_sf_merge,
    FgReaderCase {
        name: "v9_mor_event_time_sf_merge",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73"],
        merge_mode: Some("EVENT_TIME_ORDERING"),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"], &["2", "Bob", "25"]],
        },
        ..Default::default()
    }
);

// Refused because the case's table config names no payload class that has a merger.
fg_case_test!(
    harness_unsupported_custom_merge_mode,
    FgReaderCase {
        name: "unsupported_custom_merge_mode",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73"],
        merge_mode: Some("CUSTOM"),
        expected: Expected::ErrContains("Unsupported merge mode"),
        ..Default::default()
    }
);

// The log block's positions refer to this base file. No record key is duplicated, so the rows
// are the same as those of a merge by key.
fg_case_test!(
    harness_record_position_merges_by_position,
    FgReaderCase {
        name: "record_position_merges_by_position",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: "fee86b18-67b1-4479-b517-075683aeb2d1-0_0-13-33_20260408053032350.parquet",
        log_files: &[".fee86b18-67b1-4479-b517-075683aeb2d1-0_20260408053037787.log.1_0-27-73"],
        reader_parameters: Some(ReaderParameters {
            use_record_position: true,
            ..Default::default()
        }),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"], &["2", "Bob", "25"]],
        },
        ..Default::default()
    }
);

// A merge by position leaves the record key out of the base read, unless the output or a filter
// needs it.
fn requested_id_name_age() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int32, true),
    ]))
}

fn requested_key_id_name_age() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("_hoodie_record_key", DataType::Utf8, true),
        Field::new("id", DataType::Int32, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("age", DataType::Int32, true),
    ]))
}

fn expect_key_skipped(s: &HoodieReadStats) -> std::result::Result<(), String> {
    if s.base_columns_skipped == 1 {
        Ok(())
    } else {
        Err(format!(
            "expected the record key left unread, got {} skipped",
            s.base_columns_skipped
        ))
    }
}

fn expect_nothing_skipped(s: &HoodieReadStats) -> std::result::Result<(), String> {
    if s.base_columns_skipped == 0 {
        Ok(())
    } else {
        Err(format!(
            "expected every merge column read, got {} skipped",
            s.base_columns_skipped
        ))
    }
}

fg_case_test!(
    harness_position_merge_leaves_the_record_key_unread,
    FgReaderCase {
        name: "position_merge_leaves_the_record_key_unread",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG],
        schema: SchemaSpec::Projection(requested_id_name_age()),
        expect_output_columns: Some(&["id", "name", "age"]),
        reader_parameters: Some(ReaderParameters {
            use_record_position: true,
            ..Default::default()
        }),
        expect_stats: Some(expect_key_skipped),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"], &["2", "Bob", "25"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_position_merge_reads_a_projected_record_key,
    FgReaderCase {
        name: "position_merge_reads_a_projected_record_key",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG],
        schema: SchemaSpec::Projection(requested_key_id_name_age()),
        expect_output_columns: Some(&["_hoodie_record_key", "id", "name", "age"]),
        reader_parameters: Some(ReaderParameters {
            use_record_position: true,
            ..Default::default()
        }),
        expect_stats: Some(expect_nothing_skipped),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["_hoodie_record_key", "id", "name", "age"],
            rows: &[&["1", "1", "Alice-V2", "31"], &["2", "2", "Bob", "25"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_position_merge_with_a_filter_reads_the_record_key,
    FgReaderCase {
        name: "position_merge_with_a_filter_reads_the_record_key",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG],
        expect_output_columns: Some(&["id", "name", "age"]),
        reader_parameters: Some(ReaderParameters {
            use_record_position: true,
            ..Default::default()
        }),
        row_filter: Some(RowFilterSpec {
            column: "_hoodie_record_key",
            predicate: FilterPredicate::Eq("1"),
            mor_pk_safe: true,
        }),
        expect_stats: Some(expect_nothing_skipped),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"]],
        },
        ..Default::default()
    }
);

// The record keys of this fixture are the plain ids. Without the pushdown, id=2 would be in
// the output.
fg_case_test!(
    harness_filter_pk_eq_mor_merge,
    FgReaderCase {
        name: "filter_pk_eq_mor_merge",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG],
        expect_output_columns: Some(&["id", "name", "age"]),
        row_filter: Some(RowFilterSpec {
            column: "_hoodie_record_key",
            predicate: FilterPredicate::Eq("1"),
            mor_pk_safe: true,
        }),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"]],
        },
        ..Default::default()
    }
);

// `Gt "1"` would prove nothing: an Avro log block is not filtered, so its update brings id=1
// back into the output.
fg_case_test!(
    harness_filter_pk_lt_mor_merge,
    FgReaderCase {
        name: "filter_pk_lt_mor_merge",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG],
        expect_output_columns: Some(&["id", "name", "age"]),
        row_filter: Some(RowFilterSpec {
            column: "_hoodie_record_key",
            predicate: FilterPredicate::Lt("2"),
            mor_pk_safe: true, // range filter on a PK column is pk-safe -> may push under merge
        }),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"]],
        },
        ..Default::default()
    }
);

// No log files, so nothing merges and a filter on a data column may be pushed down.
fg_case_test!(
    harness_filter_data_col_base_only,
    FgReaderCase {
        name: "filter_data_col_base_only",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[], // base-only => nothing merges => the split gate opens
        expect_output_columns: Some(&["id", "name", "age"]),
        row_filter: Some(RowFilterSpec {
            column: "age",
            predicate: FilterPredicate::Gt("27"),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice", "30"]],
        },
        ..Default::default()
    }
);

// In the base file, `long_field` is 100, 200, 300, 400 and 500 for k1 to k5.
fg_case_test!(
    harness_filter_logical_type_base_only,
    FgReaderCase {
        name: "filter_logical_type_base_only",
        fixture: QuickstartTripsTable::MorLayoutAllDataTypes,
        partition: "",
        base_file: "c887c1e8-5fb9-475e-8171-769c5cf10c61-0_0-240-395_20260409030537482.parquet",
        log_files: &[], // base-only => nothing merges => the split gate opens
        expect_output_columns: Some(&["key", "long_field", "severity"]),
        row_filter: Some(RowFilterSpec {
            column: "long_field",
            predicate: FilterPredicate::Gt("250"),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "long_field", "severity"],
            rows: &[
                &["k3", "300", "3"],
                &["k4", "400", "4"],
                &["k5", "500", "5"],
            ],
        },
        ..Default::default()
    }
);

// A log update can change `age`, so filtering base rows on it could drop a row that matches
// after the merge. The reader returns every merged row instead.
fg_case_test!(
    harness_filter_unsafe_not_pushed_mor,
    FgReaderCase {
        name: "filter_unsafe_not_pushed_mor",
        fixture: QuickstartTripsTable::V9Mor8I4UCommitTime,
        partition: "city=sf",
        base_file: I8I4U_SF_BASE,
        log_files: &[I8I4U_SF_LOG], // MOR merge => the split gate stays shut
        expect_output_columns: Some(&["id", "name", "age"]),
        row_filter: Some(RowFilterSpec {
            column: "age",
            predicate: FilterPredicate::Gt("27"),
            mor_pk_safe: false, // gate closed: filter NOT pushed
        }),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "age"],
            rows: &[&["1", "Alice-V2", "31"], &["2", "Bob", "25"]],
        },
        ..Default::default()
    }
);

// The second log file ends in a corrupt block, which is skipped and counted.
fg_case_test!(
    harness_corrupt_tail_block_skipped,
    FgReaderCase {
        name: "corrupt_tail_block_skipped",
        fixture: QuickstartTripsTable::MorLayoutCorruptTailBlock,
        partition: "",
        base_file: "5ae929e7-c845-4c91-8877-d5d0c85cdef2-0_0-16-25_20260607061218483.parquet",
        log_files: &[
            ".5ae929e7-c845-4c91-8877-d5d0c85cdef2-0_20260607061226267.log.1_0-30-51",
            ".5ae929e7-c845-4c91-8877-d5d0c85cdef2-0_20260607061228578.log.1_0-44-80",
        ],
        expect_stats: Some(|s| {
            if s.total_corrupt_log_blocks >= 1 {
                Ok(())
            } else {
                Err(format!(
                    "expected total_corrupt_log_blocks >= 1, got {}",
                    s.total_corrupt_log_blocks
                ))
            }
        }),
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

/// A filter on the record key is pushed into the parquet log blocks as well as the base file.
fn case_parquet_log_block_pk_filter() -> FgReaderCase {
    let mut case = FgReaderCase {
        name: "parquet_log_block_pk_filter",
        fixture: QuickstartTripsTable::MorLayoutParquetLogBlock,
        partition: "",
        base_file: "9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_0-79-130_20260607061232259.parquet",
        log_files: &[
            ".9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_20260607061234788.log.1_0-93-156",
            ".9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_20260607061236403.log.1_0-107-185",
            ".9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_20260607061238120.log.1_0-121-217",
        ],
        expect_output_columns: Some(&["key", "ts", "value", "num"]),
        ..Default::default()
    };
    case.row_filter = Some(RowFilterSpec {
        column: "_hoodie_record_key",
        predicate: FilterPredicate::Eq("k2"),
        mor_pk_safe: true,
    });
    case.expected = Expected::Custom {
        rows: 1,
        validate: |batch| {
            let keys = batch
                .column_by_name("key")
                .ok_or_else(|| "no `key` column".to_string())?;
            let keys = keys
                .as_any()
                .downcast_ref::<arrow_array::StringArray>()
                .ok_or_else(|| "`key` should be a string column".to_string())?;
            if keys.value(0) != "k2" {
                return Err(format!("expected only k2, got {}", keys.value(0)));
            }
            Ok(())
        },
    };
    case
}

fg_case_test!(
    harness_parquet_log_block_pk_filter,
    case_parquet_log_block_pk_filter()
);

fg_case_test!(
    harness_parquet_log_blocks_merge,
    FgReaderCase {
        name: "parquet_log_blocks_merge",
        fixture: QuickstartTripsTable::MorLayoutParquetLogBlock,
        partition: "",
        base_file: "9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_0-79-130_20260607061232259.parquet",
        log_files: &[
            ".9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_20260607061234788.log.1_0-93-156",
            ".9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_20260607061236403.log.1_0-107-185",
            ".9c161c05-86e5-46cc-85ab-14ce5326cfb0-0_20260607061238120.log.1_0-121-217",
        ],
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

// The log file holds one Avro data block with `IS_PARTIAL=true`.
fg_case_test!(
    harness_partial_update_block_applied,
    FgReaderCase {
        name: "partial_update_block_applied",
        fixture: QuickstartTripsTable::MorLayoutPartialUpdate,
        partition: "",
        base_file: "f9093583-6d9d-411f-929d-9f17fb46f622-0_0-156-267_20260607061241151.parquet",
        log_files: &[".f9093583-6d9d-411f-929d-9f17fb46f622-0_20260607061243026.log.1_0-177-312"],
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

// The expected rows were decoded from the two input files; the fixture has no gold data. The log
// writer leaves `key` empty, so it has to be filled from the HFile entry key.
fg_case_test!(
    harness_hfile_log_block_merges,
    FgReaderCase {
        name: "hfile_log_block_merges",
        fixture: QuickstartTripsTable::MorLayoutHfileLogBlock,
        partition: "",
        base_file: "c62149b1-ec4b-4f3a-9302-149ffcfe3cde-0_0-212-362_20260607061245908.parquet",
        log_files: &[".c62149b1-ec4b-4f3a-9302-149ffcfe3cde-0_20260607061248155.log.1_0-226-388"],
        expected: Expected::Rows {
            sort_key: "_hoodie_record_key",
            columns: &[
                "_hoodie_record_key",
                "key",
                "_hoodie_commit_time",
                "value",
                "num"
            ],
            rows: &[
                &["k1", "k1", "20260607061248155", "v1_upd", "11"],
                &["k2", "k2", "20260607061248155", "v1_upd", "11"],
                &["k3", "k3", "20260607061245908", "v3", "3"],
                &["k4", "k4", "20260607061245908", "v4", "4"],
            ],
        },
        ..Default::default()
    }
);

// Each table below inserts ids 1 to 4 and deletes 3 and 4. The delete block wraps the ordering
// value in the Avro type that the fixture is named after.

fg_case_test!(
    harness_delete_ord_int,
    FgReaderCase {
        name: "delete_ord_int",
        fixture: QuickstartTripsTable::MorDeleteOrdInt,
        partition: "",
        base_file: "119a1f43-95a8-4689-b497-e817a5ce71e2-0_0-938-2416_20260608021824592.parquet",
        log_files: &[".119a1f43-95a8-4689-b497-e817a5ce71e2-0_20260608021824926.log.1_0-952-2447",],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "val"],
            rows: &[&["1", "val_1"], &["2", "val_2"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_delete_ord_long,
    FgReaderCase {
        name: "delete_ord_long",
        fixture: QuickstartTripsTable::MorDeleteOrdLong,
        partition: "",
        base_file: "db24c83c-6f2b-4b38-9901-ad3580fb38da-0_0-958-2462_20260608021825735.parquet",
        log_files: &[".db24c83c-6f2b-4b38-9901-ad3580fb38da-0_20260608021826071.log.1_0-972-2493",],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "val"],
            rows: &[&["1", "val_1"], &["2", "val_2"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_delete_ord_double,
    FgReaderCase {
        name: "delete_ord_double",
        fixture: QuickstartTripsTable::MorDeleteOrdDouble,
        partition: "",
        base_file: "bec1126b-d037-473d-a921-5e5bc99acf02-0_0-978-2508_20260608021826833.parquet",
        log_files: &[".bec1126b-d037-473d-a921-5e5bc99acf02-0_20260608021827174.log.1_0-992-2539",],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "val"],
            rows: &[&["1", "val_1"], &["2", "val_2"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_delete_ord_string,
    FgReaderCase {
        name: "delete_ord_string",
        fixture: QuickstartTripsTable::MorDeleteOrdString,
        partition: "",
        base_file: "f77d5d0d-0604-4932-bd04-4b84ca627c9e-0_0-998-2554_20260608021827928.parquet",
        log_files: &[".f77d5d0d-0604-4932-bd04-4b84ca627c9e-0_20260608021828257.log.1_0-1012-2585",],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "val"],
            rows: &[&["1", "val_1"], &["2", "val_2"]],
        },
        ..Default::default()
    }
);

// `ts` has scale 4 and the delete block's value scale 15, so the two must compare by value.
fg_case_test!(
    harness_delete_ord_decimal,
    FgReaderCase {
        name: "delete_ord_decimal",
        fixture: QuickstartTripsTable::MorDeleteOrdDecimal,
        partition: "",
        base_file: "26fd26f9-efeb-4cf7-93e7-7f1ecb826550-0_0-1018-2600_20260608021829002.parquet",
        log_files: &[".26fd26f9-efeb-4cf7-93e7-7f1ecb826550-0_20260608021829336.log.1_0-1032-2631",],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "val"],
            rows: &[&["1", "val_1"], &["2", "val_2"]],
        },
        ..Default::default()
    }
);

// `TimestampMicrosWrapper` holds a plain long of epoch microseconds.
fg_case_test!(
    harness_delete_ord_timestamp,
    FgReaderCase {
        name: "delete_ord_timestamp",
        fixture: QuickstartTripsTable::MorDeleteOrdTimestamp,
        partition: "",
        base_file: "2c3b1ef4-a740-4685-9825-b802c1755ea7-0_0-1056-2690_20260608021831146.parquet",
        log_files: &[".2c3b1ef4-a740-4685-9825-b802c1755ea7-0_20260608021831509.log.1_0-1070-2721",],
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "val"],
            rows: &[&["1", "val_1"], &["2", "val_2"]],
        },
        ..Default::default()
    }
);

fg_case_test!(
    harness_filter_pk_in_base_only,
    FgReaderCase {
        name: "filter_pk_in_base_only",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: NONPART_BASE_FILE,
        log_files: &[],
        expect_output_columns: Some(&["id", "name", "price"]),
        row_filter: Some(RowFilterSpec {
            column: "_hoodie_record_key",
            predicate: FilterPredicate::In(&["1", "4"]),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[&["1", "A", "10.0"], &["4", "D", "40.0"]],
        },
        ..Default::default()
    }
);

// The filter reads its column through its own `ProjectionMask`, so the output need not hold it.

// Boolean Eq: true rows are k2, k4.
fg_case_test!(
    harness_filter_boolean_base_only,
    FgReaderCase {
        name: "filter_boolean_base_only",
        fixture: QuickstartTripsTable::MorLayoutAllDataTypes,
        partition: "",
        base_file: "c887c1e8-5fb9-475e-8171-769c5cf10c61-0_0-240-395_20260409030537482.parquet",
        log_files: &[],
        expect_output_columns: Some(&["key", "severity"]),
        row_filter: Some(RowFilterSpec {
            column: "boolean_field",
            predicate: FilterPredicate::Eq("true"),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "severity"],
            rows: &[&["k2", "2"], &["k4", "4"]],
        },
        ..Default::default()
    }
);

// Date32 Gt: days > 19754 (2024-02-01) are k3, k4, k5.
fg_case_test!(
    harness_filter_date_base_only,
    FgReaderCase {
        name: "filter_date_base_only",
        fixture: QuickstartTripsTable::MorLayoutAllDataTypes,
        partition: "",
        base_file: "c887c1e8-5fb9-475e-8171-769c5cf10c61-0_0-240-395_20260409030537482.parquet",
        log_files: &[],
        expect_output_columns: Some(&["key", "severity"]),
        row_filter: Some(RowFilterSpec {
            column: "date_nullable_field",
            predicate: FilterPredicate::Gt("19754"),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "severity"],
            rows: &[&["k3", "3"], &["k4", "4"], &["k5", "5"]],
        },
        ..Default::default()
    }
);

// Timestamp(us, UTC) Lt: strictly before k3's 2024-03-01T00:00:03Z are k1, k2.
fg_case_test!(
    harness_filter_timestamp_base_only,
    FgReaderCase {
        name: "filter_timestamp_base_only",
        fixture: QuickstartTripsTable::MorLayoutAllDataTypes,
        partition: "",
        base_file: "c887c1e8-5fb9-475e-8171-769c5cf10c61-0_0-240-395_20260409030537482.parquet",
        log_files: &[],
        expect_output_columns: Some(&["key", "severity"]),
        row_filter: Some(RowFilterSpec {
            column: "timestamp_micros_nullable_field",
            predicate: FilterPredicate::Lt("1709251203000000"),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "severity"],
            rows: &[&["k1", "1"], &["k2", "2"]],
        },
        ..Default::default()
    }
);

// Decimal128(20,2) Gt: values > 300.30 are k4 (400.40), k5 (500.50).
fg_case_test!(
    harness_filter_decimal_base_only,
    FgReaderCase {
        name: "filter_decimal_base_only",
        fixture: QuickstartTripsTable::MorLayoutAllDataTypes,
        partition: "",
        base_file: "c887c1e8-5fb9-475e-8171-769c5cf10c61-0_0-240-395_20260409030537482.parquet",
        log_files: &[],
        expect_output_columns: Some(&["key", "severity"]),
        row_filter: Some(RowFilterSpec {
            column: "decimal_field",
            predicate: FilterPredicate::Gt("300.30"),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "severity"],
            rows: &[&["k4", "4"], &["k5", "5"]],
        },
        ..Default::default()
    }
);

// Float32 Gt: 3.4f32 equals k3's stored value exactly (same literal), so the
// strictly-greater rows are k4 (4.5), k5 (5.6).
fg_case_test!(
    harness_filter_float32_base_only,
    FgReaderCase {
        name: "filter_float32_base_only",
        fixture: QuickstartTripsTable::MorLayoutAllDataTypes,
        partition: "",
        base_file: "c887c1e8-5fb9-475e-8171-769c5cf10c61-0_0-240-395_20260409030537482.parquet",
        log_files: &[],
        expect_output_columns: Some(&["key", "severity"]),
        row_filter: Some(RowFilterSpec {
            column: "float_field",
            predicate: FilterPredicate::Gt("3.4"),
            mor_pk_safe: false,
        }),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "severity"],
            rows: &[&["k4", "4"], &["k5", "5"]],
        },
        ..Default::default()
    }
);

// MorLayoutLogOnly: c1 inserts k1 to k3, c2 updates k1, c3 deletes k3.

const LOG_ONLY_C1: &str = "20260409030525348";
const LOG_ONLY_C2: &str = "20260409030527298";
const LOG_ONLY_LOG_FILES: &[&str] = &[
    ".7787bafe-f674-4382-85f7-a94177194136-0_20260409030525348.log.1_0-102-176",
    ".7787bafe-f674-4382-85f7-a94177194136-0_20260409030527298.log.1_0-116-202",
    ".7787bafe-f674-4382-85f7-a94177194136-0_20260409030528554.log.1_0-130-231",
];

/// Full table arrow schema of MorLayoutLogOnly, hand-built exactly as the FFI
/// path receives it (there is no base parquet footer to derive it from).
fn log_only_table_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("_hoodie_commit_time", DataType::Utf8, true),
        Field::new("_hoodie_commit_seqno", DataType::Utf8, true),
        Field::new("_hoodie_record_key", DataType::Utf8, true),
        Field::new("_hoodie_partition_path", DataType::Utf8, true),
        Field::new("_hoodie_file_name", DataType::Utf8, true),
        Field::new("key", DataType::Utf8, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("level", DataType::Utf8, true),
        Field::new("severity", DataType::Int32, true),
        Field::new("partition", DataType::Utf8, true),
        Field::new("round", DataType::Int32, true),
    ]))
}

// There is no base file footer to take the data schema from, so the case gives it.
fg_case_test!(
    harness_log_only_projection,
    FgReaderCase {
        name: "log_only_projection",
        fixture: QuickstartTripsTable::MorLayoutLogOnly,
        partition: "",
        base_file: "",
        log_files: LOG_ONLY_LOG_FILES,
        schema: SchemaSpec::Explicit {
            data: log_only_table_schema(),
            requested: Arc::new(Schema::new(vec![
                Field::new("key", DataType::Utf8, true),
                Field::new("level", DataType::Utf8, true),
            ])),
        },
        expect_output_columns: Some(&["key", "level"]),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "level"],
            rows: &[&["k1", "UPD"], &["k2", "WARN"]],
        },
        ..Default::default()
    }
);

// The c3 delete block is outside the range, so k3 survives.
fn log_only_instant_range_up_to_c2() -> InstantRange {
    InstantRange::up_to(LOG_ONLY_C2, "local")
}

fg_case_test!(
    harness_log_only_instant_range_up_to_c2,
    FgReaderCase {
        name: "log_only_instant_range_up_to_c2",
        fixture: QuickstartTripsTable::MorLayoutLogOnly,
        partition: "",
        base_file: "",
        log_files: LOG_ONLY_LOG_FILES,
        instant_range: Some(log_only_instant_range_up_to_c2),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "level", "severity", "round"],
            rows: &[
                &["k1", "UPD", "1", "2"],
                &["k2", "WARN", "2", "1"],
                &["k3", "ERROR", "3", "1"],
            ],
        },
        ..Default::default()
    }
);

// The c2 update and the c3 delete are after the watermark.
fg_case_test!(
    harness_log_only_watermark_excludes_updates,
    FgReaderCase {
        name: "log_only_watermark_excludes_updates",
        fixture: QuickstartTripsTable::MorLayoutLogOnly,
        partition: "",
        base_file: "",
        log_files: LOG_ONLY_LOG_FILES,
        latest_commit_time: Some(LOG_ONLY_C1),
        expected: Expected::Rows {
            sort_key: "key",
            columns: &["key", "level", "severity", "round"],
            rows: &[
                &["k1", "INFO", "1", "1"],
                &["k2", "WARN", "2", "1"],
                &["k3", "ERROR", "3", "1"],
            ],
        },
        ..Default::default()
    }
);

// In each fixture below, the two Avro log blocks were written with different schemas.

/// table_evo_add_col table avro schema (printed by the generator; what Gluten
/// would pass over FFI as data_schema_json after the ALTER).
const EVO_ADD_COL_AVRO_JSON: &str = r#"{"type":"record","name":"h1_record","namespace":"hoodie.h1","fields":[{"name":"_hoodie_commit_time","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_commit_seqno","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_record_key","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_partition_path","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_file_name","type":["null","string"],"doc":"","default":null},{"name":"key","type":["null","string"],"default":null},{"name":"ts","type":["null","long"],"default":null},{"name":"val","type":["null","string"],"default":null},{"name":"extra","type":["null","string"],"default":null}]}"#;

/// Projected requested schema for the add-col fixture: key, val, extra only.
const EVO_ADD_COL_PROJ_AVRO_JSON: &str = r#"{"type":"record","name":"h1_record","namespace":"hoodie.h1","fields":[{"name":"key","type":["null","string"],"default":null},{"name":"val","type":["null","string"],"default":null},{"name":"extra","type":["null","string"],"default":null}]}"#;

/// table_evo_promotion table avro schema (post-promotion: num long, fnum double).
const EVO_PROMOTION_AVRO_JSON: &str = r#"{"type":"record","name":"h2_record","namespace":"hoodie.h2","fields":[{"name":"_hoodie_commit_time","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_commit_seqno","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_record_key","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_partition_path","type":["null","string"],"doc":"","default":null},{"name":"_hoodie_file_name","type":["null","string"],"doc":"","default":null},{"name":"key","type":["null","string"],"default":null},{"name":"ts","type":["null","long"],"default":null},{"name":"num","type":["null","long"],"default":null},{"name":"fnum","type":["null","double"],"default":null}]}"#;

const EVO_ADD_COL_BASE: &str =
    "163429de-9ca5-47a4-858c-6f3884aec758-0_0-16-25_20260611035339496.parquet";
const EVO_ADD_COL_LOGS: &[&str] = &[
    ".163429de-9ca5-47a4-858c-6f3884aec758-0_20260611035345811.log.1_0-30-51",
    ".163429de-9ca5-47a4-858c-6f3884aec758-0_20260611035347744.log.1_0-50-89",
];
const EVO_PROMOTION_BASE: &str =
    "25e4b267-703d-40b3-b80f-98464549c6ab-0_0-85-139_20260611035350236.parquet";
const EVO_PROMOTION_LOGS: &[&str] = &[
    ".25e4b267-703d-40b3-b80f-98464549c6ab-0_20260611035351880.log.1_0-99-165",
    ".25e4b267-703d-40b3-b80f-98464549c6ab-0_20260611035352695.log.1_0-120-209",
];

// The base file and log 1 predate `extra`, and log 2 carries it.
fg_case_test!(
    harness_evo_add_col,
    FgReaderCase {
        name: "evo_add_col",
        fixture: QuickstartTripsTable::MorEvoAddCol,
        partition: "",
        base_file: EVO_ADD_COL_BASE,
        log_files: EVO_ADD_COL_LOGS,
        schema: SchemaSpec::ExplicitJson {
            data_json: EVO_ADD_COL_AVRO_JSON,
            requested_json: EVO_ADD_COL_AVRO_JSON,
        },
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

// k1's update comes from the block written without `extra`, so its value is NULL.
fn validate_evo_add_col_projection(
    batch: &arrow_array::RecordBatch,
) -> std::result::Result<(), String> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    // Row count is enforced by the harness (Expected::Custom { rows: 4, .. }).
    let keys = batch
        .column_by_name("key")
        .ok_or("no key col")?
        .as_string::<i32>();
    let vals = batch
        .column_by_name("val")
        .ok_or("no val col")?
        .as_string::<i32>();
    let extras = batch
        .column_by_name("extra")
        .ok_or("no extra col")?
        .as_string::<i32>();
    let mut rows: Vec<(String, String, Option<String>)> = (0..batch.num_rows())
        .map(|i| {
            (
                keys.value(i).to_string(),
                vals.value(i).to_string(),
                (!extras.is_null(i)).then(|| extras.value(i).to_string()),
            )
        })
        .collect();
    rows.sort();
    let expected = vec![
        ("k1".to_string(), "v1_upd".to_string(), None),
        (
            "k2".to_string(),
            "v2_upd".to_string(),
            Some("x2".to_string()),
        ),
        ("k3".to_string(), "v3".to_string(), None),
        ("k4".to_string(), "v4".to_string(), None),
    ];
    if rows != expected {
        return Err(format!(
            "rows mismatch:\n actual={rows:?}\n expected={expected:?}"
        ));
    }
    Ok(())
}

fg_case_test!(
    harness_evo_add_col_projection,
    FgReaderCase {
        name: "evo_add_col_projection",
        fixture: QuickstartTripsTable::MorEvoAddCol,
        partition: "",
        base_file: EVO_ADD_COL_BASE,
        log_files: EVO_ADD_COL_LOGS,
        schema: SchemaSpec::ExplicitJson {
            data_json: EVO_ADD_COL_AVRO_JSON,
            requested_json: EVO_ADD_COL_PROJ_AVRO_JSON,
        },
        expect_output_columns: Some(&["key", "val", "extra"]),
        expected: Expected::Custom {
            rows: 4,
            validate: validate_evo_add_col_projection,
        },
        ..Default::default()
    }
);

// The base file and log 1 hold INT and FLOAT, log 2 LONG and DOUBLE with a value beyond i32.
fg_case_test!(
    harness_evo_promotion_int_to_long,
    FgReaderCase {
        name: "evo_promotion_int_to_long",
        fixture: QuickstartTripsTable::MorEvoPromotion,
        partition: "",
        base_file: EVO_PROMOTION_BASE,
        log_files: EVO_PROMOTION_LOGS,
        schema: SchemaSpec::ExplicitJson {
            data_json: EVO_PROMOTION_AVRO_JSON,
            requested_json: EVO_PROMOTION_AVRO_JSON,
        },
        expected: Expected::GoldParquet,
        ..Default::default()
    }
);

// An empty watermark means no upper bound. Compared as text, every log block would be after it.
fg_case_test!(
    harness_empty_watermark_reads_full_snapshot,
    FgReaderCase {
        name: "empty_watermark_reads_full_snapshot",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: NONPART_BASE_FILE,
        log_files: NONPART_LOG_FILES,
        latest_commit_time: Some(""),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[
                &["3", "C", "30.0"],
                &["4", "D2", "45.0"],
                &["5", "E2", "55.0"],
                &["6", "F2", "65.0"],
            ],
        },
        ..Default::default()
    }
);

// The schema handler and the loader must agree on a merge mode whatever its case.
fg_case_test!(
    harness_merge_mode_lowercase_accepted,
    FgReaderCase {
        name: "merge_mode_lowercase_accepted",
        fixture: QuickstartTripsTable::V9MorNonpart3Commits,
        partition: "",
        base_file: NONPART_BASE_FILE,
        log_files: NONPART_LOG_FILES,
        merge_mode: Some("commit_time_ordering"),
        expected: Expected::Rows {
            sort_key: "id",
            columns: &["id", "name", "price"],
            rows: &[
                &["3", "C", "30.0"],
                &["4", "D2", "45.0"],
                &["5", "E2", "55.0"],
                &["6", "F2", "65.0"],
            ],
        },
        ..Default::default()
    }
);

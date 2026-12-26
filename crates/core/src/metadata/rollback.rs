// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Reading which commits a rollback instant rolled back.

use crate::Result;
use crate::error::CoreError;
use apache_avro::Reader as AvroReader;
use apache_avro::from_value;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Cursor;

/// The fields of `HoodieRollbackMetadata` this crate reads.
///
/// Deliberately a subset. Hudi's schema also carries timings, per-partition
/// detail and a version, none of which the valid-instant set consults; Avro
/// deserialisation ignores fields the target struct does not name, so a schema
/// that grows does not break this.
///
/// `commitsRollback` is the field that matters: Java's `getRollbackedCommits`
/// returns exactly it for a rollback instant
/// (`HoodieTableMetadataUtil.java:2164`).
#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct RollbackMetadata {
    /// The instant this rollback ran at.
    pub start_rollback_time: String,
    /// The commits this rollback rolled back. Their log blocks were written and
    /// then re-applied, which is why the metadata table counts them as valid.
    pub commits_rollback: Vec<String>,
    /// The instants this rollback rolled back, with their action names.
    #[serde(default)]
    pub instants_rollback: Vec<HoodieInstantInfo>,
}

impl RollbackMetadata {
    /// Instants this rollback rolled back with action `clustering` or `replacecommit`.
    pub(crate) fn rolled_back_clustering_instants(&self) -> impl Iterator<Item = &str> {
        self.instants_rollback
            .iter()
            .filter(|info| info.action == "clustering" || info.action == "replacecommit")
            .map(|info| info.commit_time.as_str())
    }
    /// Decode the bytes of a completed `.rollback` instant.
    ///
    /// The file is an Avro **object container** -- schema in the header, one
    /// datum -- because Hudi writes it with `DataFileWriter`
    /// (`TimelineMetadataUtils.serializeAvroMetadata`). That is the same shape
    /// [`crate::metadata::commit::HoodieCommitMetadata::from_avro_bytes`] reads,
    /// so this follows it rather than inventing a second convention.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        let reader = AvroReader::new(Cursor::new(bytes)).map_err(|e| {
            CoreError::CommitMetadata(format!("Failed to create Avro reader for rollback: {e}"))
        })?;
        let mut records = reader;
        let value = records
            .next()
            .ok_or_else(|| {
                CoreError::CommitMetadata("Rollback metadata contains no records".to_string())
            })?
            .map_err(|e| {
                CoreError::CommitMetadata(format!("Failed to read rollback record: {e}"))
            })?;
        from_value::<Self>(&value).map_err(|e| {
            CoreError::CommitMetadata(format!("Failed to deserialize rollback metadata: {e}"))
        })
    }

    /// Decode a bare Avro `HoodieRollbackMetadata` record (no container header).
    ///
    /// Hudi 1.0.2 upgrades from table version 6 copy older rollback metadata
    /// into LSM history files as a raw Avro datum without the `Obj\x01` header.
    pub(crate) fn from_bare_avro_bytes(bytes: &[u8]) -> Result<Self> {
        let schema = crate::schema::avsc::hoodie_rollback_metadata_schema()?;
        let value =
            apache_avro::from_avro_datum(schema, &mut Cursor::new(bytes), None).map_err(|e| {
                CoreError::CommitMetadata(format!("Failed to read bare rollback record: {e}"))
            })?;
        from_value::<Self>(&value).map_err(|e| {
            CoreError::CommitMetadata(format!("Failed to deserialize bare rollback metadata: {e}"))
        })
    }
}

/// The fields of `HoodieRestoreMetadata` this crate reads.
///
/// A restore is made up of several rollbacks, so the commits it rolled back are
/// the union of its rollbacks' own -- which is why this reuses
/// [`RollbackMetadata`] rather than redeclaring those fields.
///
/// Mirrors Java's `getRollbackedCommits` for a restore instant
/// (`HoodieTableMetadataUtil.java:2178-2183`), which walks
/// `getHoodieRestoreMetadata().values()` and flattens each entry's
/// `commitsRollback`.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct RestoreMetadata {
    /// The instant this restore ran at.
    pub start_restore_time: String,
    /// Rollbacks keyed by the instant they rolled back. The value is a list
    /// because one instant can be rolled back in several pieces.
    pub hoodie_restore_metadata: HashMap<String, Vec<RollbackMetadata>>,
}

impl RestoreMetadata {
    /// Decode the bytes of a completed `.restore` instant.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        let reader = AvroReader::new(Cursor::new(bytes)).map_err(|e| {
            CoreError::CommitMetadata(format!("Failed to create Avro reader for restore: {e}"))
        })?;
        let mut records = reader;
        let value = records
            .next()
            .ok_or_else(|| {
                CoreError::CommitMetadata("Restore metadata contains no records".to_string())
            })?
            .map_err(|e| {
                CoreError::CommitMetadata(format!("Failed to read restore record: {e}"))
            })?;
        from_value::<Self>(&value).map_err(|e| {
            CoreError::CommitMetadata(format!("Failed to deserialize restore metadata: {e}"))
        })
    }

    /// Every commit this restore rolled back, across all its rollbacks.
    ///
    /// Flattened rather than kept per-instant: the valid-instant set is a set,
    /// and which rollback covered which commit does not affect membership.
    pub fn commits_rolled_back(&self) -> Vec<String> {
        self.hoodie_restore_metadata
            .values()
            .flatten()
            .flat_map(|rollback| rollback.commits_rollback.iter().cloned())
            .collect()
    }
}

/// One instant named by a rollback plan.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct InstantInfo {
    /// The instant's requested time.
    pub commit_time: String,
    /// Its action, as written on the timeline.
    pub action: String,
}

/// The fields of `HoodieRollbackPlan` this crate reads.
///
/// Read only as a **fallback**. Java prefers the completed rollback instant's
/// metadata and falls back to its `.requested` plan when that file is empty
/// (`HoodieTableMetadataUtil.java:2165-2172`), taking
/// `getInstantToRollback().getCommitTime()`. A plan names one instant, where the
/// completed metadata can name several, which is why it is the fallback rather
/// than the primary source.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct RollbackPlan {
    /// The instant the rollback was planned against. Optional in the schema, so
    /// a plan that names none yields nothing rather than failing.
    pub instant_to_rollback: Option<InstantInfo>,
}

impl RollbackPlan {
    /// Decode the bytes of a `.rollback.requested` plan.
    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        let reader = AvroReader::new(Cursor::new(bytes)).map_err(|e| {
            CoreError::CommitMetadata(format!(
                "Failed to create Avro reader for rollback plan: {e}"
            ))
        })?;
        let mut records = reader;
        let value = records
            .next()
            .ok_or_else(|| {
                CoreError::CommitMetadata("Rollback plan contains no records".to_string())
            })?
            .map_err(|e| {
                CoreError::CommitMetadata(format!("Failed to read rollback plan record: {e}"))
            })?;
        from_value::<Self>(&value).map_err(|e| {
            CoreError::CommitMetadata(format!("Failed to deserialize rollback plan: {e}"))
        })
    }

    /// The commit this plan rolls back, if it names one.
    pub fn commit_rolled_back(&self) -> Option<&str> {
        self.instant_to_rollback
            .as_ref()
            .map(|i| i.commit_time.as_str())
    }
}

// ---- Write-side rollback plan / metadata (full Java shapes, serialized by the writer) ----

/// Java `HoodieInstantInfo`: the instant being rolled back.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default)]
pub struct HoodieInstantInfo {
    pub commit_time: String,
    pub action: String,
}

/// Java `HoodieRollbackRequest`: one partition's files to remove.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct HoodieRollbackRequest {
    pub partition_path: String,
    pub file_id: Option<String>,
    pub latest_base_instant: Option<String>,
    pub files_to_be_deleted: Vec<String>,
    /// tv8+: log files created by the failed commit, mapped to their sizes.
    pub log_blocks_to_be_deleted: Option<HashMap<String, i64>>,
}

/// Java `HoodieRollbackPlan`: persisted into `{ts}.rollback.requested`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct HoodieRollbackPlan {
    #[serde(rename = "instantToRollback")]
    pub instant_to_rollback: Option<HoodieInstantInfo>,
    // Java field name is not camelCase.
    #[serde(rename = "RollbackRequests")]
    pub rollback_requests: Option<Vec<HoodieRollbackRequest>>,
    pub version: Option<i32>,
}

impl HoodieRollbackPlan {
    pub fn to_avro_bytes(&self) -> Result<Vec<u8>> {
        use crate::schema::avsc::{encode_with_schema, hoodie_rollback_plan_schema};
        encode_with_schema(self, hoodie_rollback_plan_schema()?)
    }

    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        read_single_record(bytes)
    }
}

/// Java `HoodieRollbackPartitionMetadata`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct HoodieRollbackPartitionMetadata {
    pub partition_path: String,
    pub success_delete_files: Vec<String>,
    pub failed_delete_files: Vec<String>,
    /// Log files appended during rollback — always empty at tv8 (deletion-only).
    pub rollback_log_files: Option<HashMap<String, i64>>,
    pub log_files_from_failed_commit: Option<HashMap<String, i64>>,
}

/// Java `HoodieRollbackMetadata`: persisted into `{ts}_{completion}.rollback`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct HoodieRollbackMetadata {
    pub start_rollback_time: String,
    pub time_taken_in_millis: i64,
    pub total_files_deleted: i32,
    pub commits_rollback: Vec<String>,
    pub partition_metadata: HashMap<String, HoodieRollbackPartitionMetadata>,
    pub version: Option<i32>,
    pub instants_rollback: Vec<HoodieInstantInfo>,
}

impl HoodieRollbackMetadata {
    pub fn to_avro_bytes(&self) -> Result<Vec<u8>> {
        use crate::schema::avsc::{encode_with_schema, hoodie_rollback_metadata_schema};
        encode_with_schema(self, hoodie_rollback_metadata_schema()?)
    }

    pub fn from_avro_bytes(bytes: &[u8]) -> Result<Self> {
        read_single_record(bytes)
    }
}

fn read_single_record<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T> {
    let reader = AvroReader::new(Cursor::new(bytes))
        .map_err(|e| CoreError::CommitMetadata(format!("Failed to create Avro reader: {e}")))?;
    let mut records = reader;
    let value = records
        .next()
        .ok_or_else(|| CoreError::CommitMetadata("Avro file contains no records".to_string()))?
        .map_err(|e| CoreError::CommitMetadata(format!("Failed to read Avro record: {e}")))?;
    from_value::<T>(&value)
        .map_err(|e| CoreError::CommitMetadata(format!("Failed to deserialize Avro value: {e}")))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use apache_avro::types::Value;
    use apache_avro::{Schema, Writer};

    /// Hudi's own schema, copied verbatim into the test data.
    ///
    /// Read from the file rather than typed into this test on purpose: a
    /// hand-written schema would let the fixture drift into agreeing with the
    /// reader instead of with Hudi. If Hudi's schema changes, this fixture
    /// changes with it.
    /// Hudi's rollback schema with its one named dependency **inlined**.
    ///
    /// Hudi writes the container header with `SpecificDatumWriter`, whose schema
    /// has `HoodieInstantInfo` defined at its first use rather than referenced
    /// across files. A header carrying an unresolved reference is not something
    /// a real `.rollback` file contains, and a reader cannot resolve one from the
    /// file alone -- so a fixture built from the raw cross-file text would fail
    /// for a reason no real file exhibits.
    ///
    /// The substitution is textual and deliberate: both halves are Hudi's own
    /// schema files, unedited apart from splicing one into the other where the
    /// reference sits.
    pub(crate) fn inlined_schema_text() -> String {
        inline_named_types("HoodieRollbackMetadata.avsc", &["HoodieInstantInfo.avsc"])
    }

    /// A schema with its named dependencies spliced in, in the order given.
    ///
    /// Each dependency must actually be referenced, asserted rather than assumed:
    /// a splice that silently matched nothing would leave the reference
    /// unresolved and fail later with a message about the format rather than
    /// about the fixture.
    pub(crate) fn inline_named_types(root: &str, deps: &[&str]) -> String {
        let dir =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../test/data/avro_schemas");
        let read = |name: &str| {
            std::fs::read_to_string(dir.join(name))
                .unwrap_or_else(|e| panic!("{name} must be present: {e}"))
        };
        let mut text = read(root);
        for dep in deps {
            let type_name = dep.trim_end_matches(".avsc");
            let reference = format!("\"{type_name}\"");
            assert!(
                text.contains(&reference),
                "{root} must reference {type_name}, or this splice is stale"
            );
            text = text.replacen(&reference, read(dep).trim(), 1);
        }
        text
    }

    /// An Avro object-container file, the shape `DataFileWriter` produces and so
    /// the shape a real `.rollback` instant has on disk.
    pub(crate) fn container_bytes(start: &str, rolled_back: &[&str]) -> Vec<u8> {
        let schema = Schema::parse_str(&inlined_schema_text())
            .expect("Hudi's schema, with its dependency inlined, must parse");
        let mut writer = Writer::new(&schema, Vec::new());
        let record = Value::Record(vec![
            ("startRollbackTime".into(), Value::String(start.into())),
            ("timeTakenInMillis".into(), Value::Long(42)),
            ("totalFilesDeleted".into(), Value::Int(3)),
            (
                "commitsRollback".into(),
                Value::Array(
                    rolled_back
                        .iter()
                        .map(|c| Value::String((*c).into()))
                        .collect(),
                ),
            ),
            ("partitionMetadata".into(), Value::Map(Default::default())),
            ("version".into(), Value::Union(0, Box::new(Value::Int(1)))),
            ("instantsRollback".into(), Value::Array(vec![])),
        ]);
        writer.append(record).expect("append");
        writer.into_inner().expect("container bytes")
    }

    /// The commits a rollback rolled back are read back exactly.
    ///
    /// Two of them, in order, so the test distinguishes "read the array" from
    /// "read the first element" -- a single-element fixture would pass either
    /// way.
    #[test]
    fn a_rollback_yields_the_commits_it_rolled_back() -> Result<()> {
        let bytes = container_bytes(
            "20250103000000000",
            &["20250101000000000", "20250102000000000"],
        );
        let parsed = RollbackMetadata::from_avro_bytes(&bytes)?;
        assert_eq!(parsed.start_rollback_time, "20250103000000000");
        assert_eq!(
            parsed.commits_rollback,
            vec!["20250101000000000", "20250102000000000"],
            "every rolled-back commit must come back, in order"
        );
        Ok(())
    }

    /// A rollback that rolled nothing back yields an empty list, not an error.
    /// Hudi writes such instants, and treating one as a failure would make a
    /// valid timeline unreadable.
    #[test]
    fn a_rollback_of_nothing_is_not_an_error() -> Result<()> {
        let parsed = RollbackMetadata::from_avro_bytes(&container_bytes("20250103000000000", &[]))?;
        assert!(parsed.commits_rollback.is_empty());
        Ok(())
    }

    /// Bytes that are not an Avro container fail loudly rather than yielding an
    /// empty set. An empty set here would silently drop every commit the
    /// rollback covered.
    #[test]
    fn garbage_is_an_error_not_an_empty_result() {
        let err = RollbackMetadata::from_avro_bytes(b"not avro at all").unwrap_err();
        assert!(
            err.to_string().contains("rollback"),
            "the error must name what failed to read, got: {err}"
        );
    }

    /// A restore's rolled-back commits are the union of its rollbacks'.
    ///
    /// Two rollbacks under two different keys, each naming a different commit,
    /// so the test distinguishes "flattened both" from "took the first map
    /// entry" -- a single-entry fixture would pass either way.
    #[test]
    fn a_restore_yields_every_commit_its_rollbacks_rolled_back() -> Result<()> {
        // HoodieRollbackMetadata must be inlined before HoodieInstantInfo,
        // because the rollback schema is what carries the reference to it.
        let text = inline_named_types(
            "HoodieRestoreMetadata.avsc",
            &["HoodieRollbackMetadata.avsc", "HoodieInstantInfo.avsc"],
        );
        let schema = Schema::parse_str(&text).expect("the restore schema must parse once inlined");

        let rollback = |start: &str, commit: &str| {
            Value::Record(vec![
                ("startRollbackTime".into(), Value::String(start.into())),
                ("timeTakenInMillis".into(), Value::Long(1)),
                ("totalFilesDeleted".into(), Value::Int(0)),
                (
                    "commitsRollback".into(),
                    Value::Array(vec![Value::String(commit.into())]),
                ),
                ("partitionMetadata".into(), Value::Map(Default::default())),
                ("version".into(), Value::Union(0, Box::new(Value::Int(1)))),
                ("instantsRollback".into(), Value::Array(vec![])),
            ])
        };
        let mut nested = std::collections::HashMap::new();
        nested.insert(
            "20250101000000000".to_string(),
            Value::Array(vec![Value::Union(
                1,
                Box::new(rollback("20250104000000000", "20250101000000000")),
            )]),
        );
        nested.insert(
            "20250102000000000".to_string(),
            Value::Array(vec![Value::Union(
                1,
                Box::new(rollback("20250104000000000", "20250102000000000")),
            )]),
        );

        let mut writer = Writer::new(&schema, Vec::new());
        writer
            .append(Value::Record(vec![
                (
                    "startRestoreTime".into(),
                    Value::String("20250104000000000".into()),
                ),
                ("timeTakenInMillis".into(), Value::Long(9)),
                ("instantsToRollback".into(), Value::Array(vec![])),
                ("hoodieRestoreMetadata".into(), Value::Map(nested)),
                ("version".into(), Value::Union(0, Box::new(Value::Int(1)))),
                ("restoreInstantInfo".into(), Value::Array(vec![])),
            ]))
            .expect("append restore");
        let bytes = writer.into_inner().expect("container bytes");

        let parsed = RestoreMetadata::from_avro_bytes(&bytes)?;
        let mut got = parsed.commits_rolled_back();
        got.sort();
        assert_eq!(
            got,
            vec!["20250101000000000", "20250102000000000"],
            "a restore must yield every commit across all of its rollbacks"
        );
        Ok(())
    }

    /// The fallback path: a plan names the instant its rollback was planned
    /// against.
    ///
    /// Java reads this only when the completed rollback file is empty, so a
    /// reader that could not parse a plan would turn that recoverable case into
    /// a lost set of commits.
    #[test]
    fn a_rollback_plan_names_the_instant_it_rolls_back() -> Result<()> {
        let text = inline_named_types("HoodieRollbackPlan.avsc", &["HoodieInstantInfo.avsc"]);
        let schema = Schema::parse_str(&text).expect("the plan schema must parse once inlined");

        let mut writer = Writer::new(&schema, Vec::new());
        writer
            .append(Value::Record(vec![
                (
                    "instantToRollback".into(),
                    Value::Union(
                        1,
                        Box::new(Value::Record(vec![
                            (
                                "commitTime".into(),
                                Value::String("20250101000000000".into()),
                            ),
                            ("action".into(), Value::String("commit".into())),
                        ])),
                    ),
                ),
                (
                    "RollbackRequests".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                ("version".into(), Value::Union(0, Box::new(Value::Int(1)))),
            ]))
            .expect("append plan");
        let bytes = writer.into_inner().expect("container bytes");

        let parsed = RollbackPlan::from_avro_bytes(&bytes)?;
        assert_eq!(parsed.commit_rolled_back(), Some("20250101000000000"));
        Ok(())
    }

    /// A plan naming no instant yields nothing rather than failing: the field is
    /// nullable in Hudi's schema, so a reader that errored would reject a
    /// timeline Hudi considers valid.
    #[test]
    fn a_plan_without_an_instant_yields_nothing() -> Result<()> {
        let text = inline_named_types("HoodieRollbackPlan.avsc", &["HoodieInstantInfo.avsc"]);
        let schema = Schema::parse_str(&text).expect("the plan schema must parse once inlined");
        let mut writer = Writer::new(&schema, Vec::new());
        writer
            .append(Value::Record(vec![
                (
                    "instantToRollback".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                (
                    "RollbackRequests".into(),
                    Value::Union(0, Box::new(Value::Null)),
                ),
                ("version".into(), Value::Union(0, Box::new(Value::Int(1)))),
            ]))
            .expect("append plan");
        let parsed = RollbackPlan::from_avro_bytes(&writer.into_inner().expect("bytes"))?;
        assert_eq!(parsed.commit_rolled_back(), None);
        Ok(())
    }
}

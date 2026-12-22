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
//! The schema-on-read history Hudi keeps under `.hoodie/.schema`.
//!
//! A Java writer with `hoodie.schema.on.read.enable` (or
//! `hoodie.datasource.write.reconcile.schema`) records every version of the
//! table's `InternalSchema` there, with a stable id per column. Java readers
//! map base-file columns by id; hudi-rs maps them by name, ignoring ASCII case,
//! which gives wrong rows once a column is renamed or a dropped column's name
//! is reused. This module finds those changes so a read can refuse them.

use crate::error::{CoreError, Result};
use crate::storage::Storage;
use crate::timeline::instant::Instant;
use serde_json::Value;
use std::collections::{HashMap, HashSet};

pub(crate) const SCHEMA_HISTORY_DIR: &str = ".hoodie/.schema";

const SCHEMA_COMMIT_SUFFIX: &str = ".schemacommit";

/// A description of the first column change in the table's schema history that
/// a by-name read gets wrong, or `None` when there is no history or no such change.
///
/// Only the history files of completed commits on the active timeline count,
/// as in Java's `FileBasedInternalSchemaStorageManager`; the newest of them
/// holds every version.
pub(crate) async fn find_unsupported_schema_evolution(
    storage: &Storage,
    completed_commits: &[Instant],
) -> Result<Option<String>> {
    let committed: HashSet<&str> = completed_commits
        .iter()
        .map(|instant| instant.requested_time.as_str())
        .collect();
    let latest = storage
        .list_files(Some(SCHEMA_HISTORY_DIR))
        .await?
        .into_iter()
        .filter_map(|file| {
            let timestamp = history_file_timestamp(&file.name)?;
            committed
                .contains(timestamp)
                .then(|| (timestamp.to_string(), file.name.clone()))
        })
        .max();
    let Some((_, file_name)) = latest else {
        return Ok(None);
    };
    let bytes = storage
        .get_file_data(&format!("{SCHEMA_HISTORY_DIR}/{file_name}"))
        .await?;
    find_unsupported_change(&bytes)
        .map_err(|e| CoreError::Schema(format!("Failed to read schema history {file_name}: {e}")))
}

/// The instant of a completed history file: `<instant>.schemacommit`, or
/// `<instant>_<completion>.schemacommit` from table version 8 on.
fn history_file_timestamp(file_name: &str) -> Option<&str> {
    file_name
        .strip_suffix(SCHEMA_COMMIT_SUFFIX)?
        .split('_')
        .next()
}

/// Scans a serialized history (`{"schemas": [...]}`, as Java's `SerDeHelper`
/// writes it) from the oldest version to the newest.
fn find_unsupported_change(history: &[u8]) -> std::result::Result<Option<String>, String> {
    if history.trim_ascii().is_empty() {
        return Ok(None);
    }
    let history: Value = serde_json::from_slice(history).map_err(|e| e.to_string())?;
    let mut versions = history
        .get("schemas")
        .and_then(Value::as_array)
        .ok_or("no \"schemas\" array")?
        .iter()
        .map(|schema| {
            let version = schema
                .get("version_id")
                .and_then(Value::as_i64)
                .ok_or("a schema without \"version_id\"")?;
            let mut columns = Vec::new();
            collect_columns(schema, "", &mut columns)?;
            Ok((version, columns))
        })
        .collect::<std::result::Result<Vec<_>, String>>()?;
    versions.sort_by_key(|(version, _)| *version);

    // Keyed and compared ignoring ASCII case, as reads match column names.
    // Every version counts, including ones no data file was written under (a
    // rename before the first insert, or a rename and back), so this
    // deliberately refuses some tables a by-name read would get right.
    let mut name_by_id: HashMap<i64, String> = HashMap::new();
    let mut id_by_name: HashMap<String, i64> = HashMap::new();
    for (_, columns) in versions {
        for (id, name) in columns {
            let key = name.to_ascii_lowercase();
            if let Some(earlier) = name_by_id.get(&id)
                && earlier.to_ascii_lowercase() != key
            {
                return Ok(Some(format!("column '{earlier}' was renamed to '{name}'")));
            }
            if let Some(&earlier_id) = id_by_name.get(&key)
                && earlier_id != id
            {
                return Ok(Some(format!("column '{name}' was dropped and added again")));
            }
            name_by_id.insert(id, name);
            id_by_name.insert(key, id);
        }
    }
    Ok(None)
}

/// Collects `(id, dotted name)` for every record field under `ty`, parents
/// before their children. List elements and map keys and values add an
/// `element`, `key` or `value` segment, so a field inside them keeps a path.
fn collect_columns(
    ty: &Value,
    prefix: &str,
    out: &mut Vec<(i64, String)>,
) -> std::result::Result<(), String> {
    let Some(ty) = ty.as_object() else {
        return Ok(());
    };
    match ty.get("type").and_then(Value::as_str) {
        Some("record") => {
            let fields = ty
                .get("fields")
                .and_then(Value::as_array)
                .ok_or("a record without \"fields\"")?;
            for field in fields {
                let id = field
                    .get("id")
                    .and_then(Value::as_i64)
                    .ok_or("a field without \"id\"")?;
                let name = field
                    .get("name")
                    .and_then(Value::as_str)
                    .ok_or("a field without \"name\"")?;
                let path = if prefix.is_empty() {
                    name.to_string()
                } else {
                    format!("{prefix}.{name}")
                };
                out.push((id, path.clone()));
                if let Some(field_type) = field.get("type") {
                    collect_columns(field_type, &path, out)?;
                }
            }
        }
        Some("array") => {
            if let Some(element) = ty.get("element") {
                collect_columns(element, &format!("{prefix}.element"), out)?;
            }
        }
        Some("map") => {
            if let Some(key) = ty.get("key") {
                collect_columns(key, &format!("{prefix}.key"), out)?;
            }
            if let Some(value) = ty.get("value") {
                collect_columns(value, &format!("{prefix}.value"), out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn history(versions: &[(i64, Value)]) -> Vec<u8> {
        let schemas: Vec<Value> = versions
            .iter()
            .map(|(version, fields)| {
                json!({"max_column_id": 9, "version_id": version, "type": "record", "fields": fields})
            })
            .collect();
        serde_json::to_vec(&json!({ "schemas": schemas })).unwrap()
    }

    fn field(id: i64, name: &str, ty: Value) -> Value {
        json!({"id": id, "name": name, "optional": true, "type": ty})
    }

    #[test]
    fn test_rename_is_found_regardless_of_version_order() {
        // Java writes the newest version first.
        let bytes = history(&[
            (
                2,
                json!([
                    field(0, "id", json!("int")),
                    field(1, "full_name", json!("string"))
                ]),
            ),
            (
                1,
                json!([
                    field(0, "id", json!("int")),
                    field(1, "name", json!("string"))
                ]),
            ),
        ]);
        assert_eq!(
            find_unsupported_change(&bytes).unwrap().as_deref(),
            Some("column 'name' was renamed to 'full_name'")
        );
    }

    #[test]
    fn test_nested_rename_is_found() {
        let inner =
            |name: &str| json!({"type": "record", "fields": [field(2, name, json!("int"))]});
        let list = |name: &str| json!({"type": "array", "element_id": 3, "element": inner(name), "element_optional": true});
        let bytes = history(&[
            (1, json!([field(1, "items", list("qty"))])),
            (2, json!([field(1, "items", list("quantity"))])),
        ]);
        assert_eq!(
            find_unsupported_change(&bytes).unwrap().as_deref(),
            Some("column 'items.element.qty' was renamed to 'items.element.quantity'")
        );
    }

    #[test]
    fn test_parent_rename_is_reported_at_the_parent() {
        let parent = json!({"type": "record", "fields": [field(2, "city", json!("string"))]});
        let bytes = history(&[
            (1, json!([field(1, "addr", parent.clone())])),
            (2, json!([field(1, "address", parent)])),
        ]);
        assert_eq!(
            find_unsupported_change(&bytes).unwrap().as_deref(),
            Some("column 'addr' was renamed to 'address'")
        );
    }

    #[test]
    fn test_reused_name_is_found() {
        let bytes = history(&[
            (
                1,
                json!([
                    field(0, "id", json!("int")),
                    field(1, "score", json!("int"))
                ]),
            ),
            (2, json!([field(0, "id", json!("int"))])),
            (
                3,
                json!([
                    field(0, "id", json!("int")),
                    field(2, "score", json!("double"))
                ]),
            ),
        ]);
        assert_eq!(
            find_unsupported_change(&bytes).unwrap().as_deref(),
            Some("column 'score' was dropped and added again")
        );
    }

    #[test]
    fn test_added_dropped_reordered_and_widened_columns_are_allowed() {
        let bytes = history(&[
            (
                1,
                json!([
                    field(0, "id", json!("int")),
                    field(1, "a", json!("int")),
                    field(2, "b", json!("int"))
                ]),
            ),
            (
                2,
                json!([
                    field(2, "b", json!("int")),
                    field(0, "id", json!("long")),
                    field(3, "c", json!("string"))
                ]),
            ),
        ]);
        assert_eq!(find_unsupported_change(&bytes).unwrap(), None);
    }

    #[test]
    fn test_name_reused_with_different_case_is_found() {
        let bytes = history(&[
            (
                1,
                json!([
                    field(0, "id", json!("int")),
                    field(1, "score", json!("int"))
                ]),
            ),
            (
                2,
                json!([
                    field(0, "id", json!("int")),
                    field(2, "SCORE", json!("double"))
                ]),
            ),
        ]);
        assert_eq!(
            find_unsupported_change(&bytes).unwrap().as_deref(),
            Some("column 'SCORE' was dropped and added again")
        );
    }

    #[test]
    fn test_case_only_rename_is_allowed() {
        let bytes = history(&[
            (1, json!([field(1, "Name", json!("string"))])),
            (2, json!([field(1, "name", json!("string"))])),
        ]);
        assert_eq!(find_unsupported_change(&bytes).unwrap(), None);
    }

    /// Reads match names ignoring ASCII case only, so a case change outside
    /// ASCII is a rename.
    #[test]
    fn test_non_ascii_case_change_is_found() {
        let bytes = history(&[
            (1, json!([field(1, "Ärger", json!("string"))])),
            (2, json!([field(1, "ärger", json!("string"))])),
        ]);
        assert_eq!(
            find_unsupported_change(&bytes).unwrap().as_deref(),
            Some("column 'Ärger' was renamed to 'ärger'")
        );
    }

    #[test]
    fn test_empty_history_has_no_change() {
        assert_eq!(find_unsupported_change(b"").unwrap(), None);
        assert_eq!(find_unsupported_change(b" \n").unwrap(), None);
    }

    #[test]
    fn test_history_file_timestamp() {
        assert_eq!(
            history_file_timestamp("20261130202945621.schemacommit"),
            Some("20261130202945621")
        );
        assert_eq!(
            history_file_timestamp("20261130202945621_20261130202946001.schemacommit"),
            Some("20261130202945621")
        );
        assert_eq!(
            history_file_timestamp("20261130202945621.schemacommit.inflight"),
            None
        );
        assert_eq!(
            history_file_timestamp("20261130202945621.schemacommit.requested"),
            None
        );
    }

    #[test]
    fn test_malformed_history_is_an_error() {
        assert!(find_unsupported_change(b"{}").is_err());
        assert!(find_unsupported_change(b"not json").is_err());
        let bytes = history(&[(1, json!([{"name": "id", "type": "int"}]))]);
        assert!(find_unsupported_change(&bytes).is_err());
    }
}

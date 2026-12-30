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

//! How a read recognizes delete records, from the table config and the schemas.
//! Mirrors `org.apache.hudi.common.table.read.DeleteContext`.

use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_schema::SchemaRef;
use std::collections::HashMap;

use crate::config::error::{ConfigError, Result as ConfigResult};

/// How to detect a delete in a record. [`Self::new`] reads the table config and table schema,
/// then [`Self::with_reader_schema`] completes it from the reader schema.
#[derive(Debug, Clone)]
pub struct DeleteContext {
    /// The field and value that mark a record as deleted, when the table config sets them.
    pub custom_delete_marker: Option<(String, String)>,

    /// Whether the schema has a built-in delete field (`_hoodie_is_deleted`).
    pub has_built_in_delete_field: bool,

    /// Position of the `_hoodie_operation` field in the reader schema, if present.
    pub hoodie_operation_pos: Option<usize>,

    /// The reader schema.
    pub reader_schema: SchemaRef,
}

/// Property key for the custom delete marker field name.
/// Mirrors Java's `DefaultHoodieRecordPayload.DELETE_KEY`.
const DELETE_KEY_PROP: &str = "hoodie.payload.delete.field";

/// Property key for the custom delete marker value.
/// Mirrors Java's `DefaultHoodieRecordPayload.DELETE_MARKER`.
const DELETE_MARKER_PROP: &str = "hoodie.payload.delete.marker";

/// Prefix the table config stores merge properties under.
/// Mirrors Java's `HoodieTableConfig.RECORD_MERGE_PROPERTY_PREFIX`.
const RECORD_MERGE_PROPERTY_PREFIX: &str = "hoodie.record.merge.property.";

/// Table version. Below NINE, a legacy payload class implies its delete key and marker.
const TABLE_VERSION_KEY: &str = "hoodie.table.version";

/// First table version (Java `HoodieTableVersion.NINE`) that persists legacy-payload
/// merge properties directly, so no payload-class synthesis is needed at or above it.
const MERGE_PROPS_SYNTHESIS_MAX_TABLE_VERSION: i32 = 9;

/// Payload-class config keys in lookup order: the two that Java's
/// `HoodieRecordPayload.getPayloadClassName` reads, then the legacy key.
const PAYLOAD_CLASS_KEYS: [&str; 3] = [
    "hoodie.compaction.payload.class",
    "hoodie.datasource.write.payload.class",
    "hoodie.table.legacy.payload.class",
];

impl DeleteContext {
    /// Phase 1: `hoodie_operation_pos` stays `None` until [`Self::with_reader_schema`]. Fails when
    /// only half of the custom delete marker is set, see [`Self::get_custom_delete_marker`].
    pub fn new(props: &HashMap<String, String>, table_schema: &SchemaRef) -> ConfigResult<Self> {
        let custom_delete_marker = Self::get_custom_delete_marker(props)?;
        let has_built_in_delete_field = table_schema
            .column_with_name("_hoodie_is_deleted")
            .is_some();

        Ok(Self {
            custom_delete_marker,
            has_built_in_delete_field,
            hoodie_operation_pos: None,
            reader_schema: table_schema.clone(),
        })
    }

    /// Phase 1 for a read that has no table schema.
    pub fn from_props(props: &HashMap<String, String>) -> ConfigResult<Self> {
        let custom_delete_marker = Self::get_custom_delete_marker(props)?;
        Ok(Self {
            custom_delete_marker,
            // Conservative: assume the field might exist. Delete detection will
            // do a runtime column lookup and handle absence gracefully.
            has_built_in_delete_field: true,
            hoodie_operation_pos: None,
            reader_schema: arrow_schema::Schema::empty().into(),
        })
    }

    /// Phase 2: locate `_hoodie_operation` and `_hoodie_is_deleted` in the reader schema.
    pub fn with_reader_schema(mut self, schema: SchemaRef) -> Self {
        self.has_built_in_delete_field = schema.column_with_name("_hoodie_is_deleted").is_some();
        self.hoodie_operation_pos = schema
            .column_with_name("_hoodie_operation")
            .map(|(idx, _)| idx);
        self.reader_schema = schema;
        self
    }

    /// The custom delete key and marker of a raw table config, or `None` when neither is set.
    /// Half a pair is an error: ignoring it would leave rows meant as deletes visible.
    pub(crate) fn get_custom_delete_marker(
        props: &HashMap<String, String>,
    ) -> ConfigResult<Option<(String, String)>> {
        // (1) Prefixed (as persisted) or bare Java delete key/marker.
        let lookup = |suffix: &str| {
            props
                .get(&format!("{RECORD_MERGE_PROPERTY_PREFIX}{suffix}"))
                .or_else(|| props.get(suffix))
                .filter(|v| !v.is_empty())
                .cloned()
        };
        let (key, marker) = match (lookup(DELETE_KEY_PROP), lookup(DELETE_MARKER_PROP)) {
            (Some(key), Some(marker)) => return Ok(Some((key, marker))),
            halves => halves,
        };

        // (2) Legacy-payload synthesis for tables below version NINE.
        if let Some(synthesized) = Self::synthesize_legacy_delete_marker(props) {
            return Ok(Some(synthesized));
        }

        let (set, value, missing) = match (key, marker) {
            (Some(key), None) => (DELETE_KEY_PROP, key, DELETE_MARKER_PROP),
            (None, Some(marker)) => (DELETE_MARKER_PROP, marker, DELETE_KEY_PROP),
            _ => return Ok(None),
        };
        Err(ConfigError::InvalidValue(format!(
            "{set}={value} is set without {missing}; a custom delete marker needs both"
        )))
    }

    /// The delete key and marker that a legacy payload class implies below table version NINE.
    /// Mirrors Java's `HoodieTableConfig.getTableMergeProperties`.
    fn synthesize_legacy_delete_marker(
        props: &HashMap<String, String>,
    ) -> Option<(String, String)> {
        let version = props.get(TABLE_VERSION_KEY)?.trim().parse::<i32>().ok()?;
        if version >= MERGE_PROPS_SYNTHESIS_MAX_TABLE_VERSION {
            return None;
        }
        let payload_class = PAYLOAD_CLASS_KEYS
            .iter()
            .find_map(|k| props.get(*k))
            .map(String::as_str)?;
        // Debezium op column / delete op (`DebeziumConstants`) and AWS DMS `Op`/`D`
        // (`AWSDmsAvroPayload`). Matched by class-name suffix to tolerate shading.
        if payload_class.ends_with("AWSDmsAvroPayload") {
            Some(("Op".to_string(), "D".to_string()))
        } else if payload_class.ends_with("MySqlDebeziumAvroPayload")
            || payload_class.ends_with("PostgresDebeziumAvroPayload")
        {
            Some(("_change_operation_type".to_string(), "d".to_string()))
        } else {
            None
        }
    }
}

/// The boolean `_hoodie_is_deleted` column, or `None` when the context's reader schema lacks it.
/// The record map and the position merge both decide built-in deletes here, so they agree.
pub(crate) fn built_in_delete_column<'a>(
    batch: &'a RecordBatch,
    context: Option<&DeleteContext>,
) -> Option<&'a BooleanArray> {
    if context.is_some_and(|ctx| !ctx.has_built_in_delete_field) {
        return None;
    }
    batch
        .column_by_name("_hoodie_is_deleted")
        .and_then(|array| array.as_any().downcast_ref())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("Op", DataType::Utf8, true),
            Field::new("val", DataType::Int64, true),
        ]))
    }

    /// The keys are Java's, with or without the `hoodie.record.merge.property.` prefix.
    #[test]
    fn test_custom_delete_marker_read_under_java_keys() {
        let props = HashMap::from([
            (
                "hoodie.record.merge.property.hoodie.payload.delete.field".to_string(),
                "Op".to_string(),
            ),
            (
                "hoodie.record.merge.property.hoodie.payload.delete.marker".to_string(),
                "D".to_string(),
            ),
        ]);
        let ctx = DeleteContext::new(&props, &schema()).unwrap();
        assert_eq!(
            ctx.custom_delete_marker,
            Some(("Op".to_string(), "D".to_string())),
            "custom delete marker must be read under the Java keys"
        );

        // The non-prefixed Java keys are also accepted (already-stripped merge props).
        let bare = HashMap::from([
            ("hoodie.payload.delete.field".to_string(), "Op".to_string()),
            ("hoodie.payload.delete.marker".to_string(), "D".to_string()),
        ]);
        assert_eq!(
            DeleteContext::new(&bare, &schema())
                .unwrap()
                .custom_delete_marker,
            Some(("Op".to_string(), "D".to_string()))
        );

        // The OLD hudi-rs keys must NOT be honored (they do not exist in Java).
        let old_keys = HashMap::from([
            (
                "hoodie.datasource.write.payload.delete.field".to_string(),
                "Op".to_string(),
            ),
            (
                "hoodie.datasource.write.payload.delete.marker".to_string(),
                "D".to_string(),
            ),
        ]);
        assert_eq!(
            DeleteContext::new(&old_keys, &schema())
                .unwrap()
                .custom_delete_marker,
            None,
            "the non-Java (old hudi-rs) keys must NOT configure a delete marker"
        );
    }

    #[test]
    fn test_legacy_payload_delete_marker_synthesis() {
        let aws_v6 = HashMap::from([
            ("hoodie.table.version".to_string(), "6".to_string()),
            (
                "hoodie.compaction.payload.class".to_string(),
                "org.apache.hudi.common.model.AWSDmsAvroPayload".to_string(),
            ),
        ]);
        assert_eq!(
            DeleteContext::new(&aws_v6, &schema())
                .unwrap()
                .custom_delete_marker,
            Some(("Op".to_string(), "D".to_string())),
            "AWS DMS payload (v6) synthesizes Op/D"
        );

        let pg_v6 = HashMap::from([
            ("hoodie.table.version".to_string(), "6".to_string()),
            (
                "hoodie.datasource.write.payload.class".to_string(),
                "org.apache.hudi.common.model.debezium.PostgresDebeziumAvroPayload".to_string(),
            ),
        ]);
        assert_eq!(
            DeleteContext::new(&pg_v6, &schema())
                .unwrap()
                .custom_delete_marker,
            Some(("_change_operation_type".to_string(), "d".to_string())),
            "Postgres Debezium payload (v6) synthesizes _change_operation_type/d"
        );

        // Version >= NINE: no synthesis (properties would be persisted instead).
        let aws_v9 = HashMap::from([
            ("hoodie.table.version".to_string(), "9".to_string()),
            (
                "hoodie.compaction.payload.class".to_string(),
                "org.apache.hudi.common.model.AWSDmsAvroPayload".to_string(),
            ),
        ]);
        assert_eq!(
            DeleteContext::new(&aws_v9, &schema())
                .unwrap()
                .custom_delete_marker,
            None,
            "v9+ does not synthesize; the marker is persisted as a merge property"
        );
    }

    /// Half a pair is accepted only when a legacy payload class supplies the whole pair.
    #[test]
    fn test_get_custom_delete_marker_half_config_is_refused() {
        let props = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        for (half, set, missing) in [
            (
                props(&[("hoodie.payload.delete.field", "Op")]),
                "hoodie.payload.delete.field=Op",
                "hoodie.payload.delete.marker",
            ),
            (
                props(&[("hoodie.payload.delete.marker", "D")]),
                "hoodie.payload.delete.marker=D",
                "hoodie.payload.delete.field",
            ),
            (
                props(&[(
                    "hoodie.record.merge.property.hoodie.payload.delete.field",
                    "Op",
                )]),
                "hoodie.payload.delete.field=Op",
                "hoodie.payload.delete.marker",
            ),
            (
                props(&[
                    ("hoodie.payload.delete.field", "Op"),
                    ("hoodie.payload.delete.marker", ""),
                ]),
                "hoodie.payload.delete.field=Op",
                "hoodie.payload.delete.marker",
            ),
        ] {
            let err = DeleteContext::get_custom_delete_marker(&half).unwrap_err();
            assert!(
                matches!(&err, ConfigError::InvalidValue(msg)
                    if msg.contains(&format!("{set} is set without {missing}"))),
                "unexpected error for {half:?}: {err}"
            );
            assert!(DeleteContext::new(&half, &schema()).is_err());
            assert!(DeleteContext::from_props(&half).is_err());
        }

        assert_eq!(
            DeleteContext::get_custom_delete_marker(&props(&[])).unwrap(),
            None
        );
        let legacy = props(&[
            ("hoodie.table.version", "6"),
            (
                "hoodie.compaction.payload.class",
                "org.apache.hudi.common.model.AWSDmsAvroPayload",
            ),
            ("hoodie.payload.delete.field", "Op"),
        ]);
        assert_eq!(
            DeleteContext::get_custom_delete_marker(&legacy).unwrap(),
            Some(("Op".to_string(), "D".to_string()))
        );
    }
}

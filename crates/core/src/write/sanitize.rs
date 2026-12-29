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
//! Opt-in Avro name sanitization for incoming write batches.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef, Fields, Schema, SchemaRef};

use crate::config::HudiConfigs;
use crate::error::{CoreError, Result};
use crate::metadata::meta_field::MetaField;

pub(super) const ENABLED: &str = "hoodie.streamer.source.sanitize.invalid.schema.field.names";
pub(super) const MASK: &str = "hoodie.streamer.source.sanitize.invalid.char.mask";

pub(super) fn mask(configs: &HudiConfigs) -> Option<&str> {
    configs
        .get_raw(ENABLED)
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true"))
        .then(|| configs.get_raw(MASK).unwrap_or("__"))
}

fn valid_char(i: usize, c: char) -> bool {
    c.is_ascii_alphabetic() || c == '_' || (i != 0 && c.is_ascii_digit())
}

/// Match Java's `HoodieSchemaUtils.sanitizeName`: replace an invalid first
/// character, including a digit, rather than prefixing the original name.
fn sanitize_name(name: &str, mask: &str) -> String {
    let mut result = String::with_capacity(name.len());
    for (i, c) in name.chars().enumerate() {
        if valid_char(i, c) {
            result.push(c);
        } else {
            push_mask(&mut result, mask, c);
        }
    }
    result
}

/// Could a different mask turn this input name into the stored partition field?
pub(super) fn could_sanitize_to(name: &str, stored: &str) -> bool {
    let mut invalid = name.chars().enumerate().filter(|&(i, c)| !valid_char(i, c));
    let Some((first, _)) = invalid.next() else {
        return false;
    };
    // Every retained character is ASCII. The remaining bytes must be copies of
    // one mask, starting at the first invalid character (possibly an empty mask).
    let count = 1 + invalid.count();
    let kept = name.chars().count() - count;
    let Some(bytes) = stored.len().checked_sub(kept) else {
        return false;
    };
    stored
        .get(first..first + bytes / count)
        .is_some_and(|mask| sanitize_name(name, mask) == stored)
}

// Java uses Matcher.replaceAll with no capture groups. A backslash quotes
// the next character and $0 denotes the match, e.g. "_$0" keeps a leading digit.
fn push_mask(out: &mut String, mask: &str, matched: char) {
    let mut chars = mask.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => out.push(chars.next().unwrap_or(c)),
            '$' if chars.peek() == Some(&'0') => {
                while chars.next_if_eq(&'0').is_some() {}
                out.push(matched);
            }
            _ => out.push(c),
        }
    }
}

pub(super) fn schema(source: &Schema, mask: &str) -> Result<SchemaRef> {
    let fields = sanitize_fields(source.fields(), mask)?;
    for (input, stored) in source.fields().iter().zip(&fields) {
        let name = stored.name();
        if input.name() != name && (MetaField::is_meta_field(name) || name == "_hoodie_is_deleted")
        {
            return Err(CoreError::Schema(format!(
                "sanitizing '{}' would create reserved column '{name}'",
                input.name()
            )));
        }
    }
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        source.metadata().clone(),
    )))
}

fn sanitize_fields(fields: &Fields, mask: &str) -> Result<Fields> {
    let renamed = fields
        .iter()
        .map(|field| sanitize_field(field, mask))
        .collect::<Result<Fields>>()?;
    let mut names = HashSet::with_capacity(renamed.len());
    for field in &renamed {
        if !names.insert(field.name()) {
            return Err(CoreError::Schema(format!(
                "duplicate column name '{}' after Avro name sanitization",
                field.name()
            )));
        }
    }
    Ok(renamed)
}

fn sanitize_field(field: &FieldRef, mask: &str) -> Result<FieldRef> {
    let name = sanitize_name(field.name(), mask);
    let mut data_type = field.data_type().clone();
    match &mut data_type {
        DataType::Struct(fields) => *fields = sanitize_fields(fields, mask)?,
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => *child = sanitize_field(child, mask)?,
        _ => {}
    }
    Ok(Arc::new(
        field
            .as_ref()
            .clone()
            .with_name(name)
            .with_data_type(data_type),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Field;

    #[test]
    fn test_sanitize_name_matches_java() {
        assert_eq!(
            sanitize_name("observation.state", "__"),
            "observation__state"
        );
        assert_eq!(sanitize_name("123abc", "__"), "__23abc");
        assert_eq!(sanitize_name("a..b", "_x_"), "a_x__x_b");
        assert_eq!(sanitize_name("_a9", "__"), "_a9");
        assert_eq!(sanitize_name("1abc", "_$0"), "_1abc");
        assert_eq!(sanitize_name("a.b", r"\_"), "a_b");
    }

    #[test]
    fn test_partition_name_requires_one_consistent_mask() {
        assert!(could_sanitize_to("part/name", "part__name"));
        assert!(could_sanitize_to("p.é/name", "p_x__x__x_name"));
        assert!(could_sanitize_to("1part", "_1part"));
        assert!(could_sanitize_to("par.t", "part"));
        assert!(!could_sanitize_to("a.b/c", "a__bXXc"));
        assert!(!could_sanitize_to("count(1)", "part"));
        assert!(!could_sanitize_to("part_name", "part__name"));
    }

    #[test]
    fn test_sanitize_struct_inside_a_list() {
        let configs = HudiConfigs::new([(ENABLED, "true")]);
        let child = Field::new("sensor.id", DataType::Int64, false);
        let item = Arc::new(Field::new_struct("element", vec![child], true));
        let child = Field::new("sensor__id", DataType::Int64, false);
        let expected = Field::new_list(
            "frames",
            Field::new_struct("element", vec![child], true),
            true,
        );
        for list in [
            DataType::List(item.clone()),
            DataType::LargeList(item.clone()),
            DataType::FixedSizeList(item, 2),
        ] {
            let source = Schema::new(vec![Field::new("frames", list, true)]);
            let batch = arrow_array::RecordBatch::new_empty(Arc::new(source));
            let stored =
                crate::write::normalize_write_batch(&batch, 9, mask(&configs), &[]).unwrap();
            assert_eq!(stored.schema().field(0), &expected);
        }
    }

    #[tokio::test]
    async fn test_delete_records_checks_all_batches_before_deleting() {
        use crate::table::Table;
        use arrow_array::{ArrayRef, RecordBatch, StringArray};

        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::create(dir.path().to_str().unwrap())
            .with_table_name("events")
            .with_record_key_fields(["id"])
            .with_partition_fields(["part__name"])
            .with_option(ENABLED, "true")
            .create()
            .await
            .unwrap();
        let row = |field: &str| {
            RecordBatch::try_from_iter([
                ("id", Arc::new(StringArray::from(vec!["a"])) as ArrayRef),
                (field, Arc::new(StringArray::from(vec!["p"])) as ArrayRef),
            ])
            .unwrap()
        };
        table.append([row("part/name")]).await.unwrap();
        let error = table
            .delete_records([row("part/name"), row("part//name")])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("part//name"));
        let deleted = table.delete_records([row("part/name")]).await.unwrap();
        assert_eq!(deleted.num_deletes, 1);
    }

    #[test]
    fn test_sanitize_rejects_duplicate_fields_at_each_level() {
        let fields = Fields::from(vec![
            Field::new("a.b", DataType::Int64, false),
            Field::new("a__b", DataType::Int64, false),
        ]);
        for source in [
            Schema::new(fields.clone()),
            Schema::new(vec![Field::new("outer", DataType::Struct(fields), true)]),
        ] {
            let error = schema(&source, "__").unwrap_err();
            assert!(error.to_string().contains("duplicate column name 'a__b'"));
        }
    }

    #[test]
    fn test_sanitize_cannot_turn_data_into_a_meta_or_delete_column() {
        for name in [".hoodie_record_key", ".hoodie_is_deleted"] {
            let source = Schema::new(vec![Field::new(name, DataType::Boolean, false)]);
            assert!(
                schema(&source, "_")
                    .unwrap_err()
                    .to_string()
                    .contains("reserved column")
            );
        }
    }
}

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
//! The Hudi BLOB logical type: raw bytes stored inline in the data file or out of
//! line as a reference to a byte range of another file.
//!
//! Hudi marks a BLOB in its Avro schema with `"logicalType": "blob"` on a record of
//! three fields (`HoodieSchema.Blob` in Java Hudi):
//!
//! - `type`: enum `INLINE` | `OUT_OF_LINE`;
//! - `data`: nullable bytes, set for `INLINE`;
//! - `reference`: nullable record `{external_path: string, offset: long?, length:
//!   long?, managed: boolean}`, set for `OUT_OF_LINE`.
//!
//! Neither Parquet nor Lance marks the column, so it is recognised from the table
//! schema only. On read the column keeps that struct shape and carries the
//! `hudi_type = BLOB` field metadata, the same marker Java Hudi puts on a
//! Spark `StructField`.

use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field, Fields};

use crate::error::{CoreError, Result};
use crate::schema::HUDI_TYPE_METADATA_KEY;

/// Avro `logicalType` of a BLOB record.
pub(crate) const BLOB_LOGICAL_TYPE: &str = "blob";
/// `hudi_type` field metadata value of a BLOB column.
pub const BLOB_TYPE_DESCRIPTOR: &str = "BLOB";

pub(crate) const TYPE_FIELD: &str = "type";
pub(crate) const DATA_FIELD: &str = "data";
pub(crate) const REFERENCE_FIELD: &str = "reference";
pub(crate) const INLINE: &str = "INLINE";
pub(crate) const OUT_OF_LINE: &str = "OUT_OF_LINE";

/// Whether struct children have the BLOB layout: `type`, `data` and `reference`, in
/// that order, with `reference` holding `external_path`, `offset`, `length` and
/// `managed`.
pub(crate) fn has_blob_shape(children: &Fields) -> bool {
    let [type_field, data, reference] = children.iter().collect::<Vec<_>>()[..] else {
        return false;
    };
    type_field.name() == TYPE_FIELD
        && data.name() == DATA_FIELD
        && reference.name() == REFERENCE_FIELD
        && matches!(
            data.data_type(),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView
        )
        && matches!(reference.data_type(), DataType::Struct(r)
            if r.iter().map(|f| f.name().as_str()).eq(REFERENCE_FIELDS))
}

const REFERENCE_FIELDS: [&str; 4] = ["external_path", "offset", "length", "managed"];

/// Whether a column is written as a BLOB: marked `hudi_type = BLOB`, or an unmarked
/// struct with the BLOB layout and leaf types ([`has_blob_write_layout`]), which
/// Java Hudi's Flink writer also takes as a BLOB.
pub(crate) fn is_blob_column(field: &Field) -> bool {
    let marked = field
        .metadata()
        .get(HUDI_TYPE_METADATA_KEY)
        .is_some_and(|t| t == BLOB_TYPE_DESCRIPTOR);
    marked || matches!(field.data_type(), DataType::Struct(c) if has_blob_write_layout(c))
}

/// Whether struct children are a BLOB with the leaf types Java Hudi's writers
/// require: a string `type`, binary `data`, and a `reference` of a string
/// `external_path`, long `offset` and `length`, and boolean `managed`.
pub(crate) fn has_blob_write_layout(children: &Fields) -> bool {
    let is_string =
        |t: &DataType| matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View);
    if !has_blob_shape(children) || !is_string(children[0].data_type()) {
        return false;
    }
    let DataType::Struct(reference) = children[2].data_type() else {
        return false;
    };
    is_string(reference[0].data_type())
        && reference[1].data_type() == &DataType::Int64
        && reference[2].data_type() == &DataType::Int64
        && reference[3].data_type() == &DataType::Boolean
}

/// A visitor of [`for_each_blob_column`]: a BLOB column, its values when known, and
/// its Parquet path.
pub(crate) type BlobColumnVisitor<'a> =
    dyn FnMut(&Field, Option<&ArrayRef>, &[String]) -> Result<()> + 'a;

/// Calls `visit` with each BLOB column at or below `field`, its values when `column`
/// holds `field`'s values, and its path in the Parquet schema: through struct
/// fields, the items of List, LargeList and FixedSizeList, and the entries of a
/// Map, with the level names parquet-rs writes (`list` above a list item, the
/// entries field above a map's key and value).
pub(crate) fn for_each_blob_column(
    field: &Field,
    column: Option<&ArrayRef>,
    path: &mut Vec<String>,
    visit: &mut BlobColumnVisitor<'_>,
) -> Result<()> {
    use arrow_array::cast::AsArray;
    path.push(field.name().clone());
    let result = if is_blob_column(field) {
        visit(field, column, path)
    } else {
        match field.data_type() {
            DataType::Struct(children) => children.iter().enumerate().try_for_each(|(i, child)| {
                let values = column.map(|c| c.as_struct().column(i));
                for_each_blob_column(child, values, path, visit)
            }),
            DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
                let values = column.map(|c| match c.data_type() {
                    DataType::List(_) => c.as_list::<i32>().values(),
                    DataType::LargeList(_) => c.as_list::<i64>().values(),
                    _ => c.as_fixed_size_list().values(),
                });
                path.push("list".to_string());
                let result = for_each_blob_column(item, values, path, visit);
                path.pop();
                result
            }
            DataType::Map(entries, _) => {
                let values: Option<ArrayRef> =
                    column.map(|c| Arc::new(c.as_map().entries().clone()) as ArrayRef);
                for_each_blob_column(entries, values.as_ref(), path, visit)
            }
            _ => Ok(()),
        }
    };
    path.pop();
    result
}

/// Refuses a `type` other than `INLINE` or `OUT_OF_LINE` in the BLOB columns of
/// `field`, at any nesting depth: Java Hudi stores `type` as an Avro enum, whose
/// readers cannot decode another symbol.
pub(crate) fn validate_blob_values(field: &Field, column: &ArrayRef) -> Result<()> {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    for_each_blob_column(
        field,
        Some(column),
        &mut Vec::new(),
        &mut |blob, values, _| {
            if !matches!(blob.data_type(), DataType::Struct(c) if has_blob_write_layout(c)) {
                return Err(invalid_blob(blob));
            }
            let Some(values) = values else {
                return Ok(());
            };
            let blobs = values.as_struct();
            let types = arrow_cast::cast(blobs.column(0), &DataType::Utf8)?;
            let types = types.as_string::<i32>();
            for row in 0..blobs.len() {
                if blobs.is_valid(row)
                    && types.is_valid(row)
                    && !matches!(types.value(row), INLINE | OUT_OF_LINE)
                {
                    return Err(CoreError::InvalidValue(format!(
                        "BLOB column '{}' has type '{}' at row {row}; expected INLINE or OUT_OF_LINE",
                        blob.name(),
                        types.value(row)
                    )));
                }
            }
            Ok(())
        },
    )
}

/// Java Hudi's BLOB record (`HoodieSchema.Blob`), with its keys in the order Java
/// writes them.
const BLOB_AVRO_RECORD: &str = concat!(
    r#"{"type":"record","name":"blob","namespace":"","fields":["#,
    r#"{"name":"type","type":{"type":"enum","name":"blob_storage_type","symbols":["INLINE","OUT_OF_LINE"]}},"#,
    r#"{"name":"data","type":["null","bytes"],"default":null},"#,
    r#"{"name":"reference","type":["null",{"type":"record","name":"reference","fields":["#,
    r#"{"name":"external_path","type":"string"},"#,
    r#"{"name":"offset","type":["null","long"]},"#,
    r#"{"name":"length","type":["null","long"]},"#,
    r#"{"name":"managed","type":"boolean"}]}],"default":null}],"#,
    r#""logicalType":"blob"}"#
);

/// The Avro type of a BLOB column in a commit schema, as Java Hudi writes it.
///
/// Java validates a `blob` record against its canonical fields, including the
/// names of the nested `blob_storage_type` enum and `reference` record in the
/// null namespace, and silently drops the logical type when they differ. Those
/// names can be defined once per schema, so the first BLOB column carries the
/// definition and the rest refer to it by name, as Java's own schemas do.
pub(crate) fn blob_avro_type_json(field: &Field, defined: &mut bool) -> Result<String> {
    let DataType::Struct(children) = field.data_type() else {
        return Err(invalid_blob(field));
    };
    if !has_blob_write_layout(children) {
        return Err(invalid_blob(field));
    }
    if std::mem::replace(defined, true) {
        return Ok(format!("\"{BLOB_LOGICAL_TYPE}\""));
    }
    Ok(BLOB_AVRO_RECORD.to_string())
}

fn invalid_blob(field: &Field) -> CoreError {
    CoreError::Schema(format!(
        "BLOB column '{}' must be a struct of type (string), data (binary) and reference \
         (external_path string, offset and length long, managed boolean), got {}",
        field.name(),
        field.data_type()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blob_children(data: DataType) -> Fields {
        let reference = Fields::from(vec![
            Field::new("external_path", DataType::Utf8, false),
            Field::new("offset", DataType::Int64, true),
            Field::new("length", DataType::Int64, true),
            Field::new("managed", DataType::Boolean, false),
        ]);
        Fields::from(vec![
            Field::new(TYPE_FIELD, DataType::Utf8, false),
            Field::new(DATA_FIELD, data, true),
            Field::new(REFERENCE_FIELD, DataType::Struct(reference), true),
        ])
    }

    #[test]
    fn blob_shape_requires_the_three_fields_in_order() {
        assert!(has_blob_shape(&blob_children(DataType::Binary)));
        assert!(has_blob_shape(&blob_children(DataType::LargeBinary)));
        assert!(!has_blob_shape(&blob_children(DataType::Utf8)));
        let children = blob_children(DataType::Binary);
        let reordered = Fields::from(vec![
            children[1].clone(),
            children[0].clone(),
            children[2].clone(),
        ]);
        assert!(!has_blob_shape(&reordered));
        assert!(!has_blob_shape(&Fields::from(vec![
            children[0].clone(),
            children[1].clone(),
        ])));
    }
}

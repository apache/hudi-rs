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

use arrow_schema::{DataType, Fields};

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

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Field;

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

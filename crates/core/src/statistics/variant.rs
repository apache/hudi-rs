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
//! Row-group bounds for logical Variant paths.
use super::ColumnStatistics;
use arrow_schema::DataType;
use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, Type};
use parquet::file::metadata::ParquetMetaData;

/// A typed scalar leaf resolved against one Parquet footer.
pub(crate) struct VariantPathStatistics<'a> {
    metadata: &'a ParquetMetaData,
    leaf: usize,
    ty: DataType,
    column: &'a str,
}

impl<'a> VariantPathStatistics<'a> {
    /// Resolve literal object keys (or an empty path for the root scalar).
    /// Only non-repeated leaves with a known, compatible ordering are eligible.
    pub(crate) fn resolve(
        metadata: &'a ParquetMetaData,
        column: &'a str,
        keys: &[&str],
    ) -> Option<Self> {
        let file = metadata.file_metadata();
        let schema = file.schema_descr();
        let mut parts = vec![column, "typed_value"];
        for key in keys {
            parts.extend([*key, "typed_value"]);
        }
        let leaf = schema
            .columns()
            .iter()
            .position(|c| c.path().parts() == parts.as_slice())?;
        let desc = &schema.columns()[leaf];
        if !matches!(
            schema
                .get_column_root(leaf)
                .get_basic_info()
                .logical_type_ref(),
            Some(LogicalType::Variant(_))
        ) || desc.max_rep_level() != 0
            || file.column_order(leaf) != ColumnOrder::TYPE_DEFINED_ORDER(desc.sort_order())
        {
            return None;
        }
        let ty = match (
            desc.physical_type(),
            desc.logical_type_ref(),
            desc.converted_type(),
        ) {
            (Type::BOOLEAN, None, ConvertedType::NONE) => DataType::Boolean,
            (Type::INT32, None, ConvertedType::NONE) => DataType::Int32,
            (Type::INT64, None, ConvertedType::NONE) => DataType::Int64,
            (Type::INT32, Some(LogicalType::Integer(i)), _) if i.is_signed && i.bit_width == 32 => {
                DataType::Int32
            }
            (Type::INT64, Some(LogicalType::Integer(i)), _) if i.is_signed && i.bit_width == 64 => {
                DataType::Int64
            }
            (Type::BYTE_ARRAY, Some(LogicalType::String), _) => DataType::Utf8,
            _ => return None,
        };
        Some(Self {
            metadata,
            leaf,
            ty,
            column,
        })
    }

    /// Return exact bounds only when the typed leaf covers every row in this group.
    pub(crate) fn bounds(&self, row_group: usize) -> Option<ColumnStatistics> {
        let group = self.metadata.row_groups().get(row_group)?;
        let chunk = group.column(self.leaf);
        let stats = chunk.statistics()?;
        // Any null typed slot may carry a matching residual, even if all the
        // remaining typed values are outside the predicate range.
        if chunk.num_values() != group.num_rows()
            || stats.null_count_opt() != Some(0)
            || stats.is_min_max_deprecated()
            || !stats.min_is_exact()
            || !stats.max_is_exact()
        {
            return None;
        }
        if self.ty == DataType::Utf8 {
            std::str::from_utf8(stats.min_bytes_opt()?).ok()?;
            std::str::from_utf8(stats.max_bytes_opt()?).ok()?;
        }
        let bounds = ColumnStatistics::from_parquet_statistics(
            self.column,
            &self.ty,
            chunk.column_descr(),
            stats,
        );
        bounds.min_value.as_ref()?;
        bounds.max_value.as_ref()?;
        Some(bounds)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch, StringArray, cast::AsArray, types::Int64Type};
    use arrow_schema::{Field, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::FileMetaData;
    use parquet::file::properties::WriterProperties;
    use parquet::variant::{json_to_variant, shred_variant};
    use std::sync::Arc;

    #[test]
    fn test_footer_bounds_require_dense_typed_values_and_known_ordering() {
        let json: ArrayRef = Arc::new(StringArray::from(vec![
            r#"{"k":5}"#,
            r#"{"k":1}"#,
            r#"{"k":50}"#,
            r#"{"k":"100"}"#,
        ]));
        let target = DataType::Struct(vec![Field::new("k", DataType::Int64, true)].into());
        let values = shred_variant(&json_to_variant(&json).unwrap(), &target).unwrap();
        let schema = Arc::new(Schema::new(vec![values.field("v")]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(values.into_inner())]).unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let footer = writer.close().unwrap();

        assert!(VariantPathStatistics::resolve(&footer, "v", &[]).is_none());
        let leaf = VariantPathStatistics::resolve(&footer, "v", &["k"]).unwrap();
        let dense = leaf.bounds(0).unwrap();
        let value = |a: Option<ArrayRef>| a.unwrap().as_primitive::<Int64Type>().value(0);
        assert_eq!((value(dense.min_value), value(dense.max_value)), (1, 5));
        assert!(leaf.bounds(1).is_none());

        let file = footer.file_metadata();
        let unordered = FileMetaData::new(
            file.version(),
            file.num_rows(),
            None,
            None,
            file.schema_descr_ptr(),
            None,
        );
        let unordered = ParquetMetaData::new(unordered, footer.row_groups().to_vec());
        assert!(VariantPathStatistics::resolve(&unordered, "v", &["k"]).is_none());
    }
}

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
//! Typed scalar projection over Hudi Variant columns.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::file::metadata::ParquetMetaData;
use parquet::variant::{
    VariantArray, VariantPath, VariantPathElement, VariantType, unshred_variant,
};

use crate::Result;
use crate::error::CoreError;
use crate::expr::filter::{Filter, SchemableFilter};
use crate::statistics::VariantPathStatistics;

/// Optional typed Variant expressions for one table or file-group scan.
#[derive(Clone, Debug, Default)]
pub struct VariantScan {
    pub(crate) scalar: Option<Arc<VariantProjection>>,
    pub(crate) predicates: Vec<VariantPredicate>,
}

impl VariantScan {
    /// Replace a selected Variant column with a nullable scalar at this path.
    pub fn with_projection(mut self, column: impl Into<String>, path: TypedVariantPath) -> Self {
        self.scalar = Some(Arc::new(VariantProjection {
            column: column.into(),
            path,
        }));
        self
    }

    /// The selected Variant column and path, if present.
    pub fn projection(&self) -> Option<(&str, &TypedVariantPath)> {
        self.scalar.as_ref().map(|p| (p.column.as_str(), &p.path))
    }

    /// Apply this comparison to the winning rows.
    pub fn with_predicate(mut self, predicate: VariantPredicate) -> Self {
        self.predicates.push(predicate);
        self
    }

    /// The comparisons requested by this scan.
    pub fn predicates(&self) -> &[VariantPredicate] {
        &self.predicates
    }
}

/// The scalar view shared by a file group's base and log readers.
#[derive(Debug)]
pub(crate) struct VariantProjection {
    pub column: String,
    pub path: TypedVariantPath,
}

impl VariantProjection {
    /// Narrow just the Variant root. Keep metadata and the binary residual at
    /// every ancestor, since any one of them may hold the requested path.
    pub(crate) fn parquet_mask(
        &self,
        schema: &parquet::schema::types::SchemaDescriptor,
    ) -> Option<parquet::arrow::ProjectionMask> {
        let mut path = vec![self.column.clone()];
        for part in self.path.elements.iter() {
            let VariantPathElement::Field { name } = part else {
                return None;
            };
            path.extend(["typed_value".to_owned(), name.to_string()]);
        }
        if path.len() == 1 {
            return None;
        }
        let columns = schema.columns();
        let index = columns
            .iter()
            .position(|c| c.path().parts().starts_with(&path))?;
        if !matches!(
            schema
                .get_column_root(index)
                .get_basic_info()
                .logical_type_ref(),
            Some(parquet::basic::LogicalType::Variant(_))
        ) {
            return None;
        }
        let keep = columns.iter().enumerate().filter_map(|(index, column)| {
            let parts = column.path().parts();
            let (leaf, parent) = parts.split_last()?;
            let required = parts[0] != self.column
                || parts.starts_with(&path)
                || (matches!(leaf.as_str(), "value" | "metadata") && path.starts_with(parent));
            required.then_some(index)
        });
        Some(parquet::arrow::ProjectionMask::leaves(schema, keep))
    }

    pub fn scalar_schema(&self, schema: &SchemaRef, index: usize) -> SchemaRef {
        let mut fields = schema.fields().to_vec();
        fields[index] = Arc::new(Field::new(
            fields[index].name(),
            self.path.target_type().clone(),
            true,
        ));
        Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
    }

    pub fn finish_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let Some((index, field)) = schema.column_with_name(&self.column) else {
            return Ok(batch);
        };
        field.try_extension_type::<VariantType>()?;
        self.project_at(&batch, index)
    }

    pub fn project_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        let schema = batch.schema();
        let Some(index) = crate::schema::batch_evolution::index_of_ci(&schema, &self.column)?
        else {
            // A column omitted by a partial update must stay absent for the merger.
            return Ok(batch.clone());
        };
        self.project_at(batch, index)
    }

    fn project_at(&self, batch: &RecordBatch, index: usize) -> Result<RecordBatch> {
        let schema = batch.schema();
        let mut columns = batch.columns().to_vec();
        columns[index] = self.path.extract_values(&self.column, &columns[index])?;
        Ok(RecordBatch::try_new(
            self.scalar_schema(&schema, index),
            columns,
        )?)
    }
}

/// A Variant path and the scalar Arrow type to extract. An empty path selects
/// the root. Missing paths, nulls and failed scalar casts yield SQL null.
#[derive(Debug, Clone, PartialEq)]
pub struct TypedVariantPath {
    elements: VariantPath<'static>,
    target: DataType,
}

impl TypedVariantPath {
    /// Parse Arrow path syntax, including quoted object keys and array indices.
    pub fn new(path: &str, as_type: DataType) -> Result<Self> {
        if !matches!(
            as_type,
            DataType::Boolean
                | DataType::Int32
                | DataType::Int64
                | DataType::Float64
                | DataType::Utf8
        ) {
            return Err(CoreError::Unsupported(format!(
                "unsupported Variant scalar type {as_type}"
            )));
        }
        let path = if path.is_empty() {
            VariantPath::default()
        } else {
            VariantPath::try_from(path)?
        };
        let path = path
            .iter()
            .map(|part| match part {
                VariantPathElement::Field { name } => VariantPathElement::field(name.to_string()),
                VariantPathElement::Index { index } => VariantPathElement::index(*index),
            })
            .collect();
        Ok(Self {
            elements: path,
            target: as_type,
        })
    }

    /// Arrow type produced by this extraction.
    pub fn target_type(&self) -> &DataType {
        &self.target
    }

    // A child can contain arbitrary data under a null parent. Include every
    // ancestor's validity when deciding which rows can use the typed leaf.
    fn typed_child(&self, column: &ArrayRef) -> Option<(ArrayRef, Option<NullBuffer>)> {
        use arrow_array::cast::AsArray;
        let mut envelope = column;
        let mut valid = column.nulls().cloned();
        for part in self.elements.iter() {
            let VariantPathElement::Field { name } = part else {
                return None;
            };
            let object = envelope.as_struct_opt()?.column_by_name("typed_value")?;
            envelope = object.as_struct_opt()?.column_by_name(name)?;
            valid = NullBuffer::union(valid.as_ref(), object.nulls());
            valid = NullBuffer::union(valid.as_ref(), envelope.nulls());
        }
        let leaf = envelope.as_struct_opt()?;
        let typed = leaf.column_by_name("typed_value")?;
        if typed.data_type() != &self.target {
            return None;
        }
        valid = NullBuffer::union(valid.as_ref(), typed.nulls());
        if let Some(residual) = leaf.column_by_name("value")
            && residual.null_count() != residual.len()
        {
            // Only a null residual permits taking the scalar directly.
            let absent = NullBuffer::new(!residual.nulls()?.inner());
            valid = NullBuffer::union(valid.as_ref(), Some(&absent));
        }
        Some((typed.clone(), valid))
    }

    /// Extract one nullable scalar per input row from an extension-marked column.
    pub fn extract(&self, field: &Field, column: &ArrayRef) -> Result<ArrayRef> {
        field.try_extension_type::<VariantType>()?;
        self.extract_values(field.name(), column)
    }

    fn extract_values(&self, name: &str, column: &ArrayRef) -> Result<ArrayRef> {
        let Some((typed, valid)) = self.typed_child(column) else {
            return self.decode_values(name, column);
        };
        let Some(valid) = valid.filter(|mask| mask.null_count() > 0) else {
            return Ok(typed);
        };
        if valid.null_count() == column.len() {
            return self.decode_values(name, column);
        }

        let missing = BooleanArray::new(!valid.inner(), None);
        let fallback = arrow::compute::filter(column, &missing)?;
        let decoded = self.decode_values(name, &fallback)?;
        let mut next = 0;
        let indices: Vec<_> = (0..column.len())
            .map(|row| {
                if valid.is_valid(row) {
                    (0, row)
                } else {
                    let index = next;
                    next += 1;
                    (1, index)
                }
            })
            .collect();
        Ok(arrow_select::interleave::interleave(
            &[typed.as_ref(), decoded.as_ref()],
            &indices,
        )?)
    }

    fn decode_values(&self, name: &str, column: &ArrayRef) -> Result<ArrayRef> {
        use arrow_array::builder::{
            BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
        };
        let logical = unshred_variant(&VariantArray::try_new(column.as_ref())?)?;
        macro_rules! extract {
            ($builder:ty, $accessor:ident) => {{
                let mut out = <$builder>::new();
                crate::schema::variant::visit_logical_values(&logical, name, |value| {
                    let selected = value.as_ref().and_then(|v| v.get_path(&self.elements));
                    out.append_option(selected.as_ref().and_then(|v| v.$accessor()));
                })?;
                Ok(Arc::new(out.finish()) as ArrayRef)
            }};
        }
        match &self.target {
            DataType::Boolean => extract!(BooleanBuilder, as_boolean),
            DataType::Int32 => extract!(Int32Builder, as_int32),
            DataType::Int64 => extract!(Int64Builder, as_int64),
            DataType::Float64 => extract!(Float64Builder, as_f64),
            DataType::Utf8 => extract!(StringBuilder, as_string),
            ty => Err(CoreError::Unsupported(format!(
                "unsupported Variant scalar type {ty}"
            ))),
        }
    }
}

/// A typed path comparison applied to the winning rows of a table read.
#[derive(Debug, Clone)]
pub struct VariantPredicate {
    path: TypedVariantPath,
    comparison: SchemableFilter,
}

impl VariantPredicate {
    /// Compare a path in the filter's root column using its operator and literals.
    pub fn new(filter: Filter, path: &str, as_type: DataType) -> Result<Self> {
        let path = TypedVariantPath::new(path, as_type.clone())?;
        let schema = Schema::new(vec![Field::new(&filter.field, as_type, true)]);
        let comparison = SchemableFilter::try_from((filter, &schema))?;
        Ok(Self { path, comparison })
    }

    /// Variant column containing the path.
    pub fn column(&self) -> &str {
        self.comparison.field.name()
    }

    pub(crate) fn matches_projection(&self, column: &str, path: &TypedVariantPath) -> bool {
        self.column() == column && &self.path == path
    }

    pub(crate) fn compare_values(&self, values: &ArrayRef) -> Result<BooleanArray> {
        self.comparison.apply_comparison(values)
    }

    pub(crate) fn validate_root(&self, schema: &Schema) -> Result<()> {
        schema
            .field_with_name(self.column())?
            .try_extension_type::<VariantType>()?;
        Ok(())
    }

    /// Evaluate this predicate after schema reconciliation or record merging.
    pub fn evaluate(&self, batch: &RecordBatch) -> Result<BooleanArray> {
        let schema = batch.schema();
        let index = schema.index_of(self.column())?;
        let values = self
            .path
            .extract(schema.field(index), batch.column(index))?;
        self.comparison.apply_comparison(&values)
    }

    pub(crate) fn pruning_bounds<'a>(
        &'a self,
        metadata: &'a ParquetMetaData,
    ) -> Option<(VariantPathStatistics<'a>, &'a SchemableFilter)> {
        let keys = self
            .path
            .elements
            .iter()
            .map(|part| match part {
                VariantPathElement::Field { name } => Some(name.as_ref()),
                VariantPathElement::Index { .. } => None,
            })
            .collect::<Option<Vec<_>>>()?;
        Some((
            VariantPathStatistics::resolve(metadata, self.column(), &keys)?,
            &self.comparison,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{StringArray, cast::AsArray, types::Int64Type};
    use parquet::variant::json_to_variant;

    #[test]
    fn predicate_requires_exactly_one_value_for_single_value_operator() {
        for values in [vec![], vec!["1".to_string(), "2".to_string()]] {
            let filter = Filter {
                field: "v".to_string(),
                operator: crate::expr::ExprOperator::Eq,
                values,
            };
            let err = VariantPredicate::new(filter, "k", DataType::Int64).unwrap_err();
            assert!(
                err.to_string().contains("requires exactly one value"),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn dense_projection_reuses_the_typed_leaf() {
        let json: ArrayRef = Arc::new(StringArray::from(vec![r#"{"qty":7,"other":"unused"}"#]));
        let ty = DataType::Struct(vec![Arc::new(Field::new("qty", DataType::Int64, true))].into());
        let shredded =
            parquet::variant::shred_variant(&json_to_variant(&json).unwrap(), &ty).unwrap();
        let field = shredded.field("v");
        let values: ArrayRef = Arc::new(shredded.into_inner());
        let child = values
            .as_struct()
            .column_by_name("typed_value")
            .unwrap()
            .as_struct()
            .column_by_name("qty")
            .unwrap()
            .as_struct()
            .column_by_name("typed_value")
            .unwrap()
            .clone();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![values]).unwrap();
        let projection = VariantProjection {
            column: "v".into(),
            path: TypedVariantPath::new("qty", DataType::Int64).unwrap(),
        };
        let scalar = projection.finish_batch(batch).unwrap();
        assert!(Arc::ptr_eq(scalar.column(0), &child));
    }

    #[test]
    fn mixed_projection_decodes_only_the_uncovered_rows() {
        use arrow_array::{BinaryViewArray, StructArray};

        let json: ArrayRef = Arc::new(StringArray::from(vec![
            r#"{"qty":7}"#,
            r#"{"qty":"n/a"}"#,
            r#"{"qty":42}"#,
            r#"{"qty":9,"other":1}"#,
            "{}",
        ]));
        let target = DataType::Struct(vec![Field::new("qty", DataType::Int64, true)].into());
        let shredded =
            parquet::variant::shred_variant(&json_to_variant(&json).unwrap(), &target).unwrap();
        let field = shredded.field("v").with_nullable(true);
        let (fields, mut columns, _) = shredded.into_inner().into_parts();
        // A whole-batch decode would fail on the first row's broken metadata.
        let mut metadata: Vec<_> = columns[0].as_binary_view().iter().collect();
        metadata[0] = Some(&[255, 255]);
        columns[0] = Arc::new(BinaryViewArray::from(metadata));
        // A null parent must hide the otherwise valid typed value 42.
        let nulls = NullBuffer::from(vec![true, true, false, true, true]);
        let column: ArrayRef = Arc::new(StructArray::new(fields, columns, Some(nulls)));
        let path = TypedVariantPath::new("qty", DataType::Int64).unwrap();
        let result = path.extract(&field, &column).unwrap();
        assert_eq!(
            result
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>(),
            [Some(7), None, None, Some(9), None]
        );
    }

    #[test]
    fn malformed_external_value_returns_error() {
        use arrow_array::{Array, BinaryArray, StructArray};
        let bytes = |data: &[u8]| Arc::new(BinaryArray::from_vec(vec![data])) as ArrayRef;
        let value = StructArray::from(vec![
            (
                Arc::new(Field::new("metadata", DataType::Binary, false)),
                bytes(&[255, 255]),
            ),
            (
                Arc::new(Field::new("value", DataType::Binary, false)),
                bytes(&[0]),
            ),
        ]);
        let field =
            Field::new("v", value.data_type().clone(), false).with_extension_type(VariantType);
        let path = TypedVariantPath::new("", DataType::Int64).unwrap();
        let err = path
            .extract(&field, &(Arc::new(value) as ArrayRef))
            .unwrap_err();
        assert!(err.to_string().contains("invalid Variant 'v'"), "{err}");
    }

    #[test]
    fn typed_extraction_distinguishes_zero_from_absent_or_uncastable() {
        let json: ArrayRef = Arc::new(StringArray::from(vec![
            Some(r#"{"items":[{"a.b":0}]}"#),
            Some(r#"{"items":[{"a.b":"invalid"}]}"#),
            Some(r#"{"items":[{"a.b":null}]}"#),
            Some(r#"{"items":[]}"#),
            Some("null"),
            None,
        ]));
        let array = json_to_variant(&json).unwrap();
        let field = array.field("v");
        let value: ArrayRef = Arc::new(array.into_inner());
        let path = TypedVariantPath::new("items[0]['a.b']", DataType::Int64).unwrap();
        let out = path.extract(&field, &value).unwrap();
        assert_eq!(
            out.as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
            [Some(0), None, None, None, None, None]
        );
    }
}

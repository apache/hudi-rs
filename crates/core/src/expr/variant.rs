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

use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::file::metadata::ParquetMetaData;
use parquet::variant::{
    GetOptions, VariantArray, VariantPath, VariantPathElement, VariantType, unshred_variant,
    variant_get,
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
        columns[index] = match self.path.dense_typed_child(&columns[index]) {
            Some(typed) => typed,
            None => self.path.extract_values(&self.column, &columns[index])?,
        };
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
                VariantPathElement::Field { name } => {
                    Ok(VariantPathElement::field(name.to_string()))
                }
                VariantPathElement::Index { index } => Ok(VariantPathElement::index(*index)),
                VariantPathElement::ListElement => Err(CoreError::Unsupported(
                    "unsupported list wildcard `[*]` in a Variant path".to_string(),
                )),
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            elements: path,
            target: as_type,
        })
    }

    /// Arrow type produced by this extraction.
    pub fn target_type(&self) -> &DataType {
        &self.target
    }

    // A non-null typed child at every level proves the path is covered in
    // every row. Residual sibling fields do not contribute to this scalar.
    pub(crate) fn dense_typed_child(&self, column: &ArrayRef) -> Option<ArrayRef> {
        use arrow_array::{Array, cast::AsArray};
        let mut envelope = column;
        for part in self.elements.iter() {
            let VariantPathElement::Field { name } = part else {
                return None;
            };
            if envelope.null_count() != 0 {
                return None;
            }
            let object = envelope.as_struct_opt()?.column_by_name("typed_value")?;
            if object.null_count() != 0 {
                return None;
            }
            envelope = object.as_struct_opt()?.column_by_name(name)?;
        }
        let leaf = envelope.as_struct_opt()?;
        let typed = leaf.column_by_name("typed_value")?;
        if leaf.null_count() != 0
            || typed.null_count() != 0
            || typed.data_type() != &self.target
            || leaf
                .column_by_name("value")
                .is_some_and(|residual| residual.null_count() != residual.len())
        {
            return None;
        }
        Some(typed.clone())
    }

    /// Extract one nullable scalar per input row from an extension-marked column.
    pub fn extract(&self, field: &Field, column: &ArrayRef) -> Result<ArrayRef> {
        field.try_extension_type::<VariantType>()?;
        self.extract_values(field.name(), column)
    }

    fn extract_values(&self, name: &str, column: &ArrayRef) -> Result<ArrayRef> {
        let array = VariantArray::try_new(column.as_ref())?;
        // An unshredded column is read as it is: `unshred_variant` fills a missing
        // value with a Variant null, which would hide it from the check below.
        let logical = if array.typed_value_column().is_some() {
            unshred_variant(&array)?
        } else {
            array
        };
        crate::schema::variant::visit_logical_values(&logical, name, |_| {})?;
        // `variant_get` applies Arrow's Variant casts (any number reads as a double,
        // a number or a string as a boolean), which `Variant::as_*` does not.
        let as_type = Arc::new(Field::new(name, self.target.clone(), true));
        Ok(variant_get(
            &ArrayRef::from(logical),
            GetOptions::new_with_path(self.elements.clone()).with_as_type(Some(as_type)),
        )?)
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
                VariantPathElement::Index { .. } | VariantPathElement::ListElement => None,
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

    /// A scalar is read from any Variant value Arrow can cast to it, not only
    /// from a value already of that type.
    #[test]
    fn typed_extraction_casts_scalars() {
        use arrow_array::types::{Float64Type, Int32Type};
        use parquet::variant::{Variant, VariantArrayBuilder, VariantDecimal4};
        let mut builder = VariantArrayBuilder::new(9);
        builder.append_variant(Variant::from(3i8));
        builder.append_variant(Variant::from(7i64));
        builder.append_variant(Variant::from(1.5f32));
        builder.append_variant(Variant::from(-2.5f64));
        builder.append_variant(Variant::from(VariantDecimal4::try_new(1250, 2).unwrap()));
        builder.append_variant(Variant::from(true));
        builder.append_variant(Variant::from("true"));
        builder.append_variant(Variant::from(0i32));
        builder.append_variant(Variant::Null);
        let array = builder.build();
        let field = array.field("v");
        let value: ArrayRef = Arc::new(array.into_inner());
        let extract = |ty: DataType| {
            TypedVariantPath::new("", ty)
                .unwrap()
                .extract(&field, &value)
                .unwrap()
        };

        let doubles = extract(DataType::Float64);
        assert_eq!(
            doubles
                .as_primitive::<Float64Type>()
                .iter()
                .collect::<Vec<_>>(),
            [
                Some(3.0),
                Some(7.0),
                Some(1.5),
                Some(-2.5),
                Some(12.5),
                Some(1.0),
                None,
                Some(0.0),
                None
            ]
        );
        let longs = extract(DataType::Int64);
        assert_eq!(
            longs.as_primitive::<Int64Type>().iter().collect::<Vec<_>>(),
            [
                Some(3),
                Some(7),
                Some(1),
                Some(-2),
                Some(12),
                Some(1),
                None,
                Some(0),
                None
            ]
        );
        let ints = extract(DataType::Int32);
        assert_eq!(
            ints.as_primitive::<Int32Type>().iter().collect::<Vec<_>>(),
            [
                Some(3),
                Some(7),
                Some(1),
                Some(-2),
                Some(12),
                Some(1),
                None,
                Some(0),
                None
            ]
        );
        let booleans = extract(DataType::Boolean);
        assert_eq!(
            booleans.as_boolean().iter().collect::<Vec<_>>(),
            [
                Some(true),
                Some(true),
                Some(true),
                Some(true),
                None,
                Some(true),
                Some(true),
                Some(false),
                None
            ]
        );
        let strings = extract(DataType::Utf8);
        assert_eq!(
            strings.as_string::<i32>().iter().collect::<Vec<_>>(),
            [None, None, None, None, None, None, Some("true"), None, None]
        );
    }

    #[test]
    fn missing_value_bytes_are_an_error_and_a_null_row_is_null() {
        use arrow_array::{Array, BinaryArray, StructArray};
        use arrow_buffer::NullBuffer;
        let json: ArrayRef = Arc::new(StringArray::from(vec!["7"]));
        let encoded = json_to_variant(&json).unwrap();
        let metadata = arrow_cast::cast(encoded.metadata_column(), &DataType::Binary).unwrap();
        let fields = vec![
            Arc::new(Field::new("metadata", DataType::Binary, false)),
            Arc::new(Field::new("value", DataType::Binary, true)),
        ];
        let no_bytes: ArrayRef = Arc::new(BinaryArray::from(vec![None::<&[u8]>]));
        let path = TypedVariantPath::new("", DataType::Int64).unwrap();
        for (row_is_null, expected) in [(false, None), (true, Some(vec![None]))] {
            let value = StructArray::new(
                fields.clone().into(),
                vec![metadata.clone(), no_bytes.clone()],
                row_is_null.then(|| NullBuffer::new_null(1)),
            );
            let field =
                Field::new("v", value.data_type().clone(), true).with_extension_type(VariantType);
            let out = path.extract(&field, &(Arc::new(value) as ArrayRef));
            match expected {
                None => {
                    let err = out.unwrap_err();
                    assert!(err.to_string().contains("missing Variant bytes"), "{err}");
                }
                Some(expected) => assert_eq!(
                    out.unwrap()
                        .as_primitive::<Int64Type>()
                        .iter()
                        .collect::<Vec<_>>(),
                    expected
                ),
            }
        }
    }

    #[test]
    fn list_wildcard_path_is_rejected() {
        let err = TypedVariantPath::new("items[*].a", DataType::Int64).unwrap_err();
        assert!(matches!(err, CoreError::Unsupported(_)), "{err}");
        assert!(err.to_string().contains("list wildcard"), "{err}");
    }
}

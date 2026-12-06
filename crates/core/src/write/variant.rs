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
//! Variant handling at the Arrow input and Parquet output boundaries.

use crate::error::{CoreError, Result};
use crate::schema::variant::contains_variant;
use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::{ArrowSchemaConverter, arrow_writer::ArrowWriterOptions};
use parquet::basic::LogicalType;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::{SchemaDescriptor, Type, TypePtr};
use parquet::variant::{Variant, VariantArray, VariantType, shred_variant};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Physical encoding options for a native INSERT commit.
#[derive(Clone, Debug, Default)]
pub struct AppendOptions {
    /// Top-level Variant column names and their Parquet shredding target types.
    /// Unlisted columns use the default unshredded encoding.
    pub variant_shredding: BTreeMap<String, DataType>,
}

impl AppendOptions {
    pub(super) fn encode(&self, batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
        if self.variant_shredding.is_empty() {
            return Ok(batches);
        }
        batches
            .into_iter()
            .map(|batch| {
                let schema = batch.schema();
                let mut fields = schema.fields().to_vec();
                let mut columns = batch.columns().to_vec();
                for (name, target) in &self.variant_shredding {
                    let index = schema.index_of(name)?;
                    let field = &fields[index];
                    field.try_extension_type::<VariantType>()?;
                    let array = VariantArray::try_new(columns[index].as_ref())?;
                    let shredded = shred_variant(&array, target)?;
                    fields[index] = Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(shredded.data_type().clone()),
                    );
                    columns[index] = Arc::new(shredded.into_inner());
                }
                Ok(RecordBatch::try_new(
                    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
                    columns,
                )?)
            })
            .collect()
    }
}

// Validate logical input before normalization can drop a physical child or a
// shredding kernel can interpret unchecked bytes.
pub(super) fn validate(field: &Field, column: &ArrayRef) -> Result<()> {
    if !contains_variant(field) {
        return Ok(());
    }
    if field.has_valid_extension_type::<VariantType>() {
        let array = VariantArray::try_new(column.as_ref())?;
        if array.typed_value_column().is_some() {
            return Err(CoreError::Unsupported(format!(
                "supply logical unshredded Variant values for '{}'",
                field.name()
            )));
        }
        let metadata = arrow_cast::cast(array.metadata_column(), &DataType::BinaryView)?;
        let values = arrow_cast::cast(array.value_column(), &DataType::BinaryView)?;
        for row in 0..array.len() {
            if array.is_null(row) {
                continue;
            }
            if metadata.is_null(row) || values.is_null(row) {
                return Err(CoreError::Write(format!(
                    "missing Variant bytes in '{}' at row {row}",
                    field.name()
                )));
            }
            Variant::try_new(
                metadata.as_binary_view().value(row),
                values.as_binary_view().value(row),
            )
            .map_err(|e| {
                CoreError::Write(format!(
                    "invalid Variant '{}' at row {row}: {e}",
                    field.name()
                ))
            })?;
        }
        return Ok(());
    }
    match field.data_type() {
        DataType::Struct(fields) => {
            for (child, values) in fields.iter().zip(column.as_struct().columns()) {
                validate(child, values)?;
            }
        }
        DataType::List(child) => validate(child, column.as_list::<i32>().values())?,
        DataType::LargeList(child) => validate(child, column.as_list::<i64>().values())?,
        DataType::FixedSizeList(child, _) => validate(child, column.as_fixed_size_list().values())?,
        _ => {}
    }
    Ok(())
}

pub(super) fn writer_options(
    schema: &Schema,
    props: WriterProperties,
) -> Result<ArrowWriterOptions> {
    let options = ArrowWriterOptions::new().with_properties(props);
    if !schema.fields().iter().any(|f| contains_variant(f)) {
        return Ok(options);
    }
    let converted = ArrowSchemaConverter::new().convert(schema)?;
    Ok(
        options.with_parquet_schema(SchemaDescriptor::new(variant_v1(
            &converted.root_schema_ptr(),
        )?)),
    )
}

// Arrow 59 omits specification_version; parquet-java interprets that as zero,
// while Spark's Variant reader accepts version 1. Keep the standard annotation
// and its encoding version explicit without changing physical fields or levels.
fn variant_v1(node: &TypePtr) -> Result<TypePtr> {
    if node.is_primitive() {
        return Ok(node.clone());
    }
    let info = node.get_basic_info();
    let logical = match info.logical_type_ref() {
        Some(LogicalType::Variant(version)) if version.specification_version.is_none() => {
            Some(LogicalType::variant(Some(1)))
        }
        other => other.cloned(),
    };
    let fields = node
        .get_fields()
        .iter()
        .map(variant_v1)
        .collect::<Result<Vec<_>>>()?;
    let mut builder = Type::group_type_builder(info.name())
        .with_converted_type(info.converted_type())
        .with_logical_type(logical)
        .with_fields(fields);
    if info.has_id() {
        builder = builder.with_id(Some(info.id()));
    }
    if info.has_repetition() {
        builder = builder.with_repetition(info.repetition());
    }
    Ok(Arc::new(builder.build()?))
}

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
use parquet::variant::{VariantArray, VariantType, shred_variant};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Physical encoding options for a native INSERT commit.
#[derive(Clone, Debug, Default)]
pub struct AppendOptions {
    /// Top-level Variant column names and their Parquet shredding target types.
    /// Unlisted columns use the default unshredded encoding.
    pub variant_shredding: BTreeMap<String, DataType>,
}

// Accept only targets that the Arrow writer maps to a Parquet Variant shredded type.
// In particular, FixedSizeBinary(16) would lack the required UUID annotation.
fn validate_shredding_target(name: &str, target: &DataType) -> Result<()> {
    use arrow_schema::TimeUnit::{Microsecond, Nanosecond};
    match target {
        DataType::Struct(fields) if fields.is_empty() => Err(CoreError::Schema(format!(
            "Variant shredding target for '{name}' contains an empty struct"
        ))),
        DataType::Struct(fields) => fields
            .iter()
            .try_for_each(|f| validate_shredding_target(name, f.data_type())),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _) => validate_shredding_target(name, f.data_type()),
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Time64(Microsecond)
        | DataType::Timestamp(Microsecond | Nanosecond, _)
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView => Ok(()),
        DataType::Decimal32(p @ 1..=arrow_schema::DECIMAL32_MAX_PRECISION, s)
        | DataType::Decimal64(p @ 1..=arrow_schema::DECIMAL64_MAX_PRECISION, s)
        | DataType::Decimal128(p @ 1..=arrow_schema::DECIMAL128_MAX_PRECISION, s)
            if u8::try_from(*s).is_ok_and(|scale| scale <= *p) =>
        {
            Ok(())
        }
        _ => Err(CoreError::Schema(format!(
            "unsupported Variant shredding target {target} for '{name}'"
        ))),
    }
}

pub(super) fn encode_batches(
    batches: Vec<RecordBatch>,
    targets: &BTreeMap<String, DataType>,
) -> Result<Vec<RecordBatch>> {
    if targets.is_empty() {
        return Ok(batches);
    }
    for (name, target) in targets {
        validate_shredding_target(name, target)?;
    }
    batches
        .into_iter()
        .map(|batch| {
            let schema = batch.schema();
            let mut fields = schema.fields().to_vec();
            let mut columns = batch.columns().to_vec();
            for (name, target) in targets {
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
        return crate::schema::variant::visit_logical_values(&array, field.name(), |_| {});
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
        DataType::Map(entries, _) => {
            // A sliced map keeps every entry of its parent; check only those that
            // its own non-null rows reference.
            let map = column.as_map();
            let offsets = map.value_offsets();
            let rows = match map.nulls() {
                Some(nulls) => nulls.valid_slices().collect(),
                None => vec![(0, map.len())],
            };
            for (start, end) in rows {
                let (from, to) = (offsets[start] as usize, offsets[end] as usize);
                let visible: ArrayRef = Arc::new(map.entries().slice(from, to - from));
                validate(entries, &visible)?;
            }
        }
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

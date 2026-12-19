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
//! The Hudi VECTOR logical type.
//!
//! On storage a vector is an Avro `fixed` (a Parquet `FIXED_LEN_BYTE_ARRAY`) of `dimension`
//! little-endian elements packed contiguously; Lance base files hold a `FixedSizeList`.
//! hudi-rs reads it as a `FixedSizeList` of non-null `element`s, with field metadata
//! `hudi_type` set to the descriptor Spark carries, such as `VECTOR(128)`.

use crate::error::{CoreError, Result};
use crate::schema::HUDI_TYPE_METADATA_KEY;
use apache_avro::schema::FixedSchema;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, FixedSizeBinaryArray, FixedSizeListArray, PrimitiveArray,
};
use arrow_buffer::{Buffer, ScalarBuffer};
use arrow_schema::{DataType, Field, FieldRef, Schema};
use serde_json::Value;
use std::sync::Arc;

pub(crate) const VECTOR_LOGICAL_TYPE: &str = "vector";
/// Base-file metadata key (Parquet footer, Lance schema metadata) listing the vector columns
/// as comma-separated `name:VECTOR(dim[, elementType])` entries.
pub(crate) const VECTOR_COLUMNS_METADATA_KEY: &str = "hoodie.vector.columns";
const ELEMENT_FIELD_NAME: &str = "element";
const DESCRIPTOR_TYPE_NAME: &str = "VECTOR";
const FIXED_BYTES_BACKING: &str = "FIXED_BYTES";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VectorElementType {
    Float,
    Double,
    Int8,
}

impl VectorElementType {
    /// Case-insensitive, as Java's `VectorElementType.fromString`.
    fn parse(name: &str) -> Result<Self> {
        [Self::Float, Self::Double, Self::Int8]
            .into_iter()
            .find(|t| t.name().eq_ignore_ascii_case(name))
            .ok_or_else(|| CoreError::Schema(format!("Unknown vector element type: {name}")))
    }

    fn name(self) -> &'static str {
        match self {
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::Int8 => "INT8",
        }
    }

    fn byte_width(self) -> usize {
        match self {
            Self::Float => 4,
            Self::Double => 8,
            Self::Int8 => 1,
        }
    }

    fn arrow_type(self) -> DataType {
        match self {
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Int8 => DataType::Int8,
        }
    }

    fn from_arrow(data_type: &DataType) -> Option<Self> {
        match data_type {
            DataType::Float32 => Some(Self::Float),
            DataType::Float64 => Some(Self::Double),
            DataType::Int8 => Some(Self::Int8),
            _ => None,
        }
    }
}

fn parse_storage_backing(name: &str) -> Result<()> {
    if name.eq_ignore_ascii_case(FIXED_BYTES_BACKING) {
        Ok(())
    } else {
        Err(CoreError::Schema(format!(
            "Unknown vector storage backing: {name}"
        )))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct VectorType {
    dimension: i32,
    element_type: VectorElementType,
}

impl VectorType {
    /// The vector an Avro `fixed` declares, or `None` when it is not one.
    ///
    /// Java registers the logical type through Avro's `fromSchemaIgnoreInvalid`, so a missing,
    /// non-positive or non-integer `dimension`, or an empty `elementType` or `storageBacking`,
    /// leaves a plain `fixed`. An unknown element type or backing, or a size other than
    /// `dimension * elementSize`, fails `HoodieSchema.Vector`'s constructor, as it does here.
    pub(crate) fn from_avro_fixed(fixed: &FixedSchema) -> Result<Option<Self>> {
        let attributes = &fixed.attributes;
        if attributes.get("logicalType").and_then(Value::as_str) != Some(VECTOR_LOGICAL_TYPE) {
            return Ok(None);
        }
        let dimension = match attributes.get("dimension") {
            Some(Value::Number(n)) => n.as_i64().and_then(|d| i32::try_from(d).ok()),
            Some(Value::String(s)) => s.parse::<i32>().ok(),
            _ => None,
        };
        let Some(dimension) = dimension.filter(|d| *d > 0) else {
            return Ok(None);
        };
        // Avro's `getProp` reads only textual props, so a non-string value means the default.
        let text = |key: &str| attributes.get(key).and_then(Value::as_str);
        let element_type = text("elementType").unwrap_or(VectorElementType::Float.name());
        let backing = text("storageBacking").unwrap_or(FIXED_BYTES_BACKING);
        if element_type.is_empty() || backing.is_empty() {
            return Ok(None);
        }
        let vector = Self {
            dimension,
            element_type: VectorElementType::parse(element_type)?,
        };
        parse_storage_backing(backing)?;
        let expected = vector.byte_width();
        if expected != Some(fixed.size) {
            return Err(CoreError::Schema(format!(
                "Vector '{}' FIXED size mismatch: expected {} bytes for {}, got {}",
                fixed.name,
                i64::from(dimension) * vector.element_type.byte_width() as i64,
                vector.descriptor(),
                fixed.size
            )));
        }
        Ok(Some(vector))
    }

    /// Parse a type descriptor such as `VECTOR(128)` or `VECTOR(64, INT8)`, the way Java's
    /// `HoodieSchema.parseTypeDescriptor` does.
    fn parse_descriptor(descriptor: &str) -> Result<Self> {
        let malformed = || CoreError::Schema(format!("Malformed vector descriptor '{descriptor}'"));
        let descriptor = descriptor.trim();
        let (name, rest) = descriptor.split_once('(').ok_or_else(malformed)?;
        let params = rest.strip_suffix(')').ok_or_else(malformed)?;
        if !name.trim().eq_ignore_ascii_case(DESCRIPTOR_TYPE_NAME) {
            return Err(malformed());
        }
        let mut params: Vec<&str> = params.split(',').map(str::trim).collect();
        // Java's `String.split` drops trailing empty strings, so `VECTOR(4,)` is `VECTOR(4)`.
        while params.len() > 1 && params.last() == Some(&"") {
            params.pop();
        }
        if params.len() > 3 {
            return Err(malformed());
        }
        let dimension = params[0]
            .parse::<i32>()
            .ok()
            .filter(|d| *d > 0)
            .ok_or_else(malformed)?;
        let element_type = match params.get(1) {
            Some(name) => VectorElementType::parse(name)?,
            None => VectorElementType::Float,
        };
        if let Some(backing) = params.get(2) {
            parse_storage_backing(backing)?;
        }
        Ok(Self {
            dimension,
            element_type,
        })
    }

    /// Java's `Vector.toTypeDescriptor`: the default FLOAT element type is left out.
    fn descriptor(&self) -> String {
        match self.element_type {
            VectorElementType::Float => format!("{DESCRIPTOR_TYPE_NAME}({})", self.dimension),
            other => format!(
                "{DESCRIPTOR_TYPE_NAME}({}, {})",
                self.dimension,
                other.name()
            ),
        }
    }

    /// Bytes per vector, `None` on overflow.
    fn byte_width(&self) -> Option<usize> {
        usize::try_from(self.dimension)
            .ok()?
            .checked_mul(self.element_type.byte_width())
    }

    pub(crate) fn arrow_type(&self) -> DataType {
        DataType::FixedSizeList(
            Arc::new(Field::new(
                ELEMENT_FIELD_NAME,
                self.element_type.arrow_type(),
                false,
            )),
            self.dimension,
        )
    }

    /// Tag `field` with this vector's [`HUDI_TYPE_METADATA_KEY`] descriptor.
    pub(crate) fn tag(&self, field: Field) -> Field {
        let mut metadata = field.metadata().clone();
        metadata.insert(HUDI_TYPE_METADATA_KEY.to_string(), self.descriptor());
        field.with_metadata(metadata)
    }
}

impl VectorType {
    /// The vector type `field`'s tag declares, whatever the field's Arrow type.
    pub(crate) fn of_tag(field: &Field) -> Result<Option<Self>> {
        match field.metadata().get(HUDI_TYPE_METADATA_KEY) {
            Some(descriptor) if is_vector_field(field) => {
                Self::parse_descriptor(descriptor).map(Some)
            }
            _ => Ok(None),
        }
    }

    pub(crate) fn dimension(&self) -> i32 {
        self.dimension
    }

    /// The vector type a top-level write column declares with its tag, checked against the
    /// column's Arrow type the way Java's Spark schema converter and row writer check a Spark
    /// array (`HoodieSparkSchemaConverters`, `HoodieRowParquetWriteSupport`).
    pub(crate) fn of_write_field(field: &Field) -> Result<Option<Self>> {
        let Some(vector) = Self::of_tag(field)? else {
            return Ok(None);
        };
        let DataType::FixedSizeList(item, size) = field.data_type() else {
            return Err(CoreError::Schema(format!(
                "VECTOR column '{}' must be an Arrow FixedSizeList, got {}",
                field.name(),
                field.data_type()
            )));
        };
        if VectorElementType::from_arrow(item.data_type()) != Some(vector.element_type) {
            return Err(CoreError::Schema(format!(
                "VECTOR element type mismatch for field {}: metadata requires {}, Arrow array has {}",
                field.name(),
                vector.element_type.name(),
                item.data_type()
            )));
        }
        if *size != vector.dimension {
            return Err(CoreError::Schema(format!(
                "Vector dimension mismatch: schema expects {} elements but got {size}",
                vector.dimension
            )));
        }
        Ok(Some(vector))
    }

    /// The Avro `fixed` name Java's `HoodieSchema.createVector` gives this type, such as
    /// `vector_float_128`.
    pub(crate) fn avro_name(&self) -> String {
        format!(
            "vector_{}_{}",
            self.element_type.name().to_ascii_lowercase(),
            self.dimension
        )
    }

    /// The Avro `fixed` declaration, with its properties in the order Java writes them.
    pub(crate) fn avro_fixed_json(&self) -> String {
        format!(
            r#"{{"type":"fixed","name":"{}","namespace":"","size":{},"logicalType":"{VECTOR_LOGICAL_TYPE}","dimension":{},"elementType":"{}","storageBacking":"{FIXED_BYTES_BACKING}"}}"#,
            self.avro_name(),
            i64::from(self.dimension) * self.element_type.byte_width() as i64,
            self.dimension,
            self.element_type.name()
        )
    }

    /// One entry of the [`VECTOR_COLUMNS_METADATA_KEY`] value, as Java's
    /// `HoodieSchema.serializeVectorColumnsMetadata` writes it.
    pub(crate) fn metadata_entry(&self, column: &str) -> String {
        format!("{column}:{}", self.descriptor())
    }

    /// Store `list` as Java stores the Avro `fixed`: each vector's elements packed
    /// little-endian. Shares the values buffer on a little-endian host.
    pub(crate) fn encode(&self, list: &FixedSizeListArray) -> Result<FixedSizeBinaryArray> {
        let values = list.values();
        let mismatch = || {
            CoreError::Schema(format!(
                "{} values of type {} do not match {}",
                list.data_type(),
                values.data_type(),
                self.descriptor()
            ))
        };
        if list.value_length() != self.dimension {
            return Err(mismatch());
        }
        let bytes = match self.element_type {
            VectorElementType::Float => le_bytes(
                values
                    .as_primitive_opt::<Float32Type>()
                    .ok_or_else(mismatch)?
                    .values(),
                f32::to_le_bytes,
            ),
            VectorElementType::Double => le_bytes(
                values
                    .as_primitive_opt::<Float64Type>()
                    .ok_or_else(mismatch)?
                    .values(),
                f64::to_le_bytes,
            ),
            VectorElementType::Int8 => values
                .as_primitive_opt::<Int8Type>()
                .ok_or_else(mismatch)?
                .values()
                .inner()
                .clone(),
        };
        Ok(FixedSizeBinaryArray::try_new(
            self.stored_width()?,
            bytes,
            list.nulls().cloned(),
        )?)
    }

    /// Bytes per stored vector, the width of its Parquet `FIXED_LEN_BYTE_ARRAY`.
    pub(crate) fn stored_width(&self) -> Result<i32> {
        self.byte_width()
            .and_then(|w| i32::try_from(w).ok())
            .ok_or_else(|| CoreError::Schema(format!("{} is too wide to store", self.descriptor())))
    }
}

fn le_bytes<T: arrow_buffer::ArrowNativeType, const N: usize>(
    values: &ScalarBuffer<T>,
    to_le: fn(T) -> [u8; N],
) -> Buffer {
    if cfg!(target_endian = "little") {
        return values.inner().clone();
    }
    values
        .iter()
        .flat_map(|v| to_le(*v))
        .collect::<Vec<u8>>()
        .into()
}

/// Whether `field` is tagged as a vector column.
pub(crate) fn is_vector_field(field: &Field) -> bool {
    field
        .metadata()
        .get(HUDI_TYPE_METADATA_KEY)
        .and_then(|t| t.trim_start().get(..DESCRIPTOR_TYPE_NAME.len()))
        .is_some_and(|t| t.eq_ignore_ascii_case(DESCRIPTOR_TYPE_NAME))
}

/// Whether `field` is a vector column or nests one.
pub fn contains_vector(field: &Field) -> bool {
    if is_vector_field(field) {
        return true;
    }
    match field.data_type() {
        DataType::Struct(fields) => fields.iter().any(|f| contains_vector(f)),
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => contains_vector(f),
        _ => false,
    }
}

/// Whether reading a `source` column into the vector-tagged `target` is a vector decode:
/// stored bytes, or a `FixedSizeList` whose item field differs, into the vector type. A
/// `target` without the tag is an ordinary list and is cast as one.
pub(crate) fn is_vector_decode(source: &DataType, target: &Field) -> bool {
    is_vector_field(target)
        && source != target.data_type()
        && matches!(
            source,
            DataType::FixedSizeBinary(_) | DataType::FixedSizeList(_, _)
        )
        && matches!(target.data_type(), DataType::FixedSizeList(item, _)
            if VectorElementType::from_arrow(item.data_type()).is_some())
}

/// Convert a stored vector column to `target`'s `FixedSizeList` type. See [`is_vector_decode`].
pub(crate) fn decode_vector_array(source: &ArrayRef, target: &Field) -> Result<ArrayRef> {
    let DataType::FixedSizeList(item, dimension) = target.data_type() else {
        return Err(CoreError::Schema(format!(
            "vector column '{}' has non-vector target type {}",
            target.name(),
            target.data_type()
        )));
    };
    let mismatch = || {
        CoreError::Schema(format!(
            "vector column '{}': stored type {} does not match {}",
            target.name(),
            source.data_type(),
            target.data_type()
        ))
    };
    let element_type = VectorElementType::from_arrow(item.data_type()).ok_or_else(mismatch)?;
    let (values, nulls) = match source.data_type() {
        DataType::FixedSizeBinary(width) => {
            let vector = VectorType {
                dimension: *dimension,
                element_type,
            };
            if usize::try_from(*width).ok() != vector.byte_width() {
                return Err(mismatch());
            }
            let binary = source
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .ok_or_else(mismatch)?;
            let bytes = binary.values();
            let values: ArrayRef = match element_type {
                VectorElementType::Float => Arc::new(decode_le::<Float32Type, 4>(bytes)),
                VectorElementType::Double => Arc::new(decode_le::<Float64Type, 8>(bytes)),
                VectorElementType::Int8 => Arc::new(decode_le::<Int8Type, 1>(bytes)),
            };
            (values, binary.nulls().cloned())
        }
        DataType::FixedSizeList(source_item, source_dimension)
            if source_dimension == dimension && source_item.data_type() == item.data_type() =>
        {
            let list = source
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(mismatch)?;
            (list.values().clone(), list.nulls().cloned())
        }
        _ => return Err(mismatch()),
    };
    let array = FixedSizeListArray::try_new_with_length(
        item.clone(),
        *dimension,
        values,
        nulls,
        source.len(),
    )
    .map_err(|e| CoreError::Schema(format!("vector column '{}': {e}", target.name())))?;
    Ok(Arc::new(array))
}

/// Read packed little-endian elements, sharing `bytes` when the host is little-endian and the
/// buffer is aligned for `T`.
fn decode_le<T, const N: usize>(bytes: &Buffer) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    T::Native: FromLeBytes<N>,
{
    let len = bytes.len() / N;
    if cfg!(target_endian = "little")
        && bytes
            .as_ptr()
            .align_offset(std::mem::align_of::<T::Native>())
            == 0
    {
        return PrimitiveArray::new(ScalarBuffer::new(bytes.clone(), 0, len), None);
    }
    let values: Vec<T::Native> = bytes
        .as_slice()
        .chunks_exact(N)
        .map(|chunk| {
            let mut le = [0_u8; N];
            le.copy_from_slice(chunk);
            T::Native::from_le_bytes(le)
        })
        .collect();
    PrimitiveArray::new(ScalarBuffer::from(values), None)
}

trait FromLeBytes<const N: usize> {
    fn from_le_bytes(bytes: [u8; N]) -> Self;
}

impl FromLeBytes<4> for f32 {
    fn from_le_bytes(bytes: [u8; 4]) -> Self {
        f32::from_le_bytes(bytes)
    }
}

impl FromLeBytes<8> for f64 {
    fn from_le_bytes(bytes: [u8; 8]) -> Self {
        f64::from_le_bytes(bytes)
    }
}

impl FromLeBytes<1> for i8 {
    fn from_le_bytes(bytes: [u8; 1]) -> Self {
        i8::from_le_bytes(bytes)
    }
}

/// Retype the top-level columns that a base file schema's [`VECTOR_COLUMNS_METADATA_KEY`]
/// metadata names as vectors. Used where the schema comes from a base file rather than the
/// table's Avro schema.
///
/// As tolerant as Java's `HoodieSchema.parseVectorColumnNames`: an entry without a column
/// name or with a descriptor that does not parse is skipped, and a listed column whose stored
/// type does not match its descriptor stays as stored.
pub(crate) fn tag_vector_columns(schema: Schema) -> Schema {
    let Some(footer_value) = schema.metadata().get(VECTOR_COLUMNS_METADATA_KEY) else {
        return schema;
    };
    let mut fields: Vec<FieldRef> = schema.fields().iter().cloned().collect();
    for entry in split_top_level_commas(footer_value) {
        let Some((name, descriptor)) = entry.split_once(':').filter(|(name, _)| !name.is_empty())
        else {
            continue;
        };
        let name = name.trim();
        let Ok(vector) = VectorType::parse_descriptor(descriptor) else {
            continue;
        };
        let Some(field) = fields.iter_mut().find(|f| f.name() == name) else {
            continue;
        };
        let stored_matches = match field.data_type() {
            DataType::FixedSizeBinary(width) => usize::try_from(*width).ok() == vector.byte_width(),
            DataType::FixedSizeList(item, dimension) => {
                *dimension == vector.dimension
                    && VectorElementType::from_arrow(item.data_type()) == Some(vector.element_type)
            }
            _ => false,
        };
        if !stored_matches {
            continue;
        }
        let retyped = Field::new(name, vector.arrow_type(), field.is_nullable())
            .with_metadata(field.metadata().clone());
        *field = Arc::new(vector.tag(retyped));
    }
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

/// Java's `StringUtils.splitTopLevelCommas`: commas inside parentheses do not separate, and
/// empty entries are dropped.
fn split_top_level_commas(input: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0_i32;
    let mut start = 0;
    for (i, c) in input.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(input[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(input[start..].trim());
    parts.retain(|p| !p.is_empty());
    parts
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::Schema as AvroSchema;
    use arrow_buffer::NullBuffer;

    fn fixed(json: &str) -> FixedSchema {
        match AvroSchema::parse_str(json).unwrap() {
            AvroSchema::Fixed(fixed) => fixed,
            other => panic!("not a fixed: {other:?}"),
        }
    }

    fn vector_json(size: usize, props: &str) -> String {
        format!(r#"{{"type":"fixed","name":"v","size":{size},"logicalType":"vector"{props}}}"#)
    }

    #[test]
    fn test_from_avro_fixed_reads_each_element_type_and_defaults() {
        let cases = [
            (
                512,
                r#","dimension":128,"elementType":"FLOAT","storageBacking":"FIXED_BYTES""#,
                "VECTOR(128)",
            ),
            (
                1024,
                r#","dimension":128,"elementType":"DOUBLE""#,
                "VECTOR(128, DOUBLE)",
            ),
            (
                64,
                r#","dimension":"64","elementType":"int8","storageBacking":"fixed_bytes""#,
                "VECTOR(64, INT8)",
            ),
            (12, r#","dimension":3"#, "VECTOR(3)"),
            (12, r#","dimension":3,"elementType":7"#, "VECTOR(3)"),
        ];
        for (size, props, descriptor) in cases {
            let vector = VectorType::from_avro_fixed(&fixed(&vector_json(size, props)))
                .unwrap()
                .unwrap_or_else(|| panic!("{props}"));
            assert_eq!(vector.descriptor(), descriptor, "{props}");
        }
    }

    #[test]
    fn test_from_avro_fixed_keeps_plain_fixed_where_java_drops_the_logical_type() {
        for props in [
            "",
            r#","dimension":0"#,
            r#","dimension":-4"#,
            r#","dimension":"four""#,
            r#","dimension":4.0"#,
            r#","dimension":4,"elementType":"""#,
            r#","dimension":4,"storageBacking":"""#,
        ] {
            assert_eq!(
                VectorType::from_avro_fixed(&fixed(&vector_json(16, props))).unwrap(),
                None,
                "{props}"
            );
        }
        let other = fixed(r#"{"type":"fixed","name":"f","size":16}"#);
        assert_eq!(VectorType::from_avro_fixed(&other).unwrap(), None);
    }

    #[test]
    fn test_from_avro_fixed_rejects_what_java_rejects() {
        for (size, props, message) in [
            (
                16,
                r#","dimension":4,"elementType":"FLOAT16""#,
                "Unknown vector element type: FLOAT16",
            ),
            (
                16,
                r#","dimension":4,"storageBacking":"LIST""#,
                "Unknown vector storage backing: LIST",
            ),
            (
                17,
                r#","dimension":4"#,
                "expected 16 bytes for VECTOR(4), got 17",
            ),
            (
                16,
                r#","dimension":4,"elementType":"DOUBLE""#,
                "expected 32 bytes for VECTOR(4, DOUBLE), got 16",
            ),
        ] {
            let error = VectorType::from_avro_fixed(&fixed(&vector_json(size, props))).unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
    }

    #[test]
    fn test_parse_descriptor_matches_java() {
        for (descriptor, expected) in [
            ("VECTOR(128)", "VECTOR(128)"),
            (" vector( 64 , int8 ) ", "VECTOR(64, INT8)"),
            ("VECTOR(8,DOUBLE,FIXED_BYTES)", "VECTOR(8, DOUBLE)"),
            ("VECTOR(4,)", "VECTOR(4)"),
            ("VECTOR(2, INT8,,)", "VECTOR(2, INT8)"),
        ] {
            assert_eq!(
                VectorType::parse_descriptor(descriptor)
                    .unwrap()
                    .descriptor(),
                expected
            );
        }
        for bad in [
            "VECTOR",
            "VECTOR()",
            "VECTOR(0)",
            "BLOB(4)",
            "VECTOR(4",
            "VECTOR(4, FLOAT, FIXED_BYTES, X)",
        ] {
            assert!(VectorType::parse_descriptor(bad).is_err(), "{bad}");
        }
        assert!(VectorType::parse_descriptor("VECTOR(4, BF16)").is_err());
    }

    #[test]
    fn test_contains_vector_at_any_depth() {
        let vector = VectorType::parse_descriptor("VECTOR(2)").unwrap();
        let tagged = Arc::new(vector.tag(Field::new("v", vector.arrow_type(), true)));
        assert!(contains_vector(&tagged));
        let nested = [
            Field::new_struct("s", vec![tagged.clone()], true),
            Field::new_list("l", tagged.clone(), true),
        ];
        for field in &nested {
            assert!(contains_vector(field), "{}", field.name());
        }
        // A fixed-size list without the tag is an ordinary array.
        assert!(!contains_vector(&Field::new(
            "f",
            vector.arrow_type(),
            true
        )));
    }

    #[test]
    fn test_tag_vector_columns_from_footer() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("a", DataType::FixedSizeBinary(16), true),
            Field::new("b", DataType::FixedSizeBinary(16), false),
            Field::new(
                "c",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float64, true)), 2),
                true,
            ),
        ]);
        let with_footer = |value: &str| {
            schema
                .clone()
                .with_metadata(std::collections::HashMap::from([(
                    VECTOR_COLUMNS_METADATA_KEY.to_string(),
                    value.to_string(),
                )]))
        };
        let footer = "a:VECTOR(4), b : VECTOR(16, INT8),c:VECTOR(2, DOUBLE),,missing:VECTOR(3)";
        let tagged = tag_vector_columns(with_footer(footer));
        assert_eq!(tagged.field(0), schema.field(0));
        for (index, descriptor, nullable) in [
            (1, "VECTOR(4)", true),
            (2, "VECTOR(16, INT8)", false),
            (3, "VECTOR(2, DOUBLE)", true),
        ] {
            let field = tagged.field(index);
            let expected = VectorType::parse_descriptor(descriptor).unwrap();
            assert_eq!(field.data_type(), &expected.arrow_type());
            assert_eq!(field.is_nullable(), nullable);
            assert_eq!(field.metadata()[HUDI_TYPE_METADATA_KEY], descriptor);
        }
        assert_eq!(tag_vector_columns(schema.clone()), schema);

        // Java skips what it cannot read rather than failing the schema.
        for footer in [
            "a:VECTOR(4, DOUBLE)",
            "id:VECTOR(2)",
            "a",
            ":VECTOR(4)",
            "a:VECTOR(x)",
            "a:BLOB",
        ] {
            let untouched = with_footer(footer);
            assert_eq!(tag_vector_columns(untouched.clone()), untouched, "{footer}");
        }
        let tolerated = tag_vector_columns(with_footer("a:VECTOR(4,), oops, b:VECTOR(16, INT8)"));
        assert_eq!(
            tolerated.field(1).metadata()[HUDI_TYPE_METADATA_KEY],
            "VECTOR(4)"
        );
        assert_eq!(
            tolerated.field(2).metadata()[HUDI_TYPE_METADATA_KEY],
            "VECTOR(16, INT8)"
        );
    }

    fn target(element: DataType, dimension: i32) -> Field {
        Field::new(
            "v",
            DataType::FixedSizeList(Arc::new(Field::new("element", element, false)), dimension),
            true,
        )
        .with_metadata(std::collections::HashMap::from([(
            HUDI_TYPE_METADATA_KEY.to_string(),
            format!("VECTOR({dimension})"),
        )]))
    }

    fn binary(width: i32, rows: &[Option<Vec<u8>>]) -> ArrayRef {
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                rows.iter().map(|r| r.as_deref()),
                width,
            )
            .unwrap(),
        )
    }

    #[test]
    fn test_decode_vector_array_each_element_type_with_nulls() {
        let floats = [1.5_f32, -2.25, f32::INFINITY, 0.1];
        let float_bytes: Vec<u8> = floats.iter().flat_map(|v| v.to_le_bytes()).collect();
        let source = binary(
            8,
            &[
                Some(float_bytes[..8].to_vec()),
                None,
                Some(float_bytes[8..].to_vec()),
            ],
        );
        let out = decode_vector_array(&source, &target(DataType::Float32, 2)).unwrap();
        let list = out.as_fixed_size_list();
        assert_eq!(
            list.nulls(),
            Some(&NullBuffer::from(vec![true, false, true]))
        );
        let values = list.values().as_primitive::<Float32Type>();
        assert_eq!(values.value(0), 1.5);
        assert_eq!(values.value(1), -2.25);
        assert_eq!(values.value(4), f32::INFINITY);
        assert_eq!(values.value(5), 0.1);

        let doubles = [std::f64::consts::PI, -0.0];
        let double_bytes: Vec<u8> = doubles.iter().flat_map(|v| v.to_le_bytes()).collect();
        let out = decode_vector_array(
            &binary(16, &[Some(double_bytes)]),
            &target(DataType::Float64, 2),
        )
        .unwrap();
        let values = out
            .as_fixed_size_list()
            .values()
            .as_primitive::<Float64Type>()
            .clone();
        assert_eq!(values.values().to_vec(), doubles.to_vec());

        let out = decode_vector_array(
            &binary(3, &[Some(vec![0x80, 0x7f, 0xff])]),
            &target(DataType::Int8, 3),
        )
        .unwrap();
        let values = out
            .as_fixed_size_list()
            .values()
            .as_primitive::<Int8Type>()
            .clone();
        assert_eq!(values.values().to_vec(), vec![-128, 127, -1]);
    }

    #[test]
    #[cfg(target_endian = "little")]
    fn test_decode_vector_array_shares_an_aligned_buffer() {
        let buffer = Buffer::from_slice_ref([1.0_f32, 2.0, 3.0, 4.0]);
        let source: ArrayRef = Arc::new(FixedSizeBinaryArray::new(8, buffer.clone(), None));
        let out = decode_vector_array(&source, &target(DataType::Float32, 2)).unwrap();
        let values = out
            .as_fixed_size_list()
            .values()
            .as_primitive::<Float32Type>();
        assert_eq!(values.values().inner().as_ptr(), buffer.as_ptr());
        assert_eq!(values.values().to_vec(), vec![1.0, 2.0, 3.0, 4.0]);
    }

    #[test]
    fn test_decode_vector_array_copies_an_unaligned_buffer() {
        let values = [3.0_f64, -7.5, 1e300];
        let mut bytes = vec![0_u8];
        bytes.extend(values.iter().flat_map(|v| v.to_le_bytes()));
        // Offset by one byte so the f64 values are not 8-byte aligned.
        let buffer = Buffer::from_vec(bytes).slice(1);
        assert_ne!(buffer.as_ptr().align_offset(8), 0);
        let source: ArrayRef = Arc::new(FixedSizeBinaryArray::new(24, buffer, None));
        let out = decode_vector_array(&source, &target(DataType::Float64, 3)).unwrap();
        let decoded = out
            .as_fixed_size_list()
            .values()
            .as_primitive::<Float64Type>()
            .clone();
        assert_eq!(decoded.values().to_vec(), values.to_vec());
    }

    #[test]
    fn test_decode_vector_array_of_a_sliced_source() {
        let bytes: Vec<u8> = (0..6_i8).map(|v| v as u8).collect();
        let source = binary(
            2,
            &[
                Some(bytes[..2].to_vec()),
                Some(bytes[2..4].to_vec()),
                Some(bytes[4..].to_vec()),
            ],
        );
        let out = decode_vector_array(&source.slice(1, 2), &target(DataType::Int8, 2)).unwrap();
        let values = out
            .as_fixed_size_list()
            .values()
            .as_primitive::<Int8Type>()
            .clone();
        assert_eq!(values.values().to_vec(), vec![2, 3, 4, 5]);
    }

    #[test]
    fn test_decode_vector_array_rejects_a_width_or_type_mismatch() {
        let source = binary(8, &[Some(vec![0; 8])]);
        for wrong in [target(DataType::Float32, 3), target(DataType::Float64, 2)] {
            let error = decode_vector_array(&source, &wrong).unwrap_err();
            assert!(error.to_string().contains("does not match"), "{error}");
        }
        let ints: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![1]));
        assert!(decode_vector_array(&ints, &target(DataType::Float32, 2)).is_err());
    }

    #[test]
    fn test_decode_vector_array_renames_a_lance_item_field() {
        let item = Arc::new(Field::new("item", DataType::Float32, true));
        let values = Arc::new(arrow_array::Float32Array::from(vec![1.0, 2.0, 0.0, 0.0]));
        let source: ArrayRef = Arc::new(FixedSizeListArray::new(
            item.clone(),
            2,
            values,
            Some(NullBuffer::from(vec![true, false])),
        ));
        let target_field = target(DataType::Float32, 2);
        assert!(is_vector_decode(source.data_type(), &target_field));
        let out = decode_vector_array(&source, &target_field).unwrap();
        assert_eq!(out.data_type(), target_field.data_type());
        assert!(out.is_null(1));
        // Without the tag the target is an ordinary list, cast as one.
        let untagged = target_field.clone().with_metadata(Default::default());
        assert!(!is_vector_decode(source.data_type(), &untagged));
        let bytes = binary(8, &[Some(vec![0; 8])]);
        assert!(!is_vector_decode(bytes.data_type(), &untagged));
        assert!(is_vector_decode(bytes.data_type(), &target_field));

        // An element null in a non-null vector has no VECTOR representation.
        let with_null_element: ArrayRef = Arc::new(FixedSizeListArray::new(
            item,
            2,
            Arc::new(arrow_array::Float32Array::from(vec![Some(1.0), None])),
            None,
        ));
        assert!(decode_vector_array(&with_null_element, &target_field).is_err());
    }
}

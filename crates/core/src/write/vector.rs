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
//! Vector columns at the Arrow input and Parquet output boundaries.

use crate::error::{CoreError, Result};
use crate::schema::HUDI_TYPE_METADATA_KEY;
use crate::schema::vector::{
    VECTOR_COLUMNS_METADATA_KEY, VectorType, decode_vector_array, is_vector_field,
};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, GenericListArray, OffsetSizeTrait, RecordBatch,
    UInt64Array,
};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;
use std::sync::Arc;

/// Whether `field` is a list a vector can be written from: a `FixedSizeList`, or a `List`
/// or `LargeList` whose rows all have the vector's dimension, as PyArrow and pandas build,
/// of `Float32`, `Float64` or `Int8`.
fn is_list(field: &Field) -> bool {
    match field.data_type() {
        DataType::FixedSizeList(item, _) | DataType::List(item) | DataType::LargeList(item) => {
            matches!(
                item.data_type(),
                DataType::Float32 | DataType::Float64 | DataType::Int8
            )
        }
        _ => false,
    }
}

/// Whether `batch` has a top-level list column without a vector tag, which
/// [`adopt_table_vector_types`] may tag.
pub(crate) fn has_untagged_list(batch: &RecordBatch) -> bool {
    batch
        .schema()
        .fields()
        .iter()
        .any(|f| is_list(f) && !is_vector_field(f))
}

/// Tag each untagged top-level list column that `table_schema` holds as a vector
/// with the table's descriptor, so the column is checked and written as that vector.
pub(crate) fn adopt_table_vector_types(
    batch: &RecordBatch,
    table_schema: &Schema,
) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut changed = false;
    let fields: Vec<FieldRef> = schema
        .fields()
        .iter()
        .map(|field| {
            let table_tag = table_schema
                .field_with_name(field.name())
                .ok()
                .filter(|t| is_vector_field(t))
                .and_then(|t| t.metadata().get(HUDI_TYPE_METADATA_KEY));
            match table_tag {
                Some(tag) if is_list(field) && !is_vector_field(field) => {
                    changed = true;
                    let mut metadata = field.metadata().clone();
                    metadata.insert(HUDI_TYPE_METADATA_KEY.to_string(), tag.clone());
                    Arc::new(field.as_ref().clone().with_metadata(metadata))
                }
                _ => field.clone(),
            }
        })
        .collect();
    if !changed {
        return Ok(batch.clone());
    }
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(RecordBatch::try_new(
        Arc::new(schema),
        batch.columns().to_vec(),
    )?)
}

/// Check the top-level vector columns of a write batch against their tags and rebuild each
/// with the non-null `element` items the commit schema reads back. A vector may be null; a
/// null element of a non-null vector is refused. Java refuses earlier, at the schema: its
/// `HoodieSparkSchemaConverters` rejects any Spark array type that may contain nulls, while
/// an Arrow item field declared nullable is accepted here when no element is null.
pub(crate) fn prepare_batch(batch: RecordBatch) -> Result<RecordBatch> {
    let schema = batch.schema();
    let mut fields = schema.fields().to_vec();
    let mut columns = batch.columns().to_vec();
    let mut changed = false;
    for (index, field) in schema.fields().iter().enumerate() {
        let fixed;
        let field = match field.data_type() {
            DataType::List(item) | DataType::LargeList(item) if is_vector_field(field) => {
                let (list, dimension) = fixed_size(field, &columns[index])?;
                columns[index] = list;
                changed = true;
                fixed = Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::FixedSizeList(item.clone(), dimension)),
                );
                fields[index] = fixed.clone();
                &fixed
            }
            _ => field,
        };
        let Some(vector) = VectorType::of_write_field(field)? else {
            continue;
        };
        ensure_no_null_elements(field.name(), as_list(&columns[index])?)?;
        let target = vector.tag(Field::new(
            field.name(),
            vector.arrow_type(),
            field.is_nullable(),
        ));
        if field.data_type() == target.data_type() {
            continue;
        }
        columns[index] = decode_vector_array(&columns[index], &target)?;
        fields[index] = Arc::new(
            field
                .as_ref()
                .clone()
                .with_data_type(target.data_type().clone()),
        );
        changed = true;
    }
    if !changed {
        return Ok(batch);
    }
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

/// A `List` or `LargeList` vector column as a `FixedSizeList` of the tag's dimension, with
/// the per-row check Java's row writer makes (`HoodieRowParquetWriteSupport`).
fn fixed_size(field: &Field, column: &ArrayRef) -> Result<(ArrayRef, i32)> {
    let vector = VectorType::of_tag(field)?.ok_or_else(|| {
        CoreError::Schema(format!(
            "column '{}' is not tagged as a vector",
            field.name()
        ))
    })?;
    let dimension = vector.dimension();
    let list: ArrayRef = match column.data_type() {
        DataType::LargeList(item) => {
            Arc::new(fixed_size_of(column.as_list::<i64>(), item, dimension)?)
        }
        DataType::List(item) => Arc::new(fixed_size_of(column.as_list::<i32>(), item, dimension)?),
        other => {
            return Err(CoreError::Schema(format!(
                "vector column '{}' of type {other} is not a list",
                field.name()
            )));
        }
    };
    Ok((list, dimension))
}

/// `list` as a `FixedSizeList` of `dimension`, read through its offsets, so a sliced list
/// keeps its own rows. Contiguous rows share the values buffer; otherwise the rows are
/// copied, with a null vector's slots null.
fn fixed_size_of<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    item: &FieldRef,
    dimension: i32,
) -> Result<FixedSizeListArray> {
    let size = dimension as usize;
    let offsets = list.value_offsets();
    let start = |row: usize| offsets[row].as_usize();
    for row in (0..list.len()).filter(|row| list.is_valid(*row)) {
        let length = start(row + 1) - start(row);
        if length != size {
            return Err(CoreError::Schema(format!(
                "Vector dimension mismatch: schema expects {dimension} elements but got {length}"
            )));
        }
    }
    let first = start(0);
    let contiguous = (0..=list.len()).all(|row| start(row) == first + row * size);
    let values = if contiguous {
        list.values().slice(first, list.len() * size)
    } else {
        let indices: UInt64Array = (0..list.len())
            .flat_map(|row| {
                let valid = list.is_valid(row);
                (0..size).map(move |i| valid.then(|| (start(row) + i) as u64))
            })
            .collect();
        arrow::compute::take(list.values(), &indices, None)?
    };
    Ok(FixedSizeListArray::try_new(
        item.clone(),
        dimension,
        values,
        list.nulls().cloned(),
    )?)
}

fn as_list(column: &ArrayRef) -> Result<&FixedSizeListArray> {
    column.as_fixed_size_list_opt().ok_or_else(|| {
        CoreError::Schema(format!(
            "vector column of type {} is not a FixedSizeList",
            column.data_type()
        ))
    })
}

fn ensure_no_null_elements(name: &str, list: &FixedSizeListArray) -> Result<()> {
    let values = list.values();
    if values.null_count() == 0 {
        return Ok(());
    }
    let dimension = list.value_length() as usize;
    let null_element = (0..list.len()).any(|row| {
        list.is_valid(row) && (row * dimension..(row + 1) * dimension).any(|i| values.is_null(i))
    });
    if null_element {
        return Err(CoreError::Schema(format!(
            "VECTOR type does not support nullable elements (field: {name})"
        )));
    }
    Ok(())
}

/// The vector columns of one file's schema, resolved once for every batch written to it.
pub(crate) struct VectorEncoder {
    /// Each top-level vector column's index and type.
    columns: Vec<(usize, VectorType)>,
    /// The schema with each vector column in its Parquet storage type, a `FixedSizeBinary`
    /// of the vector's byte width.
    physical: SchemaRef,
    /// The [`VECTOR_COLUMNS_METADATA_KEY`] value Java's Parquet writers add to the footer
    /// (`HoodieRowParquetWriteSupport#init`), if the schema has a vector column.
    footer: Option<String>,
}

impl VectorEncoder {
    pub(crate) fn new(schema: &SchemaRef) -> Result<Self> {
        let mut columns = Vec::new();
        let mut fields = schema.fields().to_vec();
        for (index, field) in schema.fields().iter().enumerate() {
            if let Some(vector) = VectorType::of_write_field(field)? {
                fields[index] = Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::FixedSizeBinary(vector.stored_width()?)),
                );
                columns.push((index, vector));
            }
        }
        if columns.is_empty() {
            return Ok(Self {
                columns,
                physical: schema.clone(),
                footer: None,
            });
        }
        let footer = columns
            .iter()
            .map(|(index, vector)| vector.metadata_entry(schema.field(*index).name()))
            .collect::<Vec<_>>()
            .join(",");
        Ok(Self {
            columns,
            physical: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            footer: Some(footer),
        })
    }

    pub(crate) fn physical_schema(&self) -> &SchemaRef {
        &self.physical
    }

    /// `batch` with each vector column in its storage type. A null element in a non-null
    /// vector is refused here, so no writer stores one.
    pub(crate) fn encode(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if self.columns.is_empty() {
            return Ok(batch.clone());
        }
        let mut columns = batch.columns().to_vec();
        for (index, vector) in &self.columns {
            let list = as_list(&columns[*index])?;
            ensure_no_null_elements(batch.schema_ref().field(*index).name(), list)?;
            columns[*index] = Arc::new(vector.encode(list)?);
        }
        Ok(RecordBatch::try_new(self.physical.clone(), columns)?)
    }

    /// `properties` with the footer entry listing the vector columns, and each vector
    /// column stored uncompressed without a dictionary or statistics.
    ///
    /// Float embeddings shrink by about a sixth with zstd but cost a decompression on
    /// every read, never repeat enough for a dictionary, and have no useful min/max,
    /// so the table's codec, a dictionary and statistics only slow reads down.
    pub(crate) fn writer_properties(&self, properties: WriterProperties) -> WriterProperties {
        use parquet::basic::Compression;
        use parquet::file::properties::EnabledStatistics;
        use parquet::schema::types::ColumnPath;
        let Some(footer) = &self.footer else {
            return properties;
        };
        let mut metadata = properties.key_value_metadata().cloned().unwrap_or_default();
        metadata.push(KeyValue::new(
            VECTOR_COLUMNS_METADATA_KEY.to_string(),
            footer.clone(),
        ));
        let mut builder = properties
            .into_builder()
            .set_key_value_metadata(Some(metadata));
        for (index, _) in &self.columns {
            let path = ColumnPath::from(self.physical.field(*index).name().as_str());
            builder = builder
                .set_column_compression(path.clone(), Compression::UNCOMPRESSED)
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_statistics_enabled(path, EnabledStatistics::None);
        }
        builder.build()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::types::Float64Type;
    use arrow_array::{Float64Array, Int32Array};
    use arrow_buffer::NullBuffer;
    use std::collections::HashMap;

    fn tagged(field: Field, descriptor: &str) -> Field {
        field.with_metadata(HashMap::from([(
            HUDI_TYPE_METADATA_KEY.to_string(),
            descriptor.to_string(),
        )]))
    }

    /// Two DOUBLE vectors of dimension 2 after a null one, with null items under the null
    /// vector as PyArrow writes them.
    fn doubles(tag: Option<&str>) -> RecordBatch {
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        let values = Float64Array::from(vec![
            None,
            None,
            Some(1.5),
            Some(-2.0),
            Some(0.25),
            Some(8.0),
        ]);
        let list = FixedSizeListArray::new(
            item.clone(),
            2,
            Arc::new(values),
            Some(NullBuffer::from(vec![false, true, true])),
        );
        let field = Field::new("v", DataType::FixedSizeList(item, 2), true);
        let field = match tag {
            Some(descriptor) => tagged(field, descriptor),
            None => field,
        };
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                field,
            ])),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3])), Arc::new(list)],
        )
        .unwrap()
    }

    #[test]
    fn test_prepare_batch_rebuilds_items_and_refuses_null_elements() {
        let prepared = prepare_batch(doubles(Some("VECTOR(2, DOUBLE)"))).unwrap();
        let field = prepared.schema().field(1).clone();
        let DataType::FixedSizeList(item, 2) = field.data_type() else {
            panic!("{}", field.data_type());
        };
        assert_eq!(
            (item.name().as_str(), item.is_nullable()),
            ("element", false)
        );
        assert_eq!(
            field.metadata()[HUDI_TYPE_METADATA_KEY],
            "VECTOR(2, DOUBLE)"
        );
        let list = prepared.column(1).as_fixed_size_list();
        assert!(list.is_null(0));
        assert_eq!(
            list.value(2)
                .as_primitive::<Float64Type>()
                .values()
                .to_vec(),
            [0.25, 8.0]
        );
        // Prepared input is left as is.
        assert_eq!(prepare_batch(prepared.clone()).unwrap(), prepared);

        let untagged = doubles(None);
        assert_eq!(prepare_batch(untagged.clone()).unwrap(), untagged);

        let mut columns = untagged.columns().to_vec();
        let item = Arc::new(Field::new("item", DataType::Float64, true));
        columns[1] = Arc::new(FixedSizeListArray::new(
            item,
            2,
            Arc::new(Float64Array::from(vec![Some(1.0), None])),
            None,
        ));
        let with_null = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                tagged(
                    Field::new("v", columns[1].data_type().clone(), true),
                    "VECTOR(2, DOUBLE)",
                ),
            ])),
            vec![Arc::new(Int32Array::from(vec![1])), columns[1].clone()],
        )
        .unwrap();
        let error = prepare_batch(with_null).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Data type error: VECTOR type does not support nullable elements (field: v)"
        );
    }

    #[test]
    fn test_encode_batch_packs_little_endian_bytes() {
        let batch = prepare_batch(doubles(Some("VECTOR(2, DOUBLE)"))).unwrap();
        for (batch, first) in [(batch.clone(), 0), (batch.slice(1, 2), 1)] {
            let encoded = VectorEncoder::new(&batch.schema())
                .unwrap()
                .encode(&batch)
                .unwrap();
            assert_eq!(
                encoded.schema().field(1).data_type(),
                &DataType::FixedSizeBinary(16)
            );
            assert_eq!(
                encoded.schema().field(1).metadata(),
                batch.schema().field(1).metadata()
            );
            let stored = encoded.column(1).as_fixed_size_binary();
            let rows: Vec<Option<Vec<u8>>> = (0..stored.len())
                .map(|row| (!stored.is_null(row)).then(|| stored.value(row).to_vec()))
                .collect();
            let le = |values: [f64; 2]| Some(values.iter().flat_map(|v| v.to_le_bytes()).collect());
            let expected = [None, le([1.5, -2.0]), le([0.25, 8.0])];
            assert_eq!(rows, expected[first..]);
        }
        let plain = doubles(None);
        let encoder = VectorEncoder::new(&plain.schema()).unwrap();
        assert_eq!(encoder.encode(&plain).unwrap(), plain);
    }

    #[test]
    #[cfg(target_endian = "little")]
    fn test_encode_batch_shares_the_values_buffer() {
        let batch = prepare_batch(doubles(Some("VECTOR(2, DOUBLE)"))).unwrap();
        let values = batch.column(1).as_fixed_size_list().values().clone();
        let encoded = VectorEncoder::new(&batch.schema())
            .unwrap()
            .encode(&batch)
            .unwrap();
        assert_eq!(
            encoded.column(1).as_fixed_size_binary().values().as_ptr(),
            values
                .as_primitive::<Float64Type>()
                .values()
                .inner()
                .as_ptr()
        );
    }

    #[test]
    fn test_writer_properties_list_top_level_vectors_as_java_does() {
        let vector = |name: &str, element: DataType, dimension: i32, descriptor: &str| {
            let item = Arc::new(Field::new("element", element, false));
            tagged(
                Field::new(name, DataType::FixedSizeList(item, dimension), true),
                descriptor,
            )
        };
        let schema = Schema::new(vec![
            vector("a", DataType::Int8, 3, "VECTOR(3, INT8)"),
            Field::new("id", DataType::Int32, false),
            vector("b", DataType::Float32, 2, "VECTOR(2)"),
        ]);
        let properties = VectorEncoder::new(&Arc::new(schema))
            .unwrap()
            .writer_properties(WriterProperties::new());
        let metadata = properties.key_value_metadata().unwrap();
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata[0].key, VECTOR_COLUMNS_METADATA_KEY);
        assert_eq!(
            metadata[0].value.as_deref(),
            Some("a:VECTOR(3, INT8),b:VECTOR(2)")
        );
        // Each vector column, named literally even with a dot, is stored plain; other
        // columns keep the configured codec, dictionary and statistics.
        let schema = Schema::new(vec![
            vector("a.b", DataType::Float32, 2, "VECTOR(2)"),
            Field::new("id", DataType::Int32, false),
        ]);
        let configured = WriterProperties::builder()
            .set_compression(parquet::basic::Compression::SNAPPY)
            .build();
        let properties = VectorEncoder::new(&Arc::new(schema))
            .unwrap()
            .writer_properties(configured);
        let vector_path = parquet::schema::types::ColumnPath::new(vec!["a.b".to_string()]);
        let id_path = parquet::schema::types::ColumnPath::from("id");
        assert_eq!(
            properties.compression(&vector_path),
            parquet::basic::Compression::UNCOMPRESSED
        );
        assert!(!properties.dictionary_enabled(&vector_path));
        assert_eq!(
            properties.statistics_enabled(&vector_path),
            parquet::file::properties::EnabledStatistics::None
        );
        assert_eq!(
            properties.compression(&id_path),
            parquet::basic::Compression::SNAPPY
        );
        assert!(properties.dictionary_enabled(&id_path));
        let plain = Schema::new(vec![Field::new("id", DataType::Int32, false)]);
        let properties = VectorEncoder::new(&Arc::new(plain))
            .unwrap()
            .writer_properties(WriterProperties::new());
        assert!(properties.key_value_metadata().is_none());
    }

    #[test]
    fn test_adopt_table_vector_types_tags_only_untagged_lists_of_vector_columns() {
        let table = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            tagged(Field::new("v", DataType::Null, true), "VECTOR(2, DOUBLE)"),
        ]);
        let untagged = doubles(None);
        assert!(has_untagged_list(&untagged));
        let adopted = adopt_table_vector_types(&untagged, &table).unwrap();
        assert!(!has_untagged_list(&adopted));
        assert_eq!(
            adopted.schema().field(1).metadata()[HUDI_TYPE_METADATA_KEY],
            "VECTOR(2, DOUBLE)"
        );
        assert_eq!(adopted.columns(), untagged.columns());

        let other = Schema::new(vec![Field::new("v", DataType::Null, true)]);
        assert_eq!(
            adopt_table_vector_types(&untagged, &other).unwrap(),
            untagged
        );
    }
}

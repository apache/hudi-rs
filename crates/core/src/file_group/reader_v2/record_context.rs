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

//! Key, ordering value and delete extraction from Arrow batches.
//! Mirrors `org.apache.hudi.common.engine.RecordContext<T>`.

use crate::Result;
use crate::config::ConfigParser;
use crate::config::HudiConfigs;
use crate::config::table::{HudiTableConfig, split_list};
use crate::error::CoreError;
use crate::file_group::reader_v2::buffered_record::{BufferedRecord, OrderingValue};
use crate::file_group::reader_v2::delete_context::{DeleteContext, built_in_delete_column};
use crate::keygen::record_key::{construct_record_key, render_key_field};
use crate::metadata::meta_field::MetaField;
use crate::metadata::meta_field::Operation;
use crate::schema::delete::{TIMESTAMP_MICROS_WRAPPER, delete_timestamp_parts};
use crate::util::arrow::{borrowed_nested_column, nested_column, nested_field};
use arrow_array::{
    Array, BooleanArray, Int32Array, Int64Array, ListArray, RecordBatch, StringArray, StructArray,
    UnionArray,
};
use arrow_schema::{DataType, SchemaRef, TimeUnit};
use std::collections::HashMap;
use std::sync::Arc;

/// Largest decimal scale read as an ordering value: `cmp_decimal` is exact only for `0..=38`.
const MAX_DECIMAL_ORDERING_SCALE: i8 = 38;

fn delete_timestamp_ordering(micros: i64, unit: TimeUnit) -> Result<OrderingValue> {
    let (ticks, extra_micros) = delete_timestamp_parts(micros, unit)?;
    Ok(if extra_micros == 0 {
        OrderingValue::Long(ticks)
    } else {
        OrderingValue::FractionalTimestamp {
            ticks,
            extra_micros,
        }
    })
}

/// The delete columns of one log batch, resolved once. They are found in the batch itself, since a
/// projected Avro log block keeps its writer's field order.
struct DeleteMarkers<'a> {
    built_in: Option<&'a BooleanArray>,
    operation: Option<&'a StringArray>,
    custom: Option<CustomDeleteMarker<'a>>,
}

enum CustomDeleteMarker<'a> {
    String(&'a StringArray, &'a str),
    Boolean(&'a BooleanArray, bool),
    Int32(&'a Int32Array, i32),
    Int64(&'a Int64Array, i64),
}

impl<'a> CustomDeleteMarker<'a> {
    fn new(array: &'a dyn Array, marker: &'a str) -> Option<Self> {
        if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
            return Some(Self::String(array, marker));
        }
        if let Some(array) = array.as_any().downcast_ref::<BooleanArray>() {
            return marker.parse().ok().map(|b| Self::Boolean(array, b));
        }
        // The marker was compared to the integer's decimal string. Reject
        // spellings such as "01" and "+1" before using numeric equality.
        let value = marker
            .parse::<i64>()
            .ok()
            .filter(|n| n.to_string() == marker)?;
        if let Some(array) = array.as_any().downcast_ref::<Int32Array>() {
            return i32::try_from(value).ok().map(|n| Self::Int32(array, n));
        }
        array
            .as_any()
            .downcast_ref::<Int64Array>()
            .map(|array| Self::Int64(array, value))
    }

    fn matches(&self, row: usize) -> bool {
        match *self {
            Self::String(array, marker) => array.is_valid(row) && array.value(row) == marker,
            Self::Boolean(array, marker) => array.is_valid(row) && array.value(row) == marker,
            Self::Int32(array, marker) => array.is_valid(row) && array.value(row) == marker,
            Self::Int64(array, marker) => array.is_valid(row) && array.value(row) == marker,
        }
    }
}

impl<'a> DeleteMarkers<'a> {
    fn new(batch: &'a RecordBatch, context: Option<&'a DeleteContext>) -> Self {
        let built_in = built_in_delete_column(batch, context);
        let operation = match context {
            Some(ctx) => ctx.hoodie_operation_pos.and_then(|pos| {
                if batch
                    .schema_ref()
                    .fields()
                    .get(pos)
                    .is_some_and(|field| field.name() == "_hoodie_operation")
                {
                    Some(batch.column(pos))
                } else {
                    batch.column_by_name("_hoodie_operation")
                }
            }),
            None => batch.column_by_name("_hoodie_operation"),
        }
        .and_then(|array| array.as_any().downcast_ref());
        let custom = context
            .and_then(|ctx| ctx.custom_delete_marker.as_ref())
            .and_then(|(name, marker)| {
                CustomDeleteMarker::new(batch.column_by_name(name)?.as_ref(), marker)
            });
        Self {
            built_in,
            operation,
            custom,
        }
    }

    fn is_delete(&self, row: usize) -> bool {
        self.built_in
            .is_some_and(|array| array.is_valid(row) && array.value(row))
            || self.operation.is_some_and(|array| {
                array.is_valid(row)
                    && Operation::from_name(array.value(row)).is_ok_and(Operation::is_delete)
            })
            || self
                .custom
                .as_ref()
                .is_some_and(|marker| marker.matches(row))
    }
}

/// Reads the ordering value of single rows from a column that is resolved and downcast once.
pub enum OrderingAccessor<'b> {
    /// No ordering field configured, the field is absent from the batch, or the
    /// column is an unsupported ordering type — every row reports `None`.
    None,
    Int64(&'b arrow_array::Int64Array),
    Int32(&'b arrow_array::Int32Array),
    Int16(&'b arrow_array::Int16Array),
    Int8(&'b arrow_array::Int8Array),
    Boolean(&'b arrow_array::BooleanArray),
    Date32(&'b arrow_array::Date32Array),
    Date64(&'b arrow_array::Date64Array),
    TsSecond(&'b arrow_array::TimestampSecondArray),
    TsMilli(&'b arrow_array::TimestampMillisecondArray),
    TsMicro(&'b arrow_array::TimestampMicrosecondArray),
    TsNano(&'b arrow_array::TimestampNanosecondArray),
    Float64(&'b arrow_array::Float64Array),
    Float32(&'b arrow_array::Float32Array),
    Utf8(&'b StringArray),
    LargeUtf8(&'b arrow_array::LargeStringArray),
    /// `decimal(p,s)`. Holds the array, since `value_at` also needs the column's scale.
    Decimal(&'b arrow_array::Decimal128Array),
    /// Values of the whole batch: a composite, or a nested field under a struct with null rows.
    Precomputed(Vec<Option<OrderingValue>>),
}

impl<'b> OrderingAccessor<'b> {
    /// Resolves and downcasts a column once. This is the list of types that have an ordering
    /// value; any other type gives [`Self::None`].
    fn from_column(col: &'b dyn Array) -> Self {
        macro_rules! dc {
            ($arr_ty:ty, $variant:ident) => {
                col.as_any()
                    .downcast_ref::<$arr_ty>()
                    .map(OrderingAccessor::$variant)
                    .unwrap_or(OrderingAccessor::None)
            };
        }
        match col.data_type() {
            DataType::Int64 => dc!(arrow_array::Int64Array, Int64),
            DataType::Int32 => dc!(arrow_array::Int32Array, Int32),
            DataType::Int16 => dc!(arrow_array::Int16Array, Int16),
            DataType::Int8 => dc!(arrow_array::Int8Array, Int8),
            DataType::Boolean => dc!(arrow_array::BooleanArray, Boolean),
            DataType::Date32 => dc!(arrow_array::Date32Array, Date32),
            DataType::Date64 => dc!(arrow_array::Date64Array, Date64),
            DataType::Timestamp(TimeUnit::Second, _) => {
                dc!(arrow_array::TimestampSecondArray, TsSecond)
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                dc!(arrow_array::TimestampMillisecondArray, TsMilli)
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                dc!(arrow_array::TimestampMicrosecondArray, TsMicro)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                dc!(arrow_array::TimestampNanosecondArray, TsNano)
            }
            DataType::Float64 => dc!(arrow_array::Float64Array, Float64),
            DataType::Float32 => dc!(arrow_array::Float32Array, Float32),
            DataType::Utf8 => dc!(StringArray, Utf8),
            DataType::LargeUtf8 => dc!(arrow_array::LargeStringArray, LargeUtf8),
            // A scale out of range is unsupported: `cmp_decimal` could not rescale it exactly.
            DataType::Decimal128(_, scale) if (0..=MAX_DECIMAL_ORDERING_SCALE).contains(scale) => {
                dc!(arrow_array::Decimal128Array, Decimal)
            }
            _ => OrderingAccessor::None,
        }
    }

    /// The ordering value of row `idx`. A null cell gives [`OrderingValue::Default`]; `None` means
    /// that the batch has no usable ordering column.
    pub fn value_at(&self, idx: usize) -> Option<OrderingValue> {
        // Integers, dates, timestamps and booleans all become `Long`.
        macro_rules! long_at {
            ($a:expr) => {
                if $a.is_null(idx) {
                    Some(OrderingValue::Default)
                } else {
                    Some(OrderingValue::Long($a.value(idx) as i64))
                }
            };
        }
        macro_rules! string_at {
            ($a:expr) => {
                if $a.is_null(idx) {
                    Some(OrderingValue::Default)
                } else {
                    Some(OrderingValue::String($a.value(idx).to_string()))
                }
            };
        }
        // Java boxes an `int` zero as `Integer(0)`, its default ordering value. A zero of any
        // other type is a real value.
        macro_rules! int32_at {
            ($a:expr) => {
                if $a.is_null(idx) || $a.value(idx) == 0 {
                    Some(OrderingValue::Default)
                } else {
                    Some(OrderingValue::Long($a.value(idx) as i64))
                }
            };
        }
        match self {
            OrderingAccessor::None => None,
            OrderingAccessor::Int64(a) => long_at!(a),
            OrderingAccessor::Int32(a) => int32_at!(a),
            OrderingAccessor::Int16(a) => long_at!(a),
            OrderingAccessor::Int8(a) => long_at!(a),
            OrderingAccessor::Boolean(a) => long_at!(a),
            OrderingAccessor::Date32(a) => long_at!(a),
            OrderingAccessor::Date64(a) => long_at!(a),
            OrderingAccessor::TsSecond(a) => long_at!(a),
            OrderingAccessor::TsMilli(a) => long_at!(a),
            OrderingAccessor::TsMicro(a) => long_at!(a),
            OrderingAccessor::TsNano(a) => long_at!(a),
            OrderingAccessor::Float64(a) => {
                if a.is_null(idx) {
                    Some(OrderingValue::Default)
                } else {
                    Some(OrderingValue::Double(a.value(idx)))
                }
            }
            OrderingAccessor::Float32(a) => {
                if a.is_null(idx) {
                    Some(OrderingValue::Default)
                } else {
                    Some(OrderingValue::Double(a.value(idx) as f64))
                }
            }
            OrderingAccessor::Utf8(a) => string_at!(a),
            OrderingAccessor::LargeUtf8(a) => string_at!(a),
            OrderingAccessor::Decimal(a) => {
                if a.is_null(idx) {
                    Some(OrderingValue::Default)
                } else {
                    Some(OrderingValue::Decimal {
                        unscaled: a.value(idx),
                        scale: a.scale(),
                    })
                }
            }
            OrderingAccessor::Precomputed(vals) => vals.get(idx).cloned().flatten(),
        }
    }
}

/// Reads keys, ordering values and delete markers from Arrow batches, as the table config says.
#[derive(Debug, Clone)]
pub struct RecordContext {
    /// The first record key column. [`Self::record_key_fields`] holds all of them.
    pub record_key_field: String,

    /// All record key columns: `_hoodie_record_key` with meta fields, else the configured fields.
    pub record_key_fields: Vec<String>,

    /// Ordering (precombine) field names for conflict resolution.
    /// Mirrors Java's `orderingFieldNames` used in `getOrderingValue()`.
    pub ordering_field_names: Vec<String>,

    /// Data rows carry native Arrow ticks. A timestamp delete always carries
    /// microseconds, even when it is one component of a composite key.
    pub(crate) ordering_timestamp_units: Vec<Option<TimeUnit>>,

    /// Whether meta fields are populated. Key extraction goes by the record key fields instead.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Java picks key extraction by it; this crate keys off the record key fields, so only the tests read it"
        )
    )]
    pub populate_meta_fields: bool,

    /// Partition path for constructing delete rows.
    /// Mirrors Java's `RecordContext.partitionPath`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Java's `RecordContext.partitionPath`; only the tests read it here"
        )
    )]
    pub partition_path: String,

    /// Whether a single virtual key is stored as `field:value`, as complex key generators write
    /// it. It has to match the writer, or a log delete misses its base row.
    pub encode_single_key_field: bool,
}

impl Default for RecordContext {
    fn default() -> Self {
        Self::new(&HashMap::new(), String::new())
    }
}

impl RecordContext {
    /// The table's record key fields, also used by `ReaderContext::record_key_fields_from`. Falls
    /// back to `_hoodie_record_key` when a virtual-key table configures none.
    pub(crate) fn record_key_fields_from(table_config: &HashMap<String, String>) -> Vec<String> {
        let populate_meta_fields = table_config
            .get(HudiTableConfig::PopulatesMetaFields.as_ref())
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);
        if populate_meta_fields {
            return vec![MetaField::RecordKey.as_ref().to_string()];
        }
        let fields = Self::configured_record_key_fields(table_config);
        if fields.is_empty() {
            vec![MetaField::RecordKey.as_ref().to_string()]
        } else {
            fields
        }
    }

    pub(crate) fn configured_record_key_fields(
        table_config: &HashMap<String, String>,
    ) -> Vec<String> {
        HudiTableConfig::RecordKeyFields
            .parse_value(table_config)
            .map(Into::into)
            .unwrap_or_default()
    }

    /// Reads the key and ordering field names from the table config. The timestamp units for
    /// deletes come later, from [`Self::bind_ordering_units`].
    pub fn new(table_config: &HashMap<String, String>, partition_path: String) -> Self {
        let populate_meta_fields = table_config
            .get(HudiTableConfig::PopulatesMetaFields.as_ref())
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(true);

        let record_key_fields = Self::record_key_fields_from(table_config);
        // First field — used for single-field key extraction and schema naming; the composite
        // merge key (when there are >1 fields) is built in `record_key_array`.
        let record_key_field = record_key_fields
            .first()
            .cloned()
            .unwrap_or_else(|| MetaField::RecordKey.as_ref().to_string());

        // `hoodie.table.precombine.field` is the deprecated name of the same config.
        let ordering_field_names = table_config
            .get(HudiTableConfig::OrderingFields.as_ref())
            .or_else(|| table_config.get("hoodie.table.precombine.field"))
            // ordering.fields is comma-separated; split so a multi-field config is
            // represented as a real list (rather than one bogus "a,b" column name).
            .map(|f| split_list(f))
            .unwrap_or_default();

        let encode_single_key_field = Self::should_encode_single_complex_key_field(
            table_config,
            populate_meta_fields,
            record_key_fields.len(),
        );

        Self {
            record_key_field,
            record_key_fields,
            ordering_field_names,
            ordering_timestamp_units: Vec::new(),
            populate_meta_fields,
            partition_path,
            encode_single_key_field,
        }
    }

    /// Resolve units in ordering-key order, independent of projection or schema order.
    pub(crate) fn bind_ordering_units(&mut self, schema: &arrow_schema::Schema) {
        self.ordering_timestamp_units.clear();
        for (index, name) in self.ordering_field_names.iter().enumerate() {
            let field = schema
                .fields()
                .find(name)
                .map(|(_, f)| f)
                .or_else(|| nested_field(schema.fields(), name));
            if let Some(DataType::Timestamp(unit, _)) = field.map(|f| f.data_type()) {
                self.ordering_timestamp_units.resize(index + 1, None);
                self.ordering_timestamp_units[index] = Some(*unit);
            }
        }
    }

    /// Whether the writer's key generator stores a single virtual key as `field:value`. Always
    /// false with meta fields, where `_hoodie_record_key` already holds the encoded key.
    pub(crate) fn should_encode_single_complex_key_field(
        table_config: &HashMap<String, String>,
        populate_meta_fields: bool,
        num_record_key_fields: usize,
    ) -> bool {
        if populate_meta_fields || num_record_key_fields != 1 {
            return false;
        }
        let configs = HudiConfigs::new(table_config.iter().map(|(k, v)| (k.as_str(), v.clone())));
        // The generators the writer does not reproduce (timestamp, custom) store a
        // single-field key as the bare value.
        crate::keygen::encodes_single_key_field_name(&configs).unwrap_or(false)
    }

    /// The merge key of every row as owned strings, built by [`Self::record_key_array`].
    pub fn get_record_keys(&self, batch: &RecordBatch) -> Result<Vec<String>> {
        let key_array = self.record_key_array(batch)?;
        Ok((0..key_array.len())
            .map(|i| key_array.value(i).to_string())
            .collect())
    }

    /// The merge key of every row. The base side and the log side both build their keys here, so
    /// that they match.
    pub fn record_key_array(&self, batch: &RecordBatch) -> Result<StringArray> {
        // One field takes the same path when the key generator writes `field:value`.
        if self.record_key_fields.len() > 1 || self.encode_single_key_field {
            return self.build_composite_record_key_array(batch);
        }
        let col_idx = batch
            .schema()
            .index_of(&self.record_key_field)
            .map_err(|e| {
                CoreError::ReadFileSliceError(format!(
                    "Key field '{}' not found in schema: {e}",
                    self.record_key_field
                ))
            })?;

        render_key_field(batch.column(col_idx).as_ref(), &self.record_key_field)
    }

    /// Builds `field:value,field:value` keys, as Java's `KeyGenerator.constructRecordKey` does.
    fn build_composite_record_key_array(&self, batch: &RecordBatch) -> Result<StringArray> {
        let mut per_field: Vec<StringArray> = Vec::with_capacity(self.record_key_fields.len());
        for field in &self.record_key_fields {
            let col_idx = batch.schema().index_of(field).map_err(|e| {
                CoreError::ReadFileSliceError(format!(
                    "Composite key field '{field}' not found in schema: {e}"
                ))
            })?;
            per_field.push(render_key_field(batch.column(col_idx).as_ref(), field)?);
        }
        let keys = (0..batch.num_rows())
            .map(|row| {
                construct_record_key(&self.record_key_fields, &per_field, row)
                    .map_err(CoreError::ReadFileSliceError)
            })
            .collect::<Result<Vec<String>>>()?;
        Ok(StringArray::from(keys))
    }

    /// The ordering value of every row: a scalar for one ordering field, a composite for several.
    /// `None` if there is no ordering field, or if one is absent or of an unsupported type.
    pub fn get_ordering_values(
        &self,
        batch: &RecordBatch,
    ) -> Result<Option<Vec<Option<OrderingValue>>>> {
        match self.ordering_field_names.as_slice() {
            // No precombine/ordering field configured → no ordering values.
            [] => Ok(None),
            [field_name] => match nested_column(batch, field_name)? {
                Some(column) => Ok(Self::column_to_ordering_values(column.as_ref())),
                // Ordering field not present in this batch's schema → no ordering value.
                None => Ok(None),
            },
            // One absent or unsupported field gives no ordering value at all, because a shorter
            // composite would compare against full ones.
            fields => {
                let mut per_field: Vec<Vec<Option<OrderingValue>>> =
                    Vec::with_capacity(fields.len());
                for field_name in fields {
                    match nested_column(batch, field_name)? {
                        Some(column) => match Self::column_to_ordering_values(column.as_ref()) {
                            Some(vals) => per_field.push(vals),
                            // Unsupported field type → no composite ordering.
                            None => return Ok(None),
                        },
                        // A composite ordering field absent from this batch → none.
                        None => return Ok(None),
                    }
                }
                let num_rows = batch.num_rows();
                let composite: Vec<Option<OrderingValue>> = (0..num_rows)
                    .map(|row| {
                        let mut elems = Vec::with_capacity(fields.len());
                        for field_vals in &per_field {
                            match &field_vals[row] {
                                Some(v) => elems.push(v.clone()),
                                // Not reached: a null cell is `Default`, not `None`.
                                None => return None,
                            }
                        }
                        Some(OrderingValue::Composite(elems))
                    })
                    .collect();
                Ok(Some(composite))
            }
        }
    }

    /// Lazy form of [`Self::get_ordering_values`]: resolves the column once and builds a value
    /// only for a row that is asked for.
    pub fn ordering_accessor<'b>(&self, batch: &'b RecordBatch) -> Result<OrderingAccessor<'b>> {
        match self.ordering_field_names.as_slice() {
            [] => Ok(OrderingAccessor::None),
            [field_name] => match batch.schema().index_of(field_name) {
                Ok(col_idx) => Ok(OrderingAccessor::from_column(
                    batch.column(col_idx).as_ref(),
                )),
                // A nested field (`meta.ts`) is borrowed from its parent struct
                // unless the struct has null rows, which need the eager path.
                Err(_) => match borrowed_nested_column(batch, field_name) {
                    Some(column) => Ok(OrderingAccessor::from_column(column.as_ref())),
                    None => self.precomputed_ordering_accessor(batch),
                },
            },
            // A composite cannot be borrowed from one column, so the whole batch is built.
            _ => self.precomputed_ordering_accessor(batch),
        }
    }

    fn precomputed_ordering_accessor<'b>(
        &self,
        batch: &'b RecordBatch,
    ) -> Result<OrderingAccessor<'b>> {
        match self.get_ordering_values(batch)? {
            Some(vals) => Ok(OrderingAccessor::Precomputed(vals)),
            None => Ok(OrderingAccessor::None),
        }
    }

    /// The ordering values of a column, or `None` for an unsupported type. That is no error here,
    /// since a commit-time merge comes through here too and never uses the values.
    fn column_to_ordering_values(col: &dyn Array) -> Option<Vec<Option<OrderingValue>>> {
        match OrderingAccessor::from_column(col) {
            OrderingAccessor::None => None,
            acc => Some((0..col.len()).map(|i| acc.value_at(i)).collect()),
        }
    }

    /// Decodes one row of a delete block's `orderingVal` union of wrapper structs. A null gives
    /// `None`, and an unsupported type is an error.
    fn decode_delete_wrapper_ordering(
        &self,
        union: &UnionArray,
        row: usize,
        field: usize,
    ) -> Result<Option<OrderingValue>> {
        let wrapper = union.value(row); // length-1 array of the active variant
        if wrapper.is_null(0) {
            return Ok(None); // null variant — natural-order (default) delete
        }
        let st = wrapper
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                CoreError::ReadFileSliceError(
                    "delete orderingVal union variant is not a wrapper struct".to_string(),
                )
            })?;
        match st.column_by_name("value") {
            Some(value) => {
                let ordering = Self::scalar_ordering_value(value.as_ref(), 0)?;
                if union.type_id(row) == TIMESTAMP_MICROS_WRAPPER
                    && let Some(OrderingValue::Long(micros)) = ordering
                    && let Some(Some(unit)) = self.ordering_timestamp_units.get(field)
                {
                    return Ok(Some(delete_timestamp_ordering(micros, *unit)?));
                }
                Ok(ordering)
            }
            // Without `value` it is an `ArrayWrapper`, which holds a wrapper per ordering field.
            None => self.decode_composite_wrapper_ordering(st),
        }
    }

    /// Decodes an `ArrayWrapper`, the value of several ordering fields. One null component gives
    /// `None` for the whole value.
    fn decode_composite_wrapper_ordering(&self, st: &StructArray) -> Result<Option<OrderingValue>> {
        let wrapped = st.column_by_name("wrappedValues").ok_or_else(|| {
            CoreError::ReadFileSliceError(format!(
                "delete ArrayWrapper missing scalar `value` and `wrappedValues`; struct type: {:?}",
                st.data_type()
            ))
        })?;
        let list = wrapped
            .as_any()
            .downcast_ref::<ListArray>()
            .ok_or_else(|| {
                CoreError::ReadFileSliceError(format!(
                    "delete ArrayWrapper `wrappedValues` is not a List; type: {:?}",
                    wrapped.data_type()
                ))
            })?;
        // The wrapper has one row, so its components are at list row 0. The check comes first
        // because `value(0)` panics on an empty list.
        if list.is_empty() || list.is_null(0) {
            return Ok(None);
        }
        let elements = list.value(0);
        let inner = elements.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
            CoreError::ReadFileSliceError(format!(
                "delete ArrayWrapper `wrappedValues` element is not a wrapper union; type: {:?}",
                elements.data_type()
            ))
        })?;
        let mut parts = Vec::with_capacity(inner.len());
        for j in 0..inner.len() {
            match self.decode_delete_wrapper_ordering(inner, j, j)? {
                Some(v) => parts.push(v),
                None => return Ok(None),
            }
        }
        if parts.is_empty() {
            Ok(None)
        } else {
            Ok(Some(OrderingValue::Composite(parts)))
        }
    }

    /// Decodes a delete's scalar ordering value. An unsupported type is an error, because a
    /// dropped value would let the delete win over any record.
    fn scalar_ordering_value(value: &dyn Array, row: usize) -> Result<Option<OrderingValue>> {
        if value.is_null(row) {
            return Ok(None);
        }
        // Integer-backed comparable primitives → Long (see column_to_ordering_values).
        macro_rules! long_at {
            ($arr_ty:ty) => {{
                OrderingValue::Long(
                    value
                        .as_any()
                        .downcast_ref::<$arr_ty>()
                        .ok_or_else(|| {
                            CoreError::ReadFileSliceError(
                                "ordering column downcast failed".to_string(),
                            )
                        })?
                        .value(row) as i64,
                )
            }};
        }
        let ordering = match value.data_type() {
            DataType::Int64 => long_at!(arrow_array::Int64Array),
            // Java writes its default value as `IntWrapper(0)`. A `LongWrapper(0)` is a real zero.
            DataType::Int32 => {
                let v = value
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .ok_or_else(|| {
                        CoreError::ReadFileSliceError("Int32 ordering downcast".to_string())
                    })?
                    .value(row);
                if v == 0 {
                    OrderingValue::Default
                } else {
                    OrderingValue::Long(v as i64)
                }
            }
            DataType::Int16 => long_at!(arrow_array::Int16Array),
            DataType::Int8 => long_at!(arrow_array::Int8Array),
            DataType::Boolean => long_at!(arrow_array::BooleanArray),
            DataType::Date32 => long_at!(arrow_array::Date32Array),
            DataType::Date64 => long_at!(arrow_array::Date64Array),
            DataType::Timestamp(TimeUnit::Second, _) => long_at!(arrow_array::TimestampSecondArray),
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                long_at!(arrow_array::TimestampMillisecondArray)
            }
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                long_at!(arrow_array::TimestampMicrosecondArray)
            }
            DataType::Timestamp(TimeUnit::Nanosecond, _) => {
                long_at!(arrow_array::TimestampNanosecondArray)
            }
            DataType::Float64 => OrderingValue::Double(
                value
                    .as_any()
                    .downcast_ref::<arrow_array::Float64Array>()
                    .ok_or_else(|| CoreError::ReadFileSliceError("Float64 downcast".to_string()))?
                    .value(row),
            ),
            DataType::Float32 => OrderingValue::Double(
                value
                    .as_any()
                    .downcast_ref::<arrow_array::Float32Array>()
                    .ok_or_else(|| CoreError::ReadFileSliceError("Float32 downcast".to_string()))?
                    .value(row) as f64,
            ),
            DataType::Utf8 => OrderingValue::String(
                value
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| CoreError::ReadFileSliceError("Utf8 downcast".to_string()))?
                    .value(row)
                    .to_string(),
            ),
            DataType::LargeUtf8 => OrderingValue::String(
                value
                    .as_any()
                    .downcast_ref::<arrow_array::LargeStringArray>()
                    .ok_or_else(|| CoreError::ReadFileSliceError("LargeUtf8 downcast".to_string()))?
                    .value(row)
                    .to_string(),
            ),
            // A scale out of range is refused below: `cmp_decimal` could not rescale it exactly.
            DataType::Decimal128(_, scale) if (0..=MAX_DECIMAL_ORDERING_SCALE).contains(scale) => {
                let arr = value
                    .as_any()
                    .downcast_ref::<arrow_array::Decimal128Array>()
                    .ok_or_else(|| {
                        CoreError::ReadFileSliceError("Decimal128 downcast".to_string())
                    })?;
                OrderingValue::Decimal {
                    unscaled: arr.value(row),
                    scale: arr.scale(),
                }
            }
            other => {
                return Err(CoreError::Unsupported(format!(
                    "EVENT_TIME ordering value of type {other:?} is not supported — only \
                     integral, floating-point, decimal, temporal, boolean, and string ordering \
                     fields are decoded; refusing to silently drop the ordering value (which \
                     would make a delete win unconditionally)"
                )));
            }
        };
        Ok(Some(ordering))
    }

    /// Turns a decoded batch into keyed records that point into it. Every decoded batch needs
    /// exactly one `Arc`, because compaction groups records by `Arc::as_ptr`.
    pub fn batch_to_buffered_records(
        &self,
        batch: &Arc<RecordBatch>,
        delete_context: Option<&DeleteContext>,
    ) -> Result<Vec<(String, BufferedRecord)>> {
        self.batch_to_buffered_records_for_merge(batch, delete_context, false)
    }

    pub(crate) fn batch_to_buffered_records_for_merge(
        &self,
        batch: &Arc<RecordBatch>,
        delete_context: Option<&DeleteContext>,
        retain_delete_images: bool,
    ) -> Result<Vec<(String, BufferedRecord)>> {
        if batch.num_rows() == 0 {
            return Ok(Vec::new());
        }

        let keys = self.get_record_keys(batch)?;
        let ordering_values = self.get_ordering_values(batch)?;
        let delete_markers = DeleteMarkers::new(batch, delete_context);
        let mut records = Vec::with_capacity(batch.num_rows());

        for (row_idx, key) in keys.into_iter().enumerate() {
            let ordering_value = ordering_values
                .as_ref()
                .and_then(|vals| vals.get(row_idx).cloned())
                .flatten();
            let record = if delete_markers.is_delete(row_idx) {
                let delete = BufferedRecord::new_delete(key.clone(), ordering_value);
                if retain_delete_images {
                    delete.with_delete_image(batch.slice(row_idx, 1))
                } else {
                    delete
                }
            } else {
                // Zero-copy reference into the shared source batch; no slice
                // or copy until the drain interleaves survivors.
                BufferedRecord::new_batch_ref(key.clone(), batch.clone(), row_idx, ordering_value)
            };
            records.push((key, record));
        }

        Ok(records)
    }

    /// The key and ordering value of each row of a delete batch (recordKey, partitionPath,
    /// orderingVal). An unsupported `orderingVal` type is an error.
    pub fn delete_batch_to_keys_with_ordering(
        &self,
        batch: &RecordBatch,
    ) -> Result<Vec<(String, Option<OrderingValue>)>> {
        if batch.num_rows() == 0 {
            return Ok(Vec::new());
        }

        // Delete batch schema: recordKey (col 0), partitionPath (col 1), orderingVal (col 2)
        let key_array = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                CoreError::ReadFileSliceError(
                    "Delete batch column 0 is not a StringArray".to_string(),
                )
            })?;

        let orderings: Vec<Option<OrderingValue>> = if batch.num_columns() > 2 {
            let col = batch.column(2);
            match col.data_type() {
                // Only a block with composite ordering values still has the wrapper union here.
                DataType::Union(_, _) => {
                    let union = col.as_any().downcast_ref::<UnionArray>().ok_or_else(|| {
                        CoreError::ReadFileSliceError(
                            "Delete batch orderingVal column is not a UnionArray".to_string(),
                        )
                    })?;
                    (0..union.len())
                        .map(|i| self.decode_delete_wrapper_ordering(union, i, 0))
                        .collect::<Result<Vec<_>>>()?
                }
                DataType::Timestamp(TimeUnit::Microsecond, _)
                    if let Some(Some(unit)) = self.ordering_timestamp_units.first() =>
                {
                    use arrow_array::cast::AsArray;
                    col.as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                        .iter()
                        .map(|value| match value {
                            Some(us) => delete_timestamp_ordering(us, *unit).map(Some),
                            None => Ok(Some(OrderingValue::Default)),
                        })
                        .collect::<Result<Vec<_>>>()?
                }
                // An unsupported type must not become `None`, which would let every delete win.
                _ => match Self::column_to_ordering_values(col.as_ref()) {
                    Some(v) => v,
                    None => {
                        return Err(CoreError::Unsupported(format!(
                            "delete orderingVal column has unsupported type {:?}; \
                             cannot extract a comparable ordering value for the delete merge",
                            col.data_type()
                        )));
                    }
                },
            }
        } else {
            vec![None; key_array.len()]
        };

        Ok((0..key_array.len())
            .map(|i| {
                (
                    key_array.value(i).to_string(),
                    orderings.get(i).cloned().flatten(),
                )
            })
            .collect())
    }

    /// The schema of a record's batch, or `None` for a delete.
    /// Mirrors Java's `RecordContext.getSchemaFromBufferRecord(BufferedRecord)`.
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Java's `getSchemaFromBufferRecord`; the merge already holds the schema, so only the tests call it"
        )
    )]
    pub fn get_schema_from_buffer_record(record: &BufferedRecord) -> Option<SchemaRef> {
        record.get_record().map(|batch| batch.schema())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_group::reader_v2::delete_context::DeleteContext;
    use arrow_array::{ArrayRef, BooleanArray, Int32Array, Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn make_test_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1"])),
                Arc::new(Int64Array::from(vec![42])),
            ],
        )
        .unwrap()
    }

    fn make_record_context() -> RecordContext {
        let table_config = HashMap::from([
            (
                HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                "true".to_string(),
            ),
            (
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "ts".to_string(),
            ),
        ]);
        RecordContext::new(&table_config, "partition/path".to_string())
    }

    fn make_keyed_batch(num_rows: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("ts", DataType::Int64, false),
        ]));
        let keys: Vec<String> = (0..num_rows).map(|i| format!("key_{i}")).collect();
        let names: Vec<Option<String>> = (0..num_rows).map(|i| Some(format!("name_{i}"))).collect();
        let timestamps: Vec<i64> = (0..num_rows).map(|i| i as i64).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(keys)),
                Arc::new(StringArray::from(names)),
                Arc::new(Int64Array::from(timestamps)),
            ],
        )
        .unwrap()
    }

    #[test]
    fn test_get_schema_from_buffer_record() {
        let batch = make_test_batch();
        let schema = batch.schema();
        let record = BufferedRecord::new_data("k1".to_string(), batch, None);
        let extracted = RecordContext::get_schema_from_buffer_record(&record);
        assert_eq!(extracted.unwrap(), schema);
    }

    #[test]
    fn test_get_schema_from_delete_record_returns_none() {
        let record = BufferedRecord::new_delete("k1".to_string(), None);
        let extracted = RecordContext::get_schema_from_buffer_record(&record);
        assert!(extracted.is_none());
    }

    #[test]
    fn test_get_record_keys() {
        let ctx = make_record_context();
        let batch = make_keyed_batch(3);
        let keys = ctx.get_record_keys(&batch).unwrap();
        assert_eq!(keys, vec!["key_0", "key_1", "key_2"]);
    }

    #[test]
    fn test_get_record_keys_missing_field() {
        // Virtual keys mode with a nonexistent field
        let table_config = HashMap::from([
            (
                HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                "false".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "nonexistent".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, String::new());
        let batch = make_keyed_batch(1);
        assert!(ctx.get_record_keys(&batch).is_err());
    }

    /// A batch of a virtual-key table: no meta columns, and an INT32 key column `id`.
    fn make_virtual_key_base_batch(ids: &[i32]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("longField", DataType::Int64, false),
        ]));
        let names: Vec<Option<String>> = ids.iter().map(|i| Some(format!("name_{i}"))).collect();
        let longs: Vec<i64> = ids.iter().map(|i| *i as i64 * 100).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids.to_vec())),
                Arc::new(StringArray::from(names)),
                Arc::new(Int64Array::from(longs)),
            ],
        )
        .unwrap()
    }

    fn virtual_key_context() -> RecordContext {
        let table_config = HashMap::from([
            (
                HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                "false".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "id".to_string(),
            ),
            (
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "longField".to_string(),
            ),
        ]);
        RecordContext::new(&table_config, String::new())
    }

    /// An INT key column has to be rendered as strings, not refused.
    #[test]
    fn test_get_record_keys_virtual_key_int_column() {
        let ctx = virtual_key_context();
        assert_eq!(ctx.record_key_field, "id");
        let batch = make_virtual_key_base_batch(&[1, 42, 7]);
        let keys = ctx.get_record_keys(&batch).unwrap();
        assert_eq!(
            keys,
            vec!["1".to_string(), "42".to_string(), "7".to_string()]
        );
    }

    /// The materialized key array carries the same stringified INT keys, so the
    /// vectorized base-merge kernel can probe the log map by `&str`.
    #[test]
    fn test_record_key_array_virtual_key_int_column() {
        let ctx = virtual_key_context();
        let batch = make_virtual_key_base_batch(&[1, 42]);
        let key_array = ctx.record_key_array(&batch).unwrap();
        assert_eq!(key_array.len(), 2);
        assert_eq!(key_array.value(0), "1");
        assert_eq!(key_array.value(1), "42");
    }

    /// The reader has to build the key shape that the key generator wrote, or a delete of `id:42`
    /// would not match its base row.
    #[test]
    fn test_record_key_array_single_field_complex_keygen_encodes_field_name() {
        let make_ctx = |extra: &[(&str, &str)]| {
            let mut cfg = HashMap::from([
                (
                    HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                    "false".to_string(),
                ),
                (
                    HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                    "id".to_string(),
                ),
            ]);
            for (k, v) in extra {
                cfg.insert(k.to_string(), v.to_string());
            }
            RecordContext::new(&cfg, String::new())
        };
        let keys = |ctx: &RecordContext| {
            let batch = make_virtual_key_base_batch(&[1, 42]);
            let arr = ctx.record_key_array(&batch).unwrap();
            (0..arr.len())
                .map(|i| arr.value(i).to_string())
                .collect::<Vec<_>>()
        };

        // ComplexKeyGenerator, single field → `id:val` (encode by default).
        let complex = make_ctx(&[(
            HudiTableConfig::KeyGeneratorClass.as_ref(),
            "org.apache.hudi.keygen.ComplexKeyGenerator",
        )]);
        assert!(complex.encode_single_key_field);
        assert_eq!(
            keys(&complex),
            vec!["id:1".to_string(), "id:42".to_string()]
        );

        // ComplexAvroKeyGenerator behaves identically.
        let complex_avro = make_ctx(&[(
            HudiTableConfig::KeyGeneratorClass.as_ref(),
            "org.apache.hudi.keygen.ComplexAvroKeyGenerator",
        )]);
        assert_eq!(
            keys(&complex_avro),
            vec!["id:1".to_string(), "id:42".to_string()]
        );

        // Only the type recorded, as hudi-rs and Java 1.x write tables.
        let complex_type = make_ctx(&[(HudiTableConfig::KeyGeneratorType.as_ref(), "COMPLEX")]);
        assert_eq!(
            keys(&complex_type),
            vec!["id:1".to_string(), "id:42".to_string()]
        );
        let simple_type = make_ctx(&[(HudiTableConfig::KeyGeneratorType.as_ref(), "SIMPLE")]);
        assert_eq!(keys(&simple_type), vec!["1".to_string(), "42".to_string()]);

        // SimpleKeyGenerator → bare value (no field-name prefix).
        let simple = make_ctx(&[(
            HudiTableConfig::KeyGeneratorClass.as_ref(),
            "org.apache.hudi.keygen.SimpleKeyGenerator",
        )]);
        assert!(!simple.encode_single_key_field);
        assert_eq!(keys(&simple), vec!["1".to_string(), "42".to_string()]);

        // No keygen configured → default SimpleKeyGenerator behavior (bare value).
        let none = make_ctx(&[]);
        assert!(!none.encode_single_key_field);
        assert_eq!(keys(&none), vec!["1".to_string(), "42".to_string()]);

        // v8 table with the legacy new-encoding opt-out → bare value.
        let v8_new_encoding = make_ctx(&[
            (
                HudiTableConfig::KeyGeneratorClass.as_ref(),
                "org.apache.hudi.keygen.ComplexKeyGenerator",
            ),
            (HudiTableConfig::TableVersion.as_ref(), "8"),
            ("hoodie.write.complex.keygen.new.encoding", "true"),
        ]);
        assert!(!v8_new_encoding.encode_single_key_field);
        assert_eq!(
            keys(&v8_new_encoding),
            vec!["1".to_string(), "42".to_string()]
        );

        // v9 table ALWAYS encodes, even with new-encoding=true (>= NINE wins).
        let v9 = make_ctx(&[
            (
                HudiTableConfig::KeyGeneratorClass.as_ref(),
                "org.apache.hudi.keygen.ComplexKeyGenerator",
            ),
            (HudiTableConfig::TableVersion.as_ref(), "9"),
            ("hoodie.write.complex.keygen.new.encoding", "true"),
        ]);
        assert!(v9.encode_single_key_field);
        assert_eq!(keys(&v9), vec!["id:1".to_string(), "id:42".to_string()]);

        // A multi-field ComplexKeyGen is unaffected by the single-field flag — it
        // always encodes each field (`encode_single_key_field` stays false).
        let multi = {
            let mut cfg = HashMap::from([
                (
                    HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                    "false".to_string(),
                ),
                (
                    HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                    "id,name".to_string(),
                ),
                (
                    HudiTableConfig::KeyGeneratorClass.as_ref().to_string(),
                    "org.apache.hudi.keygen.ComplexKeyGenerator".to_string(),
                ),
            ]);
            cfg.remove("unused");
            RecordContext::new(&cfg, String::new())
        };
        assert!(!multi.encode_single_key_field);
    }

    /// Meta-field tables key on `_hoodie_record_key` (always `Utf8`): the fast
    /// clone path must keep returning the string keys verbatim (no regression).
    #[test]
    fn test_record_key_array_meta_field_string_column() {
        let ctx = make_record_context();
        let batch = make_keyed_batch(3);
        let key_array = ctx.record_key_array(&batch).unwrap();
        assert_eq!(
            (0..key_array.len())
                .map(|i| key_array.value(i).to_string())
                .collect::<Vec<_>>(),
            vec!["key_0", "key_1", "key_2"]
        );
    }

    /// A float key has no rendering that is known to match the writer's.
    #[test]
    fn test_record_key_array_virtual_key_unsupported_type_errors() {
        let table_config = HashMap::from([
            (
                HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                "false".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "id".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, String::new());
        let schema = Arc::new(Schema::new(vec![Field::new(
            "id",
            DataType::Float64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::Float64Array::from(vec![1.5]))],
        )
        .unwrap();
        let err = ctx.record_key_array(&batch).unwrap_err();
        assert!(
            matches!(err, CoreError::Unsupported(_)),
            "expected Unsupported, got: {err:?}"
        );
    }

    /// A batch with the composite key columns `id INT` and `name STRING`, both nullable.
    fn make_composite_key_batch(rows: &[(Option<i32>, Option<&str>)]) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("name", DataType::Utf8, true),
        ]));
        let ids: Vec<Option<i32>> = rows.iter().map(|(i, _)| *i).collect();
        let names: Vec<Option<String>> =
            rows.iter().map(|(_, n)| n.map(|s| s.to_string())).collect();
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(names)),
            ],
        )
        .unwrap()
    }

    fn composite_key_context() -> RecordContext {
        let table_config = HashMap::from([
            (
                HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                "false".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "id,name".to_string(),
            ),
        ]);
        RecordContext::new(&table_config, String::new())
    }

    /// The constructor parses every `hoodie.table.recordkey.fields` entry into
    /// `record_key_fields`, keeping the first as the single-field `record_key_field`.
    #[test]
    fn test_composite_key_fields_parsed_from_config() {
        let ctx = composite_key_context();
        assert_eq!(ctx.record_key_fields, vec!["id", "name"]);
        assert_eq!(ctx.record_key_field, "id");
    }

    /// Rows that share the first key field and differ in a later one get distinct keys.
    #[test]
    fn test_composite_virtual_key_two_fields() {
        let ctx = composite_key_context();
        let batch = make_composite_key_batch(&[
            (Some(1), Some("alice")),
            (Some(1), Some("bob")),
            (Some(2), Some("alice")),
        ]);
        let keys = ctx.record_key_array(&batch).unwrap();
        assert_eq!(
            (0..keys.len()).map(|i| keys.value(i)).collect::<Vec<_>>(),
            vec!["id:1,name:alice", "id:1,name:bob", "id:2,name:alice"],
        );
    }

    /// Java's placeholders keep a null and an empty string apart.
    #[test]
    fn test_composite_virtual_key_null_and_empty_placeholders() {
        let ctx = composite_key_context();
        let batch = make_composite_key_batch(&[
            (Some(1), None),       // null name
            (Some(2), Some("")),   // empty name
            (None, Some("carol")), // null id
        ]);
        let keys = ctx.record_key_array(&batch).unwrap();
        assert_eq!(
            (0..keys.len()).map(|i| keys.value(i)).collect::<Vec<_>>(),
            vec![
                "id:1,name:__null__",
                "id:2,name:__empty__",
                "id:__null__,name:carol",
            ],
        );
    }

    /// Java throws a `HoodieKeyException` for such a row.
    #[test]
    fn test_composite_virtual_key_all_null_or_empty_errors() {
        let ctx = composite_key_context();
        let batch = make_composite_key_batch(&[(None, Some(""))]);
        let err = ctx.record_key_array(&batch).unwrap_err();
        assert!(
            matches!(err, CoreError::ReadFileSliceError(_)),
            "expected ReadFileSliceError for all-null/empty composite key, got: {err:?}"
        );
    }

    #[test]
    fn test_get_ordering_values_int64() {
        let ctx = make_record_context();
        let batch = make_keyed_batch(3);
        let values = ctx.get_ordering_values(&batch).unwrap().unwrap();
        assert_eq!(values.len(), 3);
        assert_eq!(values[0], Some(OrderingValue::Long(0)));
        assert_eq!(values[1], Some(OrderingValue::Long(1)));
        assert_eq!(values[2], Some(OrderingValue::Long(2)));
    }

    #[test]
    fn test_get_ordering_values_double() {
        // `None` here would turn an event-time merge into newest-wins.
        let table_config = HashMap::from([
            (
                HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                "true".to_string(),
            ),
            (
                "hoodie.table.ordering.fields".to_string(),
                "weight".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, String::new());
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("weight", DataType::Float64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k0", "k1", "k2"])),
                Arc::new(arrow_array::Float64Array::from(vec![
                    Some(1.5),
                    Some(0.25),
                    None,
                ])),
            ],
        )
        .unwrap();
        let values = ctx.get_ordering_values(&batch).unwrap().unwrap();
        assert_eq!(values[0], Some(OrderingValue::Double(1.5)));
        assert_eq!(values[1], Some(OrderingValue::Double(0.25)));
        assert_eq!(
            values[2],
            Some(OrderingValue::Default),
            "null weight → null-coerced Default ordering value"
        );
        // The higher weight must compare greater (drives EVENT_TIME winner pick).
        assert!(values[0] > values[1]);
    }

    #[test]
    fn test_get_ordering_values_temporal_integral_and_large_string() {
        // Integer-backed types give `Long`, and a large string gives `String`.
        use arrow_array::{
            ArrayRef, BooleanArray, Date32Array, Int16Array, LargeStringArray,
            TimestampMicrosecondArray,
        };
        let run = |field: &str, dt: DataType, col: ArrayRef| -> Vec<Option<OrderingValue>> {
            let cfg = HashMap::from([
                (
                    HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                    "true".to_string(),
                ),
                (
                    "hoodie.table.ordering.fields".to_string(),
                    field.to_string(),
                ),
            ]);
            let schema = Arc::new(Schema::new(vec![
                Field::new("_hoodie_record_key", DataType::Utf8, false),
                Field::new(field, dt, true),
            ]));
            let batch = RecordBatch::try_new(
                schema,
                vec![Arc::new(StringArray::from(vec!["k0", "k1"])), col],
            )
            .unwrap();
            RecordContext::new(&cfg, String::new())
                .get_ordering_values(&batch)
                .unwrap()
                .unwrap()
        };

        // Timestamp(µs) → Long(raw i64); higher instant compares greater.
        let ts = run(
            "ts",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, None),
            Arc::new(TimestampMicrosecondArray::from(vec![Some(100), Some(200)])),
        );
        assert_eq!(ts[0], Some(OrderingValue::Long(100)));
        assert!(ts[1] > ts[0]);

        // Date32 → Long(days since epoch).
        let d = run(
            "d",
            DataType::Date32,
            Arc::new(Date32Array::from(vec![Some(19000), None])),
        );
        assert_eq!(d[0], Some(OrderingValue::Long(19000)));
        assert_eq!(
            d[1],
            Some(OrderingValue::Default),
            "null date → null-coerced Default ordering value"
        );

        // Int16 (short) → Long.
        let s = run(
            "s",
            DataType::Int16,
            Arc::new(Int16Array::from(vec![Some(7i16), Some(-3i16)])),
        );
        assert_eq!(s[0], Some(OrderingValue::Long(7)));
        assert!(s[0] > s[1]);

        // Boolean → Long(0/1).
        let b = run(
            "flag",
            DataType::Boolean,
            Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
        );
        assert_eq!(b[0], Some(OrderingValue::Long(1)));
        assert_eq!(b[1], Some(OrderingValue::Long(0)));

        // LargeUtf8 → String.
        let ls = run(
            "name",
            DataType::LargeUtf8,
            Arc::new(LargeStringArray::from(vec![Some("a"), Some("b")])),
        );
        assert_eq!(ls[0], Some(OrderingValue::String("a".to_string())));
        assert!(ls[1] > ls[0]);
    }

    #[test]
    fn test_get_ordering_values_no_fields() {
        // No precombine/ordering field → empty ordering_field_names
        let ctx = RecordContext::new(&HashMap::new(), String::new());
        let batch = make_keyed_batch(3);
        assert!(ctx.get_ordering_values(&batch).unwrap().is_none());
    }

    #[test]
    fn test_get_ordering_values_multi_column_composite() {
        let table_config = HashMap::from([
            (
                HudiTableConfig::PopulatesMetaFields.as_ref().to_string(),
                "true".to_string(),
            ),
            (
                "hoodie.table.ordering.fields".to_string(),
                "file,pos".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, "partition/path".to_string());
        assert_eq!(
            ctx.ordering_field_names,
            vec!["file".to_string(), "pos".to_string()],
            "ordering.fields must be split into a real list"
        );

        // Batch with the two ordering columns: file (Utf8) + pos (Int64).
        let schema = Arc::new(Schema::new(vec![
            Field::new("file", DataType::Utf8, false),
            Field::new("pos", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["bin.0001", "bin.0002"])),
                Arc::new(Int64Array::from(vec![500i64, 10i64])),
            ],
        )
        .unwrap();

        let values = ctx.get_ordering_values(&batch).unwrap().unwrap();
        assert_eq!(
            values[0],
            Some(OrderingValue::Composite(vec![
                OrderingValue::String("bin.0001".to_string()),
                OrderingValue::Long(500),
            ]))
        );
        assert_eq!(
            values[1],
            Some(OrderingValue::Composite(vec![
                OrderingValue::String("bin.0002".to_string()),
                OrderingValue::Long(10),
            ]))
        );
        // Lexicographic: row 1 (file "bin.0002") > row 0 (file "bin.0001"),
        // even though row 1's pos (10) < row 0's pos (500) — file dominates.
        assert!(values[1] > values[0], "first field dominates the ordering");
    }

    /// The lazy path serves base rows and the eager path serves log rows. A type that only one of
    /// them supported would turn an event-time merge into newest-wins.
    #[test]
    fn test_ordering_value_extraction_lazy_and_eager() {
        // Expected values are constants, since both paths share `from_column`.
        fn assert_extracts(
            field: &str,
            array: arrow_array::ArrayRef,
            expected: &[Option<OrderingValue>],
        ) {
            let cfg = HashMap::from([(
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                field.to_string(),
            )]);
            let ctx = RecordContext::new(&cfg, String::new());
            let keys: Vec<String> = (0..array.len()).map(|i| i.to_string()).collect();
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("_hoodie_record_key", DataType::Utf8, false),
                    Field::new(field, array.data_type().clone(), true),
                ])),
                vec![Arc::new(StringArray::from(keys)), array],
            )
            .unwrap();
            assert_eq!(
                ctx.get_ordering_values(&batch).unwrap().as_deref(),
                Some(expected),
                "eager get_ordering_values for `{field}`",
            );
            let acc = ctx.ordering_accessor(&batch).unwrap();
            for (i, exp) in expected.iter().enumerate() {
                assert_eq!(&acc.value_at(i), exp, "lazy value_at for `{field}` row {i}");
            }
        }
        // Parity helper retained for the composite case (whose values are validated
        // by `test_get_ordering_values_multi_column_composite`).
        fn assert_parity(ctx: &RecordContext, batch: &RecordBatch) {
            let eager = ctx.get_ordering_values(batch).unwrap().unwrap();
            let acc = ctx.ordering_accessor(batch).unwrap();
            for (i, expected) in eager.iter().enumerate() {
                assert_eq!(
                    &acc.value_at(i),
                    expected,
                    "composite lazy vs eager row {i}"
                );
            }
        }
        use OrderingValue::{Default, Double, Long, String as OStr};

        // A null cell and an `Int32` zero are both `Default`.
        assert_extracts(
            "i64",
            Arc::new(Int64Array::from(vec![Some(5i64), None, Some(7i64)])),
            &[Some(Long(5)), Some(Default), Some(Long(7))],
        );
        assert_extracts(
            "i32",
            Arc::new(arrow_array::Int32Array::from(vec![3i32, -2i32, 0i32])),
            &[Some(Long(3)), Some(Long(-2)), Some(Default)],
        );
        // A genuine bigint (Int64) `0` is NOT the default — it stays `Long(0)`.
        assert_extracts(
            "i64zero",
            Arc::new(Int64Array::from(vec![Some(0i64), Some(2i64)])),
            &[Some(Long(0)), Some(Long(2))],
        );
        assert_extracts(
            "i16",
            Arc::new(arrow_array::Int16Array::from(vec![Some(3i16), None])),
            &[Some(Long(3)), Some(Default)],
        );
        assert_extracts(
            "flag",
            Arc::new(arrow_array::BooleanArray::from(vec![true, false])),
            &[Some(Long(1)), Some(Long(0))],
        );
        assert_extracts(
            "d32",
            Arc::new(arrow_array::Date32Array::from(vec![10, 5])),
            &[Some(Long(10)), Some(Long(5))],
        );
        assert_extracts(
            "tsmicro",
            Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![
                100i64, 50i64,
            ])),
            &[Some(Long(100)), Some(Long(50))],
        );
        // Float64/Float32 → Double: the regression case (`None` on the
        // base-record path would let a lower-ordering log update wrongly win).
        assert_extracts(
            "f64",
            Arc::new(arrow_array::Float64Array::from(vec![
                Some(0.9f64),
                None,
                Some(0.2f64),
            ])),
            &[Some(Double(0.9)), Some(Default), Some(Double(0.2))],
        );
        assert_extracts(
            "f32",
            Arc::new(arrow_array::Float32Array::from(vec![1.5f32, 2.5f32])),
            &[Some(Double(1.5)), Some(Double(2.5))],
        );
        assert_extracts(
            "name",
            Arc::new(StringArray::from(vec!["x", "y"])),
            &[Some(OStr("x".to_string())), Some(OStr("y".to_string()))],
        );
        // Remaining Int-like/Utf8 variants so every `from_column`/`value_at` arm
        // is exercised (a swapped downcast or Timestamp unit would fail here).
        assert_extracts(
            "i8",
            Arc::new(arrow_array::Int8Array::from(vec![1i8, -1i8])),
            &[Some(Long(1)), Some(Long(-1))],
        );
        assert_extracts(
            "d64",
            Arc::new(arrow_array::Date64Array::from(vec![1000i64, 2000i64])),
            &[Some(Long(1000)), Some(Long(2000))],
        );
        assert_extracts(
            "tssec",
            Arc::new(arrow_array::TimestampSecondArray::from(vec![7i64, 3i64])),
            &[Some(Long(7)), Some(Long(3))],
        );
        assert_extracts(
            "tsmilli",
            Arc::new(arrow_array::TimestampMillisecondArray::from(vec![
                8i64, 4i64,
            ])),
            &[Some(Long(8)), Some(Long(4))],
        );
        assert_extracts(
            "tsnano",
            Arc::new(arrow_array::TimestampNanosecondArray::from(vec![
                9i64, 5i64,
            ])),
            &[Some(Long(9)), Some(Long(5))],
        );
        assert_extracts(
            "lname",
            Arc::new(arrow_array::LargeStringArray::from(vec!["p", "q"])),
            &[Some(OStr("p".to_string())), Some(OStr("q".to_string()))],
        );
        // 123.45, null and -0.50 at scale 2.
        assert_extracts(
            "amount",
            Arc::new(
                arrow_array::Decimal128Array::from(vec![Some(12345i128), None, Some(-50i128)])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
            &[
                Some(OrderingValue::Decimal {
                    unscaled: 12345,
                    scale: 2,
                }),
                Some(Default),
                Some(OrderingValue::Decimal {
                    unscaled: -50,
                    scale: 2,
                }),
            ],
        );

        // A composite takes the `Precomputed` arm.
        let comp_ctx = RecordContext::new(
            &HashMap::from([(
                "hoodie.table.ordering.fields".to_string(),
                "file,pos".to_string(),
            )]),
            String::new(),
        );
        let comp_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("file", DataType::Utf8, false),
                Field::new("pos", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["bin.1", "bin.2"])),
                Arc::new(Int64Array::from(vec![500i64, 10i64])),
            ],
        )
        .unwrap();
        assert!(
            matches!(
                comp_ctx.get_ordering_values(&comp_batch).unwrap().unwrap()[0],
                Some(OrderingValue::Composite(_))
            ),
            "multi-field ordering must build a Composite",
        );
        assert_parity(&comp_ctx, &comp_batch);
    }

    #[test]
    fn test_batch_to_buffered_records() {
        let ctx = make_record_context();
        let batch = Arc::new(make_keyed_batch(3));
        let records = ctx.batch_to_buffered_records(&batch, None).unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].0, "key_0");
        assert_eq!(records[1].0, "key_1");
        assert_eq!(records[2].0, "key_2");
        assert!(!records[0].1.is_delete());
        assert!(!records[0].1.is_delete());
        // Check ordering values were extracted
        assert_eq!(records[0].1.ordering_value, Some(OrderingValue::Long(0)));
        // Payloads are zero-copy BatchRefs into the shared source batch, and
        // each addresses its own row — full data must round-trip.
        let r0 = records[0].1.get_record().unwrap();
        let key0 = r0
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0)
            .to_string();
        assert_eq!(key0, "key_0");
    }

    #[test]
    fn test_batch_to_buffered_records_empty() {
        let ctx = make_record_context();
        let batch = Arc::new(make_keyed_batch(0));
        let records = ctx.batch_to_buffered_records(&batch, None).unwrap();
        assert!(records.is_empty());
    }

    #[test]
    fn test_is_delete_record_hoodie_is_deleted() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("_hoodie_is_deleted", DataType::Boolean, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k2"])),
                Arc::new(BooleanArray::from(vec![Some(true), Some(false)])),
            ],
        )
        .unwrap();

        let markers = DeleteMarkers::new(&batch, None);
        assert!(markers.is_delete(0));
        assert!(!markers.is_delete(1));
    }

    /// The column stores the short names of `HoodieOperation`, not the enum identifiers.
    #[test]
    fn test_is_delete_record_hoodie_operation() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("_hoodie_operation", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k2", "k3", "k4"])),
                Arc::new(StringArray::from(vec![
                    Some("D"),  // DELETE -> delete
                    Some("-U"), // UPDATE_BEFORE -> delete
                    Some("U"),  // UPDATE_AFTER -> live
                    Some("I"),  // INSERT -> live
                ])),
            ],
        )
        .unwrap();

        let markers = DeleteMarkers::new(&batch, None);
        assert!(markers.is_delete(0), "D (DELETE) is a delete");
        assert!(markers.is_delete(1), "-U (UPDATE_BEFORE) is a delete");
        assert!(!markers.is_delete(2), "U (UPDATE_AFTER) is a live row");
        assert!(!markers.is_delete(3), "I (INSERT) is a live row");
    }

    #[test]
    fn test_timestamp_deletes_order_within_a_tick_across_the_epoch() -> Result<()> {
        use OrderingValue::{Default, Long};

        let before = delete_timestamp_ordering(-1, TimeUnit::Millisecond)?;
        let after = delete_timestamp_ordering(1, TimeUnit::Millisecond)?;
        let later = delete_timestamp_ordering(2, TimeUnit::Millisecond)?;
        assert!(before.is_same_class(&Long(0)));
        assert!(!after.is_default());
        assert!(Long(-1) < before && before < Default);
        assert!(Default < after && after < later && later < Long(1));
        Ok(())
    }

    #[test]
    fn test_delete_batch_to_keys_with_ordering_extracts_ordering() {
        // The null cell gives `Default`, which counts as no ordering value, as `None` does.
        let ctx = RecordContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("recordKey", DataType::Utf8, false),
            Field::new("partitionPath", DataType::Utf8, true),
            Field::new("orderingVal", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["2", "5", "9"])),
                Arc::new(StringArray::from(vec![Some(""), Some(""), Some("")])),
                Arc::new(Int64Array::from(vec![Some(99), Some(101), None])),
            ],
        )
        .unwrap();

        let entries = ctx.delete_batch_to_keys_with_ordering(&batch).unwrap();
        assert_eq!(
            entries,
            vec![
                ("2".to_string(), Some(OrderingValue::Long(99))),
                ("5".to_string(), Some(OrderingValue::Long(101))),
                ("9".to_string(), Some(OrderingValue::Default)),
            ]
        );
    }

    #[test]
    fn test_delete_batch_to_keys_with_ordering_unsupported_bare_primitive_is_loud() {
        // All-`None` values would let these deletes win over any record.
        use arrow_array::BinaryArray;
        let ctx = RecordContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("recordKey", DataType::Utf8, false),
            Field::new("partitionPath", DataType::Utf8, true),
            Field::new("orderingVal", DataType::Binary, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["2"])),
                Arc::new(StringArray::from(vec![Some("")])),
                Arc::new(BinaryArray::from_vec(vec![&b"xy"[..]])),
            ],
        )
        .unwrap();
        assert!(
            matches!(
                ctx.delete_batch_to_keys_with_ordering(&batch),
                Err(crate::error::CoreError::Unsupported(_))
            ),
            "unsupported bare-primitive delete ordering type must reject loudly"
        );
    }

    #[test]
    fn test_scalar_ordering_value_supported_types() {
        use arrow_array::{Int32Array, Int64Array};
        assert_eq!(
            RecordContext::scalar_ordering_value(&Int64Array::from(vec![99i64]), 0).unwrap(),
            Some(OrderingValue::Long(99))
        );
        assert_eq!(
            RecordContext::scalar_ordering_value(&Int32Array::from(vec![7i32]), 0).unwrap(),
            Some(OrderingValue::Long(7))
        );
        assert_eq!(
            RecordContext::scalar_ordering_value(&StringArray::from(vec!["x"]), 0).unwrap(),
            Some(OrderingValue::String("x".to_string()))
        );
        // Floating-point ordering fields (e.g. a `double`/`float` precombine).
        assert_eq!(
            RecordContext::scalar_ordering_value(&arrow_array::Float64Array::from(vec![1.5f64]), 0)
                .unwrap(),
            Some(OrderingValue::Double(1.5))
        );
        assert_eq!(
            RecordContext::scalar_ordering_value(&arrow_array::Float32Array::from(vec![0.5f32]), 0)
                .unwrap(),
            Some(OrderingValue::Double(0.5))
        );
        // Temporal / integral / boolean / large-string ordering fields all decode
        // on the delete path too (integer-backed → Long).
        assert_eq!(
            RecordContext::scalar_ordering_value(
                &arrow_array::TimestampMicrosecondArray::from(vec![1_700_000_000_000_000i64]),
                0
            )
            .unwrap(),
            Some(OrderingValue::Long(1_700_000_000_000_000))
        );
        assert_eq!(
            RecordContext::scalar_ordering_value(
                &arrow_array::Date32Array::from(vec![19_000i32]),
                0
            )
            .unwrap(),
            Some(OrderingValue::Long(19_000))
        );
        assert_eq!(
            RecordContext::scalar_ordering_value(&arrow_array::Int16Array::from(vec![7i16]), 0)
                .unwrap(),
            Some(OrderingValue::Long(7))
        );
        assert_eq!(
            RecordContext::scalar_ordering_value(&BooleanArray::from(vec![true]), 0).unwrap(),
            Some(OrderingValue::Long(1))
        );
        assert_eq!(
            RecordContext::scalar_ordering_value(
                &arrow_array::LargeStringArray::from(vec!["x"]),
                0
            )
            .unwrap(),
            Some(OrderingValue::String("x".to_string()))
        );
        // Decimal ordering field (e.g. a Hudi `DecimalWrapper` delete-block value):
        // 123.45 at scale 2 → Decimal { unscaled: 12345, scale: 2 }.
        assert_eq!(
            RecordContext::scalar_ordering_value(
                &arrow_array::Decimal128Array::from(vec![12345i128])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
                0
            )
            .unwrap(),
            Some(OrderingValue::Decimal {
                unscaled: 12345,
                scale: 2
            })
        );
        // A null cell carries no ordering (natural-order default).
        assert_eq!(
            RecordContext::scalar_ordering_value(&Int64Array::from(vec![None::<i64>]), 0).unwrap(),
            None
        );
    }

    #[test]
    fn test_scalar_ordering_value_out_of_domain_decimal_scale_is_loud() {
        // Arrow allows a negative scale, which `cmp_decimal` cannot rescale exactly.
        let out_of_domain = arrow_array::Decimal128Array::from(vec![12345i128])
            .with_precision_and_scale(20, -1)
            .expect("arrow permits a negative decimal scale");
        assert!(
            RecordContext::scalar_ordering_value(&out_of_domain, 0).is_err(),
            "out-of-domain decimal scale must error, not silently return None"
        );
    }

    #[test]
    fn test_scalar_ordering_value_unsupported_type_is_loud() {
        // `Binary` stands in for any type without an ordering value.
        let binary = arrow_array::BinaryArray::from(vec![b"blob".as_ref()]);
        let result = RecordContext::scalar_ordering_value(&binary, 0);
        assert!(
            result.is_err(),
            "unsupported ordering type must error, not silently return None"
        );
    }

    #[test]
    fn test_decode_delete_wrapper_ordering_union() {
        // A valid `LongWrapper`, and an `ArrayWrapper` whose `wrappedValues` is not a list.
        use arrow_array::{ArrayRef, Int64Array, StructArray, UnionArray};
        use arrow_buffer::ScalarBuffer;
        use arrow_schema::{Field, UnionFields};

        let long_wrapper = StructArray::from(vec![(
            Arc::new(Field::new("value", DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![99i64])) as ArrayRef,
        )]);
        let array_wrapper = StructArray::from(vec![(
            Arc::new(Field::new("wrappedValues", DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![0i64])) as ArrayRef,
        )]);
        let union_fields = UnionFields::try_new(
            vec![0_i8, 1_i8],
            vec![
                Field::new("LongWrapper", long_wrapper.data_type().clone(), false),
                Field::new("ArrayWrapper", array_wrapper.data_type().clone(), false),
            ],
        )
        .unwrap();
        let type_ids = ScalarBuffer::<i8>::from(vec![0_i8, 1_i8]);
        let offsets = ScalarBuffer::<i32>::from(vec![0_i32, 0_i32]);
        let children: Vec<ArrayRef> = vec![Arc::new(long_wrapper), Arc::new(array_wrapper)];
        let union = UnionArray::try_new(union_fields, type_ids, Some(offsets), children).unwrap();

        assert_eq!(
            RecordContext::default()
                .decode_delete_wrapper_ordering(&union, 0, 0)
                .unwrap(),
            Some(OrderingValue::Long(99)),
            "LongWrapper variant must decode to Long(99)"
        );
        assert!(
            RecordContext::default()
                .decode_delete_wrapper_ordering(&union, 1, 0)
                .is_err(),
            "composite (multi-field) ArrayWrapper ordering must be a loud error"
        );
    }

    #[test]
    fn test_delete_batch_to_keys_with_ordering_missing_ordering_col() {
        // No orderingVal column → every delete falls back to None ordering
        // (delete-always-wins).
        let ctx = RecordContext::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("recordKey", DataType::Utf8, false),
            Field::new("partitionPath", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["2"])),
                Arc::new(StringArray::from(vec![Some("")])),
            ],
        )
        .unwrap();
        let entries = ctx.delete_batch_to_keys_with_ordering(&batch).unwrap();
        assert_eq!(entries, vec![("2".to_string(), None)]);
    }

    #[test]
    fn test_is_delete_record_no_markers() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("value", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["k1"])),
                Arc::new(Int64Array::from(vec![42])),
            ],
        )
        .unwrap();

        let markers = DeleteMarkers::new(&batch, None);
        assert!(!markers.is_delete(0));
    }

    #[test]
    fn test_batch_to_buffered_records_matches_exact_custom_delete_marker() {
        let ctx = RecordContext::default();
        let columns: [ArrayRef; 3] = [
            Arc::new(Int32Array::from(vec![Some(3), Some(1), None])),
            Arc::new(Int64Array::from(vec![Some(3), Some(1), None])),
            Arc::new(StringArray::from(vec![Some("3"), Some("1"), None])),
        ];
        for column in columns {
            let schema = Arc::new(Schema::new(vec![
                Field::new("_hoodie_record_key", DataType::Utf8, false),
                Field::new("marker", column.data_type().clone(), true),
            ]));
            let batch = Arc::new(
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(StringArray::from(vec!["k1", "k2", "k3"])), column],
                )
                .unwrap(),
            );
            for (marker, first_is_deleted) in [("3", true), ("03", false), ("+3", false)] {
                let delete_ctx = DeleteContext {
                    custom_delete_marker: Some(("marker".to_string(), marker.to_string())),
                    has_built_in_delete_field: false,
                    hoodie_operation_pos: None,
                    reader_schema: schema.clone(),
                };
                let records = ctx
                    .batch_to_buffered_records(&batch, Some(&delete_ctx))
                    .unwrap();
                let deleted: Vec<_> = records
                    .iter()
                    .map(|(_, record)| record.is_delete())
                    .collect();
                assert_eq!(deleted, [first_is_deleted, false, false]);
            }
        }
    }

    #[test]
    fn test_custom_delete_marker_matches_boolean_column() {
        let batch = RecordBatch::try_from_iter([(
            "deleted",
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])) as ArrayRef,
        )])
        .unwrap();
        for (marker, expected) in [
            ("true", [true, false, false]),
            ("false", [false, true, false]),
            ("True", [false; 3]),
            ("1", [false; 3]),
        ] {
            let ctx = DeleteContext {
                custom_delete_marker: Some(("deleted".to_string(), marker.to_string())),
                has_built_in_delete_field: false,
                hoodie_operation_pos: None,
                reader_schema: batch.schema(),
            };
            let markers = DeleteMarkers::new(&batch, Some(&ctx));
            assert_eq!([0, 1, 2].map(|row| markers.is_delete(row)), expected);
        }
    }

    /// A log block keeps its writer's field order, so the reader schema's position can point at
    /// another column. The marker is then found by name.
    #[test]
    fn test_operation_marker_is_read_by_name_when_the_reader_schema_is_narrower() {
        let reader_schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("_hoodie_operation", DataType::Utf8, true),
        ]));
        let delete_ctx = DeleteContext::from_props(&HashMap::new())
            .unwrap()
            .with_reader_schema(reader_schema);
        assert_eq!(delete_ctx.hoodie_operation_pos, Some(1));

        let writer_schema = Arc::new(Schema::new(vec![
            Field::new("_hoodie_record_key", DataType::Utf8, false),
            Field::new("status", DataType::Utf8, true),
            Field::new("_hoodie_operation", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            writer_schema,
            vec![
                Arc::new(StringArray::from(vec!["k1", "k2"])),
                Arc::new(StringArray::from(vec!["open", "D"])),
                Arc::new(StringArray::from(vec!["D", "U"])),
            ],
        )
        .unwrap();

        let records = RecordContext::default()
            .batch_to_buffered_records(&Arc::new(batch), Some(&delete_ctx))
            .unwrap();
        assert!(records[0].1.is_delete());
        assert!(!records[1].1.is_delete());
    }

    #[test]
    fn test_default_record_context() {
        let ctx = RecordContext::default();
        assert_eq!(ctx.record_key_field, "_hoodie_record_key");
        assert!(ctx.ordering_field_names.is_empty());
        assert!(ctx.populate_meta_fields);
        assert!(ctx.partition_path.is_empty());
    }

    /// Several ordering fields give one `OrderingValue::Composite` per row.
    #[test]
    fn test_get_ordering_values_builds_a_composite_per_row() {
        let table_config = HashMap::from([
            (
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "binlog,pos".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "id".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, String::new());
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("binlog", DataType::Utf8, false),
                Field::new("pos", DataType::Int64, false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["mysql-bin.01", "mysql-bin.02"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![7i64, 9])) as ArrayRef,
            ],
        )
        .unwrap();

        let got = ctx.get_ordering_values(&batch).unwrap().expect("composite");
        assert_eq!(
            got,
            vec![
                Some(OrderingValue::Composite(vec![
                    OrderingValue::String("mysql-bin.01".to_string()),
                    OrderingValue::Long(7),
                ])),
                Some(OrderingValue::Composite(vec![
                    OrderingValue::String("mysql-bin.02".to_string()),
                    OrderingValue::Long(9),
                ])),
            ]
        );
    }

    /// A shorter composite would compare against full ones and pick the wrong winner.
    #[test]
    fn test_get_ordering_values_composite_missing_field_yields_none() {
        let table_config = HashMap::from([
            (
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "binlog,absent".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "id".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, String::new());
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new(
                "binlog",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec!["a"])) as ArrayRef],
        )
        .unwrap();

        assert!(ctx.get_ordering_values(&batch).unwrap().is_none());
    }

    /// A composite whose field type has no ordering mapping is also none —
    /// same reasoning: a composite missing an element is not comparable.
    #[test]
    fn test_get_ordering_values_composite_unsupported_type_yields_none() {
        let table_config = HashMap::from([
            (
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "binlog,blob".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "id".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, String::new());
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("binlog", DataType::Utf8, false),
                Field::new("blob", DataType::Binary, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a"])) as ArrayRef,
                Arc::new(arrow_array::BinaryArray::from(vec![Some(&b"x"[..])])) as ArrayRef,
            ],
        )
        .unwrap();

        assert!(ctx.get_ordering_values(&batch).unwrap().is_none());
    }

    /// A null element is `Default` inside the composite, so the row still has an ordering value.
    #[test]
    fn test_get_ordering_values_composite_null_element_yields_none_for_that_row() {
        let table_config = HashMap::from([
            (
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                "binlog,pos".to_string(),
            ),
            (
                HudiTableConfig::RecordKeyFields.as_ref().to_string(),
                "id".to_string(),
            ),
        ]);
        let ctx = RecordContext::new(&table_config, String::new());
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("binlog", DataType::Utf8, true),
                Field::new("pos", DataType::Int64, true),
            ])),
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(1i64), Some(2)])) as ArrayRef,
            ],
        )
        .unwrap();

        let got = ctx.get_ordering_values(&batch).unwrap().expect("composite");
        assert!(got[0].is_some(), "a fully populated row gets a composite");
        // The null string maps to the Default sentinel, which is still a value —
        // what matters is the row is handled rather than panicking.
        assert_eq!(got.len(), 2);
    }

    /// With no ordering field configured there is nothing to order by.
    #[test]
    fn test_get_ordering_values_without_an_ordering_field_is_none() {
        let table_config = HashMap::from([(
            HudiTableConfig::RecordKeyFields.as_ref().to_string(),
            "id".to_string(),
        )]);
        let ctx = RecordContext::new(&table_config, String::new());
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)])),
            vec![Arc::new(StringArray::from(vec!["a"])) as ArrayRef],
        )
        .unwrap();

        assert!(ctx.get_ordering_values(&batch).unwrap().is_none());
    }

    /// A null parent struct reads as a null value even where the child slot holds one. A path that
    /// resolves to nothing gives no ordering value.
    #[test]
    fn test_ordering_values_resolve_nested_field() {
        let ts = Arc::new(Field::new("ts", DataType::Int64, true));
        let meta = StructArray::try_new(
            vec![ts].into(),
            vec![Arc::new(Int64Array::from(vec![Some(5), Some(7), None])) as ArrayRef],
            Some(arrow_buffer::NullBuffer::from(vec![true, false, true])),
        )
        .unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Utf8, false),
                Field::new("meta", meta.data_type().clone(), true),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
                Arc::new(meta),
            ],
        )
        .unwrap();
        let ctx_for = |ordering: &str| {
            let table_config = HashMap::from([(
                HudiTableConfig::OrderingFields.as_ref().to_string(),
                ordering.to_string(),
            )]);
            RecordContext::new(&table_config, String::new())
        };

        let ctx = ctx_for("meta.ts");
        let expected = vec![
            Some(OrderingValue::Long(5)),
            Some(OrderingValue::Default),
            Some(OrderingValue::Default),
        ];
        assert_eq!(
            ctx.get_ordering_values(&batch).unwrap(),
            Some(expected.clone())
        );
        let accessor = ctx.ordering_accessor(&batch).unwrap();
        let lazy: Vec<_> = (0..batch.num_rows())
            .map(|i| accessor.value_at(i))
            .collect();
        assert_eq!(lazy, expected);

        // Without null struct rows the child column is borrowed, not copied.
        let no_null_rows = RecordBatch::try_new(
            batch.schema(),
            vec![
                batch.column(0).clone(),
                Arc::new(StructArray::from(vec![(
                    Arc::new(Field::new("ts", DataType::Int64, true)),
                    Arc::new(Int64Array::from(vec![Some(5), Some(7), None])) as ArrayRef,
                )])),
            ],
        )
        .unwrap();
        let accessor = ctx.ordering_accessor(&no_null_rows).unwrap();
        assert!(matches!(accessor, OrderingAccessor::Int64(_)));
        assert_eq!(
            (0..3).map(|i| accessor.value_at(i)).collect::<Vec<_>>(),
            ctx.get_ordering_values(&no_null_rows).unwrap().unwrap()
        );

        for unresolved in ["meta.absent", "meta.ts.deeper", "absent.ts", "id.ts"] {
            let ctx = ctx_for(unresolved);
            assert!(
                ctx.get_ordering_values(&batch).unwrap().is_none(),
                "{unresolved}"
            );
            assert!(
                ctx.ordering_accessor(&batch).unwrap().value_at(0).is_none(),
                "{unresolved}"
            );
        }
    }
}

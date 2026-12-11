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

use std::collections::HashMap;

use apache_avro::types::Value;
use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};

use super::{DELETE_FIELD, write_error};
use crate::Result;
use crate::file_group::reader_v2::record_context::RecordContext;
use crate::metadata::meta_field::MetaField;
use crate::schema::delete::avro_schema_for_delete_record_list;
use crate::util::arrow::nested_column;
use crate::write::frame_delete_log_block;
use crate::write::rewrite::rows::{delete_marker_rows, string_column};

/// Select winners in input order. Java takes the newer row on a tie, or
/// whenever either version is a delete with natural (commit-time) ordering.
pub(in crate::write::rewrite) fn winning_rows(
    batch: &RecordBatch,
    fields: &[String],
) -> Result<Vec<u32>> {
    u32::try_from(batch.num_rows())
        .map_err(|_| write_error("too many rows for one file-group merge"))?;
    let keys = string_column(batch, MetaField::RecordKey.as_ref())?;
    let markers = delete_marker_rows(batch);
    let ctx = RecordContext {
        ordering_field_names: fields.to_vec(),
        ..Default::default()
    };
    let orderings = ctx.get_ordering_values(batch)?;
    if !fields.is_empty() && orderings.is_none() {
        return Err(write_error(format!(
            "invalid event-time ordering columns: {fields:?}"
        )));
    }
    let mut winners = HashMap::with_capacity(batch.num_rows());
    for (row, key) in keys.iter().flatten().enumerate() {
        let winner = winners.entry(key).or_insert(row);
        if let Some(orderings) = &orderings
            && let (Some(new), Some(old)) = (&orderings[row], &orderings[*winner])
        {
            let natural_delete =
                (markers[row] && new.is_default()) || (markers[*winner] && old.is_default());
            if !natural_delete && new.is_same_class(old) && new < old {
                continue;
            }
        }
        *winner = row;
    }
    let mut rows: Vec<u32> = winners.into_values().map(|row| row as u32).collect();
    rows.sort_unstable();
    Ok(rows)
}

pub(super) fn delete_block(
    batch: &RecordBatch,
    rows: &[u32],
    instant: &str,
    partition: &str,
    fields: &[String],
) -> Result<Vec<u8>> {
    let keys = string_column(batch, MetaField::RecordKey.as_ref())?;
    let columns = fields
        .iter()
        .map(|field| {
            nested_column(batch, field)?
                .ok_or_else(|| write_error(format!("missing delete ordering field '{field}'")))
        })
        .collect::<Result<Vec<_>>>()?;
    let records = rows
        .iter()
        .map(|&row| {
            let row = row as usize;
            let ordering = match columns.as_slice() {
                [] => default_order(),
                [column] => wrap_order(column, row)?,
                columns => {
                    let values = columns
                        .iter()
                        .map(|column| wrap_order(column, row))
                        .collect::<Result<_>>()?;
                    wrap(
                        12,
                        "wrappedValues",
                        Value::Union(1, Box::new(Value::Array(values))),
                    )
                }
            };
            Ok(Value::Record(vec![
                (
                    "recordKey".into(),
                    Value::Union(1, Box::new(Value::String(keys.value(row).into()))),
                ),
                (
                    "partitionPath".into(),
                    Value::Union(1, Box::new(Value::String(partition.into()))),
                ),
                ("orderingVal".into(), ordering),
            ]))
        })
        .collect::<Result<_>>()?;
    let payload = apache_avro::to_avro_datum(
        avro_schema_for_delete_record_list()?,
        Value::Record(vec![("deleteRecordList".into(), Value::Array(records))]),
    )?;
    frame_delete_log_block(instant, payload)
}

fn default_order() -> Value {
    wrap(2, "value", Value::Int(0))
}

fn wrap(branch: u32, name: &str, value: Value) -> Value {
    Value::Union(branch, Box::new(Value::Record(vec![(name.into(), value)])))
}

fn wrap_order(column: &ArrayRef, row: usize) -> Result<Value> {
    if column.is_null(row) {
        return Ok(default_order());
    }
    // Indices are Hudi's Avro wrapper-union positions. The primitive type
    // matters to Java (a Long zero is distinct from the default Integer zero).
    let (branch, value) = match column.data_type() {
        DataType::Boolean => (1, Value::Boolean(column.as_boolean().value(row))),
        DataType::Int8 => (
            2,
            Value::Int(column.as_primitive::<Int8Type>().value(row).into()),
        ),
        DataType::Int16 => (
            2,
            Value::Int(column.as_primitive::<Int16Type>().value(row).into()),
        ),
        DataType::Int32 => (2, Value::Int(column.as_primitive::<Int32Type>().value(row))),
        DataType::Int64 => (
            3,
            Value::Long(column.as_primitive::<Int64Type>().value(row)),
        ),
        DataType::Float32 => (
            4,
            Value::Float(column.as_primitive::<Float32Type>().value(row)),
        ),
        DataType::Float64 => (
            5,
            Value::Double(column.as_primitive::<Float64Type>().value(row)),
        ),
        DataType::Utf8 => (
            7,
            Value::String(column.as_string::<i32>().value(row).into()),
        ),
        DataType::LargeUtf8 => (
            7,
            Value::String(column.as_string::<i64>().value(row).into()),
        ),
        DataType::Date32 => (
            8,
            Value::Int(column.as_primitive::<Date32Type>().value(row)),
        ),
        DataType::Decimal128(_, scale) => {
            let value = column.as_primitive::<Decimal128Type>().value(row);
            let decimal = scale_decimal_for_avro(value, *scale)?;
            (
                9,
                Value::Decimal(apache_avro::Decimal::from(decimal.to_be_bytes())),
            )
        }
        DataType::Time64(TimeUnit::Microsecond) => (
            10,
            Value::TimeMicros(column.as_primitive::<Time64MicrosecondType>().value(row)),
        ),
        DataType::Timestamp(unit, timezone) => {
            let micros = if unit == &TimeUnit::Microsecond {
                column.as_primitive::<TimestampMicrosecondType>().value(row)
            } else {
                let cast = arrow_cast::cast(
                    column,
                    &DataType::Timestamp(TimeUnit::Microsecond, timezone.clone()),
                )?;
                let time = cast.as_primitive::<TimestampMicrosecondType>();
                if time.is_null(row) {
                    return Err(write_error(
                        "delete timestamp ordering overflows microseconds",
                    ));
                }
                time.value(row)
            };
            (11, Value::Long(micros))
        }
        ty => {
            return Err(write_error(format!(
                "unsupported delete ordering type {ty} for {DELETE_FIELD}"
            )));
        }
    };
    Ok(wrap(branch, "value", value))
}

/// Hudi's DecimalWrapper uses precision 30, scale 15.
fn scale_decimal_for_avro(value: i128, scale: i8) -> Result<i128> {
    let shift = 15 - i32::from(scale);
    let factor = 10_i128.checked_pow(shift.unsigned_abs());
    let scaled = if shift >= 0 {
        factor.and_then(|factor| value.checked_mul(factor))
    } else {
        factor
            .filter(|factor| value % factor == 0)
            .map(|factor| value / factor)
    };
    scaled
        .filter(|value| value.unsigned_abs() < 10_u128.pow(30))
        .ok_or_else(|| {
            write_error("delete decimal ordering cannot be represented by Hudi DecimalWrapper")
        })
}

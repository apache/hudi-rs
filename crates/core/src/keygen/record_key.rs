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
//! Record key encoding shared by the writer, the index and the virtual-key
//! reader, so a key derived at read time equals the one a Java writer stored.

use std::fmt::Write;

use arrow::array::{
    Array, BooleanArray, Int8Array, Int16Array, Int32Array, Int64Array, LargeStringArray,
    StringArray, StringBuilder, StringViewArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::DataType;
use arrow::record_batch::RecordBatch;

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig::RecordKeyFields;
use crate::error::CoreError;
use crate::keygen::{KeyGeneratorKind, encodes_single_key_field_name, key_generator_kind};
use crate::write::ensure_complex_keygen_validated;

/// Java `KeyGenerator.NULL_RECORDKEY_PLACEHOLDER`.
pub(crate) const NULL_RECORDKEY_PLACEHOLDER: &str = "__null__";
/// Java `KeyGenerator.EMPTY_RECORDKEY_PLACEHOLDER`.
pub(crate) const EMPTY_RECORDKEY_PLACEHOLDER: &str = "__empty__";
/// Java `KeyGenerator.DEFAULT_COLUMN_VALUE_SEPARATOR`.
const COLUMN_VALUE_SEPARATOR: char = ':';
/// Java `KeyGenerator.DEFAULT_RECORD_KEY_PARTS_SEPARATOR`.
const RECORD_KEY_PARTS_SEPARATOR: char = ',';

/// Render a string, boolean or integer record key field column as the Java
/// key generators do: `toString` of the value. Nulls stay null.
///
/// Every other type is [`CoreError::Unsupported`]: Java writers store it in
/// more than one form that the table does not record, and an encoding that
/// does not match the table's would duplicate rows. Spark renders a date as
/// its ISO `LocalDate` and Flink as the epoch day; decimals differ between
/// `toString` and `toPlainString`; timestamps are stored as a raw epoch count,
/// a JVM-zone `java.sql.Timestamp` or epoch millis; and float keys depend on
/// the JDK's `Double.toString` digits.
pub(crate) fn render_key_field(column: &dyn Array, field: &str) -> Result<StringArray> {
    render_key_field_within(column, field, MAX_KEY_BYTES)
}

/// [`render_key_field`], failing instead of overflowing the offsets past `max_bytes`.
fn render_key_field_within(
    column: &dyn Array,
    field: &str,
    max_bytes: usize,
) -> Result<StringArray> {
    // Each value is written into the rendered array's own buffer.
    macro_rules! render {
        ($array:ty) => {{
            let values = downcast::<$array>(column, field)?;
            let mut rendered = StringBuilder::with_capacity(values.len(), values.len() * 8);
            for value in values.iter() {
                match value {
                    Some(value) => {
                        write!(rendered, "{value}").map_err(|e| {
                            CoreError::Write(format!(
                                "record key field '{field}' could not be rendered: {e}"
                            ))
                        })?;
                        if rendered.values_slice().len() > max_bytes {
                            return Err(keys_exceed_limit());
                        }
                        rendered.append_value("");
                    }
                    None => rendered.append_null(),
                }
            }
            rendered.finish()
        }};
    }
    Ok(match column.data_type() {
        DataType::Utf8 => downcast::<StringArray>(column, field)?.clone(),
        DataType::LargeUtf8 => render!(LargeStringArray),
        DataType::Utf8View => render!(StringViewArray),
        DataType::Boolean => render!(BooleanArray),
        DataType::Int8 => render!(Int8Array),
        DataType::Int16 => render!(Int16Array),
        DataType::Int32 => render!(Int32Array),
        DataType::Int64 => render!(Int64Array),
        DataType::UInt8 => render!(UInt8Array),
        DataType::UInt16 => render!(UInt16Array),
        DataType::UInt32 => render!(UInt32Array),
        DataType::UInt64 => render!(UInt64Array),
        other => {
            return Err(CoreError::Unsupported(format!(
                "record key field '{field}' has type {other}, whose Java key rendering is not \
                 reproduced; supported record key types are strings, booleans, and integers"
            )));
        }
    })
}

/// Java `KeyGenerator.constructRecordKey`: `field:value` parts in field order,
/// joined by `,`, with null and empty values replaced by their placeholders.
/// Values containing `,` or `:` are not escaped, as in Java.
///
/// Returns Java's `HoodieKeyException` message as the error when every part is
/// null or empty, so callers can raise it in their own error variant.
pub(crate) fn construct_record_key(
    fields: &[String],
    values: &[StringArray],
    row: usize,
) -> std::result::Result<String, String> {
    let len: usize = fields
        .iter()
        .zip(values)
        .map(|(field, column)| {
            let value = column.value_length(row) as usize;
            field.len() + 2 + value.max(EMPTY_RECORDKEY_PLACEHOLDER.len())
        })
        .sum();
    let mut key = String::with_capacity(len);
    if write_record_key(&mut key, fields, values, row) {
        return Err(entirely_null_or_empty_message(&key, fields));
    }
    Ok(key)
}

/// Appends the [`construct_record_key`] key of `row` to `key` and returns
/// whether every part was null or empty, which Java rejects.
fn write_record_key(
    key: &mut String,
    fields: &[String],
    values: &[StringArray],
    row: usize,
) -> bool {
    let mut entirely_null_or_empty = true;
    for (i, (field, column)) in fields.iter().zip(values).enumerate() {
        if i > 0 {
            key.push(RECORD_KEY_PARTS_SEPARATOR);
        }
        key.push_str(field);
        key.push(COLUMN_VALUE_SEPARATOR);
        if column.is_null(row) {
            key.push_str(NULL_RECORDKEY_PLACEHOLDER);
        } else if column.value(row).is_empty() {
            key.push_str(EMPTY_RECORDKEY_PLACEHOLDER);
        } else {
            key.push_str(column.value(row));
            entirely_null_or_empty = false;
        }
    }
    entirely_null_or_empty
}

fn entirely_null_or_empty_message(key: &str, fields: &[String]) -> String {
    format!(
        "recordKey values: \"{key}\" for fields: [{}] cannot be entirely null or empty.",
        fields.join(", ")
    )
}

/// Java `KeyGenUtils.getRecordKeyFields`: the configured record key fields,
/// trimmed, with empty entries dropped. Empty means auto-generated keys.
pub(crate) fn configured_record_key_fields(hudi_configs: &HudiConfigs) -> Result<Vec<String>> {
    let fields: Vec<String> = hudi_configs
        .try_get(RecordKeyFields)?
        .map(Into::into)
        .unwrap_or_default();
    Ok(fields
        .iter()
        .map(|f| f.trim())
        .filter(|f| !f.is_empty())
        .map(str::to_string)
        .collect())
}

/// Builds the `_hoodie_record_key` column of `batch` from the table's record
/// key fields, as its key generator encodes them, for the write handles'
/// `write`. Pass the table's configs (`table.hudi_configs`), or the options
/// given to `WriteHandleBuilder::with_resolved_options`.
///
/// Keys are `field:value` parts joined by `,`, with `__null__` and `__empty__`
/// placeholders. A single field is the bare value when the key generator does
/// not encode the field name: the simple and non-partitioned key generators,
/// and the complex one below table version 9 with
/// `hoodie.write.complex.keygen.new.encoding=true`.
///
/// # Errors
///
/// [`CoreError::Unsupported`] for a table with auto-generated keys, an
/// unsupported key generator, the simple key generator with several fields,
/// a key field type whose rendering is not reproduced, or a table below
/// version 9 declaring the complex key generator with one field while
/// `hoodie.write.complex.keygen.validation.enable` is on. [`CoreError::Schema`]
/// for a missing key field. [`CoreError::Write`] for a null or empty bare key,
/// a key whose every part is null or empty, or keys over 2 GiB in one batch.
///
/// # Example
///
/// ```
/// use std::sync::Arc;
///
/// use arrow::array::{Array, ArrayRef, Int32Array, StringArray};
/// use arrow::record_batch::RecordBatch;
/// use hudi_core::config::HudiConfigs;
/// use hudi_core::keygen::record_key_column;
///
/// let configs = HudiConfigs::new([("hoodie.table.recordkey.fields", "id,region")]);
/// let batch = RecordBatch::try_from_iter([
///     ("id", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
///     ("region", Arc::new(StringArray::from(vec![Some("us"), None])) as ArrayRef),
/// ])?;
/// let keys = record_key_column(&configs, &batch)?;
/// assert_eq!(keys.value(0), "id:1,region:us");
/// assert_eq!(keys.value(1), "id:2,region:__null__");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn record_key_column(hudi_configs: &HudiConfigs, batch: &RecordBatch) -> Result<StringArray> {
    ensure_complex_keygen_validated(hudi_configs)?;
    configured_record_key_column(hudi_configs, batch)
}

/// Record keys from the configured fields, as owned strings (Java
/// `KeyGenerator.getRecordKey`). Write callers run the guards in `Table::validate_for_write`.
pub(crate) fn record_keys_for_batch(
    hudi_configs: &HudiConfigs,
    batch: &RecordBatch,
) -> Result<Vec<String>> {
    Ok(into_strings(&configured_record_key_column(
        hudi_configs,
        batch,
    )?))
}

/// [`record_keys_for_batch`] as a string column.
pub(crate) fn configured_record_key_column(
    hudi_configs: &HudiConfigs,
    batch: &RecordBatch,
) -> Result<StringArray> {
    let record_key_fields = configured_record_key_fields(hudi_configs)?;
    if record_key_fields.is_empty() {
        return Err(CoreError::Unsupported(
            "auto-generated record keys cannot be derived from row values".to_string(),
        ));
    }
    encode_record_key_column(hudi_configs, &record_key_fields, batch)
}

/// [`encode_record_key_column`] as owned strings.
pub(crate) fn encode_record_keys(
    hudi_configs: &HudiConfigs,
    fields: &[String],
    batch: &RecordBatch,
) -> Result<Vec<String>> {
    Ok(into_strings(&encode_record_key_column(
        hudi_configs,
        fields,
        batch,
    )?))
}

fn into_strings(keys: &StringArray) -> Vec<String> {
    (0..keys.len())
        .map(|row| keys.value(row).to_string())
        .collect()
}

/// Several fields, or one field under the complex key generator, encode as
/// `field:value` parts (Java `KeyGenUtils.getRecordKey(record, fields, ..)`);
/// one field otherwise is the bare value, which may not be null or empty.
pub(crate) fn encode_record_key_column(
    hudi_configs: &HudiConfigs,
    fields: &[String],
    batch: &RecordBatch,
) -> Result<StringArray> {
    if fields.len() > 1 && key_generator_kind(hudi_configs)? == KeyGeneratorKind::Simple {
        return Err(CoreError::Unsupported(format!(
            "the simple key generator expects a single record key field; got '{}'",
            fields.join(",")
        )));
    }
    let mut values = Vec::with_capacity(fields.len());
    for field in fields {
        let column = batch.column_by_name(field).ok_or_else(|| {
            CoreError::Schema(format!(
                "record key field '{field}' is missing from write batch"
            ))
        })?;
        values.push(render_key_field(column.as_ref(), field)?);
    }
    if let ([field], [column]) = (fields, values.as_slice())
        && !encodes_single_key_field_name(hudi_configs)?
    {
        // The rendered column is already the key column once every value is valid.
        if (0..column.len()).any(|row| column.is_null(row) || column.value(row).is_empty()) {
            return Err(CoreError::Write(format!(
                "record key field '{field}' must be non-null and non-empty"
            )));
        }
        return Ok(column.clone());
    }
    build_composite_keys(fields, &values, batch.num_rows(), MAX_KEY_BYTES)
}

/// i32 offsets bound a `StringArray`'s value bytes.
const MAX_KEY_BYTES: usize = i32::MAX as usize;

/// Encodes every row through one reused key buffer into one builder, failing
/// instead of overflowing the offsets past `max_bytes`.
fn build_composite_keys(
    fields: &[String],
    values: &[StringArray],
    rows: usize,
    max_bytes: usize,
) -> Result<StringArray> {
    let bytes: usize = fields
        .iter()
        .zip(values)
        .map(|(field, column)| {
            let offsets = column.value_offsets();
            let value_bytes = offsets
                .first()
                .zip(offsets.last())
                .map_or(0, |(first, last)| (last - first) as usize);
            value_bytes
                + column.null_count() * NULL_RECORDKEY_PLACEHOLDER.len()
                + rows * (field.len() + 2)
        })
        .sum();
    let mut keys = StringBuilder::with_capacity(rows, bytes.min(max_bytes));
    let mut key = String::new();
    for row in 0..rows {
        key.clear();
        if write_record_key(&mut key, fields, values, row) {
            return Err(CoreError::Write(entirely_null_or_empty_message(
                &key, fields,
            )));
        }
        if keys.values_slice().len() + key.len() > max_bytes {
            return Err(keys_exceed_limit());
        }
        keys.append_value(&key);
    }
    Ok(keys.finish())
}

fn keys_exceed_limit() -> CoreError {
    CoreError::Write("record keys of one batch exceed 2 GiB; split the batch".to_string())
}

fn downcast<'a, A: 'static>(column: &'a dyn Array, field: &str) -> Result<&'a A> {
    column.as_any().downcast_ref::<A>().ok_or_else(|| {
        CoreError::Schema(format!(
            "record key field '{field}' does not match its declared type {}",
            column.data_type()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        ArrayRef, BinaryArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
        TimestampMicrosecondArray, TimestampMillisecondArray,
    };
    use std::sync::Arc;

    fn rendered(column: ArrayRef) -> Vec<Option<String>> {
        render_key_field(column.as_ref(), "k")
            .unwrap()
            .iter()
            .map(|v| v.map(str::to_string))
            .collect()
    }

    fn some(values: &[&str]) -> Vec<Option<String>> {
        values.iter().map(|v| Some(v.to_string())).collect()
    }

    #[test]
    fn test_render_key_field_scalar_types() {
        assert_eq!(
            rendered(Arc::new(LargeStringArray::from(vec![Some("x"), None]))),
            vec![Some("x".to_string()), None]
        );
        assert_eq!(
            rendered(Arc::new(StringViewArray::from(vec!["view"]))),
            some(&["view"])
        );
        assert_eq!(
            rendered(Arc::new(BooleanArray::from(vec![true, false]))),
            some(&["true", "false"])
        );
        assert_eq!(
            rendered(Arc::new(Int64Array::from(vec![i64::MIN]))),
            some(&["-9223372036854775808"])
        );
        assert_eq!(
            rendered(Arc::new(UInt64Array::from(vec![u64::MAX]))),
            some(&["18446744073709551615"])
        );
    }

    #[test]
    fn test_render_key_field_rejects_unrendered_types() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Float32Array::from(vec![1.0f32])),
            Arc::new(Float64Array::from(vec![1.0])),
            Arc::new(TimestampMicrosecondArray::from(vec![1])),
            Arc::new(TimestampMillisecondArray::from(vec![1]).with_timezone("UTC")),
            Arc::new(BinaryArray::from_vec(vec![b"x"])),
            Arc::new(Date32Array::from(vec![0])),
            Arc::new(
                Decimal128Array::from(vec![1])
                    .with_precision_and_scale(10, 2)
                    .unwrap(),
            ),
        ];
        for column in columns {
            let err = render_key_field(column.as_ref(), "k").unwrap_err();
            assert!(matches!(err, CoreError::Unsupported(_)), "{err:?}");
            let message = err.to_string();
            assert!(
                message.contains(&format!(
                    "record key field 'k' has type {}",
                    column.data_type()
                )),
                "{message}"
            );
        }
    }

    /// String, view and boolean parts render into their own buffers, past the
    /// capacity first reserved for them, and join into composite keys.
    #[test]
    fn test_composite_key_from_rendered_string_view_and_boolean_parts() {
        let long = "k".repeat(40);
        let fields = ["large", "view", "flag"].map(str::to_string);
        let columns: [ArrayRef; 3] = [
            Arc::new(LargeStringArray::from(vec![
                Some(long.as_str()),
                None,
                Some(""),
                Some("x"),
            ])),
            Arc::new(StringViewArray::from(vec![
                Some("a view value longer than twelve bytes"),
                Some(""),
                None,
                Some("y"),
            ])),
            Arc::new(BooleanArray::from(vec![
                Some(true),
                Some(false),
                Some(true),
                None,
            ])),
        ];
        let values: Vec<StringArray> = fields
            .iter()
            .zip(&columns)
            .map(|(field, column)| render_key_field(column.as_ref(), field).unwrap())
            .collect();
        let keys: Vec<String> = (0..4)
            .map(|row| construct_record_key(&fields, &values, row).unwrap())
            .collect();
        assert_eq!(
            keys,
            [
                format!("large:{long},view:a view value longer than twelve bytes,flag:true"),
                "large:__null__,view:__empty__,flag:false".to_string(),
                "large:__empty__,view:__null__,flag:true".to_string(),
                "large:x,view:y,flag:__null__".to_string(),
            ]
        );
    }

    #[test]
    fn test_construct_record_key() {
        let fields = vec!["a".to_string(), "b".to_string()];
        let values = vec![
            StringArray::from(vec![Some("1"), None, Some("")]),
            StringArray::from(vec![Some("x,y:z"), Some("2"), None]),
        ];
        assert_eq!(
            construct_record_key(&fields, &values, 0).unwrap(),
            "a:1,b:x,y:z"
        );
        assert_eq!(
            construct_record_key(&fields, &values, 1).unwrap(),
            "a:__null__,b:2"
        );
        assert_eq!(
            construct_record_key(&fields, &values, 2).unwrap_err(),
            "recordKey values: \"a:__empty__,b:__null__\" for fields: [a, b] cannot be \
             entirely null or empty."
        );
    }

    fn key_configs(pairs: &[(&str, &str)]) -> HudiConfigs {
        HudiConfigs::new(pairs.iter().map(|(k, v)| (*k, v.to_string())))
    }

    fn batch_of(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(columns).unwrap()
    }

    /// An oracle independent of the key writer: one `format!` per part, joined.
    fn per_row_record_keys(hudi_configs: &HudiConfigs, batch: &RecordBatch) -> Vec<String> {
        let fields = configured_record_key_fields(hudi_configs).unwrap();
        let values: Vec<StringArray> = fields
            .iter()
            .map(|f| render_key_field(batch.column_by_name(f).unwrap().as_ref(), f).unwrap())
            .collect();
        if fields.len() == 1 && !encodes_single_key_field_name(hudi_configs).unwrap() {
            return (0..batch.num_rows())
                .map(|row| values[0].value(row).to_string())
                .collect();
        }
        (0..batch.num_rows())
            .map(|row| {
                let parts: Vec<String> = fields
                    .iter()
                    .zip(&values)
                    .map(
                        |(field, column)| match column.is_valid(row).then(|| column.value(row)) {
                            None => format!("{field}:__null__"),
                            Some("") => format!("{field}:__empty__"),
                            Some(value) => format!("{field}:{value}"),
                        },
                    )
                    .collect();
                parts.join(",")
            })
            .collect()
    }

    /// Asserts the column against `expected`, the owned-string path and the oracle.
    fn assert_record_key_column(
        hudi_configs: &HudiConfigs,
        batch: &RecordBatch,
        expected: &[&str],
    ) {
        let column = record_key_column(hudi_configs, batch).unwrap();
        assert_eq!(column.null_count(), 0);
        let keys: Vec<&str> = (0..column.len()).map(|row| column.value(row)).collect();
        assert_eq!(keys, expected);
        assert_eq!(
            record_keys_for_batch(hudi_configs, batch).unwrap(),
            expected
        );
        assert_eq!(per_row_record_keys(hudi_configs, batch), expected);
    }

    fn assert_same_error(hudi_configs: &HudiConfigs, batch: &RecordBatch) -> CoreError {
        let column_err = record_key_column(hudi_configs, batch).unwrap_err();
        let keys_err = record_keys_for_batch(hudi_configs, batch).unwrap_err();
        assert_eq!(column_err.to_string(), keys_err.to_string());
        column_err
    }

    fn complex_batch() -> RecordBatch {
        batch_of(vec![
            (
                "id",
                Arc::new(Int64Array::from(vec![Some(1), None, Some(-3), Some(4)])),
            ),
            (
                "region",
                Arc::new(StringArray::from(vec![
                    Some("us"),
                    Some(""),
                    None,
                    Some("a,b:c"),
                ])),
            ),
            (
                "name",
                Arc::new(StringViewArray::from(vec![
                    Some("x"),
                    Some("y"),
                    Some(""),
                    None,
                ])),
            ),
        ])
    }

    #[test]
    fn test_record_key_column_complex_fields_with_null_and_empty_values() {
        let configs = key_configs(&[("hoodie.table.recordkey.fields", "id, region,name")]);
        assert_record_key_column(
            &configs,
            &complex_batch(),
            &[
                "id:1,region:us,name:x",
                "id:__null__,region:__empty__,name:y",
                "id:-3,region:__null__,name:__empty__",
                "id:4,region:a,b:c,name:__null__",
            ],
        );
    }

    #[test]
    fn test_record_key_column_sliced_batch_matches_its_rows() {
        let configs = key_configs(&[("hoodie.table.recordkey.fields", "id,region,name")]);
        assert_record_key_column(
            &configs,
            &complex_batch().slice(1, 2),
            &[
                "id:__null__,region:__empty__,name:y",
                "id:-3,region:__null__,name:__empty__",
            ],
        );
        let simple = key_configs(&[
            ("hoodie.table.recordkey.fields", "region"),
            ("hoodie.table.keygenerator.type", "SIMPLE"),
        ]);
        let batch = batch_of(vec![(
            "region",
            Arc::new(StringArray::from(vec![
                None,
                Some("eu"),
                Some("us"),
                Some(""),
            ])),
        )]);
        assert_record_key_column(&simple, &batch.slice(1, 2), &["eu", "us"]);
    }

    #[test]
    fn test_record_key_column_single_field_simple_keygen_is_bare_value() {
        let simple = key_configs(&[
            ("hoodie.table.recordkey.fields", "id"),
            ("hoodie.table.keygenerator.type", "SIMPLE"),
        ]);
        let ints = batch_of(vec![("id", Arc::new(Int32Array::from(vec![7, -8])))]);
        assert_record_key_column(&simple, &ints, &["7", "-8"]);
        let strings = batch_of(vec![("id", Arc::new(StringArray::from(vec!["a:b", "c"])))]);
        assert_record_key_column(&simple, &strings, &["a:b", "c"]);
    }

    #[test]
    fn test_record_key_column_single_field_complex_keygen_encodes_field_name() {
        let complex = key_configs(&[
            ("hoodie.table.recordkey.fields", "id"),
            ("hoodie.table.keygenerator.type", "COMPLEX"),
        ]);
        let batch = batch_of(vec![("id", Arc::new(UInt8Array::from(vec![1, 0, 255])))]);
        assert_record_key_column(&complex, &batch, &["id:1", "id:0", "id:255"]);
        let null = batch_of(vec![(
            "id",
            Arc::new(UInt8Array::from(vec![Some(1), None])),
        )]);
        let err = assert_same_error(&complex, &null);
        assert!(
            err.to_string().contains(
                "recordKey values: \"id:__null__\" for fields: [id] cannot be entirely null or empty."
            ),
            "{err}"
        );
    }

    #[test]
    fn test_record_key_column_rejects_what_record_keys_for_batch_rejects() {
        let complex = key_configs(&[("hoodie.table.recordkey.fields", "id,region")]);
        let err = assert_same_error(&complex, &complex_batch().project(&[0]).unwrap());
        assert!(matches!(err, CoreError::Schema(_)), "{err:?}");
        assert!(
            err.to_string()
                .contains("record key field 'region' is missing")
        );

        let empty_key = batch_of(vec![
            ("id", Arc::new(Int64Array::from(vec![Some(1), None]))),
            (
                "region",
                Arc::new(StringArray::from(vec![Some("us"), Some("")])),
            ),
        ]);
        let err = assert_same_error(&complex, &empty_key);
        assert!(
            err.to_string().contains(
                "recordKey values: \"id:__null__,region:__empty__\" for fields: [id, region] \
                 cannot be entirely null or empty."
            ),
            "{err}"
        );

        let simple = key_configs(&[
            ("hoodie.table.recordkey.fields", "region"),
            ("hoodie.table.keygenerator.type", "SIMPLE"),
        ]);
        for region in [None, Some("")] {
            let batch = batch_of(vec![(
                "region",
                Arc::new(StringArray::from(vec![Some("us"), region])),
            )]);
            let err = assert_same_error(&simple, &batch);
            assert!(matches!(err, CoreError::Write(_)), "{err:?}");
            assert!(
                err.to_string()
                    .contains("record key field 'region' must be non-null and non-empty"),
                "{err}"
            );
        }

        let timestamps = batch_of(vec![(
            "ts",
            Arc::new(TimestampMicrosecondArray::from(vec![1])),
        )]);
        let ts_key = key_configs(&[("hoodie.table.recordkey.fields", "ts")]);
        let err = assert_same_error(&ts_key, &timestamps);
        assert!(matches!(err, CoreError::Unsupported(_)), "{err:?}");

        let err = assert_same_error(&key_configs(&[]), &complex_batch());
        assert!(matches!(err, CoreError::Unsupported(_)), "{err:?}");
        assert!(
            err.to_string().contains("auto-generated record keys"),
            "{err}"
        );
    }

    #[test]
    fn test_record_key_column_guards_single_field_complex_keygen_below_v9() {
        let v8 = [
            ("hoodie.table.recordkey.fields", "id"),
            ("hoodie.table.keygenerator.type", "COMPLEX"),
            ("hoodie.table.version", "8"),
        ];
        let batch = batch_of(vec![("id", Arc::new(Int32Array::from(vec![1])))]);
        let err = record_key_column(&key_configs(&v8), &batch).unwrap_err();
        assert!(matches!(err, CoreError::Unsupported(_)), "{err:?}");
        assert!(
            err.to_string()
                .contains("hoodie.write.complex.keygen.validation.enable=false"),
            "{err}"
        );

        let unguarded = [
            &v8[..],
            &[("hoodie.write.complex.keygen.validation.enable", "false")],
        ]
        .concat();
        assert_record_key_column(&key_configs(&unguarded), &batch, &["id:1"]);
        let new_encoding = [
            &unguarded[..],
            &[("hoodie.write.complex.keygen.new.encoding", "true")],
        ]
        .concat();
        assert_record_key_column(&key_configs(&new_encoding), &batch, &["1"]);
    }

    #[test]
    fn test_render_key_field_fails_past_the_byte_limit() {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(LargeStringArray::from(vec!["abc", "de"])),
            Arc::new(StringViewArray::from(vec!["abc", "de"])),
            Arc::new(Int64Array::from(vec![100, 10])),
        ];
        for column in columns {
            let rendered = render_key_field_within(column.as_ref(), "k", 5).unwrap();
            assert_eq!(rendered.value_offsets(), &[0, 3, 5]);
            let err = render_key_field_within(column.as_ref(), "k", 4).unwrap_err();
            assert!(matches!(err, CoreError::Write(_)), "{err:?}");
            assert!(
                err.to_string()
                    .contains("record keys of one batch exceed 2 GiB; split the batch"),
                "{err}"
            );
        }
    }

    #[test]
    fn test_build_composite_keys_fails_past_the_byte_limit() {
        let fields = ["a", "b"].map(str::to_string);
        let values = [
            StringArray::from(vec!["x", "yy"]),
            StringArray::from(vec![Some("1"), None]),
        ];
        // "a:x,b:1" and "a:yy,b:__null__" are 7 and 15 bytes.
        let keys = build_composite_keys(&fields, &values, 2, 22).unwrap();
        assert_eq!(keys.value(1), "a:yy,b:__null__");
        assert_eq!(keys.value_offsets(), &[0, 7, 22]);
        let err = build_composite_keys(&fields, &values, 2, 21).unwrap_err();
        assert!(matches!(err, CoreError::Write(_)), "{err:?}");
        assert!(
            err.to_string()
                .contains("record keys of one batch exceed 2 GiB; split the batch"),
            "{err}"
        );
    }
}

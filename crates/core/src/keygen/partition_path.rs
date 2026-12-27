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

//! Partition path rendering shared by the writer and staged writes, so a row's
//! path equals the one a Java key generator derives for it.

use arrow::array::{Array, LargeStringArray, StringArray, StringBuilder, StringViewArray};
use arrow::record_batch::RecordBatch;

use crate::Result;
use crate::config::HudiConfigs;
use crate::config::table::HudiTableConfig::{
    IsHiveStylePartitioning, IsPartitionPathUrlencoded, PartitionFields,
};
use crate::error::CoreError;
use crate::keygen::{DEFAULT_PARTITION_PATH, key_generator_kind};

/// Builds the partition path of each row of `batch` from the table's partition
/// fields, as its key generator renders them, for the write handles'
/// `with_partition_path` and for routing rows to file groups. Pass the table's
/// configs (`table.hudi_configs`), or the options given to
/// `WriteHandleBuilder::with_resolved_options`.
///
/// Follows Java `KeyGenUtils.getRecordPartitionPath`: field values joined by
/// `/`, each `field=value` when `hoodie.datasource.write.hive_style_partitioning`
/// is true, percent-encoded as Hive's `FileUtils.escapePathName` does when
/// `hoodie.datasource.write.partitionpath.urlencode` is true, and
/// `__HIVE_DEFAULT_PARTITION__` for a null or empty value. A table without
/// partition fields gets an empty path for every row.
///
/// # Errors
///
/// [`CoreError::Unsupported`] for a key generator the writer does not
/// reproduce (timestamp-based, custom, or user-provided) or a partition column
/// that is not `Utf8`, `LargeUtf8`, `Utf8View`, `Int32` or `Int64`.
/// [`CoreError::Schema`] for a missing partition column. [`CoreError::Write`]
/// for paths over 2 GiB in one batch.
///
/// # Example
///
/// ```
/// use std::sync::Arc;
///
/// use arrow::array::{Array, ArrayRef, Int32Array, StringArray};
/// use arrow::record_batch::RecordBatch;
/// use hudi_core::config::HudiConfigs;
/// use hudi_core::keygen::partition_path_column;
///
/// let configs = HudiConfigs::new([
///     ("hoodie.table.recordkey.fields", "id"),
///     ("hoodie.table.partition.fields", "region,day"),
///     ("hoodie.datasource.write.hive_style_partitioning", "true"),
/// ]);
/// let batch = RecordBatch::try_from_iter([
///     ("id", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef),
///     ("region", Arc::new(StringArray::from(vec![Some("us"), None])) as ArrayRef),
///     ("day", Arc::new(Int32Array::from(vec![20240101, 20240102])) as ArrayRef),
/// ])?;
/// let paths = partition_path_column(&configs, &batch)?;
/// assert_eq!(paths.value(0), "region=us/day=20240101");
/// assert_eq!(paths.value(1), "region=__HIVE_DEFAULT_PARTITION__/day=20240102");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn partition_path_column(
    hudi_configs: &HudiConfigs,
    batch: &RecordBatch,
) -> Result<StringArray> {
    key_generator_kind(hudi_configs)?;
    build_partition_paths(
        &PartitionPathFormat::from_configs(hudi_configs),
        batch,
        MAX_PATH_BYTES,
    )
}

/// i32 offsets bound a `StringArray`'s value bytes.
const MAX_PATH_BYTES: usize = i32::MAX as usize;

/// Renders every row's path into one builder, failing instead of overflowing
/// the offsets past `max_bytes`.
fn build_partition_paths(
    format: &PartitionPathFormat,
    batch: &RecordBatch,
    max_bytes: usize,
) -> Result<StringArray> {
    let mut paths = StringBuilder::with_capacity(batch.num_rows(), 0);
    for row in 0..batch.num_rows() {
        let path = format.path_for_row(batch, row)?;
        if paths.values_slice().len() + path.len() > max_bytes {
            return Err(CoreError::Write(
                "partition paths of one batch exceed 2 GiB; split the batch".to_string(),
            ));
        }
        paths.append_value(path);
    }
    Ok(paths.finish())
}

/// The table's partition fields and how their values become a path.
pub(crate) struct PartitionPathFormat {
    fields: Vec<String>,
    hive_style: bool,
    url_encode: bool,
}

impl PartitionPathFormat {
    pub(crate) fn from_configs(hudi_configs: &HudiConfigs) -> Self {
        Self {
            fields: hudi_configs.get_or_default(PartitionFields).into(),
            hive_style: hudi_configs.get_or_default(IsHiveStylePartitioning).into(),
            url_encode: hudi_configs
                .get_or_default(IsPartitionPathUrlencoded)
                .into(),
        }
    }

    pub(crate) fn fields(&self) -> &[String] {
        &self.fields
    }

    pub(crate) fn path_for_row(&self, batch: &RecordBatch, row: usize) -> Result<String> {
        if self.fields.is_empty() {
            return Ok(String::new());
        }
        let mut segments = Vec::with_capacity(self.fields.len());
        for field in &self.fields {
            let column = batch.column_by_name(field).ok_or_else(|| {
                CoreError::Schema(format!(
                    "partition field '{field}' is missing from write batch"
                ))
            })?;
            let value = if column.is_null(row) {
                DEFAULT_PARTITION_PATH.to_string()
            } else {
                match array_value_as_string(column.as_ref(), row)? {
                    value if value.is_empty() => DEFAULT_PARTITION_PATH.to_string(),
                    value if self.url_encode => escape_path_name(&value),
                    value => value,
                }
            };
            if self.hive_style {
                segments.push(format!("{field}={value}"));
            } else {
                segments.push(value);
            }
        }
        Ok(segments.join("/"))
    }
}

/// Java `PartitionPathEncodeUtils.escapePathName` (Hive `FileUtils`): percent-encode
/// ASCII control characters and `"#%'*/:=?\{[]^` plus DEL; other characters,
/// including non-ASCII, pass through.
fn escape_path_name(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for c in value.chars() {
        let needs_escape = c < ' '
            || matches!(
                c,
                '"' | '#'
                    | '%'
                    | '\''
                    | '*'
                    | '/'
                    | ':'
                    | '='
                    | '?'
                    | '\\'
                    | '\u{7F}'
                    | '{'
                    | '['
                    | ']'
                    | '^'
            );
        if needs_escape {
            escaped.push_str(&format!("%{:02X}", c as u32));
        } else {
            escaped.push(c);
        }
    }
    escaped
}

fn array_value_as_string(array: &dyn Array, row: usize) -> Result<String> {
    if let Some(strings) = array.as_any().downcast_ref::<StringArray>() {
        return Ok(strings.value(row).to_string());
    }
    if let Some(strings) = array.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(strings.value(row).to_string());
    }
    if let Some(strings) = array.as_any().downcast_ref::<StringViewArray>() {
        return Ok(strings.value(row).to_string());
    }
    use arrow::array::{Int32Array, Int64Array};
    if let Some(values) = array.as_any().downcast_ref::<Int64Array>() {
        return Ok(values.value(row).to_string());
    }
    if let Some(values) = array.as_any().downcast_ref::<Int32Array>() {
        return Ok(values.value(row).to_string());
    }
    Err(CoreError::Unsupported(
        "partition field types currently support Utf8, LargeUtf8, Utf8View, Int32, and Int64"
            .to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow::array::ArrayRef;

    #[test]
    fn test_partition_paths_support_large_and_view_strings() {
        let configs = HudiConfigs::new([("hoodie.table.partition.fields", "region")]);
        for (values, expected) in [
            (
                Arc::new(LargeStringArray::from(vec!["large"])) as ArrayRef,
                "large",
            ),
            (
                Arc::new(StringViewArray::from(vec!["view"])) as ArrayRef,
                "view",
            ),
        ] {
            let batch = RecordBatch::try_from_iter([("region", values)]).unwrap();
            let paths = partition_path_column(&configs, &batch).unwrap();
            assert_eq!(paths.value(0), expected);
        }
    }

    #[test]
    fn test_partition_paths_past_the_byte_limit_error() {
        let batch = RecordBatch::try_from_iter([(
            "region",
            Arc::new(StringArray::from(vec!["us", "eu"])) as ArrayRef,
        )])
        .unwrap();
        let format = PartitionPathFormat::from_configs(&HudiConfigs::new([(
            "hoodie.table.partition.fields",
            "region",
        )]));
        let paths = build_partition_paths(&format, &batch, 4).unwrap();
        assert_eq!(paths.value(1), "eu");
        let error = build_partition_paths(&format, &batch, 3).unwrap_err();
        assert!(
            matches!(&error, CoreError::Write(message) if message.contains("exceed 2 GiB")),
            "{error}"
        );
    }

    #[test]
    fn test_escape_path_name_matches_java() {
        assert_eq!(escape_path_name("2024/01/02"), "2024%2F01%2F02");
        assert_eq!(
            escape_path_name("a b:c=d%e#f?g*h'i\"j\\k{l[m]n^o"),
            "a b%3Ac%3Dd%25e%23f%3Fg%2Ah%27i%22j%5Ck%7Bl%5Bm%5Dn%5Eo"
        );
        assert_eq!(escape_path_name("\u{0}\t\u{1F}\u{7F}"), "%00%09%1F%7F");
        // Java leaves `-`, `_`, `}`, `.` and non-ASCII characters alone.
        assert_eq!(escape_path_name("a-b_c}d.e\u{e9}"), "a-b_c}d.e\u{e9}");
    }
}

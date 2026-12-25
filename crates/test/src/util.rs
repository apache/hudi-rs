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
use arrow::record_batch::RecordBatch;
use arrow_array::{Array, BooleanArray, Int32Array, StringArray};
#[cfg(feature = "datafusion")]
use datafusion::prelude::SessionContext;
use std::env;
use std::ffi::OsString;

/// The values of a string array, whether it is `Utf8` or `Utf8View` (which a
/// DataFusion session with view types produces). Nulls are not expected.
pub fn str_values(array: &dyn Array) -> Vec<&str> {
    if let Some(array) = array.as_any().downcast_ref::<StringArray>() {
        return array.iter().map(|s| s.unwrap()).collect();
    }
    array
        .as_any()
        .downcast_ref::<arrow_array::StringViewArray>()
        .unwrap_or_else(|| {
            panic!(
                "array is neither Utf8 nor Utf8View: {:?}",
                array.data_type()
            )
        })
        .iter()
        .map(|s| s.unwrap())
        .collect()
}

pub fn get_str_column<'a>(record_batch: &'a RecordBatch, name: &str) -> Vec<&'a str> {
    str_values(record_batch.column_by_name(name).unwrap().as_ref())
}

pub fn get_i32_column(record_batch: &RecordBatch, name: &str) -> Vec<i32> {
    record_batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .iter()
        .map(|s| s.unwrap())
        .collect::<Vec<_>>()
}

pub fn get_bool_column(record_batch: &RecordBatch, name: &str) -> Vec<bool> {
    record_batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<BooleanArray>()
        .unwrap()
        .iter()
        .map(|s| s.unwrap())
        .collect::<Vec<_>>()
}

#[cfg(feature = "datafusion")]
pub async fn explain_physical_plan(ctx: &SessionContext, sql: &str) -> String {
    let explaining_df = ctx.sql(sql).await.unwrap().explain(false, true).unwrap();
    let explaining_rb = explaining_df.collect().await.unwrap();
    explaining_rb
        .iter()
        .flat_map(|batch| get_str_column(batch, "plan"))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Sets a fixed timezone by setting the TZ environment variable.
pub fn set_fixed_timezone(tz: &str) {
    // SAFETY: Only used in serial tests
    unsafe { env::set_var("TZ", tz) };
}

/// Resets the timezone to the system default by removing the TZ environment variable.
pub fn reset_timezone() {
    // SAFETY: Only used in serial tests
    unsafe { env::remove_var("TZ") };
}

/// Restores environment variables to the values they had when the guard was
/// created, also when the test panics.
///
/// Only for tests in the `serial(env_vars)` group: the process environment is
/// shared by every test thread.
#[must_use = "the saved values are restored when the guard is dropped"]
pub struct EnvVarGuard(Vec<(OsString, Option<OsString>)>);

impl EnvVarGuard {
    /// Remembers the current value of each of `keys`, set or not.
    pub fn save<K: Into<OsString>>(keys: impl IntoIterator<Item = K>) -> Self {
        Self(
            keys.into_iter()
                .map(|key| {
                    let key = key.into();
                    let value = env::var_os(&key);
                    (key, value)
                })
                .collect(),
        )
    }

    /// Remembers and then removes every variable whose name starts with `prefix`.
    pub fn unset_prefixed(prefix: &str) -> Self {
        let guard = Self::save(
            env::vars_os()
                .map(|(key, _)| key)
                .filter(|key| key.to_string_lossy().starts_with(prefix)),
        );
        for (key, _) in &guard.0 {
            // SAFETY: Only used in serial tests
            unsafe { env::remove_var(key) };
        }
        guard
    }
}

impl Drop for EnvVarGuard {
    fn drop(&mut self) {
        for (key, value) in &self.0 {
            // SAFETY: Only used in serial tests
            unsafe {
                match value {
                    Some(value) => env::set_var(key, value),
                    None => env::remove_var(key),
                }
            }
        }
    }
}

#[macro_export]
macro_rules! assert_arrow_field_names_eq {
    ($schema:expr, $expected:expr) => {{
        let actual: Vec<_> = $schema.fields().iter().map(|f| f.name()).collect();
        assert_eq!(
            actual, $expected,
            "Schema field names do not match expected fields.\nActual: {:?}\nExpected: {:?}",
            actual, $expected
        );
    }};
}

#[macro_export]
macro_rules! assert_avro_field_names_eq {
    ($schema:expr, $expected:expr) => {{
        let schema_json_value = serde_json::from_str::<serde_json::Value>($schema).unwrap();
        let actual = schema_json_value
            .get("fields")
            .unwrap()
            .as_array()
            .unwrap()
            .iter()
            .map(|f| f.get("name").unwrap().as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            actual, $expected,
            "Schema field names do not match expected fields.\nActual: {:?}\nExpected: {:?}",
            actual, $expected
        );
    }};
}

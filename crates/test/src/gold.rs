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

//! Compares reader output with a fixture's gold: a Spark `SELECT *` snapshot of the table, stored
//! as one parquet file in the fixture's `gold_data` directory.

use std::fs::File;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

/// Sort column for the gold and actual batches when the caller names none.
const SORT_KEY: &str = "key";

/// Prefix of Hudi metadata columns, excluded from the comparison.
const HOODIE_META_PREFIX: &str = "_hoodie_";

/// Reads the gold parquet file in `gold_dir`. Returns `Err` unless the directory holds exactly
/// one parquet file and it decodes.
pub fn read_gold_parquet(gold_dir: &str) -> Result<RecordBatch, String> {
    let entries: Vec<_> = std::fs::read_dir(gold_dir)
        .map_err(|e| format!("gold_data dir '{gold_dir}' not readable: {e}"))?
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "parquet"))
        .collect();
    if entries.is_empty() {
        return Err(format!("no parquet files in {gold_dir}"));
    }
    if entries.len() > 1 {
        return Err(format!(
            "expected exactly one parquet file in {gold_dir}, found {}",
            entries.len()
        ));
    }
    let file = File::open(entries[0].path()).map_err(|e| format!("open gold parquet: {e}"))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format!("build parquet reader: {e}"))?
        .build()
        .map_err(|e| format!("build reader: {e}"))?;
    let batches: Result<Vec<_>, String> = reader
        .map(|b| b.map_err(|e| format!("read gold batch: {e}")))
        .collect();
    let batches = batches?;
    if batches.is_empty() {
        return Err(format!("gold parquet in {gold_dir} produced no batches"));
    }
    arrow::compute::concat_batches(&batches[0].schema(), &batches)
        .map_err(|e| format!("concat gold batches: {e}"))
}

/// Sorts rows by the comma-separated columns in `sort_key`. A partitioned table needs its
/// partition column there too, since a record key is unique only within a partition.
fn sort_by_key(batch: &RecordBatch, sort_key: &str) -> Result<RecordBatch, String> {
    let mut columns = Vec::new();
    for name in sort_key.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        let idx = batch
            .schema()
            .index_of(name)
            .map_err(|e| format!("sort key column '{name}' not found: {e}"))?;
        columns.push(arrow_ord::sort::SortColumn {
            values: batch.column(idx).clone(),
            options: None,
        });
    }
    if columns.is_empty() {
        return Err(format!("sort key '{sort_key}' names no columns"));
    }
    let indices = arrow_ord::sort::lexsort_to_indices(&columns, None)
        .map_err(|e| format!("lexsort on '{sort_key}' failed: {e}"))?;
    let columns: Result<Vec<_>, String> = batch
        .columns()
        .iter()
        .map(|col| {
            arrow_select::take::take(col, &indices, None).map_err(|e| format!("take failed: {e}"))
        })
        .collect();
    RecordBatch::try_new(batch.schema(), columns?)
        .map_err(|e| format!("rebuild sorted batch failed: {e}"))
}

/// Whether two cells are both null, or both non-null and render to the same string.
fn cells_equal(col: &dyn Array, lhs: usize, rhs: usize) -> Result<bool, String> {
    match (col.is_null(lhs), col.is_null(rhs)) {
        (true, true) => Ok(true),
        (true, false) | (false, true) => Ok(false),
        (false, false) => Ok(render_cell(col, lhs)? == render_cell(col, rhs)?),
    }
}

/// Fails if the key-sorted `batch` repeats a `sort_key` value: the sort is not stable, so rows
/// that share a key could line up differently on each side.
fn ensure_unique_sort_key(batch: &RecordBatch, side: &str, sort_key: &str) -> Result<(), String> {
    let mut cols = Vec::new();
    for name in sort_key.split(',').map(str::trim).filter(|n| !n.is_empty()) {
        let idx = batch
            .schema()
            .index_of(name)
            .map_err(|e| format!("sort key column '{name}' not found: {e}"))?;
        cols.push(batch.column(idx).clone());
    }
    for row in 1..batch.num_rows() {
        // A composite key repeats only when every one of its columns does.
        let mut all_equal = true;
        for col in &cols {
            if !cells_equal(col.as_ref(), row - 1, row)? {
                all_equal = false;
                break;
            }
        }
        if all_equal {
            let dup: Vec<String> = cols
                .iter()
                .map(|col| render_cell(col.as_ref(), row))
                .collect::<Result<_, _>>()?;
            return Err(format!(
                "{side} has a duplicate '{sort_key}' value ('{}'); positional \
                 comparison against gold requires a unique sort key",
                dup.join(",")
            ));
        }
    }
    Ok(())
}

/// Renders one cell. A NULL renders to the empty string, so callers that must tell it from `""`
/// check [`Array::is_null`].
fn render_cell(col: &dyn Array, row: usize) -> Result<String, String> {
    arrow_cast::display::array_value_to_string(col, row)
        .map_err(|e| format!("render cell row={row} failed: {e}"))
}

/// Whether two types differ at most in timestamp unit or zone, list child name, or nested
/// nullability. A type without its own arm must be equal, so an untested difference fails.
fn types_compatible(a: &DataType, b: &DataType) -> bool {
    use DataType::*;
    match (a, b) {
        // Sound only because the caller widens both columns with `normalize_timestamp_pair`
        // before it compares values. Keep the two in step.
        (Timestamp(_, _), Timestamp(_, _)) => true,
        // A list child's name (`array` or `element`) and nullability may differ.
        (List(fa), List(fb)) => types_compatible(fa.data_type(), fb.data_type()),
        // Field count, order and names must match; nullability and field metadata may differ.
        (Struct(fa), Struct(fb)) => {
            fa.len() == fb.len()
                && fa.iter().zip(fb.iter()).all(|(x, y)| {
                    x.name() == y.name() && types_compatible(x.data_type(), y.data_type())
                })
        }
        _ => a == b,
    }
}

/// Resolution rank of a timestamp [`TimeUnit`], higher = finer. Used to pick a
/// common target unit that never coarsens either side.
fn timeunit_rank(unit: &TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

/// Casts two differing `Timestamp` columns to the finer unit and gold's time zone, or returns
/// `None` when no cast is needed. A cast to the coarser unit could hide a wrong instant.
fn normalize_timestamp_pair(
    col_name: &str,
    actual: &ArrayRef,
    gold: &ArrayRef,
) -> Result<Option<(ArrayRef, ArrayRef)>, String> {
    match (actual.data_type(), gold.data_type()) {
        (DataType::Timestamp(au, _), DataType::Timestamp(gu, gtz))
            if actual.data_type() != gold.data_type() =>
        {
            let finer = if timeunit_rank(au) >= timeunit_rank(gu) {
                *au
            } else {
                *gu
            };
            let target = DataType::Timestamp(finer, gtz.clone());
            let cast = |col: &ArrayRef| {
                arrow_cast::cast(col, &target).map_err(|e| {
                    format!(
                        "col '{col_name}' cast {:?} -> {target:?} failed: {e}",
                        col.data_type()
                    )
                })
            };
            Ok(Some((cast(actual)?, cast(gold)?)))
        }
        _ => Ok(None),
    }
}

/// Whether `col` has a null below the top level, at any depth. Such a null renders like an empty
/// value, so the column cannot be compared by rendering. A null parent cell can also trigger it.
fn has_container_internal_null(col: &dyn Array) -> bool {
    use arrow_array::cast::AsArray;
    let child_has_null =
        |child: &ArrayRef| child.null_count() > 0 || has_container_internal_null(child.as_ref());
    match col.data_type() {
        DataType::List(_) => child_has_null(col.as_list::<i32>().values()),
        DataType::LargeList(_) => child_has_null(col.as_list::<i64>().values()),
        DataType::FixedSizeList(_, _) => child_has_null(col.as_fixed_size_list().values()),
        // Map keys are non-null by the parquet/arrow contract; checking every
        // entries column (keys and values) is still correct and future-proof.
        DataType::Map(_, _) => col.as_map().entries().columns().iter().any(child_has_null),
        DataType::Struct(_) => col.as_struct().columns().iter().any(child_has_null),
        _ => false,
    }
}

/// Compares every non-`_hoodie_` column of `gold` with `actual`, both sorted by `key`. `Err`
/// describes the first difference; a missing column or a changed type counts as one.
pub fn compare_against_gold(actual: &RecordBatch, gold: &RecordBatch) -> Result<(), String> {
    compare_against_gold_keyed(actual, gold, SORT_KEY)
}

/// [`compare_against_gold`] for a fixture whose rows are identified by a column
/// other than `key`.
pub fn compare_against_gold_keyed(
    actual: &RecordBatch,
    gold: &RecordBatch,
    sort_key: &str,
) -> Result<(), String> {
    let actual_sorted = sort_by_key(actual, sort_key)?;
    let gold_sorted = sort_by_key(gold, sort_key)?;

    ensure_unique_sort_key(&actual_sorted, "actual", sort_key)?;
    ensure_unique_sort_key(&gold_sorted, "gold", sort_key)?;

    if actual_sorted.num_rows() != gold_sorted.num_rows() {
        return Err(format!(
            "row count mismatch: actual={} gold={}",
            actual_sorted.num_rows(),
            gold_sorted.num_rows()
        ));
    }

    let user_cols: Vec<String> = gold_sorted
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .filter(|n| !n.starts_with(HOODIE_META_PREFIX))
        .collect();

    for col_name in &user_cols {
        let actual_idx = match actual_sorted.schema().index_of(col_name) {
            Ok(i) => i,
            Err(_) => {
                return Err(format!(
                    "column '{col_name}' present in gold but missing from actual output"
                ));
            }
        };
        let gold_idx = gold_sorted
            .schema()
            .index_of(col_name)
            .map_err(|e| format!("gold missing column '{col_name}': {e}"))?;
        let actual_col = actual_sorted.column(actual_idx);
        let gold_col = gold_sorted.column(gold_idx);

        // A width or precision change must fail here: the string comparison below can hide it.
        if !types_compatible(actual_col.data_type(), gold_col.data_type()) {
            return Err(format!(
                "col '{col_name}' dtype mismatch: actual={:?} gold={:?}",
                actual_col.data_type(),
                gold_col.data_type(),
            ));
        }
        // The null check below misses a null inside a container, which renders like an empty
        // value.
        if has_container_internal_null(actual_col.as_ref())
            || has_container_internal_null(gold_col.as_ref())
        {
            return Err(format!(
                "col '{col_name}' has a null inside a container (list/map/struct element); \
                 gold string comparison renders a null element and an empty value identically \
                 and cannot distinguish them — assert this column with Expected::Custom typed \
                 extraction instead"
            ));
        }
        // Both columns go to the finer unit: a cast to the coarser one could hide a wrong
        // instant.
        let normalized = normalize_timestamp_pair(col_name, actual_col, gold_col)?;
        let (actual_col, gold_col) = match &normalized {
            Some((actual_norm, gold_norm)) => (actual_norm, gold_norm),
            None => (actual_col, gold_col),
        };

        for row in 0..actual_sorted.num_rows() {
            // Check null-ness before rendering: a NULL and an empty string both
            // render to "", so they must be distinguished here, not by value.
            let actual_null = actual_col.is_null(row);
            let gold_null = gold_col.is_null(row);
            if actual_null != gold_null {
                return Err(format!(
                    "null mismatch at row={row} col='{col_name}': actual_null={actual_null} gold_null={gold_null}"
                ));
            }
            if actual_null {
                continue;
            }
            let actual_str = render_cell(actual_col.as_ref(), row)
                .map_err(|e| format!("col '{col_name}' actual: {e}"))?;
            let gold_str = render_cell(gold_col.as_ref(), row)
                .map_err(|e| format!("col '{col_name}' gold: {e}"))?;
            if actual_str != gold_str {
                return Err(format!(
                    "mismatch at row={row} col='{col_name}': actual='{actual_str}' gold='{gold_str}'"
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::Int32Type;
    use arrow_array::{Int32Array, ListArray, TimestampMicrosecondArray, TimestampNanosecondArray};
    use arrow_schema::{Field, Schema};

    use super::*;

    /// One-row batch with a unique `key` and one `arr` list-of-int column.
    fn list_batch(key: i32, elems: Vec<Option<i32>>) -> RecordBatch {
        let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![Some(elems)]);
        let schema = Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("arr", list.data_type().clone(), true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(Int32Array::from(vec![key])) as ArrayRef,
                Arc::new(list),
            ],
        )
        .unwrap()
    }

    /// One-row batch with a unique `key` and one `ts` timestamp column.
    fn ts_batch(key: i32, ts: ArrayRef) -> RecordBatch {
        let schema = Schema::new(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("ts", ts.data_type().clone(), true),
        ]);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![key])) as ArrayRef, ts],
        )
        .unwrap()
    }

    /// The instants differ by 500 ns, which a cast of `actual` down to `us` would truncate.
    #[test]
    fn sub_microsecond_difference_not_masked_when_gold_is_coarser() {
        let actual = ts_batch(
            1,
            Arc::new(TimestampNanosecondArray::from(vec![1_000_000_500])),
        );
        let gold = ts_batch(
            1,
            Arc::new(TimestampMicrosecondArray::from(vec![1_000_000])),
        );
        let err = compare_against_gold(&actual, &gold)
            .expect_err("a 500ns instant difference must not be masked by coarsening");
        assert!(
            err.contains("col='ts'"),
            "expected a 'ts' value mismatch, got: {err}"
        );
    }

    /// The same instant expressed in different units (`us` vs `ns`) must compare
    /// equal: normalizing both to the finer unit leaves them identical.
    #[test]
    fn equal_instant_compares_equal_across_units() {
        let actual = ts_batch(
            1,
            Arc::new(TimestampMicrosecondArray::from(vec![1_000_000])),
        );
        let gold = ts_batch(
            1,
            Arc::new(TimestampNanosecondArray::from(vec![1_000_000_000])),
        );
        compare_against_gold(&actual, &gold)
            .expect("equal instants in us vs ns must compare equal");
    }

    /// Both sides are the same batch, so the guard fires on the null element and not on a
    /// difference.
    #[test]
    fn container_internal_null_is_refused_not_masked() {
        let batch = list_batch(1, vec![Some(1), None, Some(3)]);
        let err = compare_against_gold(&batch, &batch)
            .expect_err("a container-internal null must not be render-compared");
        assert!(
            err.contains("Expected::Custom") && err.contains("'arr'"),
            "guard must name the column and direct to Expected::Custom, got: {err}"
        );
    }

    /// A null-free container must NOT trip the guard — it compares normally.
    #[test]
    fn null_free_container_compares_normally() {
        let batch = list_batch(1, vec![Some(1), Some(2), Some(3)]);
        compare_against_gold(&batch, &batch)
            .expect("a null-free list column must compare without tripping the guard");
    }
}

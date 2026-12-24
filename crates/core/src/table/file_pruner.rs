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

//! File-level pruner for filtering files based on column statistics.

use crate::Result;
use crate::expr::filter::{Filter, SchemableFilter};
use crate::statistics::StatisticsContainer;

use arrow_schema::{DataType, Schema};
use std::collections::HashSet;

/// Whether column statistics omit NaN from a column's min/max range, so
/// range-based pruning must leave filters on that type to the row filter.
pub(crate) fn stats_omit_nan(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Float16 | DataType::Float32 | DataType::Float64
    )
}

/// A file-level pruner that filters files based on column statistics.
///
/// This pruner uses min/max statistics from Parquet files to determine if a file
/// can be skipped (pruned) based on query predicates. A file is pruned if its
/// statistics prove that no rows in the file can match the predicate.
#[derive(Debug, Clone)]
pub struct FilePruner {
    /// Filters that apply to non-partition columns
    and_filters: Vec<SchemableFilter>,
}

impl FilePruner {
    /// Creates a new file pruner with filters on non-partition columns.
    ///
    /// Filters on partition columns are excluded since they are handled by PartitionPruner.
    ///
    /// # Arguments
    /// * `and_filters` - List of filters to apply
    /// * `table_schema` - The table's data schema
    /// * `partition_schema` - The partition schema (filters on these columns are excluded)
    pub fn new(
        and_filters: &[Filter],
        table_schema: &Schema,
        partition_schema: &Schema,
    ) -> Result<Self> {
        // Get partition column names to exclude
        let partition_columns: HashSet<&str> = partition_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();

        // Only keep filters on non-partition columns that exist in the table schema
        let and_filters: Vec<SchemableFilter> = and_filters
            .iter()
            .filter(|filter| !partition_columns.contains(filter.field.as_str()))
            .filter_map(|filter| SchemableFilter::try_from((filter.clone(), table_schema)).ok())
            .collect();

        Ok(FilePruner { and_filters })
    }

    /// Creates an empty file pruner that does not filter any files.
    pub fn empty() -> Self {
        FilePruner {
            and_filters: Vec::new(),
        }
    }

    /// Returns `true` if the pruner does not have any filters.
    pub fn is_empty(&self) -> bool {
        self.and_filters.is_empty()
    }

    /// Column names the filters reference (for loading targeted stats).
    pub(crate) fn referenced_columns(&self) -> impl Iterator<Item = &str> {
        self.and_filters.iter().map(|f| f.field.name().as_str())
    }

    /// Returns a copy without filters on floating-point columns (`Float16`,
    /// `Float32`, `Float64`), for which [`stats_omit_nan`] is `true`.
    ///
    /// Parquet and metadata-table `column_stats` bounds can omit NaN from a
    /// float column's range, so file-level pruning leaves those columns to the
    /// row filter.
    pub(crate) fn without_float_filters(&self) -> Self {
        let and_filters = self
            .and_filters
            .iter()
            .filter(|f| !stats_omit_nan(f.field.data_type()))
            .cloned()
            .collect();
        FilePruner { and_filters }
    }

    /// Returns `true` if the file should be included based on its statistics.
    ///
    /// A file is included if ANY of its rows MIGHT match all the filters.
    /// A file is excluded (pruned) only if we can prove that NO rows can match.
    ///
    /// If statistics are missing or incomplete, the file is included (safe default).
    pub fn should_include(&self, stats: &StatisticsContainer) -> bool {
        // If no filters, include everything
        if self.and_filters.is_empty() {
            return true;
        }

        // All filters must pass (AND semantics)
        // If any filter definitively excludes the file, return false
        for filter in &self.and_filters {
            let col_name = filter.field.name();

            // Get column statistics. When using StatisticsContainer::from_parquet_metadata(),
            // all schema columns will have an entry. However, stats may come from other sources
            // (e.g., manually constructed), so we handle missing columns defensively.
            let Some(col_stats) = stats.columns.get(col_name) else {
                // No stats for this column, cannot prune - include the file
                continue;
            };

            // Check if this filter can prune the file
            if filter.rules_out(col_stats) {
                return false; // File can be pruned
            }
        }

        true // File should be included
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::statistics::ColumnStatistics;
    use arrow_array::{ArrayRef, Int64Array, StringArray};
    use arrow_schema::Field;
    use std::sync::Arc;

    fn create_test_schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("value", DataType::Float64, true),
            Field::new("date", DataType::Date32, false),
        ])
    }

    fn create_partition_schema() -> Schema {
        Schema::new(vec![Field::new("date", DataType::Date32, false)])
    }

    fn create_stats_with_int_range(col_name: &str, min: i64, max: i64) -> StatisticsContainer {
        let mut stats = StatisticsContainer::new(crate::statistics::StatsGranularity::File);
        stats.columns.insert(
            col_name.to_string(),
            ColumnStatistics {
                column_name: col_name.to_string(),
                data_type: DataType::Int64,
                min_value: Some(Arc::new(Int64Array::from(vec![min])) as ArrayRef),
                max_value: Some(Arc::new(Int64Array::from(vec![max])) as ArrayRef),
            },
        );
        stats
    }

    fn create_stats_with_string_range(col_name: &str, min: &str, max: &str) -> StatisticsContainer {
        let mut stats = StatisticsContainer::new(crate::statistics::StatsGranularity::File);
        stats.columns.insert(
            col_name.to_string(),
            ColumnStatistics {
                column_name: col_name.to_string(),
                data_type: DataType::Utf8,
                min_value: Some(Arc::new(StringArray::from(vec![min])) as ArrayRef),
                max_value: Some(Arc::new(StringArray::from(vec![max])) as ArrayRef),
            },
        );
        stats
    }

    #[test]
    fn test_empty_pruner() {
        let pruner = FilePruner::empty();
        assert!(pruner.is_empty());

        let stats = create_stats_with_int_range("id", 1, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_pruner_excludes_partition_columns() {
        let table_schema = create_test_schema();
        let partition_schema = create_partition_schema();

        // Filter on partition column should be excluded
        let filters = vec![Filter::try_from(("date", "=", "2024-01-01")).unwrap()];

        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(pruner.is_empty()); // Partition column filter should be excluded
    }

    #[test]
    fn test_pruner_keeps_non_partition_columns() {
        let table_schema = create_test_schema();
        let partition_schema = create_partition_schema();

        // Filter on non-partition column should be kept
        let filters = vec![Filter::try_from(("id", ">", "50")).unwrap()];

        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(!pruner.is_empty());
    }

    #[test]
    fn test_eq_filter_prunes_when_value_below_min() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "=", "5")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id = 5. Should prune (5 < 10).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_eq_filter_prunes_when_value_above_max() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "=", "200")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id = 200. Should prune (200 > 100).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_eq_filter_includes_when_value_in_range() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "=", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id = 50. Should include (10 <= 50 <= 100).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_ne_filter_prunes_when_all_equal() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "!=", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=50, max=50. Filter: id != 50. Should prune (all values are 50).
        let stats = create_stats_with_int_range("id", 50, 50);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_ne_filter_includes_when_range_exists() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "!=", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id != 50. Should include (has other values).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_lt_filter_prunes_when_min_gte_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "<", "10")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id < 10. Should prune (min >= 10).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_lt_filter_includes_when_min_lt_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "<", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id < 50. Should include (some values < 50).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_lte_filter_prunes_when_min_gt_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "<=", "5")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id <= 5. Should prune (min > 5).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_gt_filter_prunes_when_max_lte_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", ">", "100")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id > 100. Should prune (max <= 100).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_gt_filter_includes_when_max_gt_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", ">", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id > 50. Should include (some values > 50).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_gte_filter_prunes_when_max_lt_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", ">=", "150")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id >= 150. Should prune (max < 150).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_lte_filter_includes_when_value_in_range() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "<=", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id <= 50. Should include (some values <= 50).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_gte_filter_includes_when_value_in_range() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", ">=", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id >= 50. Should include (some values >= 50).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_string_filter() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("name", "=", "zebra")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min="apple", max="banana". Filter: name = "zebra". Should prune.
        let stats = create_stats_with_string_range("name", "apple", "banana");
        assert!(!pruner.should_include(&stats));

        // Stats: min="apple", max="zebra". Filter: name = "banana". Should include.
        let stats2 = create_stats_with_string_range("name", "apple", "zebra");
        assert!(pruner.should_include(&stats2));
    }

    #[test]
    fn test_in_filter_prunes_when_all_values_outside_range() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "in", "5, 10")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=50, max=100. Filter: id IN (5, 10). Should prune (both < min).
        let stats = create_stats_with_int_range("id", 50, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_in_filter_prunes_when_values_on_both_sides_of_range() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "in", "5, 200")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=50, max=100. Filter: id IN (5, 200). Should prune (5 < min and 200 > max).
        let stats = create_stats_with_int_range("id", 50, 100);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_in_filter_includes_when_value_in_range() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "in", "5, 60")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=50, max=100. Filter: id IN (5, 60). Should include (60 in range).
        let stats = create_stats_with_int_range("id", 50, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_in_filter_includes_when_value_equals_min_or_max() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();
        // Stats: min=50, max=100. Boundaries are inclusive, so the file must be kept.
        let stats = create_stats_with_int_range("id", 50, 100);

        let filters = vec![Filter::try_from(("id", "in", "5, 50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(pruner.should_include(&stats), "value == min must include");

        let filters = vec![Filter::try_from(("id", "in", "100, 200")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(pruner.should_include(&stats), "value == max must include");
    }

    #[test]
    fn test_in_filter_single_value_matches_eq_behavior() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();
        let stats = create_stats_with_int_range("id", 50, 100);

        // A one-element IN list behaves like `=`.
        let filters = vec![Filter::try_from(("id", "in", "10")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(!pruner.should_include(&stats));

        let filters = vec![Filter::try_from(("id", "in", "75")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_in_filter_string_column() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("name", "in", "apple, zebra")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min="banana", max="orange". Filter: name IN ("apple", "zebra"). Should prune.
        let stats = create_stats_with_string_range("name", "banana", "orange");
        assert!(!pruner.should_include(&stats));

        // Stats: min="banana", max="zebra". Filter: name IN ("apple", "zebra"). Should include ("zebra" in range).
        let stats2 = create_stats_with_string_range("name", "banana", "zebra");
        assert!(pruner.should_include(&stats2));
    }

    #[test]
    fn test_not_in_filter_prunes_when_all_equal_excluded_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "not in", "5, 50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=50, max=50. Filter: id NOT IN (5, 50). Should prune (all rows are 50).
        let stats = create_stats_with_int_range("id", 50, 50);
        assert!(!pruner.should_include(&stats));
    }

    #[test]
    fn test_not_in_filter_includes_when_all_equal_other_value() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "not in", "5, 10")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=50, max=50. Filter: id NOT IN (5, 10). Should include.
        let stats = create_stats_with_int_range("id", 50, 50);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_not_in_filter_includes_when_range_exists() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "not in", "5, 10")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=50, max=100. Filter: id NOT IN (5, 10). Should include (range exists).
        let stats = create_stats_with_int_range("id", 50, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_not_in_filter_includes_when_min_max_differ_but_both_excluded() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        // Stats: min=5, max=10. Filter: id NOT IN (5, 10).
        // The file may contain e.g. 7, which satisfies NOT IN, so it must be kept.
        let filters = vec![Filter::try_from(("id", "not in", "5, 10")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        let stats = create_stats_with_int_range("id", 5, 10);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_not_in_filter_string_column() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("name", "not in", "apple, banana")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // min == max == "banana", which is excluded: every row is filtered out, so prune.
        let stats = create_stats_with_string_range("name", "banana", "banana");
        assert!(!pruner.should_include(&stats));

        // min == max == "cherry", which is not excluded: keep.
        let stats = create_stats_with_string_range("name", "cherry", "cherry");
        assert!(pruner.should_include(&stats));

        // min != max: keep, even though both bounds are in the excluded list.
        let stats = create_stats_with_string_range("name", "apple", "banana");
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_in_not_in_filters_include_file_when_min_max_missing() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        // Column exists but has no min/max (e.g., Parquet statistics disabled).
        let mut stats = StatisticsContainer::new(crate::statistics::StatsGranularity::File);
        stats.columns.insert(
            "id".to_string(),
            ColumnStatistics {
                column_name: "id".to_string(),
                data_type: DataType::Int64,
                min_value: None,
                max_value: None,
            },
        );

        for op in ["in", "not in"] {
            let filters = vec![Filter::try_from(("id", op, "5, 10")).unwrap()];
            let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
            assert!(
                pruner.should_include(&stats),
                "`{op}` must not prune without min/max"
            );
        }
    }

    #[test]
    fn test_in_not_in_filters_include_file_when_only_one_bound_missing() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        // (min, max, operator, filter values)
        // Cases are chosen so the file would be pruned if a missing bound were ignored.
        // Pruning requires both min and max to be present.
        let cases: [(Option<i64>, Option<i64>, &str, &str); 4] = [
            // IN, missing max: both values are below min.
            (Some(50), None, "in", "5, 10"),
            // IN, missing min: both values are above max.
            (None, Some(100), "in", "200, 300"),
            // NOT IN, missing max: min equals an excluded value.
            (Some(50), None, "not in", "50"),
            // NOT IN, missing min: max equals an excluded value.
            (None, Some(50), "not in", "50"),
        ];

        for (min, max, op, values) in cases {
            let mut stats = StatisticsContainer::new(crate::statistics::StatsGranularity::File);
            stats.columns.insert(
                "id".to_string(),
                ColumnStatistics {
                    column_name: "id".to_string(),
                    data_type: DataType::Int64,
                    min_value: min.map(|v| Arc::new(Int64Array::from(vec![v])) as ArrayRef),
                    max_value: max.map(|v| Arc::new(Int64Array::from(vec![v])) as ArrayRef),
                },
            );

            let filters = vec![Filter::try_from(("id", op, values)).unwrap()];
            let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
            assert!(
                pruner.should_include(&stats),
                "`{op} ({values})` must not prune with min={min:?}, max={max:?}"
            );
        }
    }

    #[test]
    fn test_in_filter_with_uncastable_value_does_not_prune() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        // "abc" cannot be cast to Int64, so the whole filter is dropped (no pruning),
        // even though `5` alone would have pruned this file.
        let filters = vec![Filter::try_from(("id", "in", "5, abc")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        assert!(pruner.is_empty());

        let stats = create_stats_with_int_range("id", 50, 100);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_in_and_not_in_combined_with_other_filters() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        // AND semantics: `IN` alone would keep the file, but `NOT IN` prunes it.
        let filters = vec![
            Filter::try_from(("id", "in", "50, 60")).unwrap(),
            Filter::try_from(("id", "not in", "50")).unwrap(),
        ];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();
        let stats = create_stats_with_int_range("id", 50, 50);
        assert!(!pruner.should_include(&stats));

        // Same filters, but the file holds a range: neither filter can prune it.
        let stats = create_stats_with_int_range("id", 50, 60);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_missing_column_stats_includes_file() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "=", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats for different column - should include (cannot prune without stats)
        let stats = create_stats_with_int_range("other_column", 1, 10);
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_filter_on_column_with_no_stats() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![Filter::try_from(("id", "=", "50")).unwrap()];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Column exists but has no min/max (e.g., Parquet file with statistics disabled)
        let mut stats = StatisticsContainer::new(crate::statistics::StatsGranularity::File);
        stats.columns.insert(
            "id".to_string(),
            ColumnStatistics {
                column_name: "id".to_string(),
                data_type: DataType::Int64,
                min_value: None,
                max_value: None,
            },
        );

        // Should include file (cannot prune without min/max values)
        assert!(pruner.should_include(&stats));
    }

    #[test]
    fn test_multiple_filters_all_must_pass() {
        let table_schema = create_test_schema();
        let partition_schema = Schema::empty();

        let filters = vec![
            Filter::try_from(("id", ">", "0")).unwrap(),
            Filter::try_from(("id", "<", "5")).unwrap(),
        ];
        let pruner = FilePruner::new(&filters, &table_schema, &partition_schema).unwrap();

        // Stats: min=10, max=100. Filter: id > 0 AND id < 5.
        // First filter passes (max > 0), second filter prunes (min >= 5).
        let stats = create_stats_with_int_range("id", 10, 100);
        assert!(!pruner.should_include(&stats));
    }

    /// A row group without column-chunk statistics leaves the file-level min/max
    /// unknown, so a filter outside the other row groups' bounds keeps the file.
    #[test]
    fn row_group_without_stats_keeps_file_when_filter_outside_known_bounds() {
        use crate::statistics::StatisticsContainer;
        use crate::statistics::tests::{id_file_metadata, id_schema};
        use parquet::file::statistics::Statistics;

        // Row group 0 has id in [50, 100]; row group 1 holds 10 values without statistics.
        let md = id_file_metadata(vec![
            Some(Statistics::int64(Some(50), Some(100), None, Some(0), false)),
            None,
        ]);
        let arrow_schema = id_schema();
        let stats = StatisticsContainer::from_parquet_metadata(&md, &arrow_schema);

        let filters = vec![Filter::try_from(("id", "=", "5")).unwrap()];
        let pruner = FilePruner::new(&filters, &arrow_schema, &Schema::empty()).unwrap();
        assert!(
            pruner.should_include(&stats),
            "file was pruned for `id = 5` although row group 1 has no stats"
        );
    }

    #[test]
    fn test_without_float_filters_drops_only_float_columns() {
        use arrow_array::{Float32Array, Float64Array};

        for ty in [DataType::Float16, DataType::Float32, DataType::Float64] {
            assert!(stats_omit_nan(&ty), "{ty:?} should omit NaN from stats");
        }
        for ty in [
            DataType::Int64,
            DataType::Utf8,
            DataType::Decimal128(10, 2),
            DataType::Date32,
        ] {
            assert!(
                !stats_omit_nan(&ty),
                "{ty:?} should not be treated as NaN-omitting"
            );
        }

        let schema = Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("f16", DataType::Float16, true),
            Field::new("f32", DataType::Float32, true),
            Field::new("f64", DataType::Float64, true),
        ]);

        let float_only = FilePruner::new(
            &[
                Filter::try_from(("f16", ">", "50")).unwrap(),
                Filter::try_from(("f32", ">", "50")).unwrap(),
                Filter::try_from(("f64", ">", "50")).unwrap(),
            ],
            &schema,
            &Schema::empty(),
        )
        .unwrap();
        assert!(!float_only.is_empty());
        assert!(float_only.without_float_filters().is_empty());

        let mixed = FilePruner::new(
            &[
                Filter::try_from(("id", ">", "50")).unwrap(),
                Filter::try_from(("f32", ">", "50")).unwrap(),
                Filter::try_from(("f64", ">", "50")).unwrap(),
            ],
            &schema,
            &Schema::empty(),
        )
        .unwrap();
        let no_float_pruner = mixed.without_float_filters();
        assert!(!no_float_pruner.is_empty());

        let mut matching_id_low_floats = create_stats_with_int_range("id", 60, 80);
        matching_id_low_floats.columns.insert(
            "f32".to_string(),
            ColumnStatistics {
                column_name: "f32".to_string(),
                data_type: DataType::Float32,
                min_value: Some(Arc::new(Float32Array::from(vec![1.0_f32])) as ArrayRef),
                max_value: Some(Arc::new(Float32Array::from(vec![10.0_f32])) as ArrayRef),
            },
        );
        matching_id_low_floats.columns.insert(
            "f64".to_string(),
            ColumnStatistics {
                column_name: "f64".to_string(),
                data_type: DataType::Float64,
                min_value: Some(Arc::new(Float64Array::from(vec![1.0_f64])) as ArrayRef),
                max_value: Some(Arc::new(Float64Array::from(vec![10.0_f64])) as ArrayRef),
            },
        );
        assert!(!mixed.should_include(&matching_id_low_floats));
        assert!(no_float_pruner.should_include(&matching_id_low_floats));

        let low_id = create_stats_with_int_range("id", 1, 10);
        assert!(!no_float_pruner.should_include(&low_id));
    }
}

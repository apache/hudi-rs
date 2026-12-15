// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! What a slice read pushes into the parquet reader from the caller's filters.

use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::{ArrowError, DataType, Schema};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::arrow::arrow_reader::{ArrowPredicateFn, RowFilter, RowSelection, RowSelector};
use parquet::arrow::{ProjectionMask, parquet_to_arrow_schema};
use parquet::file::metadata::ParquetMetaData;

use crate::expr::filter::{Filter, filters_to_row_mask};
use crate::metadata::meta_field::MetaField;
use crate::statistics::{ColumnStatistics, StatisticsContainer, StatsGranularity};
use crate::storage::{PageSelector, RowFilterBuilder, RowGroupSelector};
use crate::table::file_pruner::FilePruner;

/// The caller's filters compiled for the parquet reader: a row-group selector
/// over the footer statistics, a page selector over the page index of the row
/// groups that survive, and a row filter that decodes the filter columns first
/// and the rest only for the rows that pass.
///
/// All are conservative. A file without one of the filter columns gets no
/// row filter, and a row group or page without statistics is kept; the
/// row-level mask the reader applies afterwards still decides every row.
pub(crate) struct FilterPushdown {
    pub row_filter: RowFilterBuilder,
    pub row_groups: RowGroupSelector,
    /// `None` when no filter can be judged by page statistics (every one is
    /// on a float column), so a read does not fetch a page index for nothing.
    pub pages: Option<PageSelector>,
    /// Every filter is on a record key field, which no log record can change,
    /// so the filter may drop base rows before a merge-on-read merge. Always
    /// true for a slice that merges, which keeps only those filters.
    pub mor_pk_safe: bool,
}

/// `table_schema` is the schema the read returns rows in. A file written
/// before a type widening stores a filter column in a narrower type, and a
/// literal compared in that type can disagree with the same comparison in
/// the table's type, so such a file gets nothing pushed.
///
/// A slice that `merges` log records into its base file pushes only the
/// record key filters: a filter on any other column could drop a base row
/// that a log record would have lost to.
pub(crate) fn filter_pushdown(
    filters: &[Filter],
    record_key_fields: &[String],
    table_schema: &Schema,
    merges: bool,
) -> Option<FilterPushdown> {
    let is_key = |filter: &&Filter| {
        filter.field == MetaField::RecordKey.as_ref() || record_key_fields.contains(&filter.field)
    };
    let filters: Vec<Filter> = if merges {
        filters.iter().filter(is_key).cloned().collect()
    } else {
        filters.to_vec()
    };
    if filters.is_empty() {
        return None;
    }
    let mor_pk_safe = filters.iter().all(|filter| is_key(&filter));
    let table_types: Vec<(String, DataType)> = filters
        .iter()
        .map(|filter| {
            let data_type = table_schema
                .field_with_name(&filter.field)
                .map(|f| f.data_type().clone())
                .unwrap_or(DataType::Null);
            (filter.field.clone(), data_type)
        })
        .collect();
    // Every filter column, stored in the file as the table has it.
    let same_types = |file_schema: &Schema, table_types: &[(String, DataType)]| {
        table_types.iter().all(|(name, data_type)| {
            file_schema
                .field_with_name(name)
                .is_ok_and(|f| f.data_type() == data_type)
        })
    };
    let for_rows = filters.clone();
    let row_types = table_types.clone();
    // Checked against the schema the reader decodes with (its embedded Arrow
    // hint included), which is what the predicate sees.
    let row_filter: RowFilterBuilder = Arc::new(move |parquet_schema, read_schema| {
        if !same_types(read_schema, &row_types) {
            return None;
        }
        let root = parquet_schema.root_schema();
        let mut columns: Vec<usize> = for_rows
            .iter()
            .map(|filter| {
                root.get_fields()
                    .iter()
                    .position(|field| field.name() == filter.field)
            })
            .collect::<Option<_>>()?;
        columns.sort_unstable();
        columns.dedup();
        let mask = ProjectionMask::roots(parquet_schema, columns);
        let filters = for_rows.clone();
        let predicate = ArrowPredicateFn::new(mask, move |batch: RecordBatch| {
            filters_to_row_mask(&filters, &batch)
                .map_err(|e| ArrowError::ComputeError(e.to_string()))
        });
        Some(RowFilter::new(vec![Box::new(predicate)]))
    });
    // Statistics leave NaN out of a float column's range, so a range check on
    // one could drop a row group holding NaN; those columns are left to the
    // row filter.
    let for_groups: Vec<Filter> = filters
        .iter()
        .filter(|filter| {
            !matches!(
                table_schema
                    .field_with_name(&filter.field)
                    .map(|f| f.data_type()),
                Ok(DataType::Float16 | DataType::Float32 | DataType::Float64)
            )
        })
        .cloned()
        .collect();
    let group_types = table_types;
    let for_pages = for_groups.clone();
    let page_types = group_types.clone();
    let row_groups: RowGroupSelector = Arc::new(move |metadata: &ParquetMetaData| {
        let file = metadata.file_metadata();
        let schema =
            parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata()).ok()?;
        if !same_types(&schema, &group_types) {
            return None;
        }
        let pruner = FilePruner::new(&for_groups, &schema, &Schema::empty()).ok()?;
        Some(
            (0..metadata.num_row_groups())
                .filter(|&index| {
                    pruner.should_include(&StatisticsContainer::from_row_group(
                        metadata.row_group(index),
                        &schema,
                    ))
                })
                .collect(),
        )
    });
    let pages = (!for_pages.is_empty()).then(|| -> PageSelector {
        Arc::new(move |metadata: &ParquetMetaData, row_groups: &[usize]| {
            let file = metadata.file_metadata();
            let schema =
                parquet_to_arrow_schema(file.schema_descr(), file.key_value_metadata()).ok()?;
            if !same_types(&schema, &page_types) {
                return None;
            }
            page_selection(metadata, &schema, &for_pages, row_groups)
        })
    });
    Some(FilterPushdown {
        row_filter,
        row_groups,
        pages,
        mor_pk_safe,
    })
}

/// Add typed bounds only on base-only reads. The row mask still evaluates every
/// surviving row, including residuals and paths without usable statistics.
pub(super) fn with_variant_predicates(
    ordinary: Option<FilterPushdown>,
    predicates: &[crate::expr::variant::VariantPredicate],
    schema: &Schema,
) -> Option<FilterPushdown> {
    if predicates.is_empty()
        || !predicates.iter().all(|p| {
            schema
                .field_with_name(p.column())
                .is_ok_and(|f| f.has_valid_extension_type::<parquet::variant::VariantType>())
        })
    {
        return ordinary;
    }
    let mut pushdown = ordinary.unwrap_or_else(|| FilterPushdown {
        row_filter: Arc::new(|_, _| None),
        row_groups: Arc::new(|_| None),
        pages: None,
        mor_pk_safe: false,
    });
    pushdown.row_groups = variant_row_groups(predicates.to_vec(), Some(pushdown.row_groups));
    pushdown.mor_pk_safe = false;
    Some(pushdown)
}

pub(super) fn variant_row_groups(
    predicates: Vec<crate::expr::variant::VariantPredicate>,
    existing: Option<RowGroupSelector>,
) -> RowGroupSelector {
    Arc::new(move |metadata| {
        let mut groups = existing
            .as_ref()
            .and_then(|select| select(metadata))
            .unwrap_or_else(|| (0..metadata.num_row_groups()).collect());
        let paths: Vec<_> = predicates
            .iter()
            .filter_map(|p| p.pruning_bounds(metadata))
            .collect();
        groups.retain(|&i| {
            !paths.iter().any(|(path, comparison)| {
                path.bounds(i).is_some_and(|bounds| {
                    bounds.data_type == *comparison.field.data_type()
                        && comparison.rules_out(&bounds)
                })
            })
        });
        Some(groups)
    })
}

/// The rows of `row_groups`, in order, that no page statistics rule out, or
/// `None` when the page index rules out none of them.
///
/// Each filter column is judged on its own pages, since every column cuts its
/// pages at different rows, and a row is kept only when every column keeps the
/// page holding it, matching the AND of the filters. A page is judged by the
/// same [`FilePruner`] that judges files and row groups, over its min and max.
fn page_selection(
    metadata: &ParquetMetaData,
    schema: &Schema,
    filters: &[Filter],
    row_groups: &[usize],
) -> Option<RowSelection> {
    // Without both halves of the page index there is nothing to judge pages by.
    if metadata.column_index().is_none() || metadata.offset_index().is_none() {
        return None;
    }
    let parquet_schema = metadata.file_metadata().schema_descr();
    let mut columns: Vec<&str> = filters.iter().map(|f| f.field.as_str()).collect();
    columns.sort_unstable();
    columns.dedup();
    let judges: Vec<(&str, StatisticsConverter, FilePruner)> = columns
        .into_iter()
        .filter_map(|name| {
            let converter = StatisticsConverter::try_new(name, schema, parquet_schema).ok()?;
            let own: Vec<Filter> = filters
                .iter()
                .filter(|f| f.field == name)
                .cloned()
                .collect();
            let pruner = FilePruner::new(&own, schema, &Schema::empty()).ok()?;
            Some((name, converter, pruner))
        })
        .collect();

    let mut selectors = Vec::new();
    let mut skipped = false;
    for row_group in row_groups {
        let num_rows = usize::try_from(metadata.row_groups().get(*row_group)?.num_rows()).ok()?;
        let mut kept: Option<RowSelection> = None;
        for (name, converter, pruner) in &judges {
            // A column without a usable page index for this row group keeps
            // all of its rows, which leaves the other columns to decide.
            let Some(pages) =
                column_page_selection(metadata, name, converter, pruner, *row_group, num_rows)
            else {
                continue;
            };
            kept = Some(match kept {
                Some(kept) => kept.intersection(&pages),
                None => pages,
            });
        }
        match kept {
            Some(kept) => {
                skipped |= kept.row_count() < num_rows;
                selectors.extend(kept.iter().copied());
            }
            None => selectors.push(RowSelector::select(num_rows)),
        }
    }
    skipped.then(|| RowSelection::from(selectors))
}

/// The rows of one row group that `pruner` keeps, judged page by page on the
/// page statistics of column `name`, or `None` when the column has no usable
/// page index there.
fn column_page_selection(
    metadata: &ParquetMetaData,
    name: &str,
    converter: &StatisticsConverter,
    pruner: &FilePruner,
    row_group: usize,
    num_rows: usize,
) -> Option<RowSelection> {
    let column_index = metadata.column_index()?;
    let offset_index = metadata.offset_index()?;
    let column = converter.parquet_column_index()?;
    let locations = offset_index.get(row_group)?.get(column)?.page_locations();
    let mins = converter
        .data_page_mins(column_index, offset_index, [&row_group])
        .ok()?;
    let maxes = converter
        .data_page_maxes(column_index, offset_index, [&row_group])
        .ok()?;
    if locations.is_empty() || mins.len() != locations.len() || maxes.len() != locations.len() {
        return None;
    }
    let mut pages = Vec::with_capacity(locations.len());
    for (page, location) in locations.iter().enumerate() {
        let start = usize::try_from(location.first_row_index).ok()?;
        let end = match locations.get(page + 1) {
            Some(next) => usize::try_from(next.first_row_index).ok()?,
            None => num_rows,
        };
        let rows = end.checked_sub(start)?;
        // A page's bounds hold its rows as a row group's hold its own, and the
        // pruner reads only the bounds.
        let mut stats = StatisticsContainer::new(StatsGranularity::RowGroup);
        stats.num_rows = i64::try_from(rows).ok();
        stats.columns.insert(
            name.to_string(),
            ColumnStatistics {
                column_name: name.to_string(),
                data_type: mins.data_type().clone(),
                min_value: mins.is_valid(page).then(|| mins.slice(page, 1)),
                max_value: maxes.is_valid(page).then(|| maxes.slice(page, 1)),
            },
        );
        pages.push(if pruner.should_include(&stats) {
            RowSelector::select(rows)
        } else {
            RowSelector::skip(rows)
        });
    }
    Some(RowSelection::from(pages))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::filter::col;
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field};
    use bytes::Bytes;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::{ArrowReaderOptions, ParquetRecordBatchReaderBuilder};
    use parquet::file::metadata::PageIndexPolicy;
    use parquet::file::properties::WriterProperties;

    fn schema() -> Schema {
        Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::Int64, false),
        ])
    }

    /// Ten rows `k00..k09` with values `0..9`, two rows per row group.
    fn parquet_file() -> Bytes {
        let schema = Arc::new(schema());
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    (0..10).map(|i| format!("k{i:02}")).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from_iter_values(0..10)),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(out)
    }

    fn ids_through(pushdown: &FilterPushdown, file: Bytes) -> (Vec<usize>, Vec<String>) {
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        let groups = (pushdown.row_groups)(builder.metadata()).unwrap();
        let filter = (pushdown.row_filter)(builder.parquet_schema(), builder.schema()).unwrap();
        let reader = builder
            .with_row_groups(groups.clone())
            .with_row_filter(filter)
            .build()
            .unwrap();
        let ids = reader
            .map(|b| b.unwrap())
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .map(|v| v.unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        (groups, ids)
    }

    #[test]
    fn test_pushdown_selects_row_groups_and_rows() {
        let file = parquet_file();
        let one = filter_pushdown(
            &[col("id").eq("k05")],
            &["id".to_string()],
            &schema(),
            false,
        )
        .unwrap();
        assert!(one.mor_pk_safe);
        assert_eq!(
            ids_through(&one, file.clone()),
            (vec![2], vec!["k05".to_string()])
        );

        let two =
            filter_pushdown(&[col("id").in_list(["k01", "k08"])], &[], &schema(), false).unwrap();
        assert!(!two.mor_pk_safe);
        assert_eq!(
            ids_through(&two, file.clone()),
            (vec![0, 4], vec!["k01".to_string(), "k08".to_string()])
        );

        let both = filter_pushdown(
            &[col("v").gte("6"), col("id").ne("k07")],
            &[],
            &schema(),
            false,
        )
        .unwrap();
        assert_eq!(
            ids_through(&both, file.clone()),
            (
                vec![3, 4],
                vec!["k06".to_string(), "k08".to_string(), "k09".to_string()]
            )
        );

        let none = filter_pushdown(&[col("v").gt("100")], &[], &schema(), false).unwrap();
        assert_eq!(ids_through(&none, file), (vec![], vec![]));
    }

    /// [`schema`] with a nullable `n`.
    fn paged_schema() -> Schema {
        let mut fields = schema().fields().to_vec();
        fields.push(Arc::new(Field::new("n", DataType::Int64, true)));
        Schema::new(fields)
    }

    /// Forty rows `k00..k39` with values `0..39` in one row group of
    /// four-row pages. `n` is `v` but null on rows 16..20, so its fifth page is
    /// all null and has no min or max.
    fn paged_parquet_file() -> Bytes {
        let schema = Arc::new(paged_schema());
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(
                    (0..40).map(|i| format!("k{i:02}")).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from_iter_values(0..40)),
                Arc::new(Int64Array::from_iter(
                    (0..40).map(|i| (!(16..20).contains(&i)).then_some(i)),
                )),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(4)
            .set_write_batch_size(4)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Bytes::from(out)
    }

    /// The ids a read returns, and the rows it decodes before the row filter,
    /// with the page selection the pushdown picks applied when `pages` is set.
    fn ids_through_pages(
        pushdown: &FilterPushdown,
        file: Bytes,
        pages: bool,
    ) -> (Option<RowSelection>, Vec<String>) {
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            file,
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
        )
        .unwrap();
        let selection = pages
            .then(|| (pushdown.pages.as_ref().unwrap())(builder.metadata(), &[0]))
            .flatten();
        let filter = (pushdown.row_filter)(builder.parquet_schema(), builder.schema()).unwrap();
        let mut builder = builder.with_row_filter(filter);
        if let Some(selection) = selection.clone() {
            builder = builder.with_row_selection(selection);
        }
        let ids = builder
            .build()
            .unwrap()
            .map(|b| b.unwrap())
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .unwrap()
                    .iter()
                    .map(|v| v.unwrap().to_string())
                    .collect::<Vec<_>>()
            })
            .collect();
        (selection, ids)
    }

    /// Pages whose statistics rule out the filter are skipped, each filter
    /// column judged on its own pages and the rows kept where all of them
    /// keep their page, and the rows read are the same either way.
    #[test]
    fn test_pushdown_selects_pages_of_a_row_group() {
        let file = paged_parquet_file();
        let footer = ParquetRecordBatchReaderBuilder::try_new_with_options(
            file.clone(),
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
        )
        .unwrap()
        .metadata()
        .clone();
        assert_eq!(footer.num_row_groups(), 1);
        assert_eq!(
            footer.offset_index().unwrap()[0][0].page_locations().len(),
            10
        );

        let range = filter_pushdown(
            &[col("v").gte("10"), col("v").lt("14")],
            &[],
            &paged_schema(),
            false,
        )
        .unwrap();
        let (selection, ids) = ids_through_pages(&range, file.clone(), true);
        assert_eq!(
            selection.unwrap().iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::skip(8),
                RowSelector::select(8),
                RowSelector::skip(24)
            ]
        );
        assert_eq!(ids, ["k10", "k11", "k12", "k13"]);
        assert_eq!(ids_through_pages(&range, file.clone(), false).1, ids);

        let both = filter_pushdown(
            &[col("id").gte("k13"), col("v").lte("21")],
            &[],
            &paged_schema(),
            false,
        )
        .unwrap();
        let (selection, ids) = ids_through_pages(&both, file.clone(), true);
        assert_eq!(
            selection.unwrap().iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::skip(12),
                RowSelector::select(12),
                RowSelector::skip(16)
            ]
        );
        assert_eq!(ids_through_pages(&both, file.clone(), false).1, ids);
        assert_eq!(ids.len(), 9);

        // A filter every page may match selects nothing away: no opinion.
        let all = filter_pushdown(&[col("v").ne("5")], &[], &paged_schema(), false).unwrap();
        assert!(ids_through_pages(&all, file.clone(), true).0.is_none());

        // Nor without a page index to judge by.
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        assert!((range.pages.as_ref().unwrap())(builder.metadata(), &[0]).is_none());
    }

    /// A page whose filter column is all null has no min or max to judge it
    /// by, so it is kept, and the row filter drops its rows: the rows read are
    /// the same as without the page selection.
    #[test]
    fn test_an_all_null_page_is_kept() {
        let file = paged_parquet_file();
        let footer = ParquetRecordBatchReaderBuilder::try_new_with_options(
            file.clone(),
            ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
        )
        .unwrap()
        .metadata()
        .clone();
        let n = footer
            .file_metadata()
            .schema_descr()
            .columns()
            .iter()
            .position(|c| c.name() == "n")
            .unwrap();
        let pages = footer.offset_index().unwrap()[0][n].page_locations();
        assert_eq!(pages.len(), 10);
        assert_eq!(pages[4].first_row_index, 16);
        let column_index = &footer.column_index().unwrap()[0][n];
        assert!(column_index.is_null_page(4), "the fifth page is all null");

        // Pages 0..7 hold n < 28 and are ruled out, but for the all-null one.
        let high = filter_pushdown(&[col("n").gte("30")], &[], &paged_schema(), false).unwrap();
        let (selection, ids) = ids_through_pages(&high, file.clone(), true);
        assert_eq!(
            selection.unwrap().iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::skip(16),
                RowSelector::select(4),
                RowSelector::skip(8),
                RowSelector::select(12),
            ]
        );
        let expected: Vec<String> = (30..40).map(|i| format!("k{i:02}")).collect();
        assert_eq!(ids, expected);
        assert_eq!(ids_through_pages(&high, file.clone(), false).1, ids);

        // Beside a filter on another column, the null page is still kept
        // where that column keeps its rows.
        let both = filter_pushdown(
            &[col("v").gte("12"), col("v").lt("24"), col("n").ne("13")],
            &[],
            &paged_schema(),
            false,
        )
        .unwrap();
        let (selection, ids) = ids_through_pages(&both, file.clone(), true);
        assert_eq!(
            selection.unwrap().iter().copied().collect::<Vec<_>>(),
            vec![
                RowSelector::skip(12),
                RowSelector::select(12),
                RowSelector::skip(16),
            ]
        );
        let expected: Vec<String> = [12, 14, 15, 20, 21, 22, 23]
            .iter()
            .map(|i| format!("k{i:02}"))
            .collect();
        assert_eq!(ids, expected);
        assert_eq!(ids_through_pages(&both, file, false).1, ids);
    }

    /// Page statistics leave NaN out as row-group statistics do, so a pushdown
    /// whose every filter is on a float column has no page selector, and a read
    /// fetches no page index for it. One other filter brings it back.
    #[test]
    fn test_float_only_filters_select_no_pages() {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("f", DataType::Float64, false),
        ]);
        let floats = filter_pushdown(&[col("f").gt("1.5")], &[], &schema, false).unwrap();
        assert!(floats.pages.is_none());
        let mixed = filter_pushdown(
            &[col("f").gt("1.5"), col("id").eq("k1")],
            &[],
            &schema,
            false,
        )
        .unwrap();
        assert!(mixed.pages.is_some());
    }

    /// A slice that merges keeps only the record key half of a mixed filter.
    #[test]
    fn test_a_merging_slice_pushes_only_record_key_filters() {
        let file = parquet_file();
        let keys = ["id".to_string()];
        let mixed = [col("id").in_list(["k01", "k08"]), col("v").eq("8")];

        let merging = filter_pushdown(&mixed, &keys, &schema(), true).unwrap();
        assert!(merging.mor_pk_safe);
        assert_eq!(
            ids_through(&merging, file.clone()),
            (vec![0, 4], vec!["k01".to_string(), "k08".to_string()])
        );
        let plain = filter_pushdown(&mixed, &keys, &schema(), false).unwrap();
        assert!(!plain.mor_pk_safe);
        assert_eq!(
            ids_through(&plain, file),
            (vec![4], vec!["k08".to_string()])
        );
        assert!(filter_pushdown(&[col("v").eq("8")], &keys, &schema(), true).is_none());
    }

    /// A file holding a filter column in another type than the table (a file
    /// from before a widening) gets nothing pushed, and a float column gets no
    /// row-group pruning.
    #[test]
    fn test_pushdown_skips_a_narrower_file_type_and_float_statistics() {
        let file = parquet_file();
        let wide = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::Decimal128(20, 0), false),
        ]);
        let pushdown = filter_pushdown(&[col("v").gt("5")], &[], &wide, false).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
        assert!((pushdown.row_filter)(builder.parquet_schema(), builder.schema()).is_none());
        assert!((pushdown.row_groups)(builder.metadata()).is_none());

        let floats = Schema::new(vec![
            Field::new("id", DataType::Utf8, false),
            Field::new("v", DataType::Float64, false),
        ]);
        let pushdown = filter_pushdown(
            &[col("v").gt("5"), col("id").eq("k01")],
            &[],
            &floats,
            false,
        )
        .unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        // The file stores `v` as Int64, so the type check skips the file; with
        // a Float64 file the selector would still ignore the `v` filter.
        assert!((pushdown.row_groups)(builder.metadata()).is_none());
    }

    /// A column the file does not have gets no row filter and no row-group
    /// pruning; the reader's mask still handles it.
    #[test]
    fn test_pushdown_skips_a_column_the_file_lacks() {
        let file = parquet_file();
        let pushdown = filter_pushdown(&[col("missing").eq("x")], &[], &schema(), false).unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        assert!((pushdown.row_filter)(builder.parquet_schema(), builder.schema()).is_none());
        // No opinion on row groups either: the reader fetches them all.
        assert!((pushdown.row_groups)(builder.metadata()).is_none());
        assert!(filter_pushdown(&[], &[], &schema(), false).is_none());
    }
}

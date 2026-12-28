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

//! The [`Filter`] type and helpers to build and evaluate filters.

use crate::Result;
use crate::error::CoreError;
use crate::expr::ExprOperator;
use crate::statistics::ColumnStatistics;
use arrow_arith::boolean;
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type};
use arrow_array::{Array, ArrayAccessor, ArrayRef, BooleanArray, Datum, Scalar, StringArray};
use arrow_buffer::BooleanBuffer;
use arrow_cast::{CastOptions, cast_with_options};
use arrow_ord::cmp::{eq, gt, gt_eq, lt, lt_eq, neq};
use arrow_schema::{DataType, Field, Schema};
use std::collections::HashSet;
use std::str::FromStr;
use std::sync::Arc;

/// A comparison of one column against one or more values, such as `city = 'sf'`.
///
/// Values are kept as strings and cast to the column's Arrow type when the filter is evaluated.
/// Build one with [`Filter::new`], from a `(field, operator, value)` tuple with
/// `Filter::try_from`, or with [`col`].
#[derive(Debug, Clone)]
pub struct Filter {
    /// Column name.
    pub field: String,
    /// Comparison operator.
    pub operator: ExprOperator,
    /// Values to compare against: exactly one, or for `IN` / `NOT IN` a list that is
    /// non-empty from [`Filter::new`] but may be empty from the [`col`] builders.
    pub values: Vec<String>,
}

impl Filter {
    /// Creates a filter, checking the number of values against the operator.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Schema`] when `IN` / `NOT IN` gets no values, or another
    /// operator does not get exactly one.
    pub fn new(field: String, operator: ExprOperator, values: Vec<String>) -> Result<Self> {
        if operator.is_multi_value() {
            if values.is_empty() {
                return Err(CoreError::Schema(format!(
                    "{operator} operator requires at least one value for field '{field}'"
                )));
            }
        } else if values.len() != 1 {
            return Err(CoreError::Schema(format!(
                "Operator {operator} requires exactly one value for field '{field}', got {}",
                values.len()
            )));
        }
        Ok(Self {
            field,
            operator,
            values,
        })
    }
}

impl Filter {
    /// The single value of a filter whose operator takes exactly one.
    ///
    /// The fields are public, so a filter built without [`Filter::new`] can hold any
    /// number of values; this checks the count instead of indexing `values[0]`.
    ///
    /// # Errors
    ///
    /// Returns [`CoreError::Schema`] when `values` does not hold exactly one value.
    pub(crate) fn single_value(&self) -> Result<&str> {
        match self.values.as_slice() {
            [value] => Ok(value),
            _ => Err(CoreError::Schema(format!(
                "Operator {} requires exactly one value for field '{}', got {}",
                self.operator,
                self.field,
                self.values.len()
            ))),
        }
    }

    /// The filter with its operator negated (see [`ExprOperator::negate`]).
    pub fn negate(&self) -> Option<Self> {
        self.operator.negate().map(|op| Self {
            operator: op,
            ..self.clone()
        })
    }
}

impl From<Filter> for (String, String, String) {
    fn from(filter: Filter) -> Self {
        let value_str = if filter.operator.is_multi_value() {
            filter
                .values
                .iter()
                .map(|v| escape_in_value(v))
                .collect::<Vec<_>>()
                .join(",")
        } else {
            filter.values.first().cloned().unwrap_or_default()
        };
        (filter.field, filter.operator.to_string(), value_str)
    }
}

impl TryFrom<(&str, &str, &str)> for Filter {
    type Error = CoreError;

    fn try_from(binary_expr_tuple: (&str, &str, &str)) -> Result<Self, Self::Error> {
        let (field, operator_str, field_value) = binary_expr_tuple;
        let field = field.to_string();
        let operator = ExprOperator::from_str(operator_str)?;
        let values = if operator.is_multi_value() {
            split_in_values(field_value)
        } else {
            vec![field_value.to_string()]
        };
        Filter::new(field, operator, values)
    }
}

/// Split a multi-value (`IN` / `NOT IN`) value string on unescaped commas, then
/// trim each segment. `\,` is a literal comma; `\\` is a literal backslash; any
/// other backslash is preserved as-is so callers that don't use escapes are not
/// surprised. Empty segments after trimming are dropped — the cardinality check
/// in [`Filter::new`] enforces at least one value.
///
/// Symmetric with [`escape_in_value`] used by `From<Filter> for (String, String, String)`,
/// so a round-trip preserves values that contain commas or backslashes.
fn split_in_values(s: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.peek() {
                Some(&',') => {
                    chars.next();
                    current.push(',');
                }
                Some(&'\\') => {
                    chars.next();
                    current.push('\\');
                }
                _ => current.push('\\'),
            }
        } else if c == ',' {
            let trimmed = current.trim().to_string();
            if !trimmed.is_empty() {
                out.push(trimmed);
            }
            current.clear();
        } else {
            current.push(c);
        }
    }
    let trimmed = current.trim().to_string();
    if !trimmed.is_empty() {
        out.push(trimmed);
    }
    out
}

/// Escape backslash and comma so a value can survive a round trip through the
/// `(String, String, String)` tuple form used for `IN` / `NOT IN`.
fn escape_in_value(v: &str) -> String {
    let mut out = String::with_capacity(v.len());
    for c in v.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            ',' => out.push_str("\\,"),
            other => out.push(other),
        }
    }
    out
}

/// Parses `(field, operator, value)` tuples into filters, as `Filter::try_from` does.
///
/// For `IN` / `NOT IN` the value is a comma-separated list whose items are trimmed of
/// surrounding whitespace; `\,` is a literal comma and `\\` a literal backslash. To match
/// values exactly, build the filter with [`Filter::new`] or [`col`] instead.
pub fn from_str_tuples<I, S>(tuples: I) -> Result<Vec<Filter>>
where
    I: IntoIterator<Item = (S, S, S)>,
    S: AsRef<str>,
{
    tuples
        .into_iter()
        .map(|t| Filter::try_from((t.0.as_ref(), t.1.as_ref(), t.2.as_ref())))
        .collect()
}

/// Evaluate a slice of [`Filter`]s against a [`RecordBatch`](arrow_array::RecordBatch) and return a row-level mask
/// where `true` indicates the row should be retained.
///
/// This is a low-level primitive: filters whose field is not present in the batch are
/// skipped silently. Callers that want strict-on-unknown-column behavior must call
/// [`validate_fields_against_schemas`] before invoking this function (this is what
/// the file-group reader paths do).
///
/// All applicable filters are evaluated as row-level predicates and ANDed together.
pub fn filters_to_row_mask(
    filters: &[Filter],
    batch: &arrow_array::RecordBatch,
) -> Result<BooleanArray> {
    let num_rows = batch.num_rows();
    let mut mask: Option<BooleanArray> = None;
    for filter in filters {
        let Some(column) = batch.column_by_name(&filter.field) else {
            continue;
        };
        let schemable = SchemableFilter::try_from((filter.clone(), batch.schema().as_ref()))?;
        let column_mask = schemable.apply_comparison(column)?;
        mask = Some(match mask {
            Some(prev) => boolean::and(&prev, &column_mask)?,
            None => column_mask,
        });
    }
    Ok(mask.unwrap_or_else(|| BooleanArray::from(vec![true; num_rows])))
}

/// [`filters_to_row_mask`] that refuses a filter on a column `batch` does not have.
///
/// A write that deletes or updates the rows a filter matches uses this, so a column
/// missing from the rows is an error rather than a filter that matches every row.
pub(crate) fn filters_to_row_mask_strict(
    filters: &[Filter],
    batch: &arrow_array::RecordBatch,
) -> Result<BooleanArray> {
    validate_fields_against_schemas(filters, [batch.schema().as_ref()])?;
    filters_to_row_mask(filters, batch)
}

/// Error if any [`Filter`] targets a column not present in any of the provided schemas.
///
/// This is the strict counterpart to [`filters_to_row_mask`], which silently skips
/// missing columns. Pass one schema for the file-group-reader case (validate against
/// the read batch). Pass multiple — e.g. data schema + partition schema — at the
/// table layer, where partition columns may be valid filter targets even when not
/// physically present in the data schema. Failing fast prevents typos like
/// `("rder_id", "=", "x")` from becoming silent no-ops.
pub fn validate_fields_against_schemas<'a, I>(filters: &[Filter], schemas: I) -> Result<()>
where
    I: IntoIterator<Item = &'a Schema>,
{
    use std::collections::HashSet;
    let mut valid: HashSet<&str> = HashSet::new();
    for schema in schemas {
        valid.extend(schema.fields().iter().map(|f| f.name().as_str()));
    }
    for filter in filters {
        if !valid.contains(filter.field.as_str()) {
            return Err(CoreError::Schema(format!(
                "Filter field '{}' not found in schema",
                filter.field
            )));
        }
    }
    Ok(())
}

/// A column to build [`Filter`]s on; see [`col`].
///
/// The builders do not check the number of values, so an empty
/// [`in_list`](Self::in_list) is not rejected here the way [`Filter::new`] rejects it. Instead
/// it is defined: `IN ()` matches no row and `NOT IN ()` matches every row.
pub struct FilterField {
    /// Column name.
    pub name: String,
}

impl FilterField {
    /// Creates a field for the column `name`.
    pub fn new(name: impl Into<String>) -> Self {
        Self { name: name.into() }
    }

    /// The column name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `field = value`
    pub fn eq(&self, value: impl Into<String>) -> Filter {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::Eq,
            values: vec![value.into()],
        }
    }

    /// `field != value`
    pub fn ne(&self, value: impl Into<String>) -> Filter {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::Ne,
            values: vec![value.into()],
        }
    }

    /// `field < value`
    pub fn lt(&self, value: impl Into<String>) -> Filter {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::Lt,
            values: vec![value.into()],
        }
    }

    /// `field <= value`
    pub fn lte(&self, value: impl Into<String>) -> Filter {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::Lte,
            values: vec![value.into()],
        }
    }

    /// `field > value`
    pub fn gt(&self, value: impl Into<String>) -> Filter {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::Gt,
            values: vec![value.into()],
        }
    }

    /// `field >= value`
    pub fn gte(&self, value: impl Into<String>) -> Filter {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::Gte,
            values: vec![value.into()],
        }
    }

    /// `field IN (values)`
    pub fn in_list<I, S>(&self, values: I) -> Filter
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::In,
            values: values.into_iter().map(|v| v.into()).collect(),
        }
    }

    /// `field NOT IN (values)`
    pub fn not_in_list<I, S>(&self, values: I) -> Filter
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Filter {
            field: self.name.clone(),
            operator: ExprOperator::NotIn,
            values: values.into_iter().map(|v| v.into()).collect(),
        }
    }
}

/// Starts a [`Filter`] on the column `name`.
///
/// ```
/// use hudi_core::expr::filter::col;
///
/// let filter = col("city").in_list(["sf", "nyc"]);
/// assert_eq!(filter.values, vec!["sf", "nyc"]);
/// ```
pub fn col(name: impl Into<String>) -> FilterField {
    FilterField::new(name)
}

/// A [`Filter`] resolved against a schema, with its values cast to the column's type.
///
/// Created with `SchemableFilter::try_from((filter, &schema))`, which fails with
/// [`CoreError::Schema`] when the column is missing or a value cannot be cast, and
/// with [`CoreError::Unsupported`] when the column is a Variant.
#[derive(Debug, Clone)]
pub struct SchemableFilter {
    /// The schema field the filter applies to.
    pub field: Field,
    /// Comparison operator.
    pub operator: ExprOperator,
    /// Values cast to the field's data type.
    pub values: Vec<Scalar<ArrayRef>>,
}

impl TryFrom<(Filter, &Schema)> for SchemableFilter {
    type Error = CoreError;

    fn try_from((filter, schema): (Filter, &Schema)) -> Result<Self, Self::Error> {
        let field_name = filter.field.as_str();
        let arrow_field = schema.field_with_name(field_name).map_err(|e| {
            CoreError::Schema(format!("Field {field_name} not found in schema: {e:?}"))
        })?;
        if arrow_field
            .try_extension_type::<parquet::variant::VariantType>()
            .is_ok()
        {
            return Err(CoreError::Unsupported(format!(
                "Filtering on Variant column '{field_name}' is not supported"
            )));
        }
        if !filter.operator.is_multi_value() {
            filter.single_value()?;
        }

        let values: Result<Vec<_>> = filter
            .values
            .iter()
            .map(|v| {
                let value = Self::cast_value(&[v.as_str()], arrow_field.data_type())?.into_inner();
                Ok(Scalar::new(normalize_floats(&value).unwrap_or(value)))
            })
            .collect();

        Ok(SchemableFilter {
            field: arrow_field.clone(),
            operator: filter.operator,
            values: values?,
        })
    }
}

impl SchemableFilter {
    /// Casts a string value to `data_type`, failing with [`CoreError::Schema`] rather than
    /// producing a null when the value does not parse.
    pub fn cast_value(value: &[&str; 1], data_type: &DataType) -> Result<Scalar<ArrayRef>> {
        let cast_options = CastOptions {
            safe: false,
            format_options: Default::default(),
        };

        let value = StringArray::from(Vec::from(value));

        Ok(Scalar::new(
            cast_with_options(&value, data_type, &cast_options)
                .map_err(|e| CoreError::Schema(format!("Unable to cast {data_type:?}: {e:?}")))?,
        ))
    }

    /// Evaluates the filter against `value` (typically a column), returning `true` for rows
    /// that match.
    ///
    /// An empty `IN` list matches no row and an empty `NOT IN` list matches every row.
    ///
    /// Floats compare as in Spark SQL: -0.0 equals 0.0, and NaN equals NaN and is above every
    /// other value.
    ///
    /// # Panics
    ///
    /// Panics if [`values`](Self::values) is empty for any other operator, which
    /// `SchemableFilter::try_from` rules out.
    pub fn apply_comparison(&self, value: &dyn Datum) -> Result<BooleanArray> {
        let (array, is_scalar) = value.get();
        match normalize_floats(array) {
            Some(floats) if is_scalar => self.compare(&Scalar::new(floats)),
            Some(floats) => self.compare(&floats),
            None => self.compare(value),
        }
    }

    fn compare(&self, value: &dyn Datum) -> Result<BooleanArray> {
        match self.operator {
            ExprOperator::Eq => eq(value, &self.values[0]),
            ExprOperator::Ne => neq(value, &self.values[0]),
            ExprOperator::Lt => lt(value, &self.values[0]),
            ExprOperator::Lte => lt_eq(value, &self.values[0]),
            ExprOperator::Gt => gt(value, &self.values[0]),
            ExprOperator::Gte => gt_eq(value, &self.values[0]),
            ExprOperator::In | ExprOperator::NotIn if self.values.is_empty() => {
                let len = if value.get().1 {
                    1
                } else {
                    value.get().0.len()
                };
                Ok(BooleanArray::from(vec![
                    self.operator == ExprOperator::NotIn;
                    len
                ]))
            }
            ExprOperator::In => {
                if let Some(mask) = self.string_membership(value, false) {
                    return Ok(mask);
                }
                // IN: value == values[0] OR value == values[1] OR ...
                let mut result = eq(value, &self.values[0])?;
                for filter_value in &self.values[1..] {
                    let comparison = eq(value, filter_value)?;
                    result = boolean::or(&result, &comparison)?;
                }
                Ok(result)
            }
            ExprOperator::NotIn => {
                if let Some(mask) = self.string_membership(value, true) {
                    return Ok(mask);
                }
                // NOT IN: value != values[0] AND value != values[1] AND ...
                let mut result = neq(value, &self.values[0])?;
                for filter_value in &self.values[1..] {
                    let comparison = neq(value, filter_value)?;
                    result = boolean::and(&result, &comparison)?;
                }
                Ok(result)
            }
        }
        .map_err(|e| e.into())
    }

    /// `IN` / `NOT IN` over a string column as one hash set probe per row.
    ///
    /// The comparison chain above costs a pass over the column per value, so a
    /// key lookup slows down with the number of keys asked for. `None` for a
    /// non-string column, which keeps the chain. A null row is null either
    /// way, as the comparison kernels leave it.
    fn string_membership(&self, value: &dyn Datum, negate: bool) -> Option<BooleanArray> {
        // One value is one kernel pass; the set only pays off past that.
        if self.values.len() < 2 {
            return None;
        }
        let (column, _) = value.get();
        // The values were cast to the column's own string type.
        fn first_str(array: &dyn arrow_array::Array) -> Option<&str> {
            if let Some(a) = array.as_string_opt::<i32>() {
                Some(a.value(0))
            } else if let Some(a) = array.as_string_opt::<i64>() {
                Some(a.value(0))
            } else {
                array.as_string_view_opt().map(|a| a.value(0))
            }
        }
        // With std's SipHash the probe loses to the chain below about ten values.
        let set: HashSet<&str, foldhash::fast::RandomState> = self
            .values
            .iter()
            .map(|scalar| first_str(scalar.get().0))
            .collect::<Option<_>>()?;
        fn probe<'a>(
            column: impl ArrayAccessor<Item = &'a str>,
            set: &HashSet<&str, foldhash::fast::RandomState>,
            negate: bool,
        ) -> BooleanArray {
            let values = BooleanBuffer::collect_bool(column.len(), |row| {
                set.contains(column.value(row)) != negate
            });
            BooleanArray::new(values, column.nulls().cloned())
        }
        if let Some(column) = column.as_string_opt::<i32>() {
            Some(probe(column, &set, negate))
        } else if let Some(column) = column.as_string_opt::<i64>() {
            Some(probe(column, &set, negate))
        } else {
            column
                .as_string_view_opt()
                .map(|column| probe(column, &set, negate))
        }
    }
}

/// `values` with -0.0 as 0.0 and every NaN as one positive NaN, or `None` if they are not floats.
///
/// The comparison kernels follow IEEE 754 `totalOrder`, which puts -0.0 below 0.0, and a NaN
/// with its sign bit set, such as the result of 0.0 / 0.0 on x86, below every number.
fn normalize_floats(values: &dyn Array) -> Option<ArrayRef> {
    macro_rules! normalize {
        ($arrow_type:ty, $float:ty) => {
            Some(Arc::new(
                values
                    .as_primitive::<$arrow_type>()
                    .unary::<_, $arrow_type>(|v| {
                        if v.is_nan() {
                            <$float>::NAN.abs()
                        } else if v == 0.0 {
                            0.0
                        } else {
                            v
                        }
                    }),
            ))
        };
    }
    match values.data_type() {
        DataType::Float32 => normalize!(Float32Type, f32),
        DataType::Float64 => normalize!(Float64Type, f64),
        _ => None,
    }
}

impl SchemableFilter {
    /// Whether these column bounds prove that no row can satisfy this filter.
    pub(crate) fn rules_out(&self, col_stats: &ColumnStatistics) -> bool {
        let min = &col_stats.min_value;
        let max = &col_stats.max_value;

        // IN/NOT IN carry multiple values and are handled separately
        match self.operator {
            ExprOperator::In => return self.can_prune_in(min, max),
            ExprOperator::NotIn => return self.can_prune_not_in(min, max),
            _ => {}
        }

        // Get the filter value as an ArrayRef
        let filter_array = self
            .values
            .first()
            .and_then(|v| Self::extract_value_array(v));
        let Some(filter_value) = filter_array else {
            return false; // Cannot extract value, don't prune
        };

        match self.operator {
            ExprOperator::Eq => {
                // Prune if: value < min OR value > max
                self.can_prune_eq(&filter_value, min, max)
            }
            ExprOperator::Ne => {
                // Prune if: min = max = value (all rows equal the excluded value)
                self.can_prune_ne(&filter_value, min, max)
            }
            ExprOperator::Lt => {
                // Prune if: min >= value (all values are >= the threshold)
                self.can_prune_lt(&filter_value, min)
            }
            ExprOperator::Lte => {
                // Prune if: min > value
                self.can_prune_lte(&filter_value, min)
            }
            ExprOperator::Gt => {
                // Prune if: max <= value (all values are <= the threshold)
                self.can_prune_gt(&filter_value, max)
            }
            ExprOperator::Gte => {
                // Prune if: max < value
                self.can_prune_gte(&filter_value, max)
            }
            ExprOperator::In | ExprOperator::NotIn => {
                unreachable!("Multi-value operators are handled above")
            }
        }
    }

    /// Prune for `col IN (v1, v2, ...)`: prune if every value is outside [min, max]
    fn can_prune_in(&self, min: &Option<ArrayRef>, max: &Option<ArrayRef>) -> bool {
        // Need both min and max to make this decision
        if min.is_none() || max.is_none() || self.values.is_empty() {
            return false;
        }

        // Prune if every value in the list is outside [min, max]
        self.values.iter().all(|value| {
            let Some(value_array) = Self::extract_value_array(value) else {
                return false;
            };
            self.can_prune_eq(&value_array, min, max)
        })
    }

    /// Prune for `col NOT IN (v1, v2, ...)`: prune if min = max = value for one of the excluded values
    fn can_prune_not_in(&self, min: &Option<ArrayRef>, max: &Option<ArrayRef>) -> bool {
        // `col NOT IN (v1, v2, ...)` is `col != v1 AND col != v2 AND ...`.
        // The file can be pruned if any single `!=` term proves no rows can match.
        self.values.iter().any(|value| {
            Self::extract_value_array(value)
                .is_some_and(|value| self.can_prune_ne(&value, min, max))
        })
    }

    /// Prune for `col = value`: prune if value < min OR value > max
    fn can_prune_eq(
        &self,
        value: &ArrayRef,
        min: &Option<ArrayRef>,
        max: &Option<ArrayRef>,
    ) -> bool {
        // Need both min and max to make this decision
        let Some(min_val) = min else {
            return false;
        };
        let Some(max_val) = max else {
            return false;
        };

        // Prune if value < min OR value > max
        let value_lt_min = lt(value, min_val).map(|r| r.value(0)).unwrap_or(false);
        let value_gt_max = gt(value, max_val).map(|r| r.value(0)).unwrap_or(false);

        value_lt_min || value_gt_max
    }

    /// Prune for `col != value`: prune if min = max = value
    fn can_prune_ne(
        &self,
        value: &ArrayRef,
        min: &Option<ArrayRef>,
        max: &Option<ArrayRef>,
    ) -> bool {
        // Need both min and max to make this decision
        let Some(min_val) = min else {
            return false;
        };
        let Some(max_val) = max else {
            return false;
        };

        // Prune only if min = max = value (all rows have the excluded value)
        let min_eq_max = eq(min_val, max_val).map(|r| r.value(0)).unwrap_or(false);
        let min_eq_value = eq(min_val, value).map(|r| r.value(0)).unwrap_or(false);

        min_eq_max && min_eq_value
    }

    /// Prune for `col < value`: prune if min >= value
    fn can_prune_lt(&self, value: &ArrayRef, min: &Option<ArrayRef>) -> bool {
        let Some(min_val) = min else {
            return false;
        };

        // Prune if min >= value
        gt_eq(min_val, value).map(|r| r.value(0)).unwrap_or(false)
    }

    /// Prune for `col <= value`: prune if min > value
    fn can_prune_lte(&self, value: &ArrayRef, min: &Option<ArrayRef>) -> bool {
        let Some(min_val) = min else {
            return false;
        };

        // Prune if min > value
        gt(min_val, value).map(|r| r.value(0)).unwrap_or(false)
    }

    /// Prune for `col > value`: prune if max <= value
    fn can_prune_gt(&self, value: &ArrayRef, max: &Option<ArrayRef>) -> bool {
        let Some(max_val) = max else {
            return false;
        };

        // Prune if max <= value
        lt_eq(max_val, value).map(|r| r.value(0)).unwrap_or(false)
    }

    /// Prune for `col >= value`: prune if max < value
    fn can_prune_gte(&self, value: &ArrayRef, max: &Option<ArrayRef>) -> bool {
        let Some(max_val) = max else {
            return false;
        };

        // Prune if max < value
        lt(max_val, value).map(|r| r.value(0)).unwrap_or(false)
    }

    /// Extracts a single filter value as an ArrayRef.
    fn extract_value_array(value: &Scalar<ArrayRef>) -> Option<ArrayRef> {
        let (array, is_scalar) = value.get();
        if array.is_empty() {
            return None;
        }
        // Only use scalar values or single-element arrays for min/max pruning.
        if is_scalar || array.len() == 1 {
            Some(array.slice(0, 1))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    fn create_test_schema() -> Schema {
        Schema::new(vec![
            Field::new("string_col", DataType::Utf8, false),
            Field::new("int_col", DataType::Int64, false),
        ])
    }

    #[test]
    fn test_filters_to_row_mask_combines_filters_with_and() -> Result<()> {
        let schema = Arc::new(create_test_schema());
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "a"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
            ],
        )
        .unwrap();
        let filters = vec![
            Filter::try_from(("string_col", "=", "a"))?,
            Filter::try_from(("int_col", ">", "1"))?,
        ];
        let mask = filters_to_row_mask(&filters, &batch)?;
        assert_eq!(mask, BooleanArray::from(vec![false, false, true]));
        Ok(())
    }

    #[test]
    fn test_filters_to_row_mask_skips_missing_columns() -> Result<()> {
        let schema = Arc::new(create_test_schema());
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ],
        )
        .unwrap();
        let filters = vec![
            Filter::try_from(("not_in_batch", "=", "x"))?,
            Filter::try_from(("string_col", "=", "a"))?,
        ];
        let mask = filters_to_row_mask(&filters, &batch)?;
        assert_eq!(mask, BooleanArray::from(vec![true, false]));
        let err = filters_to_row_mask_strict(&filters, &batch).unwrap_err();
        assert!(
            matches!(&err, CoreError::Schema(message) if message.contains("not_in_batch")),
            "{err:?}"
        );
        let mask = filters_to_row_mask_strict(&filters[1..], &batch)?;
        assert_eq!(mask, BooleanArray::from(vec![true, false]));
        Ok(())
    }

    #[test]
    fn test_validate_fields_against_schemas() -> Result<()> {
        let schema = create_test_schema();

        // Empty filter list passes (single-schema form).
        assert!(validate_fields_against_schemas(&[], [&schema]).is_ok());

        // All-known fields pass.
        let valid = vec![
            Filter::try_from(("string_col", "=", "x"))?,
            Filter::try_from(("int_col", ">", "1"))?,
        ];
        assert!(validate_fields_against_schemas(&valid, [&schema]).is_ok());

        // Unknown field errors with a Schema error naming the bad column.
        let invalid = vec![
            Filter::try_from(("string_col", "=", "x"))?,
            Filter::try_from(("typo_col", "=", "y"))?,
        ];
        let err = validate_fields_against_schemas(&invalid, [&schema]).unwrap_err();
        assert!(matches!(err, CoreError::Schema(_)));
        assert!(err.to_string().contains("typo_col"));

        // Multi-schema: a filter on a column present in only one of the schemas
        // passes when the union is considered. This mirrors the Table-layer use case
        // where partition fields may not be in the data schema but are still valid
        // filter targets.
        let partition_schema = Schema::new(vec![Field::new("city", DataType::Utf8, false)]);
        let cross_schema_filters = vec![
            Filter::try_from(("string_col", "=", "x"))?, // in data schema only
            Filter::try_from(("city", "=", "sf"))?,      // in partition schema only
        ];
        assert!(
            validate_fields_against_schemas(&cross_schema_filters, [&schema, &partition_schema])
                .is_ok()
        );

        // A filter on a column missing from BOTH schemas still errors.
        let still_invalid = vec![Filter::try_from(("nope", "=", "x"))?];
        let err = validate_fields_against_schemas(&still_invalid, [&schema, &partition_schema])
            .unwrap_err();
        assert!(err.to_string().contains("nope"));

        Ok(())
    }

    #[test]
    fn test_filters_to_row_mask_empty_returns_all_true() -> Result<()> {
        let schema = Arc::new(create_test_schema());
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
                Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            ],
        )
        .unwrap();
        let mask = filters_to_row_mask(&[], &batch)?;
        assert_eq!(mask, BooleanArray::from(vec![true, true]));
        Ok(())
    }

    #[test]
    fn test_schemable_filter_try_from_schema_lookup() -> Result<()> {
        let schema = create_test_schema();

        // Happy path: looks up the field, copies operator, casts values.
        let filter = Filter::new(
            "string_col".to_string(),
            ExprOperator::Eq,
            vec!["test_value".to_string()],
        )?;
        let schemable = SchemableFilter::try_from((filter, &schema))?;
        assert_eq!(schemable.field.name(), "string_col");
        assert_eq!(schemable.field.data_type(), &DataType::Utf8);
        assert_eq!(schemable.operator, ExprOperator::Eq);

        // Error path: unknown column.
        let invalid = Filter::new(
            "non_existent".to_string(),
            ExprOperator::Eq,
            vec!["value".to_string()],
        )?;
        assert!(SchemableFilter::try_from((invalid, &schema)).is_err());

        Ok(())
    }

    #[test]
    fn test_schemable_filter_rejects_variant_column() -> Result<()> {
        let variant = Field::new(
            "v",
            DataType::Struct(
                vec![
                    Field::new("metadata", DataType::Binary, false),
                    Field::new("value", DataType::Binary, false),
                ]
                .into(),
            ),
            true,
        )
        .with_extension_type(parquet::variant::VariantType);
        let schema = Schema::new(vec![variant]);
        let filter = Filter::new("v".to_string(), ExprOperator::Eq, vec!["x".to_string()])?;
        let err = SchemableFilter::try_from((filter, &schema)).unwrap_err();
        assert!(
            matches!(&err, CoreError::Unsupported(msg) if msg.contains("Variant column 'v'")),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn test_filter_in_empty_values_error() -> Result<()> {
        // IN operator with empty values should error at construction
        let result = Filter::new("int_col".to_string(), ExprOperator::In, vec![]);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("at least one value")
        );

        // NOT IN operator with empty values should also error at construction
        let result = Filter::new("int_col".to_string(), ExprOperator::NotIn, vec![]);
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("at least one value")
        );

        Ok(())
    }

    #[test]
    fn test_schemable_filter_rejects_wrong_value_count_for_single_value_operator() {
        let schema = create_test_schema();
        for values in [vec![], vec!["1".to_string(), "2".to_string()]] {
            let filter = Filter {
                field: "int_col".to_string(),
                operator: ExprOperator::Eq,
                values,
            };
            let err = SchemableFilter::try_from((filter, &schema)).unwrap_err();
            assert!(
                err.to_string().contains("requires exactly one value"),
                "unexpected error: {err}"
            );
        }
    }

    #[test]
    fn test_schemable_filter_accepts_struct_literal_empty_in() -> Result<()> {
        let schema = create_test_schema();
        let filter = Filter {
            field: "int_col".to_string(),
            operator: ExprOperator::In,
            values: vec![],
        };
        let schemable = SchemableFilter::try_from((filter, &schema))?;
        let mask = schemable.apply_comparison(&Int64Array::from(vec![1, 2]))?;
        assert_eq!(mask, BooleanArray::from(vec![false, false]));
        Ok(())
    }

    #[test]
    fn test_empty_in_list_builders_do_not_panic() -> Result<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("string_col", DataType::Utf8, true),
            Field::new("int_col", DataType::Int64, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(StringArray::from(vec![Some("a"), None])) as ArrayRef,
                Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef,
            ],
        )
        .unwrap();
        for column in ["int_col", "string_col"] {
            let none = Vec::<String>::new();
            let mask = filters_to_row_mask(&[col(column).in_list(none.clone())], &batch)?;
            assert_eq!(mask, BooleanArray::from(vec![false, false]));
            let mask = filters_to_row_mask(&[col(column).not_in_list(none)], &batch)?;
            assert_eq!(mask, BooleanArray::from(vec![true, true]));
        }
        Ok(())
    }

    #[test]
    fn test_schemable_filter_cast_value() -> Result<()> {
        // Test casting to string
        let string_value = SchemableFilter::cast_value(&["test"], &DataType::Utf8)?;
        assert_eq!(string_value.get().0.len(), 1);

        // Test casting to integer
        let int_value = SchemableFilter::cast_value(&["42"], &DataType::Int64)?;
        assert_eq!(int_value.get().0.len(), 1);

        // Test invalid integer cast
        let result = SchemableFilter::cast_value(&["not_a_number"], &DataType::Int64);
        assert!(result.is_err());

        Ok(())
    }

    /// `IN` and `NOT IN` on a string column take the hash set path; a null row
    /// stays null, and the result matches the comparison chain the other
    /// column types still use.
    #[test]
    fn test_in_on_string_columns_matches_the_comparison_chain() -> Result<()> {
        use arrow_array::{LargeStringArray, StringViewArray};
        let values = vec![Some("a"), Some("b"), None, Some("c"), Some("a")];
        let expected_in =
            BooleanArray::from(vec![Some(true), Some(false), None, Some(true), Some(true)]);
        let expected_not_in = BooleanArray::from(vec![
            Some(false),
            Some(true),
            None,
            Some(false),
            Some(false),
        ]);
        for data_type in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            let column: ArrayRef = match data_type {
                DataType::Utf8 => Arc::new(StringArray::from(values.clone())),
                DataType::LargeUtf8 => Arc::new(LargeStringArray::from(values.clone())),
                _ => Arc::new(StringViewArray::from(values.clone())),
            };
            let schema = Schema::new(vec![Field::new("s", data_type.clone(), true)]);
            let in_filter =
                SchemableFilter::try_from((col("s").in_list(["a", "c", "zz"]), &schema))?;
            assert!(
                in_filter.string_membership(&column, false).is_some(),
                "{data_type} takes the set path"
            );
            assert_eq!(
                in_filter.apply_comparison(&column)?,
                expected_in,
                "{data_type}"
            );
            let not_in_filter =
                SchemableFilter::try_from((col("s").not_in_list(["a", "c", "zz"]), &schema))?;
            assert_eq!(
                not_in_filter.apply_comparison(&column)?,
                expected_not_in,
                "{data_type}"
            );
        }
        // A single value stays on the kernel, and a non-string column keeps
        // the comparison chain.
        let schema = create_test_schema();
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
        let single = SchemableFilter::try_from((col("string_col").in_list(["a"]), &schema))?;
        assert!(single.string_membership(&strings, false).is_none());
        assert_eq!(
            single.apply_comparison(&strings)?,
            BooleanArray::from(vec![true, false])
        );
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(40), None, Some(60)]));
        let filter = SchemableFilter::try_from((col("int_col").in_list(["40", "60"]), &schema))?;
        assert!(filter.string_membership(&ints, false).is_none());
        assert_eq!(
            filter.apply_comparison(&ints)?,
            BooleanArray::from(vec![Some(true), None, Some(true)])
        );
        Ok(())
    }

    #[test]
    fn test_schemable_filter_apply_comparison_all_operators() -> Result<()> {
        // Single parameterized test covering all 8 operators across both a string
        // column ("a", "b", "a") and an int column (40, 50, 60). Verifies the
        // dispatch in `apply_comparison` and that the per-operator kernels are
        // wired correctly. Single-value ops use `Vec::from([v])`; set ops use
        // multi-value vectors.
        let schema = create_test_schema();
        let string_array = StringArray::from(vec!["a", "b", "a"]);
        let int_array = Int64Array::from(vec![40, 50, 60]);

        let cases: Vec<(&str, Vec<&str>, ExprOperator, Vec<bool>)> = vec![
            // String column
            (
                "string_col",
                vec!["a"],
                ExprOperator::Eq,
                vec![true, false, true],
            ),
            (
                "string_col",
                vec!["a"],
                ExprOperator::Ne,
                vec![false, true, false],
            ),
            (
                "string_col",
                vec!["a", "b"],
                ExprOperator::In,
                vec![true, true, true],
            ),
            (
                "string_col",
                vec!["a", "b"],
                ExprOperator::NotIn,
                vec![false, false, false],
            ),
            // Int column — covers all 6 binary operators + 2 set operators
            (
                "int_col",
                vec!["50"],
                ExprOperator::Eq,
                vec![false, true, false],
            ),
            (
                "int_col",
                vec!["50"],
                ExprOperator::Ne,
                vec![true, false, true],
            ),
            (
                "int_col",
                vec!["50"],
                ExprOperator::Lt,
                vec![true, false, false],
            ),
            (
                "int_col",
                vec!["50"],
                ExprOperator::Lte,
                vec![true, true, false],
            ),
            (
                "int_col",
                vec!["50"],
                ExprOperator::Gt,
                vec![false, false, true],
            ),
            (
                "int_col",
                vec!["50"],
                ExprOperator::Gte,
                vec![false, true, true],
            ),
            (
                "int_col",
                vec!["40", "60"],
                ExprOperator::In,
                vec![true, false, true],
            ),
            (
                "int_col",
                vec!["40", "60"],
                ExprOperator::NotIn,
                vec![false, true, false],
            ),
        ];

        for (column, values, operator, expected) in cases {
            let filter = Filter::new(
                column.to_string(),
                operator,
                values.iter().map(|s| s.to_string()).collect(),
            )?;
            let schemable = SchemableFilter::try_from((filter, &schema))?;
            let result = match column {
                "string_col" => schemable.apply_comparison(&string_array)?,
                "int_col" => schemable.apply_comparison(&int_array)?,
                other => unreachable!("unexpected column {other}"),
            };
            assert_eq!(
                result,
                BooleanArray::from(expected),
                "operator {operator:?} on {column} with {values:?}"
            );
        }

        Ok(())
    }

    #[test]
    fn test_apply_comparison_treats_zeros_as_equal_and_nan_as_the_largest_float() -> Result<()> {
        let values = [-1.0, -0.0, 0.0, 1.0, f64::NAN.abs(), -f64::NAN.abs()];
        let cases: [(&str, &str, [bool; 6]); 11] = [
            ("<", "0", [true, false, false, false, false, false]),
            ("<=", "0", [true, true, true, false, false, false]),
            ("=", "0", [false, true, true, false, false, false]),
            ("=", "-0.0", [false, true, true, false, false, false]),
            ("!=", "0", [true, false, false, true, true, true]),
            (">=", "0", [false, true, true, true, true, true]),
            (">", "0", [false, false, false, true, true, true]),
            ("IN", "0,1", [false, true, true, true, false, false]),
            ("NOT IN", "0,1", [true, false, false, false, true, true]),
            ("=", "NaN", [false, false, false, false, true, true]),
            ("<", "NaN", [true, true, true, true, false, false]),
        ];
        for data_type in [DataType::Float32, DataType::Float64] {
            let column = cast_with_options(
                &Float64Array::from(values.to_vec()),
                &data_type,
                &CastOptions::default(),
            )
            .unwrap();
            let schema = Schema::new(vec![Field::new("v", data_type.clone(), false)]);
            for (operator, value, expected) in cases {
                let filter = Filter::try_from(("v", operator, value))?;
                let filter = SchemableFilter::try_from((filter, &schema))?;
                let case = format!("{data_type} {operator} {value}");
                assert_eq!(
                    filter.apply_comparison(&column)?,
                    BooleanArray::from(expected.to_vec()),
                    "{case}"
                );
                for (row, expected) in expected.into_iter().enumerate() {
                    let scalar = Scalar::new(column.slice(row, 1));
                    assert_eq!(
                        filter.apply_comparison(&scalar)?.value(0),
                        expected,
                        "{case}, row {row} as a scalar"
                    );
                }
            }
        }
        Ok(())
    }

    #[test]
    fn test_filter_try_from_tuple_in_operator() -> Result<()> {
        // TryFrom should parse comma-separated values for IN
        let filter = Filter::try_from(("col", "IN", "a,b,c"))?;
        assert_eq!(filter.operator, ExprOperator::In);
        assert_eq!(filter.values, vec!["a", "b", "c"]);

        // TryFrom should parse comma-separated values for NOT IN
        let filter = Filter::try_from(("col", "NOT IN", "x, y"))?;
        assert_eq!(filter.operator, ExprOperator::NotIn);
        assert_eq!(filter.values, vec!["x", "y"]);

        // Empty value string for IN should error
        let result = Filter::try_from(("col", "IN", ""));
        assert!(result.is_err());

        Ok(())
    }

    #[test]
    fn test_filter_roundtrip_in_operator() -> Result<()> {
        // Round-trip plain values (no escape needed).
        let original = Filter::new(
            "col".to_string(),
            ExprOperator::In,
            vec!["a".to_string(), "b".to_string()],
        )
        .unwrap();

        let tuple: (String, String, String) = original.into();
        assert_eq!(
            tuple,
            ("col".to_string(), "IN".to_string(), "a,b".to_string())
        );

        let restored = Filter::try_from((tuple.0.as_str(), tuple.1.as_str(), tuple.2.as_str()))?;
        assert_eq!(restored.operator, ExprOperator::In);
        assert_eq!(restored.values, vec!["a", "b"]);

        Ok(())
    }

    #[test]
    fn test_filter_in_value_comma_escape_parses_literal_comma() -> Result<()> {
        // `\,` is a literal comma; `,` is a separator.
        let filter = Filter::try_from(("name", "IN", "Smith\\, John,Jane"))?;
        assert_eq!(filter.operator, ExprOperator::In);
        assert_eq!(filter.values, vec!["Smith, John", "Jane"]);

        // `\\` is a literal backslash; non-special escapes are preserved as `\`.
        let filter = Filter::try_from(("name", "IN", "a\\\\b,c\\d"))?;
        assert_eq!(filter.values, vec!["a\\b", "c\\d"]);

        // Trailing escape with no following char is preserved as a literal `\`.
        let filter = Filter::try_from(("name", "IN", "x\\"))?;
        assert_eq!(filter.values, vec!["x\\"]);

        // Empty segments after trim are dropped; a fully empty value still errors via cardinality.
        let filter = Filter::try_from(("name", "IN", "a,,b"))?;
        assert_eq!(filter.values, vec!["a", "b"]);

        Ok(())
    }

    #[test]
    fn test_filter_roundtrip_in_value_with_special_chars() -> Result<()> {
        // Filter values containing commas and backslashes must round-trip
        // through the (String, String, String) tuple form.
        let original = Filter::new(
            "name".to_string(),
            ExprOperator::In,
            vec!["Smith, John".to_string(), "back\\slash".to_string()],
        )?;
        let tuple: (String, String, String) = original.into();
        assert_eq!(
            tuple,
            (
                "name".to_string(),
                "IN".to_string(),
                "Smith\\, John,back\\\\slash".to_string()
            )
        );
        let restored = Filter::try_from((tuple.0.as_str(), tuple.1.as_str(), tuple.2.as_str()))?;
        assert_eq!(restored.values, vec!["Smith, John", "back\\slash"]);
        Ok(())
    }

    #[test]
    fn test_filter_roundtrip_scalar_with_special_chars() -> Result<()> {
        // Scalar operators must not escape commas or backslashes because the
        // parser does not unescape them for non-IN operators.
        for op in [
            ExprOperator::Eq,
            ExprOperator::Ne,
            ExprOperator::Lt,
            ExprOperator::Lte,
            ExprOperator::Gt,
            ExprOperator::Gte,
        ] {
            let original = Filter::new("city".to_string(), op, vec!["a,b\\c".to_string()])?;
            let tuple: (String, String, String) = original.into();
            assert_eq!(tuple.2, "a,b\\c", "operator {op:?} should not escape");
            let restored =
                Filter::try_from((tuple.0.as_str(), tuple.1.as_str(), tuple.2.as_str()))?;
            assert_eq!(
                restored.values,
                vec!["a,b\\c"],
                "operator {op:?} round-trip"
            );
        }
        Ok(())
    }
}

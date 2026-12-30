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

use arrow_schema::DataType;
use datafusion::logical_expr::Operator;
use datafusion_common::ScalarValue;
use datafusion_expr::expr::InList;
use datafusion_expr::{Between, BinaryExpr, Expr};
use hudi_core::expr::filter::{Filter as HudiFilter, col};
use log::{debug, warn};

/// Extracts pushdown-safe filters from DataFusion expressions for partition pruning.
///
/// Takes a slice of DataFusion [`Expr`] and extracts filters that can be safely
/// pushed down for partition pruning. The returned filters represent a **subset**
/// of the original expression's constraints.
///
/// # Supported Expressions
/// - Binary comparisons: `=`, `!=`, `<`, `>`, `<=`, `>=`
/// - `NOT` expressions: negates inner binary expression
/// - `AND` compound expressions: recursively flattens both sides
/// - `BETWEEN` expressions: converts to `>= low AND <= high`
/// - `IN` / `NOT IN` expressions: converts to `IN` / `NOT IN` filters
///
/// # OR Expression Handling
///
/// `OR` expressions cannot be represented in the current filter model and are
/// **skipped**. This means expressions containing `OR` will be **partially extracted**:
///
/// | Input Expression      | Extracted Filters | Notes                          |
/// |-----------------------|-------------------|--------------------------------|
/// | `A AND B`             | `[A, B]`          | Full extraction                |
/// | `A OR B`              | `[]`              | OR skipped entirely            |
/// | `A AND (B OR C)`      | `[A]`             | Only A extracted, OR skipped   |
/// | `(A OR B) AND C`      | `[C]`             | Only C extracted, OR skipped   |
///
/// # Safety
///
/// This function is **safe for partition pruning** because:
/// - Extracted filters are a weaker constraint (may match more rows than original)
/// - Partitions that don't match extracted filters definitely don't match original
/// - The original expression must still be applied to filter actual row data
///
/// **Callers must still apply the original expression for correctness.**
/// The extracted filters are for optimization (pruning), not semantic equivalence.
///
/// # Arguments
/// * `exprs` - A slice of DataFusion expressions to convert
///
/// # Returns
/// A vector of filter tuples `(field, operator, value)`. All returned filters
/// are implicitly AND-ed together.
pub fn exprs_to_filters(exprs: &[Expr]) -> Vec<(String, String, String)> {
    exprs
        .iter()
        .flat_map(expr_to_filters)
        .map(|filter| filter.into())
        .collect()
}

/// Recursively extracts pushdown-safe filters from a single expression.
///
/// OR expressions return empty (cannot be pushed down), which may result in
/// partial extraction when OR is nested within AND expressions.
fn expr_to_filters(expr: &Expr) -> Vec<HudiFilter> {
    match expr {
        Expr::BinaryExpr(binary_expr) => match binary_expr.op {
            Operator::And => {
                // Recursively flatten AND expressions
                let mut filters = expr_to_filters(&binary_expr.left);
                filters.extend(expr_to_filters(&binary_expr.right));
                filters
            }
            Operator::Or => {
                // Cannot represent OR in current filter model - skip
                vec![]
            }
            _ => binary_expr_to_filter(binary_expr).into_iter().collect(),
        },
        Expr::Not(not_expr) => not_expr_to_filter(not_expr).into_iter().collect(),
        Expr::Between(between) => between_to_filters(between),
        Expr::InList(in_list) => inlist_expr_to_filter(in_list).into_iter().collect(),
        _ => vec![],
    }
}

/// Converts a binary expression [`Expr::BinaryExpr`] into a [`HudiFilter`].
fn binary_expr_to_filter(binary_expr: &BinaryExpr) -> Option<HudiFilter> {
    // extract the column and literal from the binary expression, with the
    // operator as it reads when the column is on the left
    let (column, operator, literal) = match (&*binary_expr.left, &*binary_expr.right) {
        (Expr::Column(col), Expr::Literal(lit, _)) => (col, binary_expr.op, lit),
        (Expr::Literal(lit, _), Expr::Column(col)) => (col, binary_expr.op.swap()?, lit),
        _ => return None,
    };

    if !literal_survives_text(literal) {
        return None;
    }

    let field = col(column.name());
    let lit_str = scalar_to_filter_value(literal);

    let filter = match operator {
        Operator::Eq => field.eq(lit_str),
        Operator::NotEq => field.ne(lit_str),
        Operator::Lt => field.lt(lit_str),
        Operator::LtEq => field.lte(lit_str),
        Operator::Gt => field.gt(lit_str),
        Operator::GtEq => field.gte(lit_str),
        _ => return None,
    };

    Some(filter)
}

/// Converts a NOT expression (`Expr::Not`) into a [`HudiFilter`].
fn not_expr_to_filter(not_expr: &Expr) -> Option<HudiFilter> {
    match not_expr {
        Expr::BinaryExpr(binary_expr) => {
            binary_expr_to_filter(binary_expr).map(|filter| filter.negate())?
        }
        _ => None,
    }
}

/// Converts a BETWEEN expression into two filters: >= low AND <= high.
///
/// If `negated` is true, returns empty (NOT BETWEEN is complex to represent).
fn between_to_filters(between: &Between) -> Vec<HudiFilter> {
    if between.negated {
        debug!("NOT BETWEEN expressions cannot be pushed down");
        return vec![];
    }

    // Extract column name from the expression
    let column_name = match &*between.expr {
        Expr::Column(col) => col.name.clone(),
        _ => {
            debug!("BETWEEN with non-column expression cannot be pushed down");
            return vec![];
        }
    };

    let survives =
        |expr: &Expr| !matches!(expr, Expr::Literal(lit, _) if !literal_survives_text(lit));
    if !survives(&between.low) || !survives(&between.high) {
        return vec![];
    }

    // Extract literal values from low and high bounds
    let low_str = match &*between.low {
        Expr::Literal(lit, _) => scalar_to_filter_value(lit),
        _ => {
            warn!(
                "BETWEEN low bound is not a literal for column '{column_name}', skipping pushdown"
            );
            return vec![];
        }
    };

    let high_str = match &*between.high {
        Expr::Literal(lit, _) => scalar_to_filter_value(lit),
        _ => {
            warn!(
                "BETWEEN high bound is not a literal for column '{column_name}', skipping pushdown"
            );
            return vec![];
        }
    };

    // Create two filters: >= low AND <= high
    vec![
        col(&column_name).gte(low_str),
        col(&column_name).lte(high_str),
    ]
}

/// Converts an IN list expression into a HudiFilter with IN or NOT IN operator.
///
/// Returns None for non-column expressions, non-literal values, empty lists,
/// or list values that cannot survive conversion to a Hudi filter tuple.
fn inlist_expr_to_filter(in_list: &InList) -> Option<HudiFilter> {
    let column = match in_list.expr.as_ref() {
        Expr::Column(col) => col,
        _ => {
            debug!("IN list with non-column expression cannot be pushed down");
            return None;
        }
    };

    if in_list.list.is_empty() {
        debug!("Empty IN list cannot be pushed down");
        return None;
    }

    let values: Vec<String> = in_list
        .list
        .iter()
        .filter_map(|expr| match expr {
            Expr::Literal(lit, _) if literal_survives_text(lit) => {
                Some(scalar_to_filter_value(lit))
            }
            _ => None,
        })
        .collect();

    if values.len() != in_list.list.len() {
        debug!("IN list contains values that cannot be pushed down");
        return None;
    }

    // The tuple parser trims list entries and drops empty ones. Leave the
    // predicate to DataFusion when that would change a SQL literal.
    if values
        .iter()
        .any(|value| value.is_empty() || value.trim() != value)
    {
        return None;
    }

    let field = col(column.name());
    if in_list.negated {
        Some(field.not_in_list(values))
    } else {
        Some(field.in_list(values))
    }
}

/// Whether the literal's text form converts back to the same value.
///
/// Hudi's `Filter` API takes values as text. A binary literal prints as hex,
/// which casts back to the bytes of the hex digits, and a timestamp prints as a
/// bare integer, which does not cast back at all. A null prints as `NULL`,
/// which does not cast to other types. Predicates on such literals are left to
/// DataFusion.
pub(crate) fn literal_survives_text(literal: &ScalarValue) -> bool {
    if let ScalarValue::Dictionary(_, value) = literal {
        return literal_survives_text(value);
    }
    let data_type = literal.data_type();
    !literal.is_null()
        && !data_type.is_nested()
        && !matches!(
            data_type,
            DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
                | DataType::Timestamp(..)
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Duration(_)
                | DataType::Interval(_)
        )
}

/// Stringifies a DataFusion literal for Hudi's string-typed `Filter` API.
///
/// `ScalarValue::Display` is lossy for decimals — it prints the unscaled
/// integer (e.g. `Decimal128(7500, 10, 2)` becomes `"7500"` rather than
/// `"75.00"`) — so those are formatted explicitly here. Other types fall
/// through to `to_string()`.
///
/// Tracking the typed-value refactor that would eliminate this round trip:
/// <https://github.com/apache/hudi-rs/issues/609>.
fn scalar_to_filter_value(literal: &ScalarValue) -> String {
    match literal {
        ScalarValue::Decimal32(Some(value), _, scale) => {
            format_decimal_value(*value as i128, *scale)
        }
        ScalarValue::Decimal64(Some(value), _, scale) => {
            format_decimal_value(*value as i128, *scale)
        }
        ScalarValue::Decimal128(Some(value), _, scale) => format_decimal_value(*value, *scale),
        ScalarValue::Decimal256(Some(value), _, scale) => {
            format_decimal_digits(value.to_string(), *scale)
        }
        ScalarValue::Decimal32(None, _, _)
        | ScalarValue::Decimal64(None, _, _)
        | ScalarValue::Decimal128(None, _, _)
        | ScalarValue::Decimal256(None, _, _) => "NULL".to_string(),
        _ => literal.to_string(),
    }
}

fn format_decimal_value(value: i128, scale: i8) -> String {
    format_decimal_digits(value.to_string(), scale)
}

fn format_decimal_digits(mut digits: String, scale: i8) -> String {
    let negative = digits.starts_with('-');
    if negative {
        digits.remove(0);
    }

    if scale <= 0 {
        digits.push_str(&"0".repeat((-scale) as usize));
        return if negative {
            format!("-{digits}")
        } else {
            digits
        };
    }

    let scale = scale as usize;
    if digits.len() <= scale {
        let padding = "0".repeat(scale + 1 - digits.len());
        digits = format!("{padding}{digits}");
    }

    let split_at = digits.len() - scale;
    let (whole, fractional) = digits.split_at(split_at);
    if negative {
        format!("-{whole}.{fractional}")
    } else {
        format!("{whole}.{fractional}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::logical_expr::{col, lit};
    use datafusion_expr::{BinaryExpr, Expr};
    use hudi_core::expr::ExprOperator;
    use std::str::FromStr;
    use std::sync::Arc;

    #[test]
    fn literals_that_do_not_survive_text_are_not_converted() {
        let binary = || lit(ScalarValue::Binary(Some(vec![1, 2])));
        let timestamp = || lit(ScalarValue::TimestampMicrosecond(Some(1), None));
        for literal in [binary(), timestamp()] {
            let exprs = [
                col("c").eq(literal.clone()),
                col("c").gt(literal.clone()),
                col("c").between(literal.clone(), literal.clone()),
                col("c").in_list(vec![literal.clone()], false),
            ];
            assert_eq!(exprs_to_filters(&exprs), vec![], "{literal}");
        }

        let date = col("c").eq(lit(ScalarValue::Date32(Some(19723))));
        assert_eq!(exprs_to_filters(&[date])[0].2, "2024-01-01");
    }

    #[test]
    fn test_convert_simple_binary_expr() {
        let schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Int32, false)]));

        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("col")),
            Operator::Eq,
            Box::new(lit(42i32)),
        ));

        let filters = vec![expr];

        let result = exprs_to_filters(&filters);

        assert_eq!(result.len(), 1);

        let expected_filter = HudiFilter {
            field: schema.field(0).name().to_string(),
            operator: ExprOperator::Eq,
            values: vec!["42".to_string()],
        };
        assert_eq!(
            result[0],
            (
                expected_filter.field,
                expected_filter.operator.to_string(),
                expected_filter.values.join(",")
            )
        );
    }

    #[test]
    fn test_convert_not_expr() {
        let schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Int32, false)]));

        let inner_expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("col")),
            Operator::Eq,
            Box::new(lit(42i32)),
        ));
        let expr = Expr::Not(Box::new(inner_expr));

        let filters = vec![expr];

        let result = exprs_to_filters(&filters);

        assert_eq!(result.len(), 1);

        let expected_filter = HudiFilter {
            field: schema.field(0).name().to_string(),
            operator: ExprOperator::Ne,
            values: vec!["42".to_string()],
        };
        assert_eq!(
            result[0],
            (
                expected_filter.field,
                expected_filter.operator.to_string(),
                expected_filter.values.join(",")
            )
        );
    }

    #[test]
    fn test_convert_binary_expr_extensive() {
        // list of test cases with different operators and data types
        let test_cases = [
            (
                col("int32_col").eq(lit(42i32)),
                Some(HudiFilter {
                    field: String::from("int32_col"),
                    operator: ExprOperator::Eq,
                    values: vec![String::from("42")],
                }),
            ),
            (
                col("int64_col").gt_eq(lit(100i64)),
                Some(HudiFilter {
                    field: String::from("int64_col"),
                    operator: ExprOperator::Gte,
                    values: vec![String::from("100")],
                }),
            ),
            (
                col("float64_col").lt(lit(32.666)),
                Some(HudiFilter {
                    field: String::from("float64_col"),
                    operator: ExprOperator::Lt,
                    values: vec!["32.666".to_string()],
                }),
            ),
            (
                col("string_col").not_eq(lit("test")),
                Some(HudiFilter {
                    field: String::from("string_col"),
                    operator: ExprOperator::Ne,
                    values: vec![String::from("test")],
                }),
            ),
        ];

        let filters: Vec<Expr> = test_cases.iter().map(|(expr, _)| expr.clone()).collect();
        let result = exprs_to_filters(&filters);
        let expected_filters: Vec<&HudiFilter> = test_cases
            .iter()
            .filter_map(|(_, opt_filter)| opt_filter.as_ref())
            .collect();

        assert_eq!(result.len(), expected_filters.len());

        for (result, expected_filter) in result.iter().zip(expected_filters.iter()) {
            assert_eq!(
                result,
                &(
                    expected_filter.field.clone(),
                    expected_filter.operator.to_string(),
                    expected_filter.values.join(",").clone()
                )
            );
        }
    }

    #[test]
    fn test_convert_literal_on_the_left_swaps_operator() {
        let exprs = [
            lit(1i32).lt(col("c")),
            lit(1i32).lt_eq(col("c")),
            lit(1i32).gt(col("c")),
            lit(1i32).gt_eq(col("c")),
            Expr::Not(Box::new(lit(1i32).lt(col("c")))),
        ];
        let operators = exprs_to_filters(&exprs)
            .into_iter()
            .map(|(_, operator, _)| operator)
            .collect::<Vec<_>>();
        let expected = [
            ExprOperator::Gt,
            ExprOperator::Gte,
            ExprOperator::Lt,
            ExprOperator::Lte,
            ExprOperator::Lte,
        ]
        .map(|operator| operator.to_string());
        assert_eq!(operators, expected);
    }

    // Tests conversion with different operators (e.g., <, <=, >, >=)
    #[test]
    fn test_convert_various_operators() {
        let schema = Arc::new(Schema::new(vec![Field::new("col", DataType::Int32, false)]));

        let operators = vec![
            (Operator::Lt, ExprOperator::Lt),
            (Operator::LtEq, ExprOperator::Lte),
            (Operator::Gt, ExprOperator::Gt),
            (Operator::GtEq, ExprOperator::Gte),
        ];

        for (op, expected_op) in operators {
            let expr = Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col("col")),
                op,
                Box::new(lit(42i32)),
            ));

            let filters = vec![expr];

            let result = exprs_to_filters(&filters);

            assert_eq!(result.len(), 1);

            let expected_filter = HudiFilter {
                field: schema.field(0).name().to_string(),
                operator: expected_op,
                values: vec![String::from("42")],
            };
            assert_eq!(
                result[0],
                (
                    expected_filter.field,
                    expected_filter.operator.to_string(),
                    expected_filter.values.join(",")
                )
            );
        }
    }

    #[test]
    fn test_convert_expr_with_unsupported_operator() {
        // Modulo operator is not supported
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("col")),
            Operator::Modulo,
            Box::new(lit(2i32)),
        ));

        let filters = vec![expr];
        let result = exprs_to_filters(&filters);
        assert!(result.is_empty());
    }

    #[test]
    fn test_convert_and_compound_expr() {
        // Test: col1 = 'a' AND col2 = 'b' should produce two filters
        let left = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("col1")),
            Operator::Eq,
            Box::new(lit("a")),
        ));
        let right = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("col2")),
            Operator::Eq,
            Box::new(lit("b")),
        ));
        let and_expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::And,
            Box::new(right),
        ));

        let result = exprs_to_filters(&[and_expr]);

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, "col1");
        assert_eq!(result[0].1, "=");
        assert_eq!(result[0].2, "a");
        assert_eq!(result[1].0, "col2");
        assert_eq!(result[1].1, "=");
        assert_eq!(result[1].2, "b");
    }

    #[test]
    fn test_convert_or_expr_returns_empty() {
        // OR expressions cannot be pushed down
        let left = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("col1")),
            Operator::Eq,
            Box::new(lit("a")),
        ));
        let right = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("col2")),
            Operator::Eq,
            Box::new(lit("b")),
        ));
        let or_expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            Operator::Or,
            Box::new(right),
        ));

        let result = exprs_to_filters(&[or_expr]);
        assert!(result.is_empty());
    }

    #[test]
    fn test_convert_between_expr() {
        // Test: col BETWEEN 10 AND 20 should produce >= 10 AND <= 20
        let between = Expr::Between(Between::new(
            Box::new(col("count")),
            false,
            Box::new(lit(10i32)),
            Box::new(lit(20i32)),
        ));

        let result = exprs_to_filters(&[between]);

        assert_eq!(result.len(), 2);
        assert_eq!(result[0].0, "count");
        assert_eq!(result[0].1, ">=");
        assert_eq!(result[0].2, "10");
        assert_eq!(result[1].0, "count");
        assert_eq!(result[1].1, "<=");
        assert_eq!(result[1].2, "20");
    }

    #[test]
    fn test_convert_decimal_literal() {
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(col("amount")),
            Operator::Eq,
            Box::new(Expr::Literal(
                ScalarValue::Decimal128(Some(7500), 10, 2),
                None,
            )),
        ));

        let result = exprs_to_filters(&[expr]);

        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0, "amount");
        assert_eq!(result[0].1, "=");
        assert_eq!(result[0].2, "75.00");
    }

    #[test]
    fn test_convert_not_between_returns_empty() {
        // NOT BETWEEN cannot be represented in current filter model
        let not_between = Expr::Between(Between::new(
            Box::new(col("count")),
            true, // negated
            Box::new(lit(10i32)),
            Box::new(lit(20i32)),
        ));

        let result = exprs_to_filters(&[not_between]);
        assert!(result.is_empty());
    }

    #[test]
    fn test_negate_operator_for_all_ops() {
        for (op, _) in ExprOperator::TOKEN_OP_PAIRS {
            if let Some(negated_op) = ExprOperator::from_str(op).unwrap().negate() {
                let double_negated_op = negated_op
                    .negate()
                    .expect("Negation should be defined for all operators");

                assert_eq!(double_negated_op, ExprOperator::from_str(op).unwrap());
            }
        }
    }

    // =========================================================================
    // Partial extraction tests for OR expressions
    // =========================================================================
    //
    // These tests verify the documented behavior: OR expressions cannot be
    // pushed down, so expressions containing OR are partially extracted.
    // This is safe for partition pruning (extracted filters are weaker
    // constraints) but callers must apply original expressions for correctness.

    #[test]
    fn test_partial_extraction_and_with_or_on_right() {
        // Test: A AND (B OR C) should extract only [A]
        // The OR subtree is skipped, leaving only the left AND operand
        let a = col("col_a").eq(lit("a"));
        let b = col("col_b").eq(lit("b"));
        let c = col("col_c").eq(lit("c"));

        // Build: (B OR C)
        let b_or_c = Expr::BinaryExpr(BinaryExpr::new(Box::new(b), Operator::Or, Box::new(c)));

        // Build: A AND (B OR C)
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(a),
            Operator::And,
            Box::new(b_or_c),
        ));

        let result = exprs_to_filters(&[expr]);

        // Only A should be extracted; (B OR C) is skipped
        assert_eq!(
            result.len(),
            1,
            "Expected only 1 filter (A), OR subtree skipped"
        );
        assert_eq!(result[0].0, "col_a");
        assert_eq!(result[0].1, "=");
        assert_eq!(result[0].2, "a");
    }

    #[test]
    fn test_partial_extraction_and_with_or_on_left() {
        // Test: (A OR B) AND C should extract only [C]
        // The OR subtree is skipped, leaving only the right AND operand
        let a = col("col_a").eq(lit("a"));
        let b = col("col_b").eq(lit("b"));
        let c = col("col_c").eq(lit("c"));

        // Build: (A OR B)
        let a_or_b = Expr::BinaryExpr(BinaryExpr::new(Box::new(a), Operator::Or, Box::new(b)));

        // Build: (A OR B) AND C
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(a_or_b),
            Operator::And,
            Box::new(c),
        ));

        let result = exprs_to_filters(&[expr]);

        // Only C should be extracted; (A OR B) is skipped
        assert_eq!(
            result.len(),
            1,
            "Expected only 1 filter (C), OR subtree skipped"
        );
        assert_eq!(result[0].0, "col_c");
        assert_eq!(result[0].1, "=");
        assert_eq!(result[0].2, "c");
    }

    #[test]
    fn test_partial_extraction_complex_and_or_mix() {
        // Test: (A AND B) AND (C OR D) should extract [A, B]
        // The left AND subtree is fully extracted, right OR subtree is skipped
        let a = col("col_a").eq(lit("a"));
        let b = col("col_b").eq(lit("b"));
        let c = col("col_c").eq(lit("c"));
        let d = col("col_d").eq(lit("d"));

        // Build: (A AND B)
        let a_and_b = Expr::BinaryExpr(BinaryExpr::new(Box::new(a), Operator::And, Box::new(b)));

        // Build: (C OR D)
        let c_or_d = Expr::BinaryExpr(BinaryExpr::new(Box::new(c), Operator::Or, Box::new(d)));

        // Build: (A AND B) AND (C OR D)
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(a_and_b),
            Operator::And,
            Box::new(c_or_d),
        ));

        let result = exprs_to_filters(&[expr]);

        // A and B should be extracted; (C OR D) is skipped
        assert_eq!(
            result.len(),
            2,
            "Expected 2 filters (A, B), OR subtree skipped"
        );
        assert_eq!(result[0].0, "col_a");
        assert_eq!(result[1].0, "col_b");
    }

    #[test]
    fn test_partial_extraction_or_both_sides_skipped() {
        // Test: (A OR B) AND (C OR D) should extract []
        // Both sides are OR, so nothing can be extracted
        let a = col("col_a").eq(lit("a"));
        let b = col("col_b").eq(lit("b"));
        let c = col("col_c").eq(lit("c"));
        let d = col("col_d").eq(lit("d"));

        let a_or_b = Expr::BinaryExpr(BinaryExpr::new(Box::new(a), Operator::Or, Box::new(b)));

        let c_or_d = Expr::BinaryExpr(BinaryExpr::new(Box::new(c), Operator::Or, Box::new(d)));

        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(a_or_b),
            Operator::And,
            Box::new(c_or_d),
        ));

        let result = exprs_to_filters(&[expr]);

        // Both sides are OR, nothing extracted
        assert!(
            result.is_empty(),
            "Expected empty result when both AND operands are OR"
        );
    }

    #[test]
    fn test_partial_extraction_deeply_nested() {
        // Test: A AND (B AND (C OR D)) should extract [A, B]
        // Nested AND is flattened, nested OR is skipped
        let a = col("col_a").eq(lit("a"));
        let b = col("col_b").eq(lit("b"));
        let c = col("col_c").eq(lit("c"));
        let d = col("col_d").eq(lit("d"));

        // Build: (C OR D)
        let c_or_d = Expr::BinaryExpr(BinaryExpr::new(Box::new(c), Operator::Or, Box::new(d)));

        // Build: B AND (C OR D)
        let b_and_c_or_d = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(b),
            Operator::And,
            Box::new(c_or_d),
        ));

        // Build: A AND (B AND (C OR D))
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(a),
            Operator::And,
            Box::new(b_and_c_or_d),
        ));

        let result = exprs_to_filters(&[expr]);

        // A and B should be extracted from nested ANDs; (C OR D) is skipped
        assert_eq!(
            result.len(),
            2,
            "Expected 2 filters (A, B) from nested ANDs"
        );
        assert_eq!(result[0].0, "col_a");
        assert_eq!(result[1].0, "col_b");
    }

    #[test]
    fn test_partial_extraction_multiple_input_exprs() {
        // Test: Multiple expressions in input slice
        // Input: [A, (B OR C)] should extract [A] (B OR C skipped)
        let a = col("col_a").eq(lit("a"));
        let b = col("col_b").eq(lit("b"));
        let c = col("col_c").eq(lit("c"));

        let b_or_c = Expr::BinaryExpr(BinaryExpr::new(Box::new(b), Operator::Or, Box::new(c)));

        let result = exprs_to_filters(&[a, b_or_c]);

        // Only A from first expr; second expr (B OR C) is skipped entirely
        assert_eq!(
            result.len(),
            1,
            "Expected 1 filter from first expr, OR expr skipped"
        );
        assert_eq!(result[0].0, "col_a");
    }

    #[test]
    fn test_convert_in_list() {
        // col IN ('a', 'b', 'c')
        let in_list = Expr::InList(InList::new(
            Box::new(col("part")),
            vec![lit("a"), lit("b"), lit("c")],
            false,
        ));
        let result = exprs_to_filters(&[in_list]);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0, "part");
        assert_eq!(result[0].1, "IN");
        assert_eq!(result[0].2, "a,b,c");

        // col NOT IN ('x', 'y')
        let not_in = Expr::InList(InList::new(
            Box::new(col("part")),
            vec![lit("x"), lit("y")],
            true,
        ));
        let result = exprs_to_filters(&[not_in]);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].0, "part");
        assert_eq!(result[0].1, "NOT IN");
        assert_eq!(result[0].2, "x,y");

        // Integer IN list
        let in_int = Expr::InList(InList::new(
            Box::new(col("id")),
            vec![lit(40i32), lit(60i32)],
            false,
        ));
        let result = exprs_to_filters(&[in_int]);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].1, "IN");
    }

    #[test]
    fn test_convert_in_list_skips_values_changed_by_tuple_parsing() {
        for negated in [false, true] {
            for value in ["", " ", " us", "us "] {
                let expr = Expr::InList(InList::new(
                    Box::new(col("region")),
                    vec![lit(value), lit("eu")],
                    negated,
                ));
                assert!(
                    exprs_to_filters(&[expr]).is_empty(),
                    "unexpected pushdown for value {value:?} (negated={negated})"
                );
            }
        }
    }

    #[test]
    fn test_convert_in_list_unsupported_cases() {
        // Empty list
        let empty = Expr::InList(InList::new(Box::new(col("col1")), vec![], false));
        assert!(exprs_to_filters(&[empty]).is_empty());

        // Non-literal values
        let non_lit = Expr::InList(InList::new(
            Box::new(col("col1")),
            vec![col("col2"), col("col3")],
            false,
        ));
        assert!(exprs_to_filters(&[non_lit]).is_empty());

        // Non-column expression
        let non_col = Expr::InList(InList::new(
            Box::new(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(col("col1")),
                Operator::Plus,
                Box::new(col("col2")),
            ))),
            vec![lit(1i32)],
            false,
        ));
        assert!(exprs_to_filters(&[non_col]).is_empty());
    }
}

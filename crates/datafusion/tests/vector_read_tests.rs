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
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int32Type};
use arrow_array::{Array, FixedSizeListArray, Float32Array, RecordBatch};
use arrow_schema::{DataType, Field};
use datafusion::physical_plan::displayable;
use datafusion::prelude::{SessionContext, col, lit};
use datafusion_common::ScalarValue;
use hudi_datafusion::HudiDataSource;
use hudi_test::vector::vector_table_path;

/// `(id, embedding1)` rows sorted by `id`.
fn id_embedding_rows(batches: &[RecordBatch]) -> Vec<(i32, Option<Vec<f32>>)> {
    let mut rows = Vec::new();
    for batch in batches {
        let ids = batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>();
        let vectors = batch
            .column_by_name("embedding1")
            .unwrap()
            .as_fixed_size_list();
        for row in 0..batch.num_rows() {
            let vector = (!vectors.is_null(row)).then(|| {
                vectors
                    .value(row)
                    .as_primitive::<Float32Type>()
                    .values()
                    .to_vec()
            });
            rows.push((ids.value(row), vector));
        }
    }
    rows.sort_by_key(|(id, _)| *id);
    rows
}

fn vector_literal(values: Vec<f32>) -> ScalarValue {
    let item = Arc::new(Field::new("element", DataType::Float32, false));
    let len = values.len() as i32;
    ScalarValue::FixedSizeList(Arc::new(FixedSizeListArray::new(
        item,
        len,
        Arc::new(Float32Array::from(values)),
        None,
    )))
}

async fn plan_and_rows(
    frame: datafusion::dataframe::DataFrame,
) -> (String, Vec<(i32, Option<Vec<f32>>)>) {
    let plan = displayable(frame.clone().create_physical_plan().await.unwrap().as_ref())
        .indent(true)
        .to_string();
    (plan, id_embedding_rows(&frame.collect().await.unwrap()))
}

/// A filter on a vector column stays above the scan for DataFusion to evaluate, while a
/// partition filter beside it still prunes file slices in the provider.
#[tokio::test]
async fn test_filter_on_vector_column_is_evaluated_by_datafusion() {
    for name in ["vector_gen_cow", "vector_gen_mor_parquet"] {
        let path = vector_table_path(name);
        let context = SessionContext::new();
        context
            .register_table(
                "t",
                Arc::new(HudiDataSource::new(path.to_str().unwrap()).await.unwrap()),
            )
            .unwrap();
        let table = context.table("t").await.unwrap();
        let select = |filter| {
            table
                .clone()
                .filter(filter)
                .unwrap()
                .select_columns(&["id", "embedding1"])
                .unwrap()
        };

        let (plan, rows) = plan_and_rows(select(lit(true))).await;
        assert!(
            plan.contains("HudiScanExec") && plan.contains("file_slices=2"),
            "{name}: {plan}"
        );
        assert_eq!(rows.len(), 4, "{name}");

        let (plan, rows) = plan_and_rows(select(col("part").eq(lit("p1")))).await;
        assert!(plan.contains("file_slices=1"), "{name}: {plan}");
        assert_eq!(
            rows,
            [
                (1, Some(vec![11.0, 11.25, 11.5, 11.75])),
                (5, Some(vec![5.0, 5.25, 5.5, 5.75]))
            ],
            "{name}"
        );

        let vector = col("embedding1").eq(lit(vector_literal(vec![5.0, 5.25, 5.5, 5.75])));
        let (plan, rows) = plan_and_rows(select(col("part").eq(lit("p1")).and(vector))).await;
        assert!(
            plan.contains("FilterExec: part@2 = p1 AND embedding1@1 = [5.0, 5.25, 5.5, 5.75]")
                && plan.contains("file_slices=1"),
            "{name}: {plan}"
        );
        assert_eq!(rows, [(5, Some(vec![5.0, 5.25, 5.5, 5.75]))], "{name}");
    }
}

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
use datafusion::physical_plan::displayable;
use datafusion::prelude::SessionContext;
use hudi_core::table::{ReadOptions, Table};
use hudi_datafusion::HudiDataSource;
use hudi_test::variant::{variant_rows, variant_table_path};
use serde_json::json;
use std::sync::Arc;

#[tokio::test]
async fn test_variant_table_scan_preserves_values_and_extensions() {
    for name in ["variant_cow", "variant_mor_avro", "variant_mor_spark"] {
        let root = variant_table_path(name);
        let provider = HudiDataSource::new(root.to_str().unwrap()).await.unwrap();
        let context = SessionContext::new();
        context
            .register_table("variants", Arc::new(provider))
            .unwrap();
        let frame = context
            .sql("SELECT id, v FROM variants WHERE id = 1")
            .await
            .unwrap();
        let plan = displayable(frame.clone().create_physical_plan().await.unwrap().as_ref())
            .indent(true)
            .to_string();
        assert!(
            plan.contains("HudiScanExec"),
            "{name} should use HudiScanExec. Plan: {plan}"
        );
        let batches = frame.collect().await.unwrap();
        assert_eq!(
            variant_rows(&batches),
            vec![(1, json!({"new_field":123,"updated":true}))],
            "{name}"
        );
    }
}

/// Every base file of `variant_shredded_cow` shreds `v`, which DataFusion's parquet
/// source cannot cast to the table type; the scan must return the values the core
/// reader rebuilds.
#[tokio::test]
async fn test_shredded_variant_scan_matches_the_core_reader() {
    let root = variant_table_path("variant_shredded_cow");
    let path = root.to_str().unwrap();
    let core = Table::new(path).await.unwrap();
    let expected = variant_rows(&core.read(&ReadOptions::new()).await.unwrap());
    assert_eq!(expected.len(), 11);

    let context = SessionContext::new();
    context
        .register_table("t", Arc::new(HudiDataSource::new(path).await.unwrap()))
        .unwrap();
    let batches = context
        .sql("SELECT id, v FROM t")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(variant_rows(&batches), expected);
}

#[tokio::test]
async fn sql_extracts_and_filters_the_merged_variant() {
    use arrow_array::cast::AsArray;
    use hudi_datafusion::variant::register_variant_functions;
    for name in ["variant_cow", "variant_mor_avro", "variant_mor_spark"] {
        let root = variant_table_path(name);
        let ctx = SessionContext::new();
        register_variant_functions(&ctx);
        ctx.register_table(
            "vtable",
            Arc::new(HudiDataSource::new(root.to_str().unwrap()).await.unwrap()),
        )
        .unwrap();
        let frame = ctx.sql("SELECT variant_get_boolean(v, 'updated') AS updated FROM vtable WHERE variant_get_int64(v, 'new_field') = 123").await.unwrap();
        let plan = displayable(frame.clone().create_physical_plan().await.unwrap().as_ref())
            .indent(true)
            .to_string();
        assert!(plan.contains("variant_predicates=1"), "{plan}");
        let result = frame.collect().await.unwrap();
        let values: Vec<_> = result
            .iter()
            .flat_map(|b| b.column(0).as_boolean().iter())
            .collect();
        assert_eq!(values, vec![Some(true)], "{name}");
    }
}

#[tokio::test]
async fn sql_pushes_scalar_projection_into_shredded_cow_scan() {
    use arrow_array::{cast::AsArray, types::Int32Type};
    use hudi_datafusion::variant::register_variant_functions;
    let context = SessionContext::new();
    register_variant_functions(&context);
    let root = variant_table_path("variant_shredded_cow");
    context
        .register_table(
            "variants",
            Arc::new(HudiDataSource::new(root.to_str().unwrap()).await.unwrap()),
        )
        .unwrap();

    let frame = context
        .sql(
            "SELECT id, variant_get_int32(v, 'a') AS a FROM variants
         WHERE variant_get_int32(v, 'a') = CAST(2 AS INT)",
        )
        .await
        .unwrap();
    let plan = displayable(frame.clone().create_physical_plan().await.unwrap().as_ref())
        .indent(true)
        .to_string();
    assert!(
        plan.contains("variant_projection=v") && plan.contains("variant_predicates=1"),
        "{plan}"
    );
    let rows = frame.collect().await.unwrap();
    let values: Vec<_> = rows
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_primitive::<Int32Type>()
                .iter()
                .zip(batch.column(1).as_primitive::<Int32Type>().iter())
        })
        .collect();
    assert_eq!(values, [(Some(1), Some(2))]);

    let frame = context
        .sql("SELECT v, variant_get_int32(v, 'a') FROM variants")
        .await
        .unwrap();
    let plan = displayable(frame.create_physical_plan().await.unwrap().as_ref())
        .indent(true)
        .to_string();
    assert!(!plan.contains("variant_projection=v"), "{plan}");
}

#[tokio::test]
async fn sql_keeps_negative_nan_comparison_in_datafusion() {
    use hudi_datafusion::variant::register_variant_functions;
    let ctx = SessionContext::new();
    register_variant_functions(&ctx);
    let root = variant_table_path("variant_shredded_cow");
    ctx.register_table(
        "t",
        Arc::new(HudiDataSource::new(root.to_str().unwrap()).await.unwrap()),
    )
    .unwrap();
    let query = ctx
        .sql(
            "SELECT id FROM t WHERE variant_get_double(v, '') > CAST('-NaN' AS DOUBLE) ORDER BY id",
        )
        .await
        .unwrap();
    let plan = displayable(query.clone().create_physical_plan().await.unwrap().as_ref())
        .indent(true)
        .to_string();
    assert!(!plan.contains("variant_predicates="), "{plan}");
    let result = query.collect().await.unwrap();
    let ids: Vec<_> = result
        .iter()
        .flat_map(|b| {
            use arrow_array::{cast::AsArray, types::Int32Type};
            b.column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids, [4, 5]);
}

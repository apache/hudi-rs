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
//! Listing the savepoints of a table.

use std::path::Path;

use hudi_core::error::CoreError;
use hudi_core::table::Table;
use hudi_test::SampleTable;

/// A savepoint Spark wrote lists on both timeline layouts, with a completion
/// time only where the layout records one. An inflight one is not listed, and
/// one that cannot be read fails the listing by name.
#[tokio::test]
async fn test_lists_spark_savepoints_on_both_timeline_layouts() {
    let bytes = include_bytes!("data/savepoint/java_1_2_1.savepoint");
    let completion = "20991231000000000";
    for (path, timeline, layout_two) in [
        (
            SampleTable::V9TxnsSimpleNometa.path_to_cow_fresh(),
            ".hoodie/timeline",
            true,
        ),
        (
            SampleTable::V6Nonpartitioned.path_to_cow_fresh(),
            ".hoodie",
            false,
        ),
    ] {
        let timeline = Path::new(&path).join(timeline);
        let table = Table::new(&path).await.unwrap();
        assert!(table.savepoints().await.unwrap().is_empty());
        let mut commits: Vec<String> = std::fs::read_dir(&timeline)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.ends_with(".commit"))
            .map(|name| name[..17].to_string())
            .collect();
        commits.sort();
        let (first, last) = (&commits[0], &commits[commits.len() - 1]);
        assert_ne!(first, last);
        let name = |instant: &str| match layout_two {
            true => format!("{instant}_{completion}.savepoint"),
            false => format!("{instant}.savepoint"),
        };
        std::fs::write(timeline.join(name(first)), bytes).unwrap();
        std::fs::write(timeline.join(format!("{last}.savepoint.inflight")), b"").unwrap();

        let table = Table::new(&path).await.unwrap();
        let savepoints = table.savepoints().await.unwrap();
        assert_eq!(savepoints.len(), 1, "{path}");
        assert_eq!(&savepoints[0].requested_time, first);
        assert_eq!(
            savepoints[0].completion_time.as_deref(),
            layout_two.then_some(completion)
        );
        assert_eq!(savepoints[0].user, "spark_user");
        assert_eq!(savepoints[0].comments, "tag=from_spark");
        assert!(savepoints[0].created_at_millis > 0);

        std::fs::write(timeline.join(name(last)), b"not avro").unwrap();
        let table = Table::new(&path).await.unwrap();
        let error = table.savepoints().await.unwrap_err();
        assert!(matches!(error, CoreError::Timeline(_)), "{error:?}");
        assert!(error.to_string().contains(&name(last)), "{error}");
    }
}

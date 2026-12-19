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
use std::path::{Path, PathBuf};

/// Path to a pinned Spark-produced BLOB table fixture.
pub fn blob_table_path(name: &str) -> PathBuf {
    let zip = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!("data/blob/{name}.zip"));
    crate::extract_test_table(&zip).join(name)
}

/// Byte `i` of the fixtures' shared out-of-line container file.
pub fn container_bytes(offset: usize, length: usize) -> Vec<u8> {
    (offset..offset + length).map(|i| (i % 251) as u8).collect()
}

/// The whole content of the fixtures' whole-file out-of-line blob.
pub const WHOLE_FILE_BYTES: &[u8] = b"whole-file blob";

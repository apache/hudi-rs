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
pub mod arrow;
pub mod collection;
pub(crate) mod concurrency;
pub mod path;

use futures::future::BoxFuture;
use std::future::Future;

/// Erases `future` to a `Send` trait object.
///
/// A public async method awaits its body through this so the future it returns
/// holds no concrete type from the storage, metadata table or Parquet layers.
/// Otherwise a caller's `Send` check, for example `tokio::spawn` of a task
/// that awaits the method a few calls deep, walks every one of those types and
/// can exceed the caller crate's recursion limit.
pub(crate) fn boxed<'a, T>(future: impl Future<Output = T> + Send + 'a) -> BoxFuture<'a, T> {
    Box::pin(future)
}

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

#![allow(unused_macros, unused_imports)]

//! Macros that time a stage of the read. A drop guard would keep a borrow of `self` across a body
//! that needs `&mut self`.

/// Set `$dst` to the wall time of `$body` in microseconds. Keep `?` outside the macro, so that
/// the time is recorded on the error path too.
macro_rules! profile_once {
    ($dst:expr, $body:expr) => {{
        let __start = std::time::Instant::now();
        #[allow(clippy::let_unit_value)]
        let __out = $body;
        $dst = __start.elapsed().as_micros() as u64;
        __out
    }};
}

/// Add the wall time of `$body` to `$dst`, for a stage that a read enters more than once.
macro_rules! profile_add {
    ($dst:expr, $body:expr) => {{
        let __start = std::time::Instant::now();
        #[allow(clippy::let_unit_value)]
        let __out = $body;
        $dst += __start.elapsed().as_micros() as u64;
        __out
    }};
}

pub(crate) use profile_add;
pub(crate) use profile_once;

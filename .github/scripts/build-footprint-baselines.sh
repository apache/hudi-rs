#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Baselines for build-footprint.sh, recorded on the CI runner with
# `FOOTPRINT_RECORD=1 .github/scripts/build-footprint.sh`. A PR that makes a
# build heavier on purpose raises its baseline here, so the growth is part of
# the review; one that makes it lighter lowers it, so the gain is kept.
#
# name | build | peak memory MiB | target dir MiB | seconds
# A build is `docs.rs <crate>` or cargo arguments.

# shellcheck disable=SC2034
BUILDS=(
  "docs hudi-core       | docs.rs hudi-core                         | 2553 |  608 |  37"
  "docs hudi-datafusion | docs.rs hudi-datafusion                   | 1662 |  469 |  83"
  "docs hudi            | docs.rs hudi                              | 2395 |  687 | 102"
  "build hudi-core      | build --lib -p hudi-core                  | 3949 | 1783 | 113"
  "build hudi           | build --lib -p hudi --features datafusion | 5106 | 3072 | 174"
)

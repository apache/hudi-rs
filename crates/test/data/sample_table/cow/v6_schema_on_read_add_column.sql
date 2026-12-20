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

-- Written with Spark 3.5 and Hudi 0.15.0. Schema-on-read records a schema
-- history under .hoodie/.schema, but adding a column renames nothing.
SET hoodie.schema.on.read.enable=true;

CREATE TABLE v6_schema_on_read_add_column (
    id INT,
    name STRING,
    ts BIGINT
)
    USING HUDI
TBLPROPERTIES (
    type = 'cow',
    primaryKey = 'id',
    preCombineField = 'ts',
    'hoodie.metadata.enable' = 'false'
);

INSERT INTO v6_schema_on_read_add_column VALUES (1, 'a', 1), (2, 'b', 1);

ALTER TABLE v6_schema_on_read_add_column ADD COLUMNS (score DOUBLE);

INSERT INTO v6_schema_on_read_add_column VALUES (3, 'c', 1, 0.5);

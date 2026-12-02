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

-- Written with Spark 3.5 and Hudi 0.15.0. The column rename is recorded in the
-- schema history under .hoodie/.schema; the base and log files keep the old name.
SET hoodie.schema.on.read.enable=true;

CREATE TABLE v6_schema_on_read_rename (
    id INT,
    name STRING,
    ts BIGINT
)
    USING HUDI
TBLPROPERTIES (
    type = 'mor',
    primaryKey = 'id',
    preCombineField = 'ts',
    'hoodie.metadata.enable' = 'false'
);

INSERT INTO v6_schema_on_read_rename VALUES (1, 'a', 1), (2, 'b', 1);

UPDATE v6_schema_on_read_rename SET name = 'b2', ts = 2 WHERE id = 2;

ALTER TABLE v6_schema_on_read_rename RENAME COLUMN name TO full_name;

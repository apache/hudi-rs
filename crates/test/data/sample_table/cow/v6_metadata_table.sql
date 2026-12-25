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

-- A table with a metadata table, written by Spark 3.5.9 and Hudi 0.15.0. The metadata table's
-- hoodie.properties names the metadata payload class beside the event-time merge strategy id.
CREATE TABLE v6_metadata_table (
    id STRING,
    fare DOUBLE,
    ts BIGINT,
    city STRING
)
USING HUDI
TBLPROPERTIES (
    type = 'cow',
    primaryKey = 'id',
    preCombineField = 'ts',
    'hoodie.metadata.enable' = 'true'
)
PARTITIONED BY (city);

SET hoodie.parquet.small.file.limit = 0;
INSERT INTO v6_metadata_table VALUES ('1', 10.0, 1, 'sf'), ('2', 20.0, 1, 'nyc');
-- Two more commits, so that the files partition has records to merge.
INSERT INTO v6_metadata_table VALUES ('3', 30.0, 2, 'sf');
UPDATE v6_metadata_table SET fare = 21.0, ts = 3 WHERE id = '2';

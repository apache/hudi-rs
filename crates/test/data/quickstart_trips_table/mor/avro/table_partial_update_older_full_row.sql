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

-- Partial updates followed, or preceded, by a write of the whole row. Generated
-- with Spark 3.5 and Hudi 1.2.1; gold_data is
-- `spark.read.format("hudi").load(<table>)` written beside the table directory.
--
-- See table_partial_update_event_time.sql for what MERGE INTO needs to write a
-- partial block.

CREATE TABLE table_partial_update_older_full_row (
    id  STRING,
    ts  BIGINT,
    a   STRING,
    b   STRING
) USING HUDI
TBLPROPERTIES (
    type = 'mor',
    primaryKey = 'id',
    preCombineField = 'ts',
    'hoodie.write.table.version' = '9',
    'hoodie.record.merge.mode' = 'EVENT_TIME_ORDERING',
    'hoodie.metadata.enable' = 'false',
    'hoodie.parquet.small.file.limit' = '0',
    'hoodie.compact.inline' = 'false'
)
LOCATION 'FIXTURE_LOCATION';

SET hoodie.merge.small.file.group.candidates.limit=0;
SET hoodie.spark.sql.merge.into.partial.updates=true;
SET hoodie.spark.sql.insert.into.operation=upsert;

INSERT INTO table_partial_update_older_full_row VALUES
    ('k1', 100, 'a-init', 'b-init'),
    ('k2', 100, 'a-init', 'b-init'),
    ('k3', 100, 'a-init', 'b-init'),
    ('k4', 100, 'a-init', 'b-init'),
    ('k5', 100, 'a-init', 'b-init');

-- Partial updates of (ts, a).
MERGE INTO table_partial_update_older_full_row t
USING (SELECT 'k1' AS id, 300L AS ts, 'a-part' AS a
       UNION ALL SELECT 'k2' AS id, 300L AS ts, 'a-part' AS a
       UNION ALL SELECT 'k4' AS id, 300L AS ts, 'a-part' AS a
       UNION ALL SELECT 'k5' AS id, 300L AS ts, 'a-part' AS a) s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET t.ts = s.ts, t.a = s.a;

-- Whole rows. k1 is older than its partial update and newer than its base row,
-- k2 is older than both, k5 is newer than both. k3 has no partial update yet.
INSERT INTO table_partial_update_older_full_row VALUES
    ('k1', 200, 'a-full', 'b-full'),
    ('k2', 50, 'a-full', 'b-full'),
    ('k3', 200, 'a-full', 'b-full'),
    ('k5', 400, 'a-full', 'b-full');

-- k3 gets its partial update after the whole row.
MERGE INTO table_partial_update_older_full_row t
USING (SELECT 'k3' AS id, 300L AS ts, 'a-part' AS a) s
ON t.id = s.id
WHEN MATCHED THEN UPDATE SET t.ts = s.ts, t.a = s.a;

DELETE FROM table_partial_update_older_full_row WHERE id = 'k4';

CREATE TABLE mor (id STRING, ts BIGINT, yr INT, dt DATE) USING hudi
PARTITIONED BY (yr, dt)
TBLPROPERTIES (type = 'mor', primaryKey = 'id', preCombineField = 'ts',
  'hoodie.datasource.write.drop.partition.columns' = 'true');
INSERT INTO mor VALUES ('a', 1, 2024, DATE '2024-01-10'), ('b', 1, 2025, DATE '2025-02-20');
UPDATE mor SET ts = 2 WHERE id = 'a';

CREATE TABLE cow (id STRING, ts BIGINT, yr INT, dt DATE) USING hudi
PARTITIONED BY (yr, dt)
TBLPROPERTIES (type = 'cow', primaryKey = 'id', preCombineField = 'ts',
  'hoodie.datasource.write.drop.partition.columns' = 'true');
INSERT INTO cow VALUES ('a', 1, 2024, DATE '2024-01-10'), ('b', 1, 2025, DATE '2025-02-20');
UPDATE cow SET ts = 2 WHERE id = 'a';

CREATE TABLE nulls (id STRING, ts BIGINT, yr INT) USING hudi
PARTITIONED BY (yr)
TBLPROPERTIES (type = 'cow', primaryKey = 'id', preCombineField = 'ts',
  'hoodie.datasource.write.drop.partition.columns' = 'true');
INSERT INTO nulls VALUES ('a', 1, 2024), ('b', 1, NULL);

CREATE TABLE slash (id STRING, ts BIGINT, dt STRING) USING hudi
PARTITIONED BY (dt)
TBLPROPERTIES (type = 'cow', primaryKey = 'id', preCombineField = 'ts',
  'hoodie.datasource.write.drop.partition.columns' = 'true',
  'hoodie.datasource.write.hive_style_partitioning' = 'false',
  'hoodie.datasource.write.partitionpath.urlencode' = 'false');
INSERT INTO slash VALUES ('a', 1, '2024/01/10'), ('b', 1, '2025/02/20');

CREATE TABLE custom (id STRING, ts BIGINT, ems BIGINT) USING hudi
PARTITIONED BY (ems)
TBLPROPERTIES (type = 'cow', primaryKey = 'id', preCombineField = 'ts',
  'hoodie.datasource.write.drop.partition.columns' = 'true',
  'hoodie.datasource.write.keygenerator.class' = 'org.apache.hudi.keygen.CustomKeyGenerator',
  'hoodie.datasource.write.partitionpath.field' = 'ems:TIMESTAMP',
  'hoodie.keygen.timebased.timestamp.type' = 'EPOCHMILLISECONDS',
  'hoodie.keygen.timebased.output.dateformat' = 'yyyyMMdd',
  'hoodie.keygen.timebased.timezone' = 'UTC');
INSERT INTO custom VALUES ('a', 1, 1704844800000), ('b', 1, 1740009600000);

CREATE TABLE slashdate (id STRING, ts BIGINT, dt STRING) USING hudi
PARTITIONED BY (dt)
TBLPROPERTIES (type = 'cow', primaryKey = 'id', preCombineField = 'ts',
  'hoodie.datasource.write.drop.partition.columns' = 'true',
  'hoodie.datasource.write.slash.separated.date.partitioning' = 'true');
INSERT INTO slashdate VALUES ('a', 1, '2024-01-10'), ('b', 1, '2025-02-20');

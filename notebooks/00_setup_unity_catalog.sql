-- Databricks notebook source
CREATE EXTERNAL LOCATION IF NOT EXISTS el_shopstream_dev
  URL 'abfss://lakehouse@adlsshopstreamdev.dfs.core.windows.net/'
  WITH (STORAGE CREDENTIAL cred_shopstream)
  COMMENT 'Root of the ShopStream dev lakehouse';

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS shopstream_dev
  MANAGED LOCATION 'abfss://lakehouse@adlsshopstreamdev.dfs.core.windows.net/managed'
  COMMENT 'ShopStream e-commerce lakehouse (dev)';
USE CATALOG shopstream_dev;

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS shopstream_dev_backup
  MANAGED LOCATION 'abfss://lakehouse@adlsshopstreamdev.dfs.core.windows.net/backup'
  COMMENT 'Nightly DEEP CLONE backups of ShopStream dev (14 restore points)';
GRANT USE CATALOG, USE SCHEMA, SELECT ON CATALOG shopstream_dev_backup TO `data-engineers`;
USE CATALOG shopstream_dev;

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw, append-only, replayable copies of sources';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Cleaned, de-duplicated, conformed, CDC applied';
CREATE SCHEMA IF NOT EXISTS gold   COMMENT 'Business-level star schema, aggregates, semantic views';
CREATE SCHEMA IF NOT EXISTS ops    COMMENT 'Pipeline audit, watermarks, DQ results, checkpoints';

-- COMMAND ----------

CREATE EXTERNAL VOLUME IF NOT EXISTS bronze.landing
  LOCATION 'abfss://lakehouse@adlsshopstreamdev.dfs.core.windows.net/landing'
  COMMENT 'Raw landing zone (json/csv/parquet)';
CREATE VOLUME IF NOT EXISTS ops.checkpoints COMMENT 'Structured Streaming checkpoints';
CREATE VOLUME IF NOT EXISTS ops.schemas     COMMENT 'Auto Loader schema locations';

-- COMMAND ----------

GRANT USE CATALOG ON CATALOG shopstream_dev TO `data-engineers`;
GRANT USE CATALOG ON CATALOG shopstream_dev TO `data-analysts`;
GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA bronze TO `data-engineers`;
GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA silver TO `data-engineers`;
GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA gold   TO `data-engineers`;
GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT ON SCHEMA ops    TO `data-engineers`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME bronze.landing TO `data-engineers`;
GRANT USE SCHEMA, SELECT ON SCHEMA gold TO `data-analysts`;

-- COMMAND ----------

GRANT ALL PRIVILEGES ON CATALOG shopstream_dev TO `sp-shopstream-jobs`;

-- COMMAND ----------

SHOW SCHEMAS IN shopstream_dev;

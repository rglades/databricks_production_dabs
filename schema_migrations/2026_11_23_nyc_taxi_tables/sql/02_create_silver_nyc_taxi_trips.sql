-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS `${catalog}`.`${silver_schema}`;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${silver_schema}`.`nyc_taxi_trips` (
  `tpep_pickup_datetime` TIMESTAMP COMMENT 'Trip pickup timestamp',
  `tpep_dropoff_datetime` TIMESTAMP COMMENT 'Trip dropoff timestamp',
  `trip_distance` DOUBLE COMMENT 'Trip distance in miles',
  `fare_amount` DOUBLE COMMENT 'Base fare amount in USD',
  `pickup_zip` INT COMMENT 'Pickup taxi location/ZIP identifier',
  `dropoff_zip` INT COMMENT 'Dropoff taxi location/ZIP identifier',
  `_bundle_env` STRING COMMENT 'Deployment target environment (dev/staging/prod)',
  `_bundle_name` STRING COMMENT 'Source Databricks Asset Bundle name',
  `_source_table` STRING COMMENT 'Upstream external source URL or table identifier',
  `_ingested_at_utc` TIMESTAMP COMMENT 'UTC ingestion timestamp',
  `pickup_date` DATE COMMENT 'Derived trip pickup calendar date',
  `trip_duration_minutes` DOUBLE COMMENT 'Derived trip duration in minutes',
  `avg_speed_mph` DOUBLE COMMENT 'Derived average trip speed in mph',
  `_silver_processed_at_utc` TIMESTAMP COMMENT 'UTC Silver processing timestamp'
)
USING DELTA
COMMENT 'Cleaned, deduplicated, and enriched NYC Taxi trips.'
CLUSTER BY (`pickup_date`, `pickup_zip`);

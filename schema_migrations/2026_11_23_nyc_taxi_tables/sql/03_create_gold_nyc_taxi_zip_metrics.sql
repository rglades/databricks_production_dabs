-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS `${catalog}`.`${gold_schema}`;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${gold_schema}`.`nyc_taxi_zip_metrics` (
  `pickup_zip` INT COMMENT 'Pickup taxi location/ZIP identifier',
  `total_trips` BIGINT COMMENT 'Total validated trip count',
  `avg_trip_distance_miles` DOUBLE COMMENT 'Average trip distance in miles',
  `avg_trip_duration_minutes` DOUBLE COMMENT 'Average trip duration in minutes',
  `avg_speed_mph` DOUBLE COMMENT 'Average trip speed in mph',
  `avg_fare_usd` DOUBLE COMMENT 'Average fare amount in USD',
  `total_revenue_usd` DOUBLE COMMENT 'Total fare revenue in USD',
  `revenue_per_mile_usd` DOUBLE COMMENT 'Total revenue divided by total trip distance',
  `_gold_updated_at_utc` TIMESTAMP COMMENT 'UTC Gold aggregation timestamp'
)
USING DELTA
COMMENT 'Aggregated NYC Taxi revenue, volume, and speed KPIs by pickup location/ZIP.'
CLUSTER BY (`pickup_zip`);

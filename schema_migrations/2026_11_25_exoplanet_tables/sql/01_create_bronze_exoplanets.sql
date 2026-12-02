-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS `${catalog}`.`${bronze_schema}`;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${bronze_schema}`.`exoplanets` (
  `pl_name` STRING COMMENT 'Planet designation (e.g. Kepler-452 b)',
  `hostname` STRING COMMENT 'Host star identifier',
  `discoverymethod` STRING COMMENT 'Discovery method (Transit, Radial Velocity, etc.)',
  `disc_year` INT COMMENT 'Year of planet discovery',
  `disc_facility` STRING COMMENT 'Discovery telescope or observatory facility',
  `pl_orbper` DOUBLE COMMENT 'Orbital period in days',
  `pl_rade` DOUBLE COMMENT 'Planet radius in Earth radii',
  `pl_bmasse` DOUBLE COMMENT 'Planet mass or M*sin(i) in Earth masses',
  `pl_eqt` DOUBLE COMMENT 'Equilibrium temperature in Kelvin',
  `pl_orbsmax` DOUBLE COMMENT 'Orbit semi-major axis in AU',
  `pl_orbeccen` DOUBLE COMMENT 'Orbital eccentricity',
  `st_teff` DOUBLE COMMENT 'Host star effective temperature in Kelvin',
  `st_rad` DOUBLE COMMENT 'Host star radius in Solar radii',
  `st_mass` DOUBLE COMMENT 'Host star mass in Solar masses',
  `sy_dist` DOUBLE COMMENT 'System distance in parsecs',
  `sy_vmag` DOUBLE COMMENT 'Stellar apparent V-band magnitude',
  `_bundle_env` STRING COMMENT 'Deployment target environment (dev/staging/prod)',
  `_bundle_name` STRING COMMENT 'Source Databricks Asset Bundle name',
  `_source_table` STRING COMMENT 'Upstream external source URL or table identifier',
  `_ingested_at_utc` TIMESTAMP COMMENT 'UTC ingestion timestamp'
)
USING DELTA
COMMENT 'Bronze NASA Exoplanet Archive records ingested over HTTPS with audit metadata.';

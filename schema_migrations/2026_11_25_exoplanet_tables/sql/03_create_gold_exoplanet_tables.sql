-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS `${catalog}`.`${gold_schema}`;

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${gold_schema}`.`exoplanet_by_discovery_method` (
  `discoverymethod` STRING,
  `total_planets` BIGINT,
  `avg_radius_earth_radii` DOUBLE,
  `avg_mass_earth_masses` DOUBLE,
  `avg_mass_jupiter_masses` DOUBLE,
  `avg_equilibrium_temperature_k` DOUBLE,
  `min_equilibrium_temperature_k` DOUBLE,
  `max_equilibrium_temperature_k` DOUBLE,
  `avg_orbital_period_days` DOUBLE,
  `avg_eccentricity` DOUBLE,
  `_gold_updated_at_utc` TIMESTAMP
)
USING DELTA
COMMENT 'Gold exoplanet metrics aggregated by discovery method.';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${gold_schema}`.`exoplanet_by_planet_type` (
  `planet_type` STRING,
  `total_planets` BIGINT,
  `avg_radius_earth_radii` DOUBLE,
  `avg_mass_earth_masses` DOUBLE,
  `avg_mass_jupiter_masses` DOUBLE,
  `avg_equilibrium_temperature_k` DOUBLE,
  `avg_orbital_period_days` DOUBLE,
  `avg_eccentricity` DOUBLE,
  `avg_distance_parsecs` DOUBLE,
  `avg_stellar_magnitude` DOUBLE,
  `_gold_updated_at_utc` TIMESTAMP
)
USING DELTA
COMMENT 'Gold exoplanet metrics aggregated by classified planet type.';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${gold_schema}`.`exoplanet_by_stellar_class` (
  `stellar_class` STRING,
  `total_planets` BIGINT,
  `avg_planet_radius_earth_radii` DOUBLE,
  `avg_planet_mass_earth_masses` DOUBLE,
  `avg_planet_temperature_k` DOUBLE,
  `avg_stellar_temperature_k` DOUBLE,
  `avg_stellar_radius_solar_radii` DOUBLE,
  `avg_stellar_mass_solar_masses` DOUBLE,
  `_gold_updated_at_utc` TIMESTAMP
)
USING DELTA
COMMENT 'Gold exoplanet metrics aggregated by host star spectral class.';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${gold_schema}`.`exoplanet_by_habitable_zone` (
  `temperature_rating` STRING,
  `total_planets` BIGINT,
  `avg_radius_earth_radii` DOUBLE,
  `avg_equilibrium_temperature_k` DOUBLE,
  `avg_orbital_period_days` DOUBLE,
  `avg_eccentricity` DOUBLE,
  `avg_distance_parsecs` DOUBLE,
  `_gold_updated_at_utc` TIMESTAMP
)
USING DELTA
COMMENT 'Gold exoplanet metrics aggregated by habitable zone / temperature rating.';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${gold_schema}`.`exoplanet_by_discovery_year` (
  `disc_year` INT,
  `total_discoveries` BIGINT,
  `avg_radius_earth_radii` DOUBLE,
  `avg_mass_earth_masses` DOUBLE,
  `avg_equilibrium_temperature_k` DOUBLE,
  `avg_orbital_period_days` DOUBLE,
  `_gold_updated_at_utc` TIMESTAMP
)
USING DELTA
COMMENT 'Gold exoplanet discovery counts and averages by discovery year.';

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS `${catalog}`.`${gold_schema}`.`exoplanet_by_discovery_facility` (
  `disc_facility` STRING,
  `total_discoveries` BIGINT,
  `avg_radius_earth_radii` DOUBLE,
  `avg_equilibrium_temperature_k` DOUBLE,
  `avg_orbital_period_days` DOUBLE,
  `_gold_updated_at_utc` TIMESTAMP
)
USING DELTA
COMMENT 'Gold exoplanet discovery counts and averages by observatory facility.';

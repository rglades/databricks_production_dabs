# NASA Exoplanet Archive — Production Databricks ETL Pipeline

PySpark Medallion architecture (Bronze → Silver → Gold) for the NASA Exoplanet Archive dataset.
Ingests 6,470+ confirmed exoplanets from the NASA Exoplanet Archive (Caltech/IPAC) hosted on Hugging Face,
applies complex planetary classification with **pandas UDFs**, and aggregates multi-dimensional analytics.

## Dataset Source
- **Name**: NASA Exoplanet Archive (juliensimon/nasa-exoplanets)
- **URL**: https://huggingface.co/datasets/juliensimon/nasa-exoplanets
- **Format**: Apache Parquet (453 KB, 6,470 rows)
- **License**: CC-BY-4.0

## Pipeline Architecture (3 Stages)

### Bronze — `01_ingest_bronze.py`
External data ingestion from Hugging Face Parquet via HTTPS into UC Volume.

| Step | Action |
|------|--------|
| 1 | Download Parquet file to `/Volumes/workspace/default/common/landing/exoplanet_catalog/` |
| 2 | Read Parquet and cast column types |
| 3 | Validate required schema contract (14 columns) |
| 4 | Append Bronze audit metadata (`_bundle_env`, `_bundle_name`, `_ingested_at_utc`) |

### Silver — `02_transform_silver.py`
Complex enrichment with **4 pandas UDFs** + Spark optimizations.

| UDF | Purpose | Key Logic |
|-----|---------|-----------|
| `classify_planet_type()` | Planet type classification | Fulton gap at ~1.6 R⊕, Hot Jupiter flag (T_eq > 300 K), Gas/Ice Giant thresholds |
| `compute_orbital_energy()` | Orbital characteristics | Semi-major axis (AU), orbital period, eccentricity |
| `classify_stellar_class()` | Host star spectral type | O/B/A/F/G/K/M based on T_eff (K) |
| `flag_habitable_zone()` | Habitable zone detection | T_eq between 200–310 K (conservative HZ) |

### Gold — `03_aggregate_gold.py`
Multi-table aggregation producing 5 analytical tables:

| Gold Table | Aggregation Axis | Key Metrics |
|------------|-----------------|-------------|
| `exoplanet_by_discovery_method` | Transit / RV / Microlensing / etc. | Planet count, avg radius/mass/temp, orbital stats |
| `exoplanet_by_planet_type` | Rocky / Super-Earth / Mini-Neptune / Gas Giant / Ice Giant | Population stats by type |
| `exoplanet_by_stellar_class` | O/B/A/F/G/K/M stars | Planets per star class, stellar parameter averages |
| `exoplanet_by_habitable_zone` | Cold / Habitable / Warm / Hot | HZ candidates, temperature distribution |
| `exoplanet_by_discovery_year` | 1992–2026 | Temporal trend analysis of exoplanet discoveries |
| `exoplanet_by_discovery_facility` | Kepler / TESS / HST / etc. | Top discovery facilities |

## Usage

### Deploy to Dev
```bash
databricks-bundle deploy -r dev -p databricks_production_dabs/dabs/batch/exoplanet_catalog/
```

### Deploy to Prod (requires `v*` git tag)
```bash
databricks-bundle deploy -r prod -p databricks_production_dabs/dabs/batch/exoplanet_catalog/
```

### Run Tests
```bash
pytest tests/test_exoplanet_pipeline.py -v
```

## Column Definitions (Silver)

| Column | Type | Description |
|--------|------|-------------|
| `pl_name` | string | Planet designation (e.g., "Kepler-452 b") |
| `hostname` | string | Host star identifier |
| `discoverymethod` | string | Transit, Radial Velocity, Microlensing, etc. |
| `disc_year` | int | Discovery year |
| `pl_orbper` | double | Orbital period (days) |
| `pl_rade` | double | Planet radius in Earth radii |
| `pl_bmasse` | double | Planet mass in Jupiter masses |
| `pl_eqt` | double | Equilibrium temperature (K) |
| `st_teff` | double | Star effective temperature (K) |
| `pl_orbsmax` | double | Max observed orbital separation (AU) |
| `pl_orbeccen` | double | Orbital eccentricity |
| `sy_dist` | double | System distance (parsecs) |
| `sy_vmag` | double | Stellar apparent V-band magnitude |
| `planet_type` | string | Classified planet type (Bronze → Silver UDF) |
| `stellar_class` | string | Host star spectral class (Bronze → Silver UDF) |
| `in_habitable_zone` | boolean | Conservative HZ flag (Bronze → Silver UDF) |
| `temperature_rating` | string | Cold / Habitable / Warm / Hot (Bronze → Silver UDF) |

# NASA Exoplanet Archive — Production Databricks ETL Pipeline

PySpark Medallion architecture (Bronze → Silver → Gold) for the NASA Exoplanet Archive dataset.
Ingests confirmed exoplanets directly from the official NASA Exoplanet Archive TAP API (`pscomppars`),
enriches records using native Spark SQL expressions, and aggregates multi-dimensional Gold analytics tables.

## Dataset Source
- **Name**: NASA Exoplanet Archive (`pscomppars` — Planetary Systems Composite Parameters)
- **URL**: `https://exoplanetarchive.ipac.caltech.edu/TAP/sync?query=select+pl_name,hostname,discoverymethod,disc_year,disc_facility,pl_orbper,pl_rade,pl_bmasse,pl_eqt,pl_orbsmax,pl_orbeccen,st_teff,st_rad,st_mass,sy_dist,sy_vmag+from+pscomppars&format=csv`
- **Format**: CSV over HTTPS

## Pipeline Architecture (3 Stages)

### Bronze — `01_ingest_bronze.py`
External data ingestion from the NASA Exoplanet Archive TAP API via HTTPS into the Unity Catalog Volume.

| Step | Action |
|------|--------|
| 1 | Stream CSV to `/Volumes/workspace/default/common/landing/exoplanet_catalog/nasa_exoplanets.csv` |
| 2 | Read CSV and cast column types (`string`, `int`, `double`) |
| 3 | Validate required schema contract (16 columns) |
| 4 | Append Bronze audit metadata (`_bundle_env`, `_bundle_name`, `_source_table`, `_ingested_at_utc`) and write `exoplanets` |

### Silver — `02_transform_silver.py`
Native Spark SQL cleaning, deduplication (`pl_name`), and planetary enrichment.

| Derived Column | Purpose | Key Logic |
|----------------|---------|-----------|
| `planet_type` | Planet type classification | Fulton gap at ~1.6 R⊕, Hot Neptune / Hot Jupiter (`T_eq > 1000 K`), Gas/Ice Giant thresholds |
| `stellar_class` | Host star spectral type | O/B/A/F/G/K/M based on `st_teff` (K) |
| `in_habitable_zone` | Habitable zone detection | `pl_eqt` between `200 K` and `310 K` |
| `temperature_rating` | Thermal classification | `Cold` / `Habitable` / `Warm` / `Hot` / `Unknown` |
| `planet_mass_jupiter_masses` | Unit conversion | `round(pl_bmasse / 317.8, 4)` |

### Gold — `03_aggregate_gold.py`
Multi-table aggregation producing 6 analytical Delta tables:

| Gold Table | Aggregation Axis | Key Metrics |
|------------|-----------------|-------------|
| `exoplanet_by_discovery_method` | Transit / RV / Microlensing / etc. | Planet count, avg radius/mass/temp, orbital stats |
| `exoplanet_by_planet_type` | Rocky / Super-Earth / Mini-Neptune / Gas Giant / etc. | Population stats by type |
| `exoplanet_by_stellar_class` | O/B/A/F/G/K/M stars | Planets per star class, stellar parameter averages |
| `exoplanet_by_habitable_zone` | Cold / Habitable / Warm / Hot / Unknown | HZ candidates, temperature distribution |
| `exoplanet_by_discovery_year` | Discovery year | Temporal trend analysis of exoplanet discoveries |
| `exoplanet_by_discovery_facility` | Kepler / TESS / La Silla / etc. | Top discovery facilities |

## Usage

### Deploy & Run on Dev
```bash
cd dabs/batch/exoplanet_catalog
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run exoplanet_catalog_pipeline_job -t dev
```

### Deploy to Prod
```bash
cd dabs/batch/exoplanet_catalog
databricks bundle deploy -t prod
```

### Run Unit Tests
```bash
pytest dabs/batch/exoplanet_catalog/tests/test_exoplanet_pipeline.py -v
```

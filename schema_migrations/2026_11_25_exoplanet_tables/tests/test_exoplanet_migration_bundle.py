"""Unit tests for dated SQL schema migration bundle 2026_11_25_exoplanet_tables."""

from pathlib import Path

import yaml

BUNDLE_DIR = Path(__file__).resolve().parents[1]


def test_migration_bundle_manifest():
    manifest = BUNDLE_DIR / "databricks.yml"
    assert manifest.exists()
    config = yaml.safe_load(manifest.read_text())

    assert config["bundle"]["name"] == "schema_migration_2026_11_25_exoplanet_tables"
    assert config["targets"]["dev"]["variables"]["bronze_schema"] == "bronze_dev"
    assert config["targets"]["dev"]["variables"]["silver_schema"] == "silver_dev"
    assert config["targets"]["dev"]["variables"]["gold_schema"] == "gold_dev"
    assert config["targets"]["prod"]["variables"]["bronze_schema"] == "bronze"
    assert config["targets"]["prod"]["variables"]["silver_schema"] == "silver"
    assert config["targets"]["prod"]["variables"]["gold_schema"] == "gold"


def test_migration_job_runs_sql_tasks_in_order():
    job_file = BUNDLE_DIR / "resources" / "migration_job.yml"
    assert job_file.exists()
    job_cfg = yaml.safe_load(job_file.read_text())

    job = job_cfg["resources"]["jobs"]["migration_2026_11_25_exoplanet_tables_job"]
    task_keys = [t["task_key"] for t in job["tasks"]]
    assert task_keys == [
        "01_create_bronze_exoplanets",
        "02_create_silver_exoplanets",
        "03_create_gold_exoplanet_tables",
    ]
    notebook_paths = [t["notebook_task"]["notebook_path"] for t in job["tasks"]]
    assert notebook_paths == [
        "../sql/01_create_bronze_exoplanets.sql",
        "../sql/02_create_silver_exoplanets.sql",
        "../sql/03_create_gold_exoplanet_tables.sql",
    ]


def test_sql_migration_files_define_tables_and_columns():
    sql_dir = BUNDLE_DIR / "sql"

    bronze_sql = (sql_dir / "01_create_bronze_exoplanets.sql").read_text()
    assert "CREATE SCHEMA IF NOT EXISTS `${catalog}`.`${bronze_schema}`" in bronze_sql
    assert "CREATE TABLE IF NOT EXISTS `${catalog}`.`${bronze_schema}`.`exoplanets`" in bronze_sql
    assert "`disc_facility` STRING" in bronze_sql
    assert "`_ingested_at_utc` TIMESTAMP" in bronze_sql

    silver_sql = (sql_dir / "02_create_silver_exoplanets.sql").read_text()
    assert "CREATE TABLE IF NOT EXISTS `${catalog}`.`${silver_schema}`.`exoplanets`" in silver_sql
    assert "`planet_type` STRING" in silver_sql
    assert "`in_habitable_zone` BOOLEAN" in silver_sql

    gold_sql = (sql_dir / "03_create_gold_exoplanet_tables.sql").read_text()
    for table_name in [
        "exoplanet_by_discovery_method",
        "exoplanet_by_planet_type",
        "exoplanet_by_stellar_class",
        "exoplanet_by_habitable_zone",
        "exoplanet_by_discovery_year",
        "exoplanet_by_discovery_facility",
    ]:
        assert f"CREATE TABLE IF NOT EXISTS `${{catalog}}`.`${{gold_schema}}`.`{table_name}`" in gold_sql

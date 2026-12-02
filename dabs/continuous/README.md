# Continuous Databricks Asset Bundles (`dabs/continuous/`)

Place continuous / streaming Databricks Asset Bundles (e.g., Structured Streaming, Auto Loader `continuous` triggers, or always-on Lakeflow Jobs) in subdirectories under `dabs/continuous/<bundle_name>/`.

## Available Continuous Bundles
- [`ecommerce_cdc/`](./ecommerce_cdc/README.md): Serverless continuous job using Structured Streaming, Auto Loader (`cloudFiles`), `foreachBatch` + atomic SCD Type 2 Delta `MERGE INTO`, Gold KPIs, and a deterministic E-Commerce Orders CDC event generator.

Each bundle should follow the standard structure:
```text
dabs/continuous/<bundle_name>/
├── databricks.yml
├── resources/
├── src/
└── tests/
```

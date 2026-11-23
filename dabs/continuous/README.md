# Continuous Databricks Asset Bundles (`dabs/continuous/`)

Place continuous / streaming Databricks Asset Bundles (e.g., Structured Streaming, Auto Loader `continuous` triggers, or always-on Lakeflow Jobs) in subdirectories under `dabs/continuous/<bundle_name>/`.

Each bundle should follow the standard structure:
```text
dabs/continuous/<bundle_name>/
├── databricks.yml
├── resources/
├── src/
└── tests/
```

## Problem
<!-- Quick summary of what the issue or business need is -->

## Solution
<!-- How this code aims to solve that problem -->

## Changes
<!-- Bulleted list of changes in the code -->
- 

## Validation
<!-- A table of runs in Databricks or local runs or tests performed with hyperlinks where applicable -->

| Validation Type | Environment / Target | Run / Test Name | Status | Link / Evidence |
| :--- | :--- | :--- | :--- | :--- |
| Local Unit Tests (`pytest`) | Local (`py311`) | `pytest tests/` | ✅ Passed | `local-run` |
| DAB Bundle Validation | Databricks Free Edition (`dev`) | `databricks bundle validate -t dev` | ✅ Valid | [Workspace](https://dbc-feeaafba-d526.cloud.databricks.com/) |
| Databricks Job Run | Databricks Free Edition (`dev`) | `nyc_taxi_pipeline_job` | ✅ Succeeded | [Job Run Link](https://dbc-feeaafba-d526.cloud.databricks.com/#job/list) |

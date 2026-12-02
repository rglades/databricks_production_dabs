## Problem
<!-- What are we trying to solve? -->

---

## Changes
<!-- Bulleted list of code changes and what they do -->
- 

---

## Explanation
<!-- How this new code works, explained simply with a numbered list or bullet points and concrete examples. Keep it short and concise. -->
1. 

---

## Validation
<!-- A highly readable table of evidence that this works (Databricks runs with hyperlinks, unit test results, CI checks) -->

| Validation Type | Environment / Target | Run / Test Name | Status | Link / Evidence |
| :--- | :--- | :--- | :--- | :--- |
| Unit Tests (`pytest`) | GitHub Actions (`py3.11`) | `pytest common/ schema_migrations/ dabs/ -v` | ✅ Passed | [CI Run Link](https://github.com/) |
| DAB Bundle Validation | Databricks (`dev`) | `databricks bundle validate -t dev` | ✅ Valid | [Workspace](https://dbc-feeaafba-d526.cloud.databricks.com/) |
| Databricks Job Run | Databricks (`dev`) | `<job_name>` | ✅ Succeeded | [Job Run Link](https://dbc-feeaafba-d526.cloud.databricks.com/#job/list) |

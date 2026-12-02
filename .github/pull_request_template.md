## Problem
<!-- What are we trying to solve? -->

---

## Changes
<!-- Bulleted list of code changes and what they do -->
- 

---

## Explanation
<!-- Explain how ALL major features/bundles in main..HEAD work, concisely and clearly:
1. End-to-End Flow: numbered walkthrough of how each bundle/feature runs.
2. Key Design Choices: why non-obvious orchestration, triggers, checkpoints, or Spark/Delta patterns work this way.
3. Concrete Example: short input -> output or before/after table showing the exact behavior. -->

### End-to-End Flow
1. 

### Key Design Choices
- 

### Concrete Example
| Input / Event | Behavior | Output / Table State |
| :--- | :--- | :--- |
| `<input>` | `<what happens>` | `<resulting row/state>` |

---

## Validation
<!-- A highly readable table of evidence that this works (Databricks runs with hyperlinks, unit test results, CI checks) -->

| Validation Type | Environment / Target | Run / Test Name | Status | Link / Evidence |
| :--- | :--- | :--- | :--- | :--- |
| Unit Tests (`pytest`) | GitHub Actions (`py3.11`) | `pytest common/ schema_migrations/ dabs/ -v` | ✅ Passed | [CI Run Link](https://github.com/) |
| DAB Bundle Validation | Databricks (`dev`) | `databricks bundle validate -t dev` | ✅ Valid | [Workspace](https://dbc-feeaafba-d526.cloud.databricks.com/) |
| Databricks Job Run | Databricks (`dev`) | `<job_name>` | ✅ Succeeded | [Job Run Link](https://dbc-feeaafba-d526.cloud.databricks.com/#job/list) |

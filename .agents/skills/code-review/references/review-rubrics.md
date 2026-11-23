# Databricks 4-Subagent PR Review Rubrics & Pricing Reference

Use these criteria and pricing formulas when running the 4 subagents in `.agents/skills/code-review/SKILL.md`.

---

## 0. Core Review Principle: No Out-of-the-Blue or Pedantic Suggestions

- **Diff-Scoped Only**: Only report issues directly introduced or changed in `git diff main...HEAD`. Do not audit unchanged code or suggest unrelated refactors.
- **Material Impact Required**: Only flag findings with a real, measurable impact on correctness, production stability, runtime performance, security, or cost. If no material findings apply to a section, output `🟢 **None**` rather than inventing low-value filler suggestions.
- **Schema & Clustering Context**: Table DDL, column evolution, and optional `CLUSTER BY` definitions live in `schema_migrations/`, not inside ETL task writes. Do **not** suggest adding manual Liquid Clustering (`CLUSTER BY`) or partitioning to small tables (< 1 TB / sample datasets) or when Unity Catalog Predictive Optimization (`CLUSTER BY AUTO`) is enabled.
- **Environment Awareness**: Do **not** flag minor stylistic choices (e.g., chaining a small number of `.withColumn()` calls outside loops) or enterprise Service Principal / production-only hardening on Databricks Free Edition / sandbox targets unless it causes an actual failure or vulnerability.

---

## 1. Stoplight Definitions

| Stoplight | General Issues / Inefficiencies / Security | Blockers Section | Cost Impact Section |
| :--- | :--- | :--- | :--- |
| 🔴 **Red** | Almost as bad as a blocker; high risk of failure, severe slowdown, or security exposure | Prevents the PR from being published or merged | **$100+ / month** net increase |
| 🟡 **Yellow** | Medium impact; noticeable tech debt, suboptimal Spark shuffle, or moderate security hardening needed | N/A (Blockers are always 🔴) | **$25 – $100 / month** net increase |
| 🟢 **Green** | Low impact; minor polish, small optimization, or informational finding | No blockers found | **< $25 / month** net increase (includes **$0** and **cost savings**) |

---

## 2. Subagent 1: Blockers vs. Issues Rubric

### What Qualifies as a 🔴 Blocker?
- Invalid `databricks.yml` or resource YAML syntax that will fail `databricks bundle validate`.
- Missing or broken references to notebooks, Python wheel packages, or Unity Catalog volumes.
- Destructive table operations (`overwrite` without partition/replaceWhere scoping on append-only production tables, or dropping production schemas).
- Hardcoded dev paths or workspace IDs inside production target blocks without variable overrides.
- Breaking schema changes on downstream gold/serving tables without migration logic.

### What Qualifies as an Issue (🟢 / 🟡 / 🔴)?
- Missing unit tests in `tests/` for core new transformation or DDL logic introduced in the diff.
- Missing job timeout (`timeout_seconds`), retry policy (`max_retries`), or `max_concurrent_runs` on newly added production jobs.
- Concrete error-handling gaps or edge-case bugs in modified functions.

---

## 3. Subagent 2: Performance (`Inefficiencies`) Rubric

- **🔴 High-Impact Inefficiency**:
  - `.collect()` or `.toPandas()` on large/unfiltered Spark DataFrames.
  - Standard Python `@udf` on large DataFrames causing JVM-to-Python serialization overhead per row.
  - Cartesian joins (`crossJoin`) or unbroadcasted small lookup joins against multi-million-row tables.
  - Reading an entire unpruned Delta table inside a loop.
- **🟡 Medium-Impact Inefficiency**:
  - Chaining `.withColumn()` inside a loop over dozens of columns (instead of a single `.select()` / `.withColumns()`).
  - Filtering invalid/outlier rows *after* a wide shuffle (`.dropDuplicates()`, `groupBy`, or `join`) instead of pushing filters before the shuffle.
  - Missing `.cache()` / `.persist()` when an expensive DataFrame is actioned multiple times.
- **🟢 Low-Impact Inefficiency**:
  - Redundant shuffles (e.g. unnecessary `.repartition()`) on medium/large datasets where AQE already optimizes file sizes.

---

## 4. Subagent 3: Security Rubric

- **🔴 High-Impact Security Finding**:
  - Hardcoded Databricks Personal Access Tokens (`dapi...`), AWS/Azure/GCP credentials, or webhook secrets in code, YAML, or init scripts.
  - Exposing raw PII/PUI (SSNs, emails, phone numbers, exact GPS coordinates, financial account numbers) in logs (`print()`, `logger.info(df.collect())`) or unmasked public/gold tables.
  - Unsanitized string interpolation in `spark.sql(f"SELECT * FROM {table} WHERE id = '{user_input}'")`.
- **🟡 Medium-Impact Security Finding**:
  - Init scripts downloading unverified binaries over HTTP or without checksum verification.
  - Overly broad `CAN_MANAGE` permissions granted to `users` group in DAB `permissions:` blocks in `prod`.
- **🟢 Low-Impact Security Finding**:
  - Missing `sensitive = true` or log redaction on non-secret configuration variables.

---

## 5. Subagent 4: Cost Impact Reference & Formula

When estimating monthly Databricks cost delta from a code diff, inspect:
1. **Schedule Frequency (`Runs_Per_Month`)**:
   - Cron `0 * * * *` (hourly) = `730 runs/month`
   - Cron `0 */2 * * *` (every 2 hours) = `365 runs/month`
   - Cron `0 0 * * *` (daily) = `30 runs/month`
   - Triggered / manual / CI-only = estimate based on trigger cadence (e.g., `30 runs/month` for daily batch).
2. **Compute Rate (`Hourly_Rate_USD`)**:
   - **Jobs Compute (Classic Photon / Standard)**:
     - Standard Jobs DBU rate: `~$0.15 / DBU` (Enterprise Jobs Compute baseline)
     - Example 4-core node (e.g., `i3.xlarge` / `Standard_DS3_v2` / `m5d.xlarge`): `~1.0 DBU/hr` (`$0.15/hr` DBU) + `~$0.20/hr` cloud VM = **`~$0.35 / node-hour`**.
     - Cluster hourly cost = `(1 Driver + N Workers) × $0.35/hr`.
   - **Serverless Jobs Compute**:
     - `~2.0 DBU/hr` per serverless worker unit at `~$0.35 / DBU` = **`~$0.70 / worker-hour`** (includes cloud infra, zero spin-up idle time, typically 30–50% faster runtime).
3. **Runtime Delta (`Delta_Hours_Per_Run`)**:
   - Estimate runtime added or saved by the diff (including cluster spin-up overhead of ~4 mins/run for classic clusters vs ~0.2 mins/run for serverless, plus query execution time changes from shuffle/UDF/scan changes).
4. **Storage Delta (`Delta_Storage_GB`)**:
   - Cloud object storage (S3 / ADLS / GCS): **`$0.023 / GB-month`**.

### Standard Cost Calculation Formula:
```text
Monthly_Cost_USD = (Runs_Per_Month × Delta_Hours_Per_Run × Cluster_Nodes × Node_Hourly_Rate_USD) + (Delta_Storage_GB × $0.023)
```

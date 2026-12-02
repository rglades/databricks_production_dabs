# Databricks Production DABs — Engineering & Review Standards

## 1. Triggering the `commit`, `code-review`, and `pr` Skills
- **`commit` Skill (`.agents/skills/commit/SKILL.md`)**: Invoke whenever committing changes to format commit messages using Conventional Commits (`feat()`, `fix()`, `perf()`, `ci()`, `chore()`, `refactor()`, `test()`, `docs()`, `security()`).
- **`code-review` Skill (`.agents/skills/code-review/SKILL.md`)**: Invoke whenever a user runs `/code-review` or asks for a code review against `main` without publishing a PR.
- **`pr` Skill (`.agents/skills/pr/SKILL.md`)**: Invoke whenever a user runs `/pr` or asks to push to a PR, open a PR, or update an existing PR. It composes `commit` + `code-review`.
- **Blocker Gate**: If the `code-review` 4-subagent review identifies any 🔴 **Blockers**, the `pr` skill must **not** push the branch or publish/update the PR — print the full review in chat and wait for the blockers to be resolved.
- **Diff Target**: Always make sure local `main` is updated from `origin/main` first, and evaluate only the diff against `main` (`git diff main...HEAD`).

## 2. Pull Request Description Template
When creating or updating a PR description, always populate `.agents/templates/pr_description.md` (with `---` section dividers):
- **Problem**: What we are trying to solve.
- **Changes**: Bulleted list of code changes and what they do.
- **Explanation**: Concise plain-English walkthrough covering **all major features/bundles in `main..HEAD`** with: (1) an end-to-end numbered flow, (2) key design choices explaining *why*, and (3) a concrete input → output / before-after example.
- **Validation**: Highly readable table of evidence that the changes work (Databricks runs with hyperlinks, unit test results, CI checks).

## 3. PySpark & Databricks Best Practices
- **Avoid Python UDFs**: Prefer native `pyspark.sql.functions` or Pandas vectorized UDFs (`@pandas_udf`) when built-in expressions are insufficient.
- **Avoid Driver Bottlenecks**: Never run `.collect()` or `.toPandas()` on unbounded DataFrames.
- **Schema & Clustering Management (`schema_migrations/`)**: Table creation, column definitions, schema evolution, and optional Liquid Clustering (`CLUSTER BY (...)`) are managed declaratively in `schema_migrations/` rather than ad-hoc inside ETL task writes. Prefer `CLUSTER BY AUTO` / Predictive Optimization (or explicit `CLUSTER BY` in `schema_migrations/`) over legacy `PARTITIONED BY` clauses on large tables.
- **Unity Catalog Three-Level Namespace**: Reference tables using `<catalog>.<schema>.<table>` (parameterized by DAB target variables) and store init scripts or raw artifacts in Unity Catalog Volumes (`/Volumes/<catalog>/<schema>/<volume>/`).
- **Compute Cost Hygiene**:
  - Use Serverless Jobs compute or appropriately sized job clusters with `auto_termination_minutes` (or job cluster ephemeral lifecycle) instead of all-purpose clusters for scheduled pipelines.
  - Set `max_concurrent_runs` and timeout thresholds (`timeout_seconds`) on all production jobs.

## 4. DAB Documentation, Testing, & Readability Standards
- **Mandatory `README.md` per DAB**: Every bundle under `dabs/` must include a `README.md` explaining how the bundle works in plain language (jobs/tasks, triggers, checkpoints/state, SCD/CDC behavior, deploy/run commands, and verification queries).
- **Mandatory Unit Tests (`tests/`)**: Every DAB must ship with unit tests covering YAML contracts and core logic.
- **Code Quality & Comments**: Keep code concise, readable, accurate, and efficient; add purposeful inline comments explaining *why* non-obvious patterns exist so both human reviewers and other AI agents can quickly understand and safely modify the code.

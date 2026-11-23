# Production Databricks Asset Bundles (DABs) — CI/CD & Multi-Agent Blueprint

This repository provides a production-ready template for managing a locked-down Databricks data engineering environment using **Databricks Asset Bundles (DABs)**, **GitHub Actions CI/CD**, shared initialization scripts and modules (`common/`), and an automated **4-Subagent Pull Request Review Skill** compatible across **Antigravity**, **OpenAI Codex**, and **Claude Code**.

---

## 1. Repository Structure

```text
databricks_production_dabs/
├── .agents/
│   ├── rules/
│   │   └── databricks-standards.md     # Always-on Databricks, commit, & PR enforcement rules
│   ├── skills/
│   │   ├── commit/
│   │   │   └── SKILL.md                # Conventional CI/CD commit skill (perf(), ci(), chore(), feat(), etc.)
│   │   ├── code-review/
│   │   │   ├── SKILL.md                # Standalone 4-subagent code review skill (Blockers/Issues, Perf, Security, Cost)
│   │   │   ├── references/
│   │   │   │   └── review-rubrics.md   # Stoplight criteria & DBU cost calculation formulas
│   │   │   └── scripts/
│   │   │       └── prepare_diff.sh     # Syncs local main with origin/main and computes branch diff
│   │   └── pr/
│   │       ├── SKILL.md                # PR skill (invokes `commit` + `code-review`, enforces Blocker Gate, posts PR comment)
│   │       └── scripts/
│   │           └── post_pr_review.sh   # Hides older review comments and posts new PR review via gh CLI
│   └── templates/
│       ├── pr_description.md           # Standard PR description template (Problem, Solution, Changes, Validation)
│       └── code_review.md              # Standard 4-subagent PR code review template (output identically in chat & PR comment)
├── .github/
│   ├── pull_request_template.md        # GitHub PR description template mirror
│   └── workflows/
│       ├── ci_tests.yml                    # Runs Ruff lint & Pytest unit tests on pull requests
│       ├── dev_deployment.yml              # Deploys common/ and DAB bundles to the Dev workspace
│       ├── prod_deployment.yml             # Tag release (v*) deployment for common/ and DABs to Prod
│       ├── init_script_deployment.yml      # Validates & deploys common/init_scripts/init_pypi.sh & dab_common to UC Volume
│       └── schema_migration_deployment.yml # Separate workflow to deploy & run dated SQL DABs in schema_migrations/
├── common/
│   ├── init_scripts/
│   │   └── init_pypi.sh                # Installs /Volumes/workspace/default/common/pypi/*.whl first, falls back to public PyPI
│   └── dab_common/                     # Shared Python modules deployed to /Volumes/workspace/default/common/dab_common/
│       ├── logging/
│       │   └── job_logger.py           # Clean structured banners, timestamps, and step timers for job output
│       ├── orchestration/
│       │   └── runner.py               # TaskContext, Spark session bootstrap, audit metadata, and Delta writer
│       └── testing/
│           └── test_runner.py          # Shared unit test assertions, schema validators, and mock helpers
├── dabs/
│   ├── batch/
│   │   └── nyc_taxi/                   # Example batch Spark ETL DAB using public NYC Taxi data (samples.nyctaxi.trips)
│   │       ├── databricks.yml          # DAB manifest targeting dev & prod
│   │       ├── resources/
│   │       │   └── nyc_taxi_job.yml    # Medallion Spark ETL job definition
│   │       ├── src/
│   │       │   ├── 01_ingest_bronze.py     # Task 01: Extract raw trips -> bronze.nyc_taxi_trips
│   │       │   ├── 02_transform_silver.py  # Task 02: Clean & enrich -> silver.nyc_taxi_trips
│   │       │   └── 03_aggregate_gold.py    # Task 03: Aggregate KPIs -> gold.nyc_taxi_zip_metrics
│   │       └── tests/
│   │           └── test_taxi_pipeline.py
│   └── continuous/                     # Continuous / streaming Databricks Asset Bundles
├── schema_migrations/                  # Temporary dated SQL-only migration DABs (deployed separately from prod_deployment.yml)
│   └── 2026_11_23_nyc_taxi_tables/     # Dated SQL migration DAB for NYC Taxi tables
│       ├── databricks.yml              # Targets dev (bronze_dev/silver_dev/gold_dev) & prod (bronze/silver/gold)
│       ├── resources/
│       │   └── migration_job.yml       # Serverless SQL notebook job
│       ├── sql/
│       │   ├── 01_create_bronze_nyc_taxi_trips.sql
│       │   ├── 02_create_silver_nyc_taxi_trips.sql
│       │   └── 03_create_gold_nyc_taxi_zip_metrics.sql
│       └── tests/
│           └── test_migration_bundle.py
├── AGENTS.md                           # Universal agent instructions (Antigravity, Codex)
├── CLAUDE.md                           # Claude Code entry point (imports @AGENTS.md)
└── README.md
```

---

## 2. Databricks Workspace & Volume Integration

- **Workspace URL**: `https://dbc-feeaafba-d526.cloud.databricks.com/`
- **Workspace ID**: `7474660376900239`
- **Unity Catalog Volume (`/Volumes/workspace/default/common`)**:
  - `/Volumes/workspace/default/common/init_scripts/init_pypi.sh`: Cluster init script that configures wheel-first resolution.
  - `/Volumes/workspace/default/common/pypi/*.whl`: Pre-built wheels (`dab_common`, `pydantic`, `httpx`, `rich`, etc.) installed offline before falling back to public PyPI.

### Local Databricks CLI Commands
```bash
# Re-authenticate anytime using the pre-configured 'sandbox' profile (no --host needed)
databricks --profile sandbox auth login

# Check configured authentication profiles
databricks auth profiles

# Validate the example NYC Taxi batch DAB bundle against the dev target
cd dabs/batch/nyc_taxi
databricks bundle validate --target dev --profile sandbox

# Deploy the DAB bundle to the dev target
databricks bundle deploy --target dev --profile sandbox

# Run the NYC Taxi pipeline job
databricks bundle run nyc_taxi_pipeline_job --target dev --profile sandbox
```

---

## 3. Automated Skills (`commit`, `code-review`, `pr`)

- **`commit` Skill** ([.agents/skills/commit/SKILL.md](.agents/skills/commit/SKILL.md)): Stages and commits changes using Conventional CI/CD commit prefixes (`feat()`, `fix()`, `perf()`, `ci()`, `chore()`, `refactor()`, `test()`, `docs()`, `security()`).
- **`code-review` Skill** ([.agents/skills/code-review/SKILL.md](.agents/skills/code-review/SKILL.md)): Syncs `main`, runs the 4 parallel review subagents (Blockers & Issues, Performance/Inefficiencies, Security, and Cost Impact) against `main...HEAD`, renders `.agents/templates/code_review.md`, and prints the review in chat.
- **`pr` Skill** ([.agents/skills/pr/SKILL.md](.agents/skills/pr/SKILL.md)): Composes `commit` + `code-review`, enforces the Blocker Gate, pushes and creates/updates the PR, posts/replaces the PR review comment via `gh`, and checks CI status.

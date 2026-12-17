# Production Databricks Asset Bundles (DABs)

> **A production blueprint for Databricks Asset Bundles, Unity Catalog, GitHub Actions CI/CD, and a multi-agent engineering workflow compatible with Antigravity, OpenAI Codex, and Claude Code.**

[![Databricks DABs](https://img.shields.io/badge/Databricks-Asset%20Bundles-FF3621?style=flat-square&logo=databricks&logoColor=white)](https://docs.databricks.com/en/dev-tools/bundles/index.html)
[![PySpark & Delta Lake](https://img.shields.io/badge/PySpark-Delta%20Lake-00ADD8?style=flat-square&logo=apachespark&logoColor=white)](https://delta.io/)
[![Unity Catalog](https://img.shields.io/badge/Unity-Catalog-1B3139?style=flat-square)](https://www.databricks.com/product/unity-catalog)
[![GitHub Actions CI/CD](https://img.shields.io/badge/GitHub%20Actions-CI%2FCD-2088FF?style=flat-square&logo=githubactions&logoColor=white)](.github/workflows/)
[![Ruff & Pytest](https://img.shields.io/badge/Tested-Ruff%20%2B%20Pytest-4B8BBE?style=flat-square&logo=pytest&logoColor=white)](pyproject.toml)
[![Multi-Agent Ready](https://img.shields.io/badge/AI%20Agents-Antigravity%20%7C%20Codex%20%7C%20Claude-6E56CF?style=flat-square)](AGENTS.md)

[Architecture](#1-end-to-end-architecture) · [What's Inside](#2-whats-inside--at-a-glance) · [Pipelines & DABs](#3-data-pipelines--workflows) · [CI/CD Workflows](#4-cicd-automation-github-actions) · [Agentic Workflow](#5-agentic-engineering-workflow) · [Shared Platform](#6-shared-platform-common) · [Quickstart](#7-quickstart)

---

## 1. End-to-End Architecture

This repository connects **local AI-assisted development**, **automated GitHub Actions CI/CD**, and **Databricks Serverless / Unity Catalog execution** into a single cohesive lifecycle:

```mermaid
flowchart LR
    subgraph Authoring["1. Authoring & AI Agents"]
        Dev["Developer + AI Agent (AGENTS.md / CLAUDE.md)"]
        Commit["/commit (Conventional Commits + Safety Check)"]
        Review["/code-review (4 Parallel Subagents)"]
        Gate{"Blocker Gate (Zero Red Blockers?)"}
        PR["/pr (Push + PR Template + Bot Review Comment)"]

        Dev --> Commit --> Review --> Gate
        Gate -- "Pass" --> PR
        Gate -- "Blocked" --> Dev
    end

    subgraph CICD["2. GitHub Actions CI/CD"]
        CI["ci_tests.yml (Ruff + Pytest)"]
        InitWF["init_script_deployment.yml"]
        MigWF["schema_migration_deployment.yml"]
        DevWF["dev_deployment.yml (develop)"]
        ProdWF["prod_deployment.yml (tag v*)"]
    end

    subgraph Databricks["3. Databricks Workspace & Unity Catalog"]
        Volume["UC Volume (/Volumes/workspace/default/common)"]
        Jobs["Serverless Jobs (Batch, Continuous CDC, SQL Migrations)"]
        Delta["Delta Lake (bronze -> silver -> gold)"]

        Volume --> Jobs --> Delta
    end

    PR --> CI
    PR --> InitWF
    PR --> MigWF
    PR --> DevWF
    PR --> ProdWF

    InitWF --> Volume
    MigWF --> Jobs
    DevWF --> Jobs
    ProdWF --> Jobs
```

---

## 2. What's Inside — At a Glance

| Component | Path | Purpose | Key Pattern |
| :--- | :--- | :--- | :--- |
| **NYC Taxi Batch ETL** | [`dabs/batch/nyc_taxi`](dabs/batch/nyc_taxi/) | Medallion pipeline over `samples.nyctaxi.trips` | 3-task chained job (`01_ingest_bronze` → `02_transform_silver` → `03_aggregate_gold`) |
| **Exoplanet Catalog ETL** | [`dabs/batch/exoplanet_catalog`](dabs/batch/exoplanet_catalog/README.md) | Ingests NASA Exoplanet Archive TAP API CSV into 6 Gold tables | HTTPS → UC Volume landing → native Spark SQL enrichment |
| **E-Commerce Continuous CDC** | [`dabs/continuous/ecommerce_cdc`](dabs/continuous/ecommerce_cdc/README.md) | Streaming CDC with Auto Loader + atomic SCD Type 2 `MERGE INTO` | `cloudFiles` + `availableNow=True` + `foreachBatch` + Delta CDF |
| **Schema Migrations** | [`schema_migrations`](schema_migrations/) | Dated SQL-only DDL DABs decoupled from ETL deployments | Separate CI/CD lifecycle (`2026_11_23_nyc_taxi_tables`, `2026_11_25_exoplanet_tables`) |
| **Shared Platform** | [`common`](common/) | Reusable `dab_common` library + wheel-first cluster init script | `logging`, `orchestration`, `testing`, and offline-first `init_pypi.sh` |
| **GitHub Actions CI/CD** | [`.github/workflows`](.github/workflows/) | Linting, unit testing, UC Volume uploads, and multi-env DAB deploys | PR checks, `develop` → Dev, `v*` tags → Prod |
| **Agentic Engineering** | [`.agents`](.agents/) · [`AGENTS.md`](AGENTS.md) | Rules, skills, rubrics, and templates for AI coding agents | `/commit`, 4-subagent `/code-review`, Blocker Gate, `/pr` |

<details>
<summary><strong>Expand Full Repository Tree</strong></summary>

```text
databricks_production_dabs/
├── .agents/
│   ├── rules/
│   │   └── databricks-standards.md         # PySpark, Unity Catalog, DAB, & workflow rules
│   ├── skills/
│   │   ├── commit/SKILL.md                 # Conventional Commits + pre-commit safety check
│   │   ├── code-review/
│   │   │   ├── SKILL.md                    # 4-subagent parallel review against main...HEAD
│   │   │   ├── references/review-rubrics.md
│   │   │   └── scripts/prepare_diff.sh
│   │   └── pr/
│   │       ├── SKILL.md                    # Orchestrates commit -> code-review -> Blocker Gate -> PR
│   │       └── scripts/post_pr_review.sh   # Minimizes old bot comments & posts 1:1 review
│   └── templates/
│       ├── code_review.md                  # Stoplight + DBU cost table review template
│       └── pr_description.md               # Problem / Changes / Explanation / Validation
├── .github/
│   ├── pull_request_template.md
│   └── workflows/
│       ├── ci_tests.yml                    # Ruff lint + Pytest unit tests
│       ├── dev_deployment.yml              # Deploys common/ + DABs to Dev
│       ├── prod_deployment.yml             # Tag release (v*) deployment to Prod
│       ├── init_script_deployment.yml      # Deploys init_pypi.sh + dab_common to UC Volume
│       └── schema_migration_deployment.yml # Deploys & runs dated SQL migration DABs
├── common/
│   ├── init_scripts/init_pypi.sh           # Volume wheel-first pip config + PyPI fallback
│   └── dab_common/
│       ├── logging/job_logger.py           # Structured job banners, timestamps, step timers
│       ├── orchestration/runner.py         # TaskContext, Spark bootstrap, audit cols, Delta writer
│       └── testing/test_runner.py          # Shared assertions, schema validators, mock helpers
├── dabs/
│   ├── batch/
│   │   ├── nyc_taxi/                       # Batch Medallion DAB (samples.nyctaxi.trips)
│   │   └── exoplanet_catalog/              # Batch Medallion DAB (NASA Exoplanet TAP API)
│   └── continuous/
│       ├── README.md
│       └── ecommerce_cdc/                  # Streaming Auto Loader + foreachBatch SCD2 CDC DAB
├── schema_migrations/
│   ├── 2026_11_23_nyc_taxi_tables/         # SQL DDL DAB for NYC Taxi bronze/silver/gold
│   └── 2026_11_25_exoplanet_tables/        # SQL DDL DAB for Exoplanet bronze/silver/gold
├── AGENTS.md                               # Universal agent entry point (Antigravity, Codex)
├── CLAUDE.md                               # Claude Code entry point (imports @AGENTS.md)
├── pyproject.toml                          # Ruff & Pytest configuration
└── README.md
```

</details>

---

## 3. Data Pipelines & Workflows

The repository demonstrates two production Databricks pipeline architectures — **Batch Medallion** and **Continuous Streaming CDC** — alongside **Decoupled SQL Schema Migrations**.

```mermaid
flowchart LR
    subgraph Batch["Batch Medallion Pattern (nyc_taxi / exoplanet_catalog)"]
        B1["01_ingest_bronze.py (Source / HTTPS -> Bronze Delta)"]
        B2["02_transform_silver.py (Clean, Deduplicate, Enrich)"]
        B3["03_aggregate_gold.py (KPI & Analytics Tables)"]
        B1 --> B2 --> B3
    end

    subgraph Streaming["Continuous CDC Pattern (ecommerce_cdc)"]
        S0["00_generate_cdc_events.py (Simulated JSON CDC)"]
        SVol["UC Landing Volume"]
        S1["01_bronze_cdc_events.py (Auto Loader availableNow=True)"]
        S2["02_silver_orders_scd2.py (foreachBatch SCD2 MERGE + CDF)"]
        S3["03_gold_order_kpis.py (Current State, Regional KPIs, Audit)"]
        S0 --> SVol --> S1 --> S2 --> S3
    end
```

### Key Architectural Choices
- **Decoupled Schema Migrations (`schema_migrations/`)**: Table DDL, column definitions, and Liquid Clustering belong in dated SQL-only DABs rather than ad-hoc ETL writes. This keeps schema changes auditable and independently deployable.
- **Continuous Chained Jobs with `availableNow=True`**: In [`ecommerce_cdc`](dabs/continuous/ecommerce_cdc/README.md), Auto Loader runs with `trigger(availableNow=True)` inside a `continuous` job (`max_concurrent_runs: 1`). Each task processes all new data since its checkpoint and exits cleanly so downstream Silver SCD2 and Gold KPI tasks run in deterministic order—while `dev` defaults to `PAUSED` to protect Serverless quotas.
- **Mandatory Quality Floor per DAB**: Every bundle ships with a plain-English `README.md` and `tests/` covering both YAML bundle contracts and transformation logic.

---

## 4. CI/CD Automation (GitHub Actions)

Five specialized workflows in [`.github/workflows/`](.github/workflows/) separate fast PR validation, shared platform uploads, SQL schema migrations, and Dev/Prod DAB deployments:

```mermaid
flowchart TD
    PR["Pull Request -> main"] --> CI["ci_tests.yml (Ruff + Pytest)"]
    DevPush["Push -> develop (dabs/**, common/**)"] --> DevDeploy["dev_deployment.yml -> Dev Workspace"]
    CommonPush["Push -> main/develop (common/**)"] --> InitDeploy["init_script_deployment.yml -> UC Volume"]
    MigPush["Push -> main/develop (schema_migrations/**)"] --> MigDeploy["schema_migration_deployment.yml -> Validate, Deploy, Run SQL"]
    TagPush["Push Tag v*"] --> ProdDeploy["prod_deployment.yml -> Prod Workspace"]
```

### Workflow Reference

| Workflow | Trigger | What It Does | Target Environment |
| :--- | :--- | :--- | :--- |
| [`ci_tests.yml`](.github/workflows/ci_tests.yml) | PR to `main`, push to `main` / `develop` | Runs `ruff check` and `pytest -v` across `common/`, `schema_migrations/`, and `dabs/` | GitHub Runner |
| [`init_script_deployment.yml`](.github/workflows/init_script_deployment.yml) | Push to `common/**` or manual dispatch | Validates bash syntax (`bash -n`), ensures UC Volume exists, uploads `init_pypi.sh` & `dab_common/` | `development` (`develop`) / `production` (`main`) |
| [`schema_migration_deployment.yml`](.github/workflows/schema_migration_deployment.yml) | Push to `schema_migrations/**` or manual dispatch | Auto-discovers dated SQL DABs, runs `bundle validate`, `bundle deploy`, and `bundle run` | `development` (`develop`) / `production` (`main`) |
| [`dev_deployment.yml`](.github/workflows/dev_deployment.yml) | Push to `develop` or manual dispatch | Uploads `common/` to Dev Volume, then validates & deploys selected DABs (`--target dev`) | `development` |
| [`prod_deployment.yml`](.github/workflows/prod_deployment.yml) | Release tag `v*` or manual dispatch | Validates `init_pypi.sh`, uploads `common/` to Prod Volume, validates/deploys DABs (`--target prod`), prints summary | `production` |

### Required GitHub Secrets & Variables
Configure these in your repository environments (`development` and `production`) before enabling deployments:

| Type | Name | Description |
| :--- | :--- | :--- |
| **Secret** | `DATABRICKS_DEV_TOKEN` | Databricks Personal Access Token (or OAuth secret) for Dev |
| **Secret** | `DATABRICKS_PROD_TOKEN` | Databricks Personal Access Token (or OAuth secret) for Prod |
| **Variable** | `DATABRICKS_DEV_HOST` | Dev workspace URL (`https://<your-dev-workspace>.cloud.databricks.com/`) |
| **Variable** | `DATABRICKS_PROD_HOST` | Prod workspace URL (`https://<your-prod-workspace>.cloud.databricks.com/`) |
| **Variable** | `COMMON_VOLUME_PATH` | Optional override for UC Volume base URI (defaults to `dbfs:/Volumes/workspace/default/common`) |

---

## 5. Agentic Engineering Workflow

This repository treats AI coding agents as first-class collaborators across **Antigravity**, **OpenAI Codex** ([`AGENTS.md`](AGENTS.md)), and **Claude Code** ([`CLAUDE.md`](CLAUDE.md)). Shared rules in [`.agents/rules/databricks-standards.md`](.agents/rules/databricks-standards.md) and composable skills in [`.agents/skills/`](.agents/skills/) enforce consistent commits, automated 4-angle code reviews, and a strict **Blocker Gate** before any PR is published.

```mermaid
flowchart TD
    Start["Developer invokes /pr or asks to push PR"] --> S0["Step 0: commit skill (Conventional Commits + Secrets/Wheel Safety Check)"]
    S0 --> S1["Step 1: code-review skill (prepare_diff.sh syncs main & diffs main...HEAD)"]
    S1 --> FanOut["Launch 4 Parallel Review Subagents"]

    FanOut --> A1["1. Blockers & Issues Reviewer"]
    FanOut --> A2["2. Spark Performance Reviewer"]
    FanOut --> A3["3. Databricks Security Reviewer"]
    FanOut --> A4["4. Cost Impact Reviewer"]

    A1 & A2 & A3 & A4 --> Render["Render .agents/templates/code_review.md"]
    Render --> Gate{"Blocker Gate: Any Red Blockers?"}

    Gate -- "Yes (STOP)" --> Block["Print review in chat; DO NOT push or open PR"]
    Gate -- "No (Green)" --> Push["Step 3: Push branch + Create/Update PR (pr_description.md)"]
    Push --> Post["post_pr_review.sh (Minimize old bot review + post 1:1 comment)"]
    Post --> Checks["Step 4: Watch GitHub Actions CI checks (gh pr checks)"]
```

### The 4 Parallel Review Subagents

| Subagent | Focus Area | Stoplight / Criteria |
| :--- | :--- | :--- |
| **Blockers & Issues** | Architecture, DAB YAML validity, CI/CD integrity, schema compatibility | 🔴 Blockers prevent push/PR; 🟢/🟡/🔴 Issues |
| **Spark Performance** | Execution plans, shuffles, joins, Python UDFs, `.collect()` driver bottlenecks | 🟢 Low · 🟡 Medium · 🔴 High impact |
| **Databricks Security** | Hardcoded tokens (`dapi...`), PII/PUI leakage, SQL/command injection, unsafe init scripts | 🟢 Low · 🟡 Medium · 🔴 High impact |
| **Cost Impact** | Monthly Databricks DBU + VM + storage delta with explicit cost formula | 🟢 `<$25/mo` · 🟡 `$25–$100/mo` · 🔴 `$100+/mo` |

---

## 6. Shared Platform (`common/`)

- **[`common/dab_common/`](common/dab_common/)**: Deployed to `/Volumes/workspace/default/common/dab_common/` so notebooks and jobs share standardized:
  - [`logging/job_logger.py`](common/dab_common/logging/job_logger.py) — Structured banners, UTC timestamps, and step timers.
  - [`orchestration/runner.py`](common/dab_common/orchestration/runner.py) — `TaskContext`, Spark session bootstrap, audit metadata injection, and Delta writers.
  - [`testing/test_runner.py`](common/dab_common/testing/test_runner.py) — Shared unit test assertions, schema validators, and mock helpers.
- **[`common/init_scripts/init_pypi.sh`](common/init_scripts/init_pypi.sh)**: Cluster init script that configures `/etc/pip.conf` to resolve pre-built wheels from `/Volumes/workspace/default/common/pypi/*.whl` offline first, falling back to public PyPI only when needed.

---

## 7. Quickstart

### 1. Run Linting & Unit Tests Locally
```bash
pip install pytest pytest-cov ruff pyyaml
ruff check common/ schema_migrations/ dabs/
pytest common/ schema_migrations/ dabs/ -v
```

### 2. Authenticate with Databricks CLI
Replace the host URL with your own workspace URL (and update `databricks.yml` targets to match):
```bash
databricks auth login --host https://<your-workspace>.cloud.databricks.com --profile sandbox
databricks auth profiles
```

### 3. Validate, Deploy, & Run a Bundle
```bash
# Example: NYC Taxi Batch ETL
cd dabs/batch/nyc_taxi
databricks bundle validate --target dev --profile sandbox
databricks bundle deploy --target dev --profile sandbox
databricks bundle run nyc_taxi_pipeline_job --target dev --profile sandbox
```

Other ready-to-run bundles:
- **NASA Exoplanet Catalog (Batch)**: [`dabs/batch/exoplanet_catalog/README.md`](dabs/batch/exoplanet_catalog/README.md)
- **E-Commerce Orders CDC (Continuous)**: [`dabs/continuous/ecommerce_cdc/README.md`](dabs/continuous/ecommerce_cdc/README.md)

---

## License

This project is licensed under the [MIT License](LICENSE).

# Production Databricks DABs — Agent Instructions (`AGENTS.md`)

This file defines repository-wide standards, architecture conventions, and mandatory workflows for AI coding agents (**Antigravity**, **OpenAI Codex**, and **Claude Code**).

---

## 1. Repository Architecture

```text
databricks_production_dabs/
├── .agents/
│   ├── rules/
│   │   └── databricks-standards.md     # Detailed Databricks, PySpark, and CI/CD rules
│   ├── skills/
│   │   ├── commit/
│   │   │   └── SKILL.md                # Conventional CI/CD commit skill (feat(), perf(), ci(), chore(), etc.)
│   │   └── pr/
│   │       ├── SKILL.md                # Mandatory PR skill (invokes `commit` first, then 4-subagent PR review)
│   │       ├── references/             # Review rubrics for Performance, Security, Cost, Blockers
│   │       └── scripts/                # Helper scripts for git diffing & GitHub PR comment management
│   └── templates/
│       ├── pr_description.md           # Standard PR description template
│       └── code_review.md              # Standard 4-subagent PR code review template (identical in chat & PR comment)
├── .github/
│   ├── pull_request_template.md        # GitHub mirror of .agents/templates/pr_description.md
│   └── workflows/
│       ├── ci_tests.yml                    # Runs Ruff lint & Pytest unit tests on PRs
│       ├── dev_deployment.yml              # Deploys common/ & DAB bundles to dev
│       ├── prod_deployment.yml             # Tag release (v*) deployment for common/ & DABs to prod
│       ├── init_script_deployment.yml      # Deploys common/init_scripts/ & dab_common to UC Volume
│       └── schema_migration_deployment.yml # Separate workflow for dated SQL schema migration DABs
├── common/
│   ├── init_scripts/                   # Cluster init_pypi.sh deployed to /Volumes/workspace/default/common/init_scripts
│   └── dab_common/                     # Shared orchestration/, logging/, testing/ deployed to /Volumes/workspace/default/common/dab_common
├── dabs/
│   ├── batch/
│   │   └── nyc_taxi/                   # Example batch Spark ETL DAB (01_ingest_bronze, 02_transform_silver, 03_aggregate_gold)
│   └── continuous/                     # Continuous / streaming Databricks Asset Bundles
├── schema_migrations/                  # Temporary dated SQL migration DABs (deployed separately via schema_migration_deployment.yml)
│   └── 2026_11_23_nyc_taxi_tables/     # Example dated SQL-only DAB creating bronze, silver & gold NYC Taxi tables
├── AGENTS.md                           # Universal agent entry point (Antigravity, Codex)
└── CLAUDE.md                           # Claude Code entry point (imports AGENTS.md)
```

### Databricks Target Workspace (Free Edition / Dev & Prod Reference)
- **Workspace Host**: `https://dbc-feeaafba-d526.cloud.databricks.com/`
- **Workspace ID**: `7474660376900239`

---

## 2. Mandatory Commit & Pull Request Workflow (`commit` & `pr` skills)

> **CRITICAL RULE**:
> - Whenever a user asks to commit changes, execute the **`commit`** skill at `.agents/skills/commit/SKILL.md` using Conventional Commits (`feat()`, `fix()`, `perf()`, `ci()`, `chore()`, `refactor()`, `test()`, `docs()`, `security()`).
> - Every time a user invokes the **`pr`** skill, asks for a PR review, **OR** asks the agent to push to a PR / create a PR / update a PR, you **MUST** execute the **`pr`** skill located at `.agents/skills/pr/SKILL.md` (which automatically invokes the **`commit`** skill first!).

### When Executing the `pr` Skill:
0. **Invoke `commit` Skill First**: Commit any pending working tree changes with Conventional CI/CD commit labeling (`perf()`, `ci()`, `chore()`, `feat()`, etc.).
1. **Format the PR Description**: Always structure the PR body using `.agents/templates/pr_description.md` with four required sections:
   - **Problem**: Quick summary of what the issue is.
   - **Solution**: How this code aims to solve that.
   - **Changes**: List of changes in the code.
   - **Validation**: A markdown table of runs in Databricks or local runs/tests performed, with hyperlinks where applicable.
2. **Sync Local `main` Branch**: Ensure local `main` matches remote `origin/main` before diffing (`git fetch origin main:main` or `git fetch origin main`).
3. **Run the 4-Subagent PR Review**:
   - Diff **only** against the `main` branch (`git diff main...HEAD`).
   - Launch **4 parallel subagents**:
     1. **Blockers & Issues Reviewer** (`Blockers` and `Issues`)
     2. **Performance Reviewer** (`Inefficiencies` — PySpark plans, shuffle, UDFs, algorithms)
     3. **Security Reviewer** (`Security` — secrets, PII/PUI, Unity Catalog grants, injection)
     4. **Cost Impact Reviewer** (`Cost Impact` — monthly DBU/storage estimation and calculation formula)
   - Aggregate their findings into the strict report layout defined in `.agents/skills/pr/SKILL.md` with `Model Used for Review: Gemini Argon 4`.
4. **Blocker Gate & Publish Review as a GitHub PR Comment**:
   - **If any Blockers (🔴) are identified, STOP — do NOT push the branch or create/update the PR.** Display the full formatted review in chat so the blockers can be fixed first.
   - Only when **zero Blockers** are found: push the branch, create/update the PR using `.agents/templates/pr_description.md`, hide (`minimizeComment`) any previous automated review comment, post the new review comment via `gh` CLI, print the exact same review in chat, and verify GitHub Actions CI checks (`gh pr checks`).

---

## 3. Coding & DAB Conventions

- **Databricks Asset Bundles (DABs)**: Every bundle lives under `dabs/<job_type>/<bundle_name>/` (`dabs/batch/` or `dabs/continuous/`) with its own `databricks.yml` and `resources/*.yml`, and numbered task scripts (`01_...`, `02_...`, `03_...`) under `src/`.
- **Shared Code (`common/`)**:
  - Put reusable orchestration, logging, and testing modules in `common/orchestration/`, `common/logging/`, and `common/testing/`.
  - Put cluster init scripts in `common/init_scripts/init_pypi.sh` and deploy them to `/Volumes/workspace/default/common/init_scripts/` (with wheels in `/Volumes/workspace/default/common/pypi/`) via `.github/workflows/init_script_deployment.yml`.
- **No Hardcoded Secrets or PII/PUI**: Always use Databricks Secret Scopes (`{{secrets/scope/key}}` or `dbutils.secrets.get(...)`) or GitHub Actions Secrets.

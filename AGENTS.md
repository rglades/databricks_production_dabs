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
│   │   ├── code-review/
│   │   │   ├── SKILL.md                # Standalone 4-subagent code review skill (Blockers/Issues, Perf, Security, Cost)
│   │   │   ├── references/             # Review rubrics & DBU cost calculation formulas
│   │   │   └── scripts/                # prepare_diff.sh (syncs main & diffs main...HEAD)
│   │   └── pr/
│   │       ├── SKILL.md                # PR skill (invokes `commit` + `code-review`, enforces Blocker Gate, posts PR comment)
│   │       └── scripts/                # post_pr_review.sh (minimizes old review comments & posts new one via gh)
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

## 2. Mandatory Commit, Code Review, & Pull Request Workflow (`commit`, `code-review`, `pr`)

> **CRITICAL RULE**:
> - Whenever a user asks to commit changes, execute **`commit`** at `.agents/skills/commit/SKILL.md` using Conventional Commits (`feat()`, `fix()`, `perf()`, `ci()`, `chore()`, `refactor()`, `test()`, `docs()`, `security()`).
> - Whenever a user invokes **`code-review`** (`/code-review`), execute `.agents/skills/code-review/SKILL.md` (runs the 4 parallel review subagents against `main...HEAD` and prints `.agents/templates/code_review.md` in chat).
> - Whenever a user invokes **`pr`** (`/pr`) **OR** asks to push to a PR / create a PR / update a PR, execute `.agents/skills/pr/SKILL.md` (which automatically invokes **`commit`** and **`code-review`** before pushing).

### When Executing the `pr` Skill:
0. **Invoke `commit` Skill First**: Commit any pending working tree changes with Conventional CI/CD commit labeling (`perf()`, `ci()`, `chore()`, `feat()`, etc.).
1. **Invoke `code-review` Skill**: Sync local `main`, diff `main...HEAD`, run the 4 parallel subagents (`Blockers & Issues`, `Spark Performance`, `Security`, `Cost Impact`), and render `/tmp/pr_review_comment.md` using `.agents/templates/code_review.md` (`Model Used for Review: Gemini Argon 4`).
2. **Blocker Gate**: **If any Blockers (🔴) are identified, STOP — do NOT push the branch or create/update the PR.** Display the full formatted review in chat so the blockers can be fixed first.
3. **Publish PR & Review Comment**: Only when **zero Blockers** are found: push the branch, create/update the PR using `.agents/templates/pr_description.md`, hide (`minimizeComment`) any previous automated review comment, post the new review comment via `gh` CLI, print the exact same review in chat, and verify GitHub Actions CI checks (`gh pr checks`).

---

## 3. Coding & DAB Conventions

- **Databricks Asset Bundles (DABs)**: Every bundle lives under `dabs/<job_type>/<bundle_name>/` (`dabs/batch/` or `dabs/continuous/`) with its own `databricks.yml` and `resources/*.yml`, and numbered task scripts (`01_...`, `02_...`, `03_...`) under `src/`.
- **Shared Code (`common/`)**:
  - Put reusable orchestration, logging, and testing modules in `common/orchestration/`, `common/logging/`, and `common/testing/`.
  - Put cluster init scripts in `common/init_scripts/init_pypi.sh` and deploy them to `/Volumes/workspace/default/common/init_scripts/` (with wheels in `/Volumes/workspace/default/common/pypi/`) via `.github/workflows/init_script_deployment.yml`.
- **No Hardcoded Secrets or PII/PUI**: Always use Databricks Secret Scopes (`{{secrets/scope/key}}` or `dbutils.secrets.get(...)`) or GitHub Actions Secrets.
- **Mandatory DAB Documentation, Tests, & Code Quality**:
  - **README per DAB**: Every bundle under `dabs/` MUST include a `README.md` explaining in plain language how it works (architecture, jobs/tasks, triggers/continuous behavior, checkpoints/state, deployment/run commands, and verification queries).
  - **Unit Tests per DAB**: Every bundle MUST include unit tests under `tests/` validating bundle YAML, resource definitions, and core transformation/helper logic.
  - **Concise, Readable, Accurate, & Efficient Code**: Keep functions focused and avoid redundant shuffles or boilerplate.
  - **Purposeful Comments for Reviewers & Agents**: Add concise inline comments explaining *why* non-obvious logic, Spark/Delta patterns, or orchestration choices work the way they do—written for both human code reviewers and other AI agents.

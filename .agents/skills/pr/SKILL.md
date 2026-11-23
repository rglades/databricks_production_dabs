---
name: pr
description: >-
  First invokes the `commit` skill to commit any pending changes using Conventional
  Commits (feat(), perf(), ci(), chore(), etc.), then runs a 4-subagent Databricks
  PR review (Blockers & Issues, Performance/Inefficiencies, Security, and Cost Impact)
  against the local main branch diff, and posts the formatted review as a GitHub PR
  comment (hiding any older review comments). Activate this skill every time the user
  asks to run a PR review OR asks the agent to push, create, or update a PR.
---

# Databricks Commit + 4-Subagent Pull Request Skill (`pr`)

This skill ensures all local work is committed via the **`commit`** skill using CI/CD Conventional Commits, syncs local `main`, executes a 4-subagent code review against the diff between the current branch and `main`, and publishes the review as a comment on the pull request via the GitHub CLI (`gh`), automatically hiding any prior review comments from earlier runs.

---

## When to Run This Skill

1. **Direct invocation**: Whenever the user invokes `pr` or asks to run a PR review.
2. **Push-to-PR trigger**: Whenever the user asks to create a PR, push to a PR, or update a PR branch.

---

## Step-by-Step Procedure

### Step 0: Execute the `commit` Skill First (Mandatory)

Before generating the branch diff or pushing, **always read and execute the [`commit` skill](../commit/SKILL.md)**:
1. Check `git status --porcelain`.
2. If there are any uncommitted changes, stage and commit them using Conventional Commits (`feat(<scope>): ...`, `fix(<scope>): ...`, `perf(<scope>): ...`, `ci(<scope>): ...`, `chore(<scope>): ...`, `refactor(<scope>): ...`, `test(<scope>): ...`, `docs(<scope>): ...`).
3. If the current branch is `main` and the user wants to open/push a PR, create or switch to a descriptive feature branch (`git checkout -b <type>/<short-name>`) before or immediately after committing so `main` stays clean.

---

### Step 1: Ensure Local `main` Is Up to Date & Generate the Diff

Run the helper script [prepare_diff.sh](./scripts/prepare_diff.sh) to sync `main` with `origin/main` and write the branch diff (`main...HEAD`) to `/tmp/pr_diff_against_main.patch`:

```bash
bash .agents/skills/pr/scripts/prepare_diff.sh /tmp/pr_diff_against_main.patch
```

- Verify that `/tmp/pr_diff_against_main.patch` is non-empty.
- Do **not** review files that are unchanged relative to `main`.

---

### Step 2: Launch 4 Subagents in Parallel

Spawn **4 parallel subagents** (using `invoke_subagent` with `TypeName: "research"` in Antigravity, or equivalent parallel subagent tasks in Claude Code / Cursor / Codex). Pass each subagent the path `/tmp/pr_diff_against_main.patch` and the rubric in [review-rubrics.md](./references/review-rubrics.md).

> **Review Scope & Strictness Rule (No Out-of-the-Blue Suggestions)**:
> - Evaluate **only** defects, risks, and material inefficiencies **directly introduced or modified by the diff against `main`**.
> - Do **not** invent stylistic nitpicks, theoretical micro-optimizations on small datasets (e.g., recommending manual Liquid Clustering when Predictive Optimization is enabled or table size is small), or enterprise-only scaffolding (like Service Principals) on a Free Edition/sandbox target unless it breaks functionality.
> - Remember that table DDL, column changes, and optional clustering belong in `schema_migrations/`, not in ETL writes.
> - If a category has no concrete, material issues in the diff, return `🟢 **None**`.

#### Subagent 1: Blockers & Issues Reviewer (`Role: "PR Blockers and Issues Reviewer"`)
- **Mission**: Evaluate overall architecture, DAB configuration validity, CI/CD integrity, data correctness, and schema compatibility in the diff against `main`.
- **Distinction**:
  - **Blockers**: Critical defects that **must prevent the PR from being published/merged** (e.g., broken DAB syntax, data loss/truncation bugs, missing required CI secrets/variables, destructive production overwrites without guardrails, failing unit tests).
  - **Issues**: Non-blocking code quality, maintainability, testing, or edge-case defects that **do not prevent the PR from being published**, graded with a stoplight:
    - 🟢 (Green): Low impact
    - 🟡 (Yellow): Medium impact
    - 🔴 (Red): High impact (almost as bad as a blocker)
- **Output Sections**: `### Blockers` and `### Issues`

#### Subagent 2: Performance Reviewer (`Role: "Spark Performance Reviewer"`)
- **Mission**: Identify inefficiencies in PySpark transformations, Delta Lake storage patterns, shuffle operations, joins, caching, and algorithm complexity in the diff against `main`.
- **Checks**:
  - Unnecessary full-table scans, missing partition/cluster pruning filters, or `.collect()` / `.toPandas()` on large datasets.
  - Row-by-row Python UDFs instead of native Spark SQL functions or vectorized `@pandas_udf`.
  - Unbroadcasted small dimension tables in large joins, Cartesian joins, or repeated DataFrame evaluation without `.cache()` / `.persist()`.
  - Suboptimal algorithms (`O(N^2)` loops, repeated `.withColumn()` inside loops instead of single `.select()`).
- **Output Section**: `### Inefficiencies` (using the same 🟢 / 🟡 / 🔴 stoplight format as `Issues`).

#### Subagent 3: Security Reviewer (`Role: "Databricks Security Reviewer"`)
- **Mission**: Audit the diff against `main` for security vulnerabilities, secret exposure, PII/PUI leakage, overly permissive IAM/Unity Catalog grants, and unsafe init script or workflow actions.
- **Checks**:
  - Hardcoded tokens, passwords, connection strings, workspace PATs, or cloud keys.
  - Logging, printing, or exposing PII / PUI (Personally Identifiable Information / Proprietary User Information) in clear text or unmasked bronze/silver/gold tables.
  - SQL injection via f-strings in `spark.sql(f"...")` with untrusted parameters instead of parameterized queries.
  - Unpinned or insecure third-party binaries/curl pipes in `common/init_scripts/` or GitHub Actions workflows.
- **Output Section**: `### Security` (using the 🟢 / 🟡 / 🔴 stoplight format).

#### Subagent 4: Cost Impact Reviewer (`Role: "Databricks Cost Impact Reviewer"`)
- **Mission**: Estimate the monthly financial impact (in USD/month) of the code diff on Databricks compute (DBUs), cloud VM instances, and storage.
- **Stoplight Thresholds**:
  - 🔴 **Red**: `$100+` per month additional cost
  - 🟡 **Yellow**: `$25–$100` per month additional cost
  - 🟢 **Green**: `<$25` per month additional cost (including `$0` neutral changes and negative cost / **cost savings**)
- **Output Section**: `### Cost Impact` including `Severity`, `Estimated Cost per Month`, and explicit `Cost Calculation Formula`.

---

### Step 3: Consolidate Using `.agents/templates/code_review.md`

Read [.agents/templates/code_review.md](../../templates/code_review.md) and populate it with the 4 subagent responses into `/tmp/pr_review_comment.md` (keeping the hidden HTML marker `<!-- agy-automated-pr-review -->` on line 1 so future runs can detect and hide older review comments, and stripping the HTML instructional comments from the final rendered output).

The rendered file `/tmp/pr_review_comment.md` MUST be used verbatim for **both**:
1. The GitHub PR comment (via `post_pr_review.sh`), **and**
2. The chat response shown directly to the user.

---

### Step 4: Blocker Gate -> Push Branch, Create PR, Post Comment, & Output Exact Review in Chat

> **CRITICAL BLOCKER GATE**:
> - **If ANY 🔴 Blockers are identified**: **STOP immediately.** Do **NOT** run `git push`, do **NOT** create or update the PR on GitHub, and do **NOT** post a PR comment. Print the full rendered review from `/tmp/pr_review_comment.md` directly in chat, highlight the 🔴 Blockers, and ask the user whether to fix them before re-running `/pr`.
> - **Only when ZERO 🔴 Blockers are found (`🟢 None`)**, proceed with steps 1–4 below:

1. Push the committed branch to `origin` (`git push -u origin HEAD`).
2. If no open PR exists for the current branch, format the PR body using [.agents/templates/pr_description.md](../../templates/pr_description.md) (`Problem`, `Solution`, `Changes`, `Validation` table) and create it with `gh pr create`.
3. Run [post_pr_review.sh](./scripts/post_pr_review.sh) to automatically hide any previous `<!-- agy-automated-pr-review -->` comment on the PR and post `/tmp/pr_review_comment.md` as the authenticated GitHub user:

```bash
bash .agents/skills/pr/scripts/post_pr_review.sh /tmp/pr_review_comment.md
```

4. **Print the exact same rendered code review from `/tmp/pr_review_comment.md` directly in the chat response** so the chat output and GitHub PR comment match 1:1 every single time.

---

### Step 5: Check PR CI Status & Troubleshoot Failing Checks

After pushing the branch and posting the review comment:
1. Check GitHub Actions / CI status checks on the PR:
   ```bash
   gh pr checks --watch || gh pr checks
   ```
2. If any check fails (e.g., `unit-tests`, Ruff lint, Pytest, or DAB validation), fetch the failed job logs:
   ```bash
   gh run list --branch "$(git rev-parse --abbrev-ref HEAD)" --limit 3
   gh run view <run_id> --log-failed
   ```
3. Summarize the root cause of any failing CI check to the user and offer or apply a fix immediately.

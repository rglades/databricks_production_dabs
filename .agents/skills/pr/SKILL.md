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

### Step 3: Consolidate into the Required Layout

Combine the 4 subagent responses into `/tmp/pr_review_comment.md` using the **exact** Markdown template below (keep the hidden HTML marker `<!-- agy-automated-pr-review -->` on line 1 so future runs can automatically detect and hide older review comments):

```markdown
<!-- agy-automated-pr-review -->
### Blockers

1. 🔴 **<Short Title>**: <Description>
**Why it matters**: <Explanation of why this blocks publishing>
**Suggested Fix**: <Concrete code or config fix>

*(If no blockers are found, write: `🟢 **None**: No blockers identified in this diff against main.`)*

### Issues

1. **<Short Title>**: <Short Description>
**Severity**: <🟢 / 🟡 / 🔴>
**Why it matters**: <Explanation>
**Suggested Fix**: <Concrete code or config fix>

*(If no issues are found, write: `🟢 **None**: No general issues identified.`)*

### Inefficiencies

1. **<Short Title>**: <Short Description>
**Severity**: <🟢 / 🟡 / 🔴>
**Why it matters**: <Explanation of Spark/algorithmic inefficiency>
**Suggested Fix**: <Concrete optimization>

*(If no inefficiencies are found, write: `🟢 **None**: No Spark or algorithmic inefficiencies identified.`)*

### Security

1. **<Short Title>**: <Short Description>
**Severity**: <🟢 / 🟡 / 🔴>
**Why it matters**: <Security/PII/PUI risk explanation>
**Suggested Fix**: <Concrete remediation>

*(If no security issues are found, write: `🟢 **None**: No secrets, PII/PUI exposure, or security vulnerabilities identified.`)*

### Cost Impact

**Severity**: <🔴 / 🟡 / 🟢>
**Estimated Cost per Month**: <e.g., $12.40/month or -$35.00/month (savings)>
**Cost Calculation Formula**: `<Runs/Month> × <Avg Runtime Hours> × (<Nodes> × <DBU/hr> × <$/DBU> + <VM $/hr>) + <Storage Delta GB × $/GB>`

Model Used for Review: Gemini Argon 4
```

---

### Step 4: Push Branch, Ensure PR Exists (Follow Template), & Post/Replace Review Comment

1. Push the committed branch to `origin` (`git push -u origin HEAD`).
2. If no open PR exists for the current branch, format the PR body using [.agents/templates/pr_description.md](../../templates/pr_description.md) (`Problem`, `Solution`, `Changes`, `Validation` table) and create it with `gh pr create`.
3. Run [post_pr_review.sh](./scripts/post_pr_review.sh) to automatically hide any previous `<!-- agy-automated-pr-review -->` comment on the PR and post `/tmp/pr_review_comment.md` as the authenticated GitHub user:

```bash
bash .agents/skills/pr/scripts/post_pr_review.sh /tmp/pr_review_comment.md
```

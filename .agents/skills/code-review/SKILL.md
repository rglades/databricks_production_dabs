---
name: code-review
description: >-
  Runs a 4-subagent Databricks code review (Blockers & Issues, Spark Performance/Inefficiencies,
  Security, and Cost Impact) against the local main branch diff using .agents/templates/code_review.md
  and outputs the formatted review in chat. Invoked directly via /code-review or automatically by
  the pr skill.
---

# Databricks 4-Subagent Code Review Skill (`code-review`)

This skill syncs local `main`, computes the branch diff (`main...HEAD`), runs 4 parallel subagent reviews, renders the findings into `.agents/templates/code_review.md`, saves the output to `/tmp/pr_review_comment.md`, and prints the exact formatted review in chat.

---

## Step 1: Ensure Local `main` Is Up to Date & Generate the Diff

Run [prepare_diff.sh](./scripts/prepare_diff.sh) to sync `main` with `origin/main` and write the branch diff (`main...HEAD`) to `/tmp/pr_diff_against_main.patch`:

```bash
bash .agents/skills/code-review/scripts/prepare_diff.sh /tmp/pr_diff_against_main.patch
```

- Verify that `/tmp/pr_diff_against_main.patch` is non-empty.
- Do **not** review files that are unchanged relative to `main`.

---

## Step 2: Launch 4 Subagents in Parallel

Spawn **4 parallel subagents** (using `invoke_subagent` with `TypeName: "research"` in Antigravity, or equivalent parallel subagent tasks in Claude Code / Codex). Pass each subagent `/tmp/pr_diff_against_main.patch` and [review-rubrics.md](./references/review-rubrics.md).

> **Review Scope & Strictness Rule (No Out-of-the-Blue Suggestions)**:
> - Evaluate **only** defects, risks, and material inefficiencies **directly introduced or modified by the diff against `main`**.
> - Do **not** invent stylistic nitpicks, theoretical micro-optimizations on small datasets (e.g., recommending manual Liquid Clustering when Predictive Optimization is enabled or table size is small), or enterprise-only scaffolding (like Service Principals) on a Free Edition/sandbox target unless it breaks functionality.
> - Remember that table DDL, column changes, and optional clustering belong in `schema_migrations/`, not in ETL writes.
> - If a category has no concrete, material issues in the diff, return `🟢 **None**`.

1. **Blockers & Issues Reviewer** (`Role: "PR Blockers and Issues Reviewer"`):
   - Evaluates overall architecture, DAB validity, CI/CD integrity, data correctness, and schema compatibility.
   - Outputs `### Blockers` (🔴 defects preventing publishing/merging) and `### Issues` (🟢/🟡/🔴 non-blocking findings).
2. **Performance Reviewer** (`Role: "Spark Performance Reviewer"`):
   - Evaluates PySpark execution plans, shuffles, joins, UDFs, and algorithmic efficiency.
   - Outputs `### Inefficiencies` (🟢/🟡/🔴).
3. **Security Reviewer** (`Role: "Databricks Security Reviewer"`):
   - Audits for exposed secrets, PII/PUI leakage, SQL/command injection, and unsafe workflows/init scripts.
   - Outputs `### Security` (🟢/🟡/🔴).
4. **Cost Impact Reviewer** (`Role: "Databricks Cost Impact Reviewer"`):
   - Estimates monthly Databricks DBU/VM/storage delta (`🔴 $100+/mo`, `🟡 $25–$100/mo`, `🟢 <$25/mo` including `$0` and savings).
   - Outputs `### Cost Impact` with `Severity`, `Estimated Cost per Month`, `Cost Calculation Formula`, and a markdown cost breakdown table matching `.agents/templates/code_review.md`.

---

## Step 3: Consolidate Using `.agents/templates/code_review.md`

Read [.agents/templates/code_review.md](../../templates/code_review.md) and populate it with the 4 subagent responses into `/tmp/pr_review_comment.md` (keeping `<!-- agy-automated-pr-review -->` on line 1 and `Model Used for Review: Gemini Argon 4` at the bottom, and stripping instructional HTML comments).

---

## Step 4: Output the Exact Review in Chat

Print the exact rendered review from `/tmp/pr_review_comment.md` directly in chat (minus the hidden HTML marker comment). When invoked via the `pr` skill, `/tmp/pr_review_comment.md` is also passed to `post_pr_review.sh` so the chat review and GitHub PR comment match 1:1.

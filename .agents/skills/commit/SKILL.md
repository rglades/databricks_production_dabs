---
name: commit
description: >-
  Stages and commits current working tree changes using Conventional Commits
  CI/CD messaging and labeling (e.g., feat(), fix(), perf(), ci(), chore(),
  refactor(), test(), docs(), security()). Activate this skill whenever the user
  asks to commit work or automatically as Step 0 of the `pr` skill.
---

# Conventional CI/CD Commit Skill (`commit`)

This skill inspects uncommitted working tree and staged changes, verifies no secrets or wheel/build artifacts are included, determines the appropriate **Conventional Commits** type and scope, and creates a structured git commit.

---

## 1. Conventional Commit Types & Scopes

Always format the commit subject line as:

```text
<type>(<scope>): <concise imperative summary under 72 chars>
```

### Supported Commit Types (`<type>`)
| Type | When to Use | Example |
| :--- | :--- | :--- |
| `feat` | New DAB bundle, new ETL task, new table/pipeline feature, or new shared utility | `feat(nyc_taxi_analytics): add bronze-silver-gold medallion spark tasks` |
| `fix` | Bug fix in Spark transformation logic, schema handling, or DAB YAML config | `fix(silver): handle zero trip duration division in avg_speed_mph` |
| `perf` | Spark query optimization, broadcast join, partitioning, Liquid Clustering, or shuffle tuning | `perf(gold): push down pickup_zip null filter before aggregation` |
| `ci` | GitHub Actions workflows (`.github/workflows/`), DAB deployment automation, or init script CI | `ci(workflows): add dev, prod, and init_script deployment pipelines` |
| `chore` | Repo scaffolding, dependencies, `.gitignore`, init scripts, or agent rules/skills | `chore(agents): add commit and 4-subagent pr skills` |
| `refactor` | Code restructuring in `common/` or `dabs/` without changing external behavior | `refactor(common): extract shared TaskContext and JobLogger` |
| `test` | Adding or updating unit/integration tests under `common/testing/` or `dabs/*/tests/` | `test(nyc_taxi_analytics): validate numbered job task order` |
| `docs` | Documentation updates (`README.md`, `AGENTS.md`, `docs/`) | `docs(readme): document sandbox profile and UC volume layout` |
| `security` | Secret scope integration, PII/PUI masking, or Unity Catalog permission hardening | `security(bronze): hash raw passenger identifiers before write` |

### Common Scopes (`<scope>`)
- `<bundle_name>` (e.g., `nyc_taxi_analytics`)
- `<layer>` (`bronze`, `silver`, `gold`)
- `common` (`orchestration`, `logging`, `testing`, `init_scripts`)
- `workflows` (`.github/workflows`)
- `agents` (`.agents`, `AGENTS.md`, `CLAUDE.md`)
- `repo` (broad multi-directory repository updates)

---

## 2. Step-by-Step Procedure

### Step 1: Inspect Working Tree Status & Diff
Run:
```bash
git status --short
git diff --stat
git diff --cached --stat
```
- If there are **no** tracked or untracked changes to commit (`git status --porcelain` is empty), report that the working tree is already clean and proceed (do not fail if called as a pre-step of `pr`).

### Step 2: Pre-Commit Safety Check
Verify that no prohibited files are staged:
- No `.whl` files, `.env` files, or `.databricks/` local bundle state files.
- No hardcoded Databricks Personal Access Tokens (`dapi...`) or cloud keys in the diff.

### Step 3: Stage & Commit with Conventional Message
1. Stage the relevant files (`git add -A` or scoped `git add <paths>`).
2. Choose the primary `<type>(<scope>): <description>` label that best represents the change (and include bullet points in the commit body when changes span multiple components).
3. Run `git commit`:
   ```bash
   git commit -m "<type>(<scope>): <imperative summary>" -m "- <detail 1>
   - <detail 2>"
   ```
4. Verify with `git log -1 --stat`.

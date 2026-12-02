<!-- agy-automated-pr-review -->
### Blockers

<!--
Blockers MUST prevent the PR from being published/merged.
If no blockers are found, replace the numbered item with:
🟢 **None**: No blockers identified in this diff against `main`.
-->

1. 🔴 **<Short Title>**: <Clear, descriptive explanation of the blocking defect and exact file/line reference>
**Why it matters**: <Explain the production/CI/data impact and why this prevents publishing>
**Suggested Fix**: <Concrete, actionable code or configuration fix>

### Issues

<!--
General issues do NOT prevent the PR from being published.
Severity stoplight:
- 🟢 Low impact
- 🟡 Medium impact
- 🔴 High impact (almost as bad as a blocker)
If no issues are found, replace the numbered item with:
🟢 **None**: No general issues identified.
-->

1. **<Short Title>**: <Short, descriptive explanation of the issue and exact file/line reference>
**Severity**: <🟢 / 🟡 / 🔴>
**Why it matters**: <Explain why this affects correctness, maintainability, or reliability>
**Suggested Fix**: <Concrete, actionable fix>

### Inefficiencies

<!--
Spark functionality, Delta Lake storage/clustering, shuffle/join optimization, and algorithmic efficiency.
Severity stoplight: 🟢 Low impact | 🟡 Medium impact | 🔴 High impact
If no inefficiencies are found, replace the numbered item with:
🟢 **None**: No Spark or algorithmic inefficiencies identified.
-->

1. **<Short Title>**: <Short, descriptive explanation of the Spark or algorithmic inefficiency and exact file/line reference>
**Severity**: <🟢 / 🟡 / 🔴>
**Why it matters**: <Explain the impact on Spark execution plan, shuffle volume, memory, or runtime>
**Suggested Fix**: <Concrete Spark or algorithmic optimization>

### Security

<!--
Secrets exposure, PII/PUI leakage, Unity Catalog permissions, SQL/command injection, and CI/CD supply-chain risks.
Severity stoplight: 🟢 Low impact | 🟡 Medium impact | 🔴 High impact
If no security findings are found, replace the numbered item with:
🟢 **None**: No secrets, PII/PUI exposure, or security vulnerabilities identified.
-->

1. **<Short Title>**: <Short, descriptive explanation of the security/PII/PUI issue and exact file/line reference>
**Severity**: <🟢 / 🟡 / 🔴>
**Why it matters**: <Explain the security, compliance, or data exposure risk>
**Suggested Fix**: <Concrete remediation>

### Cost Impact

<!--
Monthly Databricks compute (DBU + VM) and storage cost delta:
- 🔴 Red: $100+ per month additional cost
- 🟡 Yellow: $25–$100 per month additional cost
- 🟢 Green: <$25 per month additional cost (includes $0 neutral changes and cost savings)
-->

**Severity**: <🔴 / 🟡 / 🟢>
**Estimated Cost per Month**: <e.g., ~$0.55/month or -$35.00/month (savings)>
**Cost Calculation Formula**: `<explicit formula showing Runs/Month × Avg Runtime Hours × Compute Rate + Storage Delta>`

| Component / Job | Target | Cadence (Runs/Mo) | Avg Runtime | Compute Rate | Est. Monthly Cost | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `<job_or_storage>` | `dev` / `prod` | `<runs>` | `<mins>` | `<rate>` | `<$X.XX/mo>` | `<brief note>` |

Model Used for Review: Gemini Argon 4

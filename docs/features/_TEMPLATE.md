# <Feature name>

<!-- Agent document. Copy to docs/features/<slug>.md, keep the headings and their order, and write
"none" rather than deleting a section. Facts only, one line each. The repo is public.
Small bug fix: fill in only the header and section 3. -->

- Status: draft | approved | building | released | reverted
- Owner-approved scope: <date>, <one line: what was approved>
- Commits: <hash - what>
- Last updated: <date>, by <role>

## 1. Spec (BA, before code)

- Problem: <business question that cannot be answered today>
- Goal: <what the owner can see or decide afterwards>
- In scope: <list>
- Out of scope: <list, with the reason>
- Source data: <table - rows - key - known traps>
- Output: <table or report page - grain (what one row is) - main columns>
- Rules: <definition of each measure, as a formula>
- Decisions: <choice - reason - rejected option>
- Done when: <checks with exact expected numbers>

## 2. Impacted list (Dev, before code; corrected after)

| Area | File or object | Change | Risk | Checked by |
|---|---|---|---|---|
| Bronze | | | | |
| Silver | | | | |
| Gold | | | | |
| Tests | | | | |
| Airflow | | | | |
| Power BI | | | | |
| Docs | | | | |

- Must not change: <numbers or objects, with the value before the work>
- Needs on the PC: <free RAM and disk per heavy step>
- Undo: <how to go back>

## 3. Release note (Dev and Test, after release)

- Released: <date, Gold version, commit>
- Changed: <what is different, one line each>
- Differs from the spec: <what and why, or "none">

| Test | Where (cloud, test database, real warehouse) | Expected | Actual | Result |
|---|---|---|---|---|
| | | | | pass / fail / not run |

- Affected: <who or what behaves differently now>
- Known limits: <not measured, not done, traps for the next agent>
- Next: <follow-up work, or "none">

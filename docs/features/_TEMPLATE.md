# <Feature name>

<!-- Agent document. Copy to docs/features/<slug>.md, keep the headings and their order, and write
"none" rather than deleting a section. Facts only, one line each. The repo is public.
Small bug fix: fill in only the header, section 3 (one TC that shows the bug) and section 4. -->

- Release: <R1, R2...>
- Status: To do | Working | Blocked | Review | Failed | Done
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
- Done when (one criterion per line, each with an id and an exact expected number):
  - C1: <criterion>
  - C2: <criterion>

## 2. Impact list (Dev, before code; corrected after)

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

## 3. Test cases (QC, before code; Actual and Result after each run)

| TC | Criterion | Where | Precondition | Steps | Expected | Actual | Result |
|---|---|---|---|---|---|---|---|
| TC01 | C1 | cloud / test database / real warehouse | <data or state needed> | 1. <step><br>2. <step> | <exact value> | | Not run |

- Every criterion in section 1 has at least one TC. Every "Must not change" line in section 2 has one too; write `Impact` as its criterion.
- Result is Pass, Fail or Not run. Give the reason for Not run under the table.
- Dev does not change Expected. If the spec changes, BA changes the criterion first, then QC changes the TC.

| Bug | Failed TC | What is wrong | Fixed in | Retest |
|---|---|---|---|---|
| BUG01 | TC01 | | <commit> | Pass / Fail |

## 4. Release note (Dev and QC, after the TCs have run, before Merge)

- Released: <after Merge: date, Gold version, commit>
- Changed: <what is different, one line each>
- Differs from the spec: <what and why, or "none">
- Test result: <n Pass, n Fail, n Not run; ids of those not passed. Details stay in section 3>
- Affected: <who or what behaves differently now>
- Known limits: <not measured, not done, traps for the next agent>
- Next: <follow-up work, or "none">

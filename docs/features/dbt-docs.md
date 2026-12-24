# Data catalogue (dbt docs on GitHub Pages)

- Release: R3
- Status: Done
- Owner-approved scope: 2026-12-23, publish dbt docs at /dbt/ next to the architecture page, with descriptions for models and main columns
- Commits: 79bdfa5 - descriptions, start page, Pages workflow
- Last updated: 2026-12-24, by Dev

## 1. Spec (BA, before code)

- Problem: nobody can look up what a table or column means, or which tables it is built from, without reading SQL. Only 5 of 26 models had a description.
- Goal: one public page to search tables and columns and see the lineage graph.
- In scope: descriptions of all sources, snapshots, models and columns; the Pages workflow; a start page.
- Out of scope: data types and row counts (they need a database connection); counts in README and the architecture page (separate task).
- Source data: none; the page is built from the code.
- Output: `/dbt/` on the existing Pages site, one static file.
- Rules: every column that a model outputs is listed once in its yml, with a description.
- Decisions: `--empty-catalog --static --no-compile` - no database and no secret on GitHub - rejected: a catalog from a real database.
- Done when:
  - C1: the public page opens at `/dbt/`
  - C2: 26 of 26 models, 16 of 16 sources and 16 of 16 snapshots have a description
  - C3: the documented columns are exactly the columns the models output, each with a description
  - C4: the published file has no password, machine name or local path

## 2. Impact list (Dev, before code; corrected after)

| Area | File or object | Change | Risk | Checked by |
|---|---|---|---|---|
| Bronze | `dbt/models/sources.yml` | descriptions | none | TC02 |
| Silver | `silver.yml`, `bronze_history.yml` | descriptions, all columns listed | none, tests unchanged | TC03, TC06 |
| Gold | `gold.yml` | descriptions, all columns listed | none, tests unchanged | TC03, TC06 |
| Tests | none | | | |
| Airflow | none | | | |
| Power BI | none | | | |
| Docs | `dbt/models/docs.md`, `pages.yml`, `README.md` | start page, shared column texts, build step, link | a failed dbt build also stops the architecture page from being redeployed (the live one stays) | TC01, TC05 |

- Must not change: the architecture page and its address; the dbt tests (96 data tests, 1 unit test).
- Needs on the PC: nothing, all work is in the cloud.
- Undo: revert the commit; the workflow then publishes the architecture page only.

## 3. Test cases (QC, before code; Actual and Result after each run)

| TC | Criterion | Where | Precondition | Steps | Expected | Actual | Result |
|---|---|---|---|---|---|---|---|
| TC01 | C1 | public site | workflow `pages` finished | 1. Open `/dbt/`<br>2. Open `fact_sales` and its graph | start page, columns and graph show, no page error | as expected | Pass |
| TC02 | C2 | cloud | `dbt parse` | count empty descriptions in `manifest.json` | 0 | 0 | Pass |
| TC03 | C3 | temporary PostgreSQL | models built on empty Bronze tables | compare `information_schema.columns` with `manifest.json` | no difference, 0 empty descriptions | 308 columns on both sides, 0 empty | Pass |
| TC04 | C4 | cloud | page built as in `pages.yml` | search it for the profile password, the machine name, the owner's e-mail and drive or home paths | 0 hits | 0 hits | Pass |
| TC05 | Impact | cloud | page built as in `pages.yml` | compare the site root with `docs/architecture/` | identical | identical | Pass |
| TC06 | Impact | cloud | | count tests with `dbt ls` before and after | 96 data tests, 1 unit test | 96 and 1, same as before | Pass |

| Bug | Failed TC | What is wrong | Fixed in | Retest |
|---|---|---|---|---|
| none | | | | |

## 4. Release note (Dev and QC, after release)

- Released: 2026-12-24, commit 79bdfa5, https://adventureworks-analytics-platform.github.io/AdventureWorks-Analytics-Platform/dbt/ (no Gold change)
- Changed: public data catalogue at `/dbt/`; all models, columns, sources and snapshots described
- Differs from the spec: none
- Test result: 6 Pass, 0 Fail, 0 Not run
- Affected: whoever adds a model or column should also describe it in its yml, or the page shows it without a meaning
- Known limits: no data types or row counts; Gold tables show the schema `gold_a`; Bronze columns are not listed
- Next: none

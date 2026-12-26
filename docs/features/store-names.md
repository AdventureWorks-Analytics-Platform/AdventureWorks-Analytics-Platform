# Store names for store customers

- Release: not assigned
- Status: Working
- Owner-approved scope: 2026-12-26, load Sales.Store, show store names instead of account numbers, one full run on the real warehouse after Merge
- Commits: none yet
- Last updated: 2026-12-26, by Dev (Impact list)

## 1. Spec (BA, before code)

- Problem: the Top 20 Customers table shows account numbers such as AW00029818, because the source table with the store names is not loaded. Stores bring 73% of revenue (80,487,704 of 109,846,381 USD) and all of the Top 20 customers are stores.
- Goal: the owner reads the store's name in the report and knows which store it is, without looking up a code.
- In scope:
  - Load `Sales.Store` into `bronze.store`, with its history table `history.store`, through the same audit, staging, quarantine and publication steps as the other tables.
  - Put the store name in `customer_name` in `silver.customer_clean`; `gold.dim_customer` takes it from there.
  - An automatic test, run with every Silver build, that two stores never share a display name.
  - Table counts, pictures and column descriptions in the docs and the data catalogue: 16 becomes 17 source tables and history snapshots; `customer_name` and `customer_name_source` get new descriptions.
  - After Merge: one full Bronze, Silver, Gold run on the real warehouse, then the owner refreshes the report.
- Out of scope:
  - Other store data, such as address or salesperson: later, not asked for now.
  - Names of individuals, revenue logic, report layout: must not change.
  - Any edit of `Dashboard/SalesPerformance.pbix` on this branch: another version of that file is waiting for the owner's approval. The refresh happens on that version, once it is on `main`.
  - Deleting data. The existing daily cleanup runs as usual.
- Source data:
  - `Sales.Store` - 701 rows expected - key `BusinessEntityID`, matches `Customer.StoreID` - name in `Name`.
  - TO VERIFY on the PC: names and counts below come from Microsoft's published sample file, not from the real SQL Server. In that file: no blank name, 4 names with extra spaces, longest 41 characters, 701 of 701 store ids match the warehouse.
  - In the sample, 2 names are each shared by 2 stores: Friendly Bike Shop (stores 762 and 1372) and Sports Products Store (stores 1376 and 1408).
  - `bronze.customer` has 1,336 store accounts for 701 stores, so a store can have more than one account. No store has orders on two accounts (635 accounts with orders, 635 stores).
  - A store account can also have a `PersonID`: that is its contact person, never the customer name.
- Output: no new Silver or Gold table and no new or renamed column. `customer_clean` and `dim_customer` keep one row per customer; only the values of `customer_name` and `customer_name_source` change, only for `customer_type = 'STORE'`.
- Rules, for `customer_type = 'STORE'`:
  - Store name = `trim(Name)` of the `bronze.store` row whose `BusinessEntityID` equals `store_id`; the newest load wins, as in the other Silver models.
  - Shared name = the same store name, ignoring upper and lower case, on 2 or more different `BusinessEntityID` in `bronze.store`. Two accounts of one store are not a shared name.
  - Name not shared: `customer_name` = store name, `customer_name_source` = `STORE`.
  - Name shared: `customer_name` = store name + ` (` + account number + `)`, for example `Friendly Bike Shop (AW00029689)`, `customer_name_source` = `STORE`.
  - No store row, or a blank name: `customer_name` = account number and `customer_name_source` = `ACCOUNT`, as today. This must not stop the run.
  - Individuals: `customer_name` and `customer_name_source` (`PERSON`) as today.
- Decisions:
  - Account number only on shared names - Power BI groups rows by the displayed name, so two stores would be added together - rejected: account number on every store, harder to read.
  - Ignore upper and lower case when looking for shared names - Power BI is reported to treat such names as the same text (community reports, not tested on our report) - rejected: exact comparison, which could miss a pair.
  - Keep the column names - the report then needs only a Refresh - rejected: a new `store_name` column, which needs a report change.
  - Missing name falls back to the account number - one bad name must not block the daily run - rejected: a failing test. The number of missing names is reported to the owner under C1.
- Limits on running:
  - Test on the PC in a separate worktree and against the test database: Airflow mounts the main code folder, so a branch checked out there would be used by the 09:00 run.
  - The real warehouse runs only after the owner says Merge. "Before" values: export them once from the real Gold, read-only, before the test on the PC (`customer_id`, name, name source and revenue of every customer; total revenue, customer and order counts; Top 20). Both runs are compared with this export. Just before the real run, check that Gold still matches it; if not, export again, because Gold keeps only 1 previous version. Keep the export out of git.
  - If the real run fails, run again only after the writer lease is released and the data is confirmed intact.
- Done when (C1 to C6 on the test database with real source data before Merge, and again on the real warehouse after the run; "before" always means the export above):
  - C1: 1,336 of 1,336 store accounts have `customer_name_source = 'STORE'`. If the real source has stores without a name, the expected number is 1,336 minus their accounts, and the owner is told how many.
  - C2: 100% of the store names equal the real `Sales.Store.Name`, compared by store id, ignoring outer spaces and the account number in brackets. 0 differences.
  - C3: 0 pairs of different `store_id` have the same `customer_name`, ignoring case. The automatic test passes on the real data. To show that it can fail: on the test database only, change `silver.customer_clean` directly so that two stores have the same name, run the test alone and expect a failure, then rebuild Silver. Source rows cannot show this, because the rule adds the account number. Expected from the sample: 2 shared names, 4 stores with an account number in brackets.
  - C4: 18,484 of 18,484 individuals have the same `customer_name` and `customer_name_source` as before.
  - C5: total revenue is 109,846,381.42 USD, with 19,820 customers and 31,465 orders, all as before.
  - C6: the Top 20 customers by revenue have the same `customer_id`, order and amounts as before. Expected from the sample: first Brakes and Gears (AW00029818, 877,107 USD), second Excellent Riding Supplies (AW00029715, 853,849 USD).
  - C7: with test data, a store account with no store row and one with a blank store name both show the account number and `ACCOUNT`, and the build passes.
  - C8: with test data, two accounts of one store with a name nobody else uses both show the plain name, without brackets.
  - C9: a full run loads 17 Bronze tables; `bronze.store` and `history.store` each have as many rows as `Sales.Store` (701 expected) after the first run. A second run with no source change adds 0 rows to `history.store`: test database only, because the approval covers one run on the real warehouse. If `bronze.store` is missing or failed, Silver does not start.
  - C10: no document still gives 16 as the number of source tables, Bronze tables or history snapshots (README and its pictures, `docs/guide`, `docs/architecture/index.html` and `preview.png`), and the data catalogue describes `store` and the three name sources. Records of finished work stay as they are: `docs/ToDoCheckList` and the files of finished features, such as `docs/features/dbt-docs.md`.
  - C11: after Merge, the real run and the owner's Refresh, the Top 20 Customers table shows names, in the same order and with the same amounts as before. The Sales Performance picture in the README is then replaced from the owner's new PDF export.

## 2. Impact list (Dev, before code; corrected after)

Read from the code at `db4764a`. Nothing has been run on real data yet.

| Area | File or object | Change | Risk | Checked by |
|---|---|---|---|---|
| Bronze | `sales_bronze_job.py`; new table `bronze.store` | One more `TableSpec`: `Sales.Store`, key and order `BusinessEntityID`. Audit, staging, quarantine, publication and checkpoint are shared code: no change | All columns are copied, as for every table, including the `Demographics` XML. `Person` has the same kind of column and loads today | C9 |
| Bronze | `bronze_snapshot_gate.py` | `bronze.store` added at the end of `REQUIRED_BRONZE_TARGETS` (16 to 17). The snapshot manifest reads the same list | One more table that can stop the daily run. The end of the list matters: `test_bronze_to_silver_pipeline.py` slices it by position | C9 |
| Bronze | `sources.yml`, `snapshots/bronze_history.yml`; new table `history.store` | Source and snapshot `store`, with descriptions. The 90-day cleanup finds history tables by itself | Any changed column of a store adds a history row, not only its name | C9, C10 |
| Silver | `customer_clean.sql` | One row per store (newest load), trimmed name, count per `lower(name)`, joined on `store_id`; name and source as in the Rules | A join on more than one store row would duplicate customers: the existing `unique` test on `customer_id` stops that | C1, C2, C3, C4, C7, C8 |
| Silver | new `dbt/tests/store_names_are_unique.sql` | Fails if 2 `store_id` share a `customer_name`, ignoring case | It must read `customer_clean` only. The `silver` selector is `cautious`: a test that also reads `bronze.store` is skipped without a warning (seen with `dbt ls`) | C3 |
| Silver | `silver.yml` | Descriptions of `customer_name` and `customer_name_source` (PERSON, STORE, ACCOUNT) | None | C10 |
| Gold | `dim_customer.sql` | No code change; new values come from `customer_clean` | Facts, `customer_rfm` and `customer_cohort` do not read the name | C4, C5, C6 |
| Gold | `gold.yml` | Same two descriptions | None | C10 |
| Tests | `test_pipeline_end_to_end_integration.py` | `Store` rows in the generated data, `store` in the expected history, cases for C3, C7, C8 | Without `Store` rows every test here that runs Bronze fails | C3, C7, C8, C9 |
| Tests | `test_phase4a_w2_domain_ownership.py` | `Store` in the expected Sales tables | None | C9 |
| Airflow | DAG and image | No change; the DAG calls the same commands | The code folder is mounted: update it only when no run is active. A `silver` retry of a Bronze load made before the update is refused (16 targets, 17 required): start again from `bronze` | C9 |
| Power BI | `Dashboard/SalesPerformance.pbix` | No change on this branch; the owner refreshes after the real run | The Top 20 table shows account numbers until the Refresh | C11 |
| Docs | `README.md` (4 places), `docs/readme/` `blueprint.svg`, `layers.svg`, `daily-run.svg` | 16 becomes 17, also in the text descriptions of the pictures | A picture and its description can disagree | C10 |
| Docs | `docs/guide/pipeline.md` (7 counts), `docs/guide/operations.md` | 16 becomes 17; `store` in the Sales job; lookup tables 3 to 4; Silver data tests 68 to 69; a status row for this feature | None | C10 |
| Docs | `Dashboard/SalesPerformanceDashboard.png` | New picture from the owner's PDF export, after the Refresh | Shows account numbers until then | C11 |
| Docs | `docs/architecture/index.html`, `docs/architecture/preview.png` | 16 becomes 17 in labels, tooltips and lists; `store` in the Bronze list; new screenshot | Hand-edited page: replace only the table counts, "PostgreSQL 16" stays | C10 |

- Must not change: 109,846,381.42 USD revenue, 19,820 customers, 31,465 orders, 121,317 sales lines; names of 18,484 individuals; 13 Silver and 13 Gold tables; column names; `customer_id` and account number of every customer.
- Needs on the PC: one heavy step at a time. The last measured real run (2026-12-23) took 89 s for Bronze, 26 s for Silver, 16 s for Gold, with 220 MB of free RAM at the lowest point. The extra 701 rows should add little; not measured. Check free RAM and disk before each step.
- Undo: revert the merge when no run is active, then run from `bronze`: names go back to account numbers. The previous Gold also stays until the next build. `bronze.store` and `history.store` would remain unused; dropping them deletes data and needs the owner's yes.
- Points raised for BA: all 5 accepted on 2026-12-26 and written into C3, C4 to C6 ("Limits on running"), C9, C10 and C11.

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

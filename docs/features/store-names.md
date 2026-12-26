# Store names for store customers

- Release: not assigned
- Status: Done
- Owner-approved scope: 2026-12-26, load Sales.Store, show store names instead of account numbers, one full run on the real warehouse after Merge
- Commits: ce33e7a (code), 379bbf8 (BUG01); merged to `main` as 76d145d
- Last updated: 2026-12-26, by QC (TC32, all test cases done)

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
  - The real warehouse runs only after the owner says Merge. "Before" values: export them once from the real Gold, read-only, before the test on the PC (for every customer: `customer_id`, account number, type, `store_id`, name, name source and revenue; totals: revenue, customers, orders, sales lines; Top 20; table and column names of `silver` and `gold`). Both runs are compared with this export. Just before the real run, check that Gold still matches it; if not, export again, because Gold keeps only 1 previous version. Keep the export out of git.
  - Time of the real run: Airflow uses the new code as soon as the main code folder on the PC is updated, not when `main` changes on GitHub. So update the folder and do the checked run in one sitting, after that day's 09:00 run has ended (retries included) and early enough to finish the checks before 08:00 the next day. Update the folder only when no Airflow run is active. If there is not enough time, leave the folder on the old code until the next day.
  - If a 09:00 run with the new code still comes first, it counts as the one approved run: check it against the "before" export and do not start another.
  - If the real run fails, run again only after the writer lease is released and the data is confirmed intact. If it is not fixed before 08:00, put the folder back on the previous version, so that the 09:00 run uses the old code.
- Done when (C1 to C6 on the test database with real source data before Merge, and again on the real warehouse after the run; "before" always means the export above):
  - C1: 1,336 of 1,336 store accounts have `customer_name_source = 'STORE'`. If the real source has stores without a name, the expected number is 1,336 minus their accounts, and the owner is told how many.
  - C2: 100% of the store names equal the real `Sales.Store.Name`, compared by store id, ignoring outer spaces. Where the Rules add an account number, the full `customer_name` is compared too, so brackets with another customer's number, or on the wrong store, are a difference. 0 differences.
  - C3: 0 pairs of different `store_id` have the same `customer_name`, ignoring case. The automatic test passes on the real data. To show that it can fail: on the test database only, change `silver.customer_clean` directly so that two stores have the same name, run the test alone and expect a failure, then rebuild Silver. Source rows cannot show this, because the rule adds the account number. Expected from the sample: 2 shared names, 4 stores with an account number in brackets.
  - C4: 18,484 of 18,484 individuals have the same `customer_name` and `customer_name_source` as before.
  - C5: total revenue is 109,846,381.42 USD, with 19,820 customers and 31,465 orders, all as before.
  - C6: the Top 20 customers by revenue, highest first and equal amounts by lowest `customer_id`, have the same `customer_id`, order and amounts as before. Expected from the sample: first Brakes and Gears (AW00029818, 877,107 USD), second Excellent Riding Supplies (AW00029715, 853,849 USD).
  - C7: with test data, a store account with no store row and one with a blank store name both show the account number and `ACCOUNT`, and the build passes.
  - C8: with test data, two accounts of one store with a name nobody else uses both show the plain name, without brackets.
  - C9: a full run loads 17 Bronze tables; `bronze.store` and `history.store` each have as many rows as `Sales.Store` (701 expected) after the first run. A second run with no source change adds 0 rows to `history.store`: test database only, because the approval covers one run on the real warehouse. If `bronze.store` is missing or failed, Silver does not start: proven with generated data only, never by causing a failure on the real warehouse.
  - C10: no document still gives 16 as the number of source tables, Bronze tables or history snapshots (README and its pictures, `docs/guide`, `docs/architecture/index.html` and `preview.png`), and the data catalogue describes `store` and the three name sources. Records of finished work stay as they are: `docs/ToDoCheckList` and the files of finished features, such as `docs/features/dbt-docs.md`.
  - C11: after Merge, the real run and the owner's Refresh, the Top 20 Customers table shows names, in the same order and with the same amounts as before. The Sales Performance picture in the README is then replaced from the owner's new PDF export.

## 2. Impact list (Dev, before code; corrected after)

Corrected after the code was written and run with real source data on the test database, 2026-12-26.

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
| Tests | `test_pipeline_end_to_end_integration.py` | `Store` rows in the generated data, `store` in the expected history, one new test with Fixture S for C2, C3, C4, C7, C8 | Without `Store` rows every test here that runs Bronze fails | C3, C7, C8, C9 |
| Tests | `test_phase4a_w2_domain_ownership.py` | `Store` in the expected Sales tables | None | C9 |
| Airflow | DAG and image | No change; the DAG calls the same commands | The code folder is mounted: update it only when no run is active. A `silver` retry of a Bronze load made before the update is refused (16 targets, 17 required): start again from `bronze` | C9 |
| Power BI | `Dashboard/SalesPerformance.pbix` | No change on this branch; the owner refreshes after the real run | The Top 20 table shows account numbers until the Refresh | C11 |
| Docs | `README.md` (4 places), `docs/readme/` `blueprint.svg`, `layers.svg`, `daily-run.svg` | 16 becomes 17, also in the text descriptions of the pictures | A picture and its description can disagree | C10 |
| Docs | `docs/guide/pipeline.md` (7 counts), `docs/guide/operations.md` | 16 becomes 17; `store` in the Sales job; lookup tables 3 to 4; Silver data tests 68 to 69; a status row for this feature | None | C10 |
| Docs | `Dashboard/SalesPerformanceDashboard.png` | New picture from the owner's PDF export, after the Refresh | Shows account numbers until then | C11 |
| Docs | `docs/architecture/index.html`, `docs/architecture/preview.png` | 16 becomes 17 in labels, tooltips and lists; `store` in the Bronze list; new screenshot | Hand-edited page: replace only the table counts, "PostgreSQL 16" stays | C10 |

- Must not change: 109,846,381.42 USD revenue, 19,820 customers, 31,465 orders, 121,317 sales lines; names of 18,484 individuals; 13 Silver and 13 Gold tables; column names; `customer_id` and account number of every customer.
- Needs on the PC: one heavy step at a time. The last measured real run (2026-12-23) took 89 s for Bronze, 26 s for Silver, 16 s for Gold, with 220 MB of free RAM at the lowest point. With `store`, 2 full runs on the test database took 63 s and 90 s, lowest free RAM 417 MB with Docker and Airflow on. Check free RAM and disk before each step.
- Undo: revert the merge when no run is active, then run from `bronze`: names go back to account numbers. The previous Gold also stays until the next build. `bronze.store` and `history.store` would remain unused; dropping them deletes data and needs the owner's yes.
- Points raised for BA: all 5 accepted on 2026-12-26 and written into C3, C4 to C6 ("Limits on running"), C9, C10 and C11.

## 3. Test cases (QC, before code; Actual and Result after each run)

Shared data and rules for the TCs:

- **Fixture S** (generated rows, one test of its own so the counts in the other tests stay): the usual customers 1 to 8, plus customers 9 (`StoreID` 901), 10 (907) and 11 (902), account numbers `AW9` to `AW11`, no person, no orders. Stores: 901 `" Alpha Bikes "`, 902 `"Twin Shop"`, 903 `"twin shop "`, 904 `"   "`, 906 `"Solo"`, 907 no name (NULL). There is no row for 905. Customers 5 and 6 are store accounts that also have a contact person.
- **Export B** ("before"): one read-only export from the real Gold, kept out of git. Per customer: `customer_id`, `account_number`, `customer_type`, `store_id`, `customer_name`, `customer_name_source`, revenue (`sum(net_sales)`). Totals: revenue, customers, orders, sales lines. Top 20 by revenue, then `customer_id`. Table and column names of `silver` and `gold`.
- **Export S**: `SELECT BusinessEntityID, Name FROM Sales.Store` from the real SQL Server, read-only, kept out of git.
- **Expected names**: computed from Export S and the account numbers in Export B by a script that applies the Rules of section 1 by itself, without the dbt code. It compares names with Python `casefold()`, so a database that lowers only plain letters is caught.
- Real warehouse TCs run only after the owner's Merge. TC13, TC14 and TC23 are heavy: one at a time, free RAM and disk checked first, time limit set. The test container is stopped after TC18, the last TC there.

| TC | Criterion | Where | Precondition | Steps | Expected | Actual | Result |
|---|---|---|---|---|---|---|---|
| TC01 | C7 | cloud | Fixture S | 1. Full run<br>2. Read `customer_name`, `customer_name_source` of customers 4, 5, 10 in `silver.customer_clean` and `gold.dim_customer` | Run `SUCCESS`. 4: `AW4`, 5: `AW5` (not the contact person `F5 L5`), 10: `AW10`; all `ACCOUNT`. Two blank names are not a shared name | Run `SUCCESS`. 4 `AW4`, 5 `AW5`, 10 `AW10`, all `ACCOUNT`, in Silver and Gold | Pass |
| TC02 | C8 | cloud | Fixture S, after TC01 | Read customers 1, 6 and 9 | 1 and 9 (same store): both `Alpha Bikes`, no brackets, no outer spaces. 6: `Solo` (not `F6 L6`). All `STORE` | 1 and 9 `Alpha Bikes`, 6 `Solo`, all `STORE`, in Silver and Gold | Pass |
| TC03 | C3 | cloud | Fixture S, after TC01 | 1. Read customers 2, 3 and 11<br>2. `dbt build --selector silver`<br>3. `dbt ls --selector silver --resource-type test` | 2: `Twin Shop (AW2)`, 3: `twin shop (AW3)`, 11: `Twin Shop (AW11)`; all `STORE`. `store_names_are_unique` is in the build output as passed, not skipped. 69 tests listed | 2 `Twin Shop (AW2)`, 3 `twin shop (AW3)`, 11 `Twin Shop (AW11)`, all `STORE`. Build: 99 passed, 0 skipped, this test among them. 69 tests listed | Pass |
| TC04 | C3 | cloud | Fixture S, after TC03 | 1. In `silver.customer_clean` only, set the name of customer 6 to `ALPHA BIKES`<br>2. `dbt test --select store_names_are_unique`<br>3. Rebuild Silver, run the test again | Step 2 fails (exit code 1) and names this test. Step 3 passes | Step 2: exit code 1, `FAIL 1 store_names_are_unique`. Step 3: passed, names as before | Pass |
| TC05 | C2 | cloud | Fixture S, after TC04 | 1. Add an older copy of the `bronze.store` row 906, named `Alpha Bikes`, `_load_date` 2000-01-01<br>2. Rebuild Silver | Build passes. 11 customers, one row each. 6 is still `Solo`; 1 and 9 still have no brackets: an old name does not count as shared | Build passed; 11 rows, 11 customers; all names as before, 6 `Solo`, 1 and 9 without brackets | Pass |
| TC06 | C4 | cloud | Fixture S, after TC01 | Read customers 7 and 8 | `F7 L7` and `F8 L8`, `INDIVIDUAL`, `PERSON` | `F7 L7`, `F8 L8`, `INDIVIDUAL`, `PERSON`, in Silver and Gold | Pass |
| TC07 | C9 | cloud | Empty database, Fixture S | 1. Full run, count Bronze targets, `bronze.store`, `history.store`<br>2. Same run again<br>3. Rename store 906 to `Solo Two`, run again | 1: 17 targets `SUCCESS`; 6 rows in `bronze.store` and in `history.store`. 2: `history.store` still 6, 0 closed. 3: 7 rows, 1 closed; customer 6 is `Solo Two` | 1: 17 `SUCCESS`, 6 and 6 rows. 2: 6 rows, 0 closed. 3: 7 rows, 1 closed, 6 is `Solo Two` | Pass |
| TC08 | C9 | cloud | A successful run exists | 1. Run with the `Sales.Store` read raising an error<br>2. `BronzeSnapshotGate` with no `bronze.store` result, then with status `FAILED`<br>3. `silver` retry of a snapshot that has only the 16 old targets | 1: run `FAILED` before Silver; `silver.customer_clean` and `gold` keep the snapshot of the good run. 2: both `FAILED`, message names `bronze.store`. 3: refused with `target set does not match required targets`; a new run from `bronze` passes | 1: `FAILED` at `bronze`, Silver not started, Silver and Gold v001 keep the good snapshot. 2: both `FAILED`, both name `bronze.store`. 3: refused with that message; new run `SUCCESS` | Pass |
| TC09 | Impact | cloud | Branch code | 1. The unit, quality, dbt-parse and PostgreSQL integration commands of `ci.yml`<br>2. `git diff --stat origin/main` and a read of the diff | 1: all pass, 0 failed. Expected values in the existing tests change only by the added `store`. 2: no change under `Dashboard/` and in `dim_customer.sql`; no export, password, PC name or private link | 1: unit 190, PostgreSQL 40 + 12 passed, 0 failed; black, flake8, mypy, dbt parse clean; GitHub CI on `e848e47` green. 2: as expected | Pass |
| TC10 | C10 | cloud | Docs changed | 1. Run the search under this table<br>2. Read the hits of `grep -rnw 16` in `README.md`, `docs/readme`, `docs/guide`<br>3. Read `docs/guide` on lookup tables and Silver tests | 1: 0 hits (38 before the change). 2: no hit is a table, target or snapshot count. 3: 4 lookup tables, `store` in the Sales job, 69 Silver data tests | 1: 0 hits. 2: one hit, a date (`2011-04-16`). 3: four lookup tables, `store` in the Sales job, 69 | Pass |
| TC11 | C10 | cloud | Docs changed | Open `blueprint.svg`, `layers.svg`, `daily-run.svg`, `preview.png` and the architecture page | Each shows 17 and no cut or overlapping text; `store` is in the page's Bronze list; picture, description and `README` alt text give the same number; `PostgreSQL 16` is unchanged | All as expected. A sentence outside this list is wrong: BUG01 | Pass |
| TC12 | C10 | cloud | dbt files changed | Build the catalogue with the commands of `pages.yml`, read `manifest.json` | 17 of 17 sources, 17 of 17 snapshots and 26 of 26 models have a description. `customer_name_source` explains PERSON, STORE and ACCOUNT in Silver and Gold | 17 of 17, 17 of 17, 26 of 26; the three name sources are explained in both tables | Pass |
| TC13 | C9 | test database | Export B and S made; empty test database; branch in a separate worktree | One full run from the real SQL Server | `SUCCESS`, 17 Bronze tables. Rows in `bronze.store` = `history.store` = Export S (701 expected) | `SUCCESS`, 63 s; 17 of 17 tables; `bronze.store` 701, `history.store` 701, Export S 701 | Pass |
| TC14 | C9 | test database | After TC13, no source change | Second full run | `SUCCESS`. `history.store`: 0 rows added, 0 closed | `SUCCESS`, 90 s; `history.store` 701, 0 added, 0 closed | Pass |
| TC15 | C1 | test database | After TC14 | Count store accounts by `customer_name_source` | `STORE` 1,336 of 1,336. If Export S has blank names: 1,336 minus their accounts, the rest `ACCOUNT`, and the number goes to the owner | `STORE` 1,336 of 1,336; no blank name in Export S | Pass |
| TC16 | C2 | test database | After TC14 | Compare all store accounts with Expected names, by `customer_id` | 0 differences, brackets included | 1,336 compared, 0 differences | Pass |
| TC17 | C3 | test database | After TC14 | 1. Result of `store_names_are_unique` in the run<br>2. Count pairs of different `store_id` with the same name, by `casefold()`<br>3. List names with an account number in brackets | 1: passed. 2: 0. 3: as in Expected names; from the sample: 2 names, 4 stores (762, 1372, 1376, 1408) | 1: 69 of 69 Silver tests passed in both runs, this test among them (see below). 2: 0. 3: 2 names, 4 stores (762, 1372, 1376, 1408), 8 accounts | Pass |
| TC18 | C3 | test database | After TC22, last | Steps of TC04 with two real stores | Step 2 fails, step 3 passes | Stores of customers 29818 and 29715. Step 2: exit code 1, 1 failure. Step 3: build 99 passed, 0 errors; test passed | Pass |
| TC19 | C4 | test database | After TC14 | Compare name and name source of all individuals with Export B, by `customer_id` | 18,484 of 18,484 the same | 18,484 of 18,484 the same | Pass |
| TC20 | C5 | test database | After TC14 | Total revenue, customers in `dim_customer`, distinct orders in `fact_sales` | 109,846,381.42; 19,820; 31,465; equal to Export B | 109,846,381.4250; 19,820; 31,465; equal to Export B | Pass |
| TC21 | C6 | test database | After TC14 | Top 20 by revenue, then `customer_id`, against Export B | Same 20 `customer_id`, order and amounts to the cent. From the sample: 1 Brakes and Gears (AW00029818, 877,107), 2 Excellent Riding Supplies (AW00029715, 853,849) | Same 20 customers, order and amounts. 1 Brakes and Gears 877,107.1923; 2 Excellent Riding Supplies 853,849.1795 | Pass |
| TC22 | Impact | test database | After TC14 | Compare sales lines, tables, columns, and each customer's account number, type and `store_id` with Export B | 121,317 lines; 13 Silver and 13 Gold tables; same column names; 19,820 of 19,820 customers the same | 121,317 lines; 13 and 13 tables; 0 columns differ; 19,820 of 19,820 the same | Pass |
| TC23 | C9 | real warehouse | Merge said; Export B still matches Gold; no run active | One full run, then the counts of TC13 | As TC13. New Gold version in use, the one before it kept. Writer lease released | `SUCCESS`, 113 s, every task at the first try; 17 of 17 tables; `bronze.store` 701, `history.store` 701, 0 closed, Export S 701. Gold v031 in use, v030 kept; no lease held | Pass |
| TC24 | C1 | real warehouse | After TC23 | As TC15 | As TC15 | `STORE` 1,336 of 1,336 | Pass |
| TC25 | C2 | real warehouse | After TC23 | As TC16 | As TC16 | 1,336 compared, 0 differences | Pass |
| TC26 | C3 | real warehouse | After TC23 | As TC17, read only | As TC17 | 1: passed, one of 69 of 69 Silver tests. 2: 0. 3: 2 names, the same 8 accounts as in TC17 | Pass |
| TC27 | C4 | real warehouse | After TC23 | As TC19 | As TC19 | 18,484 of 18,484 the same | Pass |
| TC28 | C5 | real warehouse | After TC23 | As TC20 | As TC20 | 109,846,381.4250; 19,820; 31,465; equal to Export B | Pass |
| TC29 | C6 | real warehouse | After TC23 | As TC21 | As TC21 | Same 20 customers, order and amounts. 1 Brakes and Gears 877,107.1923 | Pass |
| TC30 | Impact | real warehouse | After TC23 | As TC22 | As TC22 | 121,317 lines; 13 and 13 tables; 0 columns differ; 19,820 of 19,820 the same | Pass |
| TC31 | C11 | Power BI | After TC29; the approved Top 20 version of the report is on `main`; owner has refreshed | Compare the Top 20 Customers table with Export B and Expected names | 20 rows with names, no plain account number (unless TC24 found blank names); same order and amounts | All 20 rows show the expected store names, no account number; same customers, order and amounts; total 14,542,623.93 and 216 orders as before the Refresh. Data in the saved file is Gold v031 | Pass |
| TC32 | C11 | cloud | Owner's new PDF export | Open the Sales Performance picture in `README.md` | The rows visible without scrolling (8 of 20) are the first rows of TC31, readable | The picture on the branch (d78fd23) shows the first 8 names of TC31 in the same order, with the same amounts, readable; no account number; total 216 orders and 14,542,623.93 | Pass |

TC01 to TC12: run by QC on 2026-12-26 at `e848e47`, with generated rows on PostgreSQL 16 (GitHub CI uses 15). TC01 to TC08 ran from a QC script written apart from Dev's tests. `test_airflow_dag.py` is skipped in CI and wherever Airflow is not installed; QC ran it separately with Airflow 3.4.1: 11 passed. The SQL Server tests are skipped on GitHub, because no SQL Server is set up there.

TC13 to TC22: run by Dev on 2026-12-26 at `379bbf8` (same code as `e848e47`), with real source data on a PostgreSQL 15 test database; judged by QC from Dev's recorded figures and measuring script. QC did not run them again and did not see the raw output; the test database is gone. QC read the script: it compares every customer with Export B and S, and its own name rule gives the right names on Fixture S. TC17 step 1 rests on the count: the two runs recorded totals, not test names, but TC03 lists 69 Silver tests with `store_names_are_unique` among them, the dbt files are unchanged since, and a skipped test would count as failed.

TC23 to TC30: one Airflow run on the real warehouse on 2026-12-26 at `76d145d`, measured read-only by Dev's script; judged by QC from the recorded figures. Before the run, Gold v030 was equal to Export B. QC did not run anything again and did not see the raw output.

TC31: run by QC on 2026-12-26 on the PC, at the owner's request: Refresh, save, PDF export. QC read all 20 rows on screen and read the saved file again.

TC32: run by QC on 2026-12-26 on the picture that `README.md` shows, made from that PDF export. QC corrected the Expected of TC32: the table scrolls, so no picture can show all 20 rows.

Search for TC10, run from the repo root:

```bash
grep -rnoiE '\b(16|sixteen)( [A-Za-z]+){0,2} (tables?|targets?|snapshots?|sources?|results|pass)\b|\ball (16|sixteen)\b' README.md docs/readme docs/guide docs/architecture/index.html
```

Points on the spec, none blocks the code (all settled in section 1 by BA, 2026-12-26):

- "Before" export: the Spec's list has no account number, sales line count or table and column names, so the "Must not change" line could not be checked. Export B adds them. BA to update "Limits on running".
- C2 ignores the brackets, so it alone would accept brackets on the wrong store. TC16 checks the full name.
- C6 does not say how equal amounts are ordered. The TCs use revenue, then `customer_id`.
- C9, "Silver does not start", is proven with test data only (TC08): it needs a failed load, which must not be caused on the real warehouse.
- C9 on the real warehouse: if the 09:00 Airflow run comes before TC23, it is the first run with the new code. Do TC23 outside that time, or take that run as TC23.

| Bug | Failed TC | What is wrong | Fixed in | Retest |
|---|---|---|---|---|
| BUG01 | none (seen in TC11, not in its Expected) | `docs/architecture/index.html`, dbt Table Impact: "13 Silver outputs: one per Bronze input, except person, product_category and product_subcategory". `store` has no Silver table either, so it belongs in that list | `379bbf8` | Pass: `store` is in the list, and 17 inputs less 4 gives the 13 Silver tables |

## 4. Release note (Dev and QC, after the TCs have run, before Merge)

- Released: 2026-12-26, Gold v031, commit 76d145d. One Airflow run on the real warehouse: every task at the first try, 113 s, lowest free RAM 289 MB
- Changed:
  - `Sales.Store` is loaded into `bronze.store`, with its row history in `history.store`: 17 source tables.
  - Store customers show the store name in `silver.customer_clean` and `gold.dim_customer`; the account number is added in brackets only when stores share a name.
  - New dbt test `store_names_are_unique` stops a build in which two stores show the same name.
  - Docs, pictures and the data catalogue say 17 and explain the three name sources.
- Differs from the spec: none
- Test result: 32 Pass, 0 Fail, 0 Not run. BUG01, a sentence in the architecture page, is fixed and checked
- Affected: the Top 20 Customers table shows store names after a Refresh. The daily run also stops if `Sales.Store` cannot be loaded.
- Known limits: a dbt test that also reads a Bronze source is skipped by the `silver` selector. 4 stores (8 accounts) show the account number in brackets.
- Next: nothing left.

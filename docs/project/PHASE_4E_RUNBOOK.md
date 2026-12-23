# Phase 4E Runbook

## Run

Start PostgreSQL and configure SQL Server/PostgreSQL settings, then run:

```text
python -m src.app.cli --mode full --stage full --report logs/pipeline.json
python -m src.app.cli --mode full --stage full --log-level INFO --report logs/pipeline.json
```

Use `--report-format markdown` for an operator-readable report. Reports are written by the CLI after the runner returns; stage code does not write files.

## Stage prerequisites

- `full` runs health, bootstrap, Bronze, Silver, the Silver gate, and Gold.
- `bronze` runs only Bronze and produces a snapshot for later recovery.
- `silver` requires `--recovery-snapshot-id` (or `--recovery-snapshot`) with an explicit `BRONZE_READY` snapshot, plus `--lease-owner-id` set to the `lease_owner_id` from the failed run's report (also stored in `bronze.pipeline_snapshot_manifest`).
- `gold` requires `--source-snapshot-id`; it never discovers the latest Silver snapshot. It reads the published Silver pointer and fails (audited, `failed_stage=gold`) when the pointer serves a different snapshot.
- `--mode` accepts only `full`; incremental extraction is not implemented.
- `--log-level` accepts `DEBUG`, `INFO`, `WARNING`, `ERROR`, and `CRITICAL`.
- `--report-format` accepts `json` and `markdown`; JSON reports include `report_schema_version`.

Exit codes are `0` for `SUCCESS` and policy-approved `SUCCESS_WITH_REJECTIONS`, `2` for `PARTIAL_SUCCESS`, and `1` for `FAILED` or report-delivery failure.

## Failure handling

Connectivity failure stops before bootstrap. Bootstrap creates schemas and metadata idempotently, then checks required metadata and schema version before data mutation. A failed readiness check stops all data stages. A failed stage leaves the previously published current pointer unchanged; inspect the report's `failed_stage` and rerun after correcting the dependency.

## Staging cleanup and preservation

Do not delete the currently published Bronze, Silver, or Gold pointer when recovering a failed run. First inspect the report and durable audit/checkpoint records for the `run_id` and snapshot. Remove only abandoned run-specific staging objects after reconciliation confirms that no retry or unknown commit remains. Use the existing staging cleanup/reconciliation services or their operational scripts; do not issue broad schema-level `DROP`, `TRUNCATE`, or `DELETE` commands.

### Snapshot recovery and the writer lease

Only the newest Bronze snapshot can be resumed: Silver refuses an older one, because Bronze is loaded in place. In Airflow this is automatic: clear the failed `silver` or `gold` task.

Every report has `lease_owner_id`. To resume a snapshot after a Silver or Gold failure, rerun with `--recovery-snapshot-id <snapshot_id> --lease-owner-id <lease_owner_id>`. The runner first renews that lease; this only succeeds while the lease is still live (an external orchestrator still holds it: it is not released at the end). If the lease was released by the failed run or has expired (also when the crashed run's own expired row is still there), renewal fails, the recovery run takes it over with the same owner id and releases it at the end. While the crashed run's lease is still live (TTL not passed), the recovery run renews it and does not release it: wait for the TTL to pass first, or release the lease after the recovery run. Use `--report-format json` to see `lease_owner_id` in the report. If another live owner holds the lease, the run stops with `failed_stage=lock`; wait for it or for its TTL. Gold publication re-checks lease ownership inside the publish transaction (fencing), so a writer that lost the lease cannot move the Gold pointer.

### Gold views: roles, grants and lock waits

- The pipeline role must own the legacy `gold.<table>` tables created by `03_create_gold_schema.sql` (the first publish renames them to `gold.<table>__legacy`) and needs CREATE on schema `gold`. If they were created as another role, transfer ownership once (`ALTER TABLE gold.<table> OWNER TO <pipeline role>`) before the first publish; otherwise publication fails with `must be owner of table` and the old version keeps serving.
- Grants on the legacy tables stay on `gold.<table>__legacy`. Give the BI role (e.g. Power BI) `SELECT` on the new `gold.<table>` views: set `GOLD_CONSUMER_READ_ROLE=<role>` so every publish grants it, or grant it by hand after each publish (views are recreated on each publish, so manual grants are lost).
- Each publish drops and recreates the views (no CASCADE). A user-made view that depends on `gold.<table>` makes the publish fail and roll back; drop or recreate that view against the stable view after publication.
- The publish transaction sets `lock_timeout` (`GOLD_PUBLISH_LOCK_TIMEOUT_SECONDS`, default 30). If a long BI query holds the tables, the publish fails after the timeout, rolls back, and the previous version keeps serving; rerun the Gold stage later.

For Gold failures, preserve the previous `gold_current_pointer` version. For Silver failures, preserve the previous `silver_current_pointer` version (failure cleanup refuses to drop the schema it references; each Silver run builds into its own `silver_v<snapshot>_<run hash>` schema). Repair the dependency, clean only the failed run's staging state, and rerun with the same explicit recovery or source snapshot input.

## Report lookup

JSON and Markdown reports are written to the path supplied with `--report`. The JSON report is the machine-readable source and includes `run_id`, `status`, `failed_stage`, stage results, counts, report schema version, and report paths. Use the `run_id` with the Bronze audit/reconciliation records when investigating a failed stage. A report write failure returns a non-zero exit code and must be treated as a delivery failure even when data stages completed.

## Structured operational logs

The CLI writes one JSON object per log line to the console and the rotating
`logs/adventureworks.log` file. Pipeline and job events use `event`, `timestamp`,
`level`, `run_id`, `stage`, and `status`; table and batch events also include
their applicable source/target, identity, attempt, duration, and row counts.
Adapter events identify the adapter and operation. Use `run_id` to correlate
events with the JSON report and durable audit records.

Example batch event:

```json
{"timestamp":"2026-10-10T08:43:17.228Z","level":"INFO","event":"batch.completed","run_id":"run-7f2a","load_id":"load-a814","batch_id":"batch-004","stage":"silver","source_table":"bronze.sales_order_detail","target_table":"silver.sales_order_detail_clean","attempt":1,"rows_read":10000,"rows_written":9987,"rows_rejected":13,"duration_ms":842,"status":"SUCCESS_WITH_REJECTIONS"}
```

Logs intentionally omit row payloads, connection strings, credentials, and raw
exception messages. Detailed rejection/audit records remain in their existing
quarantine and audit stores.

Run unit tests with:

```text
python -m pytest -m "not integration" -q
```

Database-backed tests are marked `integration` and require configured external services.

CI separates unit and integration work. The unit lane runs `-m "not integration"` without external databases. The integration lane provisions PostgreSQL, checks PostgreSQL and SQL Server availability, and records unavailable prerequisites as a blocked/non-success result. The quality lane runs Black, Flake8, and MyPy as blocking checks and retains their logs as artifacts.
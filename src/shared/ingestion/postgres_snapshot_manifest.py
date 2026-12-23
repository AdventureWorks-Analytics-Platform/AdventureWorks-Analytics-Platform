from __future__ import annotations

from collections.abc import Mapping

from src.core.settings import Settings, get_settings
from src.shared.connectors.postgres_connector import PostgreSQLConnector


class PostgresSnapshotManifestStore:
    """Persist Bronze snapshot state and the audit identity of each target."""

    def __init__(self, settings: Settings | None = None):
        self.settings = settings or get_settings()

    def create_snapshot(
        self,
        snapshot_id: str,
        pipeline_run_id: str | None,
        mode: str,
        target_names: tuple[str, ...],
        lease_owner_id: str | None = None,
    ) -> None:
        if not target_names or len(set(target_names)) != len(target_names):
            raise ValueError("snapshot target names must be non-empty and unique")

        target_values = ", ".join("(%s, 'PENDING')" for _ in target_names)
        query = f"""
            WITH new_snapshot AS (
                INSERT INTO bronze.pipeline_snapshot_manifest
                    (snapshot_id, pipeline_run_id, lease_owner_id, mode, status)
                VALUES (%s, %s, %s, %s, 'RUNNING')
                RETURNING snapshot_id
            )
            INSERT INTO bronze.pipeline_snapshot_target
                (snapshot_id, target_name, status)
            SELECT new_snapshot.snapshot_id, targets.target_name, targets.status
            FROM new_snapshot
            CROSS JOIN (VALUES {target_values}) AS targets(target_name, status)
        """
        params = (snapshot_id, pipeline_run_id, lease_owner_id, mode, *target_names)
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.execute_query(query, params)
            cursor.close()

    def load_ready_snapshot(
        self,
        snapshot_id: str,
        lease_owner_id: str,
        target_names: tuple[str, ...],
    ) -> dict[str, dict[str, object]]:
        if not lease_owner_id:
            raise ValueError("snapshot recovery requires a writer lease owner")
        with PostgreSQLConnector(settings=self.settings) as connection:
            rows = connection.fetch_results(
                """
                SELECT m.status, m.lease_owner_id,
                       t.target_name, t.status, t.run_id, t.load_id,
                       t.rows_read, t.rows_written, t.rows_rejected, t.published,
                       EXISTS (
                           SELECT 1 FROM bronze.pipeline_snapshot_manifest AS newer
                           WHERE newer.started_at > m.started_at
                       )
                FROM bronze.pipeline_snapshot_manifest AS m
                LEFT JOIN bronze.pipeline_snapshot_target AS t
                  ON t.snapshot_id = m.snapshot_id
                WHERE m.snapshot_id = %s
                ORDER BY t.target_name
                """,
                (snapshot_id,),
            )
        if not rows:
            raise SnapshotRecoveryError(f"snapshot manifest not found: {snapshot_id}")
        if rows[0][0] != "BRONZE_READY":
            raise SnapshotRecoveryError(
                f"snapshot {snapshot_id} is not BRONZE_READY: status={rows[0][0]}"
            )
        if rows[0][1] != lease_owner_id:
            raise SnapshotRecoveryError(
                f"snapshot {snapshot_id} belongs to a different writer lease owner"
            )
        if rows[0][10]:
            # Bronze is loaded in place, so its tables may already hold newer rows.
            raise SnapshotRecoveryError(
                f"snapshot {snapshot_id} is not the newest: another Bronze load "
                "started after it, so run Bronze again"
            )

        targets = {}
        for row in rows:
            (
                _,
                _,
                target_name,
                status,
                run_id,
                load_id,
                rows_read,
                rows_written,
                rows_rejected,
                published,
                _,
            ) = row
            if target_name is None:
                continue
            targets[target_name] = {
                "target_table": target_name,
                "snapshot_id": snapshot_id,
                "status": status,
                "run_id": run_id,
                "load_id": load_id,
                "rows_read": rows_read,
                "rows_written": rows_written,
                "rows_rejected": rows_rejected,
                "published": published,
            }

        if set(targets) != set(target_names):
            raise SnapshotRecoveryError(
                f"snapshot {snapshot_id} target set does not match required targets"
            )
        for target_name, result in targets.items():
            if (
                result["status"] != "SUCCESS"
                or result["published"] is not True
                or type(result["rows_rejected"]) is not int
                or result["rows_rejected"] != 0
                or not result["run_id"]
                or not result["load_id"]
            ):
                raise SnapshotRecoveryError(
                    f"snapshot {snapshot_id} has an invalid ready target: {target_name}"
                )
        return targets

    def mark_targets_running(self, snapshot_id: str, expected_count: int) -> None:
        with PostgreSQLConnector(settings=self.settings) as connection:
            cursor = connection.execute_query(
                """
                UPDATE bronze.pipeline_snapshot_target
                SET status = 'RUNNING',
                    started_at = CURRENT_TIMESTAMP
                WHERE snapshot_id = %s AND status = 'PENDING'
                """,
                (snapshot_id,),
            )
            updated_count = cursor.rowcount
            cursor.close()
        if updated_count != expected_count:
            raise RuntimeError(
                f"snapshot {snapshot_id} expected {expected_count} pending targets, "
                f"found {updated_count}"
            )

    def record_target_results(
        self,
        snapshot_id: str,
        bronze_results: Mapping[str, object],
        target_names: tuple[str, ...],
    ) -> None:
        with PostgreSQLConnector(settings=self.settings) as connection:
            for target_name in target_names:
                result = self._find_target_result(bronze_results, target_name)
                if result is None:
                    continue
                target_status, failure_reason = self._target_outcome(result)
                cursor = connection.execute_query(
                    """
                    UPDATE bronze.pipeline_snapshot_target
                    SET status = %s,
                        run_id = %s,
                        load_id = %s,
                        rows_read = %s,
                        rows_written = %s,
                        rows_rejected = %s,
                        published = %s,
                        finished_at = CURRENT_TIMESTAMP,
                        failure_reason = %s
                    WHERE snapshot_id = %s AND target_name = %s
                    """,
                    (
                        target_status,
                        result.get("run_id"),
                        result.get("load_id"),
                        self._row_count(result.get("rows_read")),
                        self._row_count(result.get("rows_written")),
                        self._row_count(result.get("rows_rejected")),
                        result.get("published") is True,
                        failure_reason,
                        snapshot_id,
                        target_name,
                    ),
                )
                updated_count = cursor.rowcount
                cursor.close()
                if updated_count != 1:
                    raise RuntimeError(
                        f"snapshot target was not initialized: {snapshot_id}/"
                        f"{target_name}"
                    )

    def complete_snapshot(
        self,
        snapshot_id: str,
        status: str,
        expected_target_count: int,
        failure_reason: str | None = None,
    ) -> None:
        if status not in {"BRONZE_READY", "FAILED"}:
            raise ValueError(f"unsupported snapshot terminal status: {status}")

        params: tuple[object, ...]
        with PostgreSQLConnector(settings=self.settings) as connection:
            if status == "FAILED":
                query = """
                    WITH failed_targets AS (
                        UPDATE bronze.pipeline_snapshot_target
                        SET status = 'FAILED',
                            finished_at = COALESCE(finished_at, CURRENT_TIMESTAMP),
                            failure_reason = COALESCE(failure_reason, %s)
                        WHERE snapshot_id = %s
                          AND status IN ('PENDING', 'RUNNING')
                        RETURNING snapshot_id
                    )
                    UPDATE bronze.pipeline_snapshot_manifest
                    SET status = 'FAILED',
                        finished_at = CURRENT_TIMESTAMP,
                        failure_reason = %s
                    WHERE snapshot_id = %s AND status = 'RUNNING'
                      AND (SELECT COUNT(*) FROM failed_targets) >= 0
                """
                params = (
                    failure_reason,
                    snapshot_id,
                    failure_reason,
                    snapshot_id,
                )
            else:
                query = """
                    UPDATE bronze.pipeline_snapshot_manifest
                    SET status = 'BRONZE_READY',
                        finished_at = CURRENT_TIMESTAMP,
                        failure_reason = NULL
                    WHERE snapshot_id = %s AND status = 'RUNNING'
                      AND (
                          SELECT COUNT(*)
                          FROM bronze.pipeline_snapshot_target
                          WHERE snapshot_id = %s
                            AND status = 'SUCCESS'
                            AND published IS TRUE
                            AND rows_rejected = 0
                      ) = %s
                      AND (
                          SELECT COUNT(*)
                          FROM bronze.pipeline_snapshot_target
                          WHERE snapshot_id = %s
                      ) = %s
                """
                params = (
                    snapshot_id,
                    snapshot_id,
                    expected_target_count,
                    snapshot_id,
                    expected_target_count,
                )
            cursor = connection.execute_query(query, params)
            updated_count = cursor.rowcount
            cursor.close()
        if updated_count != 1:
            raise RuntimeError(
                f"snapshot {snapshot_id} could not transition from RUNNING to {status}"
            )

    @staticmethod
    def _find_target_result(
        bronze_results: Mapping[str, object], target_name: str
    ) -> Mapping[str, object] | None:
        short_target = target_name.removeprefix("bronze.")
        result = bronze_results.get(target_name) or bronze_results.get(short_target)
        if isinstance(result, Mapping):
            return result
        for candidate in bronze_results.values():
            if isinstance(candidate, Mapping) and candidate.get("target_table") in {
                target_name,
                short_target,
            }:
                return candidate
        return None

    @staticmethod
    def _target_outcome(result: Mapping[str, object]) -> tuple[str, str | None]:
        rejected_count = result.get("rows_rejected")
        reasons = []
        if result.get("status") != "SUCCESS":
            reasons.append(f"ingestion_status={result.get('status')}")
        if type(rejected_count) is not int or rejected_count < 0:
            reasons.append("rows_rejected_count_missing_or_invalid")
        elif rejected_count:
            reasons.append(f"rows_rejected={rejected_count}")
        if result.get("published") is not True:
            reasons.append("not_published")
        if not result.get("run_id") or not result.get("load_id"):
            reasons.append("missing_run_id_or_load_id")
        error_message = result.get("error_message")
        if error_message:
            reasons.append(str(error_message))
        return ("FAILED", "; ".join(reasons)) if reasons else ("SUCCESS", None)

    @staticmethod
    def _row_count(value: object) -> int | None:
        if type(value) is int and value >= 0:
            return value
        return None


class SnapshotRecoveryError(RuntimeError):
    """Raised when a persisted Bronze snapshot cannot be safely resumed."""

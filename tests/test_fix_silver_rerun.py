"""Regression tests for fix H1: a Silver rerun of an already published snapshot
must never reuse, and on failure drop, the schema the Silver pointer serves; the
pointer stores the Bronze source snapshot id, not the Silver run id.

All PostgreSQL access goes through the in-memory fake in ``_fake_silver_db``.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pandas as pd
import pytest

from _fake_silver_db import FakeSilverDatabase
from src.app.bronze_snapshot_gate import BronzeSnapshotGate
from src.app.bronze_to_silver_pipeline import BronzeToSilverPipeline
from src.features.Sales_Performance.jobs.sales_silver_job import (
    SilverTransformationJob,
)
from src.shared.ingestion.ingestion_models import TableSpec
from src.shared.ingestion.postgres_publish_service import (
    PostgresSilverPublishService,
    SilverCandidateCollisionError,
    silver_candidate_schema_name,
)
from src.shared.ingestion.staging_manager import StagingManager


SNAPSHOT = "0b4d6a8e-1f2c-4d3e-9a7b-5c6d7e8f9a0b"
REQUIRED = sorted(PostgresSilverPublishService.required_tables)


@pytest.fixture
def database(monkeypatch):
    return FakeSilverDatabase().install(monkeypatch)


def _service():
    return PostgresSilverPublishService(settings=SimpleNamespace())


# --- candidate naming -----------------------------------------------------


def test_candidate_name_differs_per_run_for_the_same_snapshot():
    first = silver_candidate_schema_name(SNAPSHOT, "run-1")
    second = silver_candidate_schema_name(SNAPSHOT, "run-2")

    assert first != second
    assert first.startswith(f"silver_v{SNAPSHOT.replace('-', '')}_")
    assert silver_candidate_schema_name(SNAPSHOT, "run-1") == first


def test_candidate_name_fits_postgres_identifier_limit_for_uuid_snapshot():
    name = silver_candidate_schema_name(SNAPSHOT, "f" * 36)

    assert len(name) <= 63


def test_candidate_name_without_run_id_keeps_legacy_format():
    assert silver_candidate_schema_name("snap-1") == "silver_vsnap1"


# --- begin_snapshot collision guard ----------------------------------------


def test_begin_snapshot_creates_run_specific_schema(database):
    schema = _service().begin_snapshot(SNAPSHOT, run_id="run-1")

    assert schema == silver_candidate_schema_name(SNAPSHOT, "run-1")
    assert schema in database.state["schemas"]


def test_rerun_of_published_snapshot_gets_a_different_candidate_schema(database):
    service = _service()
    published = service.begin_snapshot(SNAPSHOT, run_id="run-1")
    database.publish_pointer(published, SNAPSHOT)

    rerun = service.begin_snapshot(SNAPSHOT, run_id="run-2")

    assert rerun != published
    assert database.state["pointer"]["candidate_schema"] == published


def test_begin_snapshot_refuses_name_equal_to_pointer_target(database):
    legacy = silver_candidate_schema_name(SNAPSHOT)
    database.publish_pointer(legacy, SNAPSHOT)
    database.statements.clear()

    with pytest.raises(SilverCandidateCollisionError):
        _service().begin_snapshot(SNAPSHOT)

    assert not any(s.startswith("CREATE SCHEMA") for s in database.statements)
    assert database.rollbacks == 1


# --- cleanup guard ----------------------------------------------------------


def test_cleanup_refuses_to_drop_pointer_target(database, caplog):
    database.publish_pointer("silver_vlive", SNAPSHOT)

    with caplog.at_level(logging.WARNING):
        dropped = _service().cleanup_snapshot("silver_vlive")

    assert dropped is False
    assert "silver_vlive" in database.state["schemas"]
    assert not any(s.startswith("DROP SCHEMA") for s in database.statements)
    assert any("FOR SHARE" in s for s in database.statements)
    assert "Refusing to drop Silver schema silver_vlive" in caplog.text


def test_cleanup_drops_failed_candidate_that_is_not_published(database):
    database.publish_pointer("silver_vlive", SNAPSHOT)
    database.state["schemas"]["silver_vfailed"] = {"customer_clean"}

    assert _service().cleanup_snapshot("silver_vfailed") is True

    assert "silver_vfailed" not in database.state["schemas"]
    assert "silver_vlive" in database.state["schemas"]


def test_cleanup_is_idempotent_when_nothing_was_ever_published(database):
    service = _service()

    assert service.cleanup_snapshot("silver_vgone") is True
    assert service.cleanup_snapshot("silver_vgone") is True


# --- job level: two runs of the same snapshot ------------------------------


class _RecordingSilverPublishService(PostgresSilverPublishService):
    """Real begin/finalize/cleanup SQL; publish() only records the table in the
    candidate schema (table-level publish SQL is out of scope for H1)."""

    def __init__(self, database, fail_table=None):
        super().__init__(settings=SimpleNamespace())
        self.database = database
        self.fail_table = fail_table
        self.cleaned = []
        self.finalized = []

    def publish(self, target_table, staging_table, validation_report=None, **kw):
        if target_table == self.fail_table:
            raise TimeoutError("publish timeout")
        schema = kw["candidate_schema"]
        self.database.state["schemas"].setdefault(schema, set()).add(target_table)
        return f"{schema}.{target_table}"

    def finalize_snapshot(self, candidate_schema, source_snapshot_id):
        self.finalized.append((candidate_schema, source_snapshot_id))
        return super().finalize_snapshot(candidate_schema, source_snapshot_id)

    def cleanup_snapshot(self, candidate_schema):
        dropped = super().cleanup_snapshot(candidate_schema)
        self.cleaned.append((candidate_schema, dropped))
        return dropped


def _silver_job(publish_service, monkeypatch):
    specs = tuple(
        TableSpec(
            "bronze",
            f"fixture_{table}",
            "silver",
            table,
            "sample_id",
            ("sample_id", "value"),
            "sample_id",
        )
        for table in REQUIRED
    )
    job = SilverTransformationJob(
        table_specs=specs,
        settings=SimpleNamespace(batch_size=100),
        reader=lambda _source_table, _settings: pd.DataFrame(),
        transformer=lambda _source_table, frame, _person_frame: frame.copy(),
        staging_manager=StagingManager(),
        publish_service=publish_service,
    )
    monkeypatch.setattr(
        job,
        "read_chunks",
        lambda *_args, **_kwargs: iter(
            [pd.DataFrame({"sample_id": [1, 2], "value": [10, 20]})]
        ),
    )
    return job


def test_pointer_stores_bronze_snapshot_id_not_silver_run_id(database, monkeypatch):
    service = _RecordingSilverPublishService(database)
    job = _silver_job(service, monkeypatch)

    results = job.run(run_id="run-1", load_id="load-1", source_snapshot_id=SNAPSHOT)

    pointer = database.state["pointer"]
    assert pointer["source_snapshot_id"] == SNAPSHOT
    assert pointer["candidate_schema"] == silver_candidate_schema_name(
        SNAPSHOT, "run-1"
    )
    for result in results.values():
        assert result["status"] == "SUCCESS"
        assert result["source_snapshot_id"] == SNAPSHOT
        assert result["run_id"] == "run-1"


def test_failed_rerun_of_same_snapshot_keeps_published_schema(database, monkeypatch):
    first = _RecordingSilverPublishService(database)
    _silver_job(first, monkeypatch).run(
        run_id="run-1", load_id="load-1", source_snapshot_id=SNAPSHOT
    )
    published = database.state["pointer"]["candidate_schema"]

    second = _RecordingSilverPublishService(database, fail_table="customer_clean")
    results = _silver_job(second, monkeypatch).run(
        run_id="run-2", load_id="load-2", source_snapshot_id=SNAPSHOT
    )

    assert results["customer_clean"]["status"] == "FAILED"
    rerun_schema = silver_candidate_schema_name(SNAPSHOT, "run-2")
    assert second.cleaned == [(rerun_schema, True)]
    assert second.finalized == []
    assert database.state["pointer"]["candidate_schema"] == published
    assert database.state["schemas"][published] == set(REQUIRED)
    assert rerun_schema not in database.state["schemas"]


def test_legacy_caller_without_source_snapshot_keeps_run_id_as_snapshot(
    database, monkeypatch
):
    service = _RecordingSilverPublishService(database)
    results = _silver_job(service, monkeypatch).run(run_id="snap-9", load_id="snap-9")

    assert database.state["pointer"]["source_snapshot_id"] == "snap-9"
    assert all(r["source_snapshot_id"] == "snap-9" for r in results.values())


def test_job_passes_run_id_only_to_publish_services_that_accept_it():
    calls = []

    class LegacyService:
        def begin_snapshot(self, source_snapshot_id):
            calls.append(("legacy", source_snapshot_id))
            return "silver_vlegacy"

    class NewService:
        def begin_snapshot(self, source_snapshot_id, run_id=None):
            calls.append(("new", source_snapshot_id, run_id))
            return "silver_vnew"

    job = SilverTransformationJob.__new__(SilverTransformationJob)
    job.publish_service = LegacyService()
    assert job._begin_snapshot("snap", "run") == "silver_vlegacy"
    job.publish_service = NewService()
    assert job._begin_snapshot("snap", "run") == "silver_vnew"
    assert calls == [("legacy", "snap"), ("new", "snap", "run")]


# --- pipeline level: fresh run identity per attempt ------------------------


class _SnapshotAwareSilver:
    def __init__(self, override=None):
        self.calls = []
        self.override = override or {}

    def run(self, run_id=None, load_id=None, lease_guard=None, source_snapshot_id=None):
        self.calls.append((run_id, load_id, source_snapshot_id))
        result = {
            "run_id": run_id,
            "load_id": load_id,
            "source_snapshot_id": source_snapshot_id,
            "status": "SUCCESS",
        }
        result.update(self.override)
        return {"customer_clean": result}


def _pipeline(silver):
    return BronzeToSilverPipeline(
        bronze_jobs=(),
        silver_job=silver,
        snapshot_gate=BronzeSnapshotGate(),
        snapshot_manifest=_RecoveryManifest(),
    )


class _RecoveryManifest:
    def load_ready_snapshot(self, snapshot_id, lease_owner_id, target_names):
        return {
            target: {
                "run_id": f"run-{target}",
                "load_id": f"load-{target}",
                "status": "SUCCESS",
                "published": True,
                "rows_read": 1,
                "rows_written": 1,
                "rows_rejected": 0,
            }
            for target in target_names
        }


def test_pipeline_gives_each_silver_attempt_a_fresh_run_identity():
    silver = _SnapshotAwareSilver()
    pipeline = _pipeline(silver)

    first = pipeline.run(recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-1")
    second = pipeline.run(recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-1")

    assert first["status"] == "SUCCESS", first
    assert second["status"] == "SUCCESS", second
    (run_1, load_1, snap_1), (run_2, load_2, snap_2) = silver.calls
    assert snap_1 == snap_2 == SNAPSHOT
    assert len({run_1, run_2, load_1, load_2, SNAPSHOT}) == 5


def test_pipeline_rejects_silver_result_with_wrong_source_snapshot():
    silver = _SnapshotAwareSilver(override={"source_snapshot_id": "other-snapshot"})

    result = _pipeline(silver).run(
        recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-1"
    )

    assert result["status"] == "FAILED"
    assert result["silver_identity"]["status"] == "FAILED"
    assert any(
        "source_snapshot_id mismatch" in failure
        for failure in result["silver_identity"]["failures"]
    )


def test_pipeline_rejects_silver_result_with_foreign_run_id():
    silver = _SnapshotAwareSilver(override={"run_id": "someone-else"})

    result = _pipeline(silver).run(
        recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-1"
    )

    assert result["status"] == "FAILED"
    assert any(
        "run_id mismatch" in failure
        for failure in result["silver_identity"]["failures"]
    )


def test_pipeline_keeps_snapshot_as_run_id_for_legacy_silver_jobs():
    calls = []

    class LegacySilver:
        def run(self, run_id=None, load_id=None):
            calls.append((run_id, load_id))
            return {
                "customer_clean": {
                    "run_id": run_id,
                    "load_id": load_id,
                    "status": "SUCCESS",
                }
            }

    result = _pipeline(LegacySilver()).run(
        recovery_snapshot_id=SNAPSHOT, lease_owner_id="owner-1"
    )

    assert result["status"] == "SUCCESS"
    assert calls == [(SNAPSHOT, SNAPSHOT)]


def test_candidate_name_over_postgres_limit_fails_instead_of_truncating():
    long_snapshot = "s" * 60

    with pytest.raises(ValueError, match="at most 63"):
        silver_candidate_schema_name(long_snapshot, "run-1")

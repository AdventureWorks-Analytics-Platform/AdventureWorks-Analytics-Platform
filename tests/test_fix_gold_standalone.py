"""Regression tests for fix B2/S8: ``--stage gold --source-snapshot-id`` runs
the real ``SalesGoldJob`` through ``PipelineRunner``; it loads published Silver
metadata itself and any gate/loader failure is an audited FAILED Gold run, never
a crash. Readers, builders, publisher and audit are in-memory fakes.
"""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from _fake_silver_db import FakeSilverDatabase
from src.app.pipeline_runner import PipelineRunner
from src.features.Sales_Performance.jobs.sales_gold_job import (
    FactBatch,
    GOLD_TABLE_SPECS,
    SILVER_TARGETS,
    SalesGoldJob,
)
from src.shared.ingestion.postgres_publish_service import (
    PostgresSilverPublishService,
)


SNAPSHOT = "snap-2026-12-20"


class _Health:
    def check_all(self):
        return {"status": "ok"}


class _Bootstrap:
    def run(self):
        return {"status": "ok"}


class _BronzeSilverStage:
    def __init__(self, silver):
        self.silver = silver
        self.called = False

    def run(self, mode="full", pipeline_run_id=None, lease_guard=None):
        self.called = True
        return {
            "status": "SUCCESS",
            "snapshot_id": SNAPSHOT,
            "bronze": {},
            "silver": self.silver,
        }


class _Audit:
    def __init__(self):
        self.records = []

    def record(self, result):
        self.records.append(result)


class _Publisher:
    def __init__(self):
        self.publish_calls = []

    def prepare_streaming(self, frames, identity, specs):
        assert "fact_sales" not in frames
        return {
            "candidate_schema": "gold_v001",
            "source_snapshot_id": identity.source_snapshot_id,
        }

    def write_fact_batch(self, candidate, batch, identity):
        return None

    def validate_candidate(self, candidate, identity, specs):
        return {"validation_passed": True}

    def finalize_streaming(self, candidate, specs):
        return {"constraints_verified": True}

    def publish(self, candidate, **kwargs):
        self.publish_calls.append(kwargs)
        return {
            "gold_version": "v001",
            "candidate_schema": candidate["candidate_schema"],
            "previous_version": None,
            "kpi_passed": True,
        }


class _Constraints:
    def verify(self, candidate, specs):
        return {"constraints_verified": True}


def _published_silver(snapshot=SNAPSHOT):
    return {
        "snapshot_id": snapshot,
        "silver": {
            target: {
                "status": "SUCCESS",
                "published": True,
                "source_snapshot_id": snapshot,
            }
            for target in SILVER_TARGETS
        },
    }


def _gold_job(loader=None, audit=None, publisher=None):
    reads = []

    def reader(table, *, source_snapshot_id):
        reads.append((table, source_snapshot_id))
        return pd.DataFrame({"source": [table]})

    def builder_for(target):
        spec = next(item for item in GOLD_TABLE_SPECS if item.target_table == target)
        values = {
            "integer": 1,
            "number": 1.0,
            "boolean": True,
            "string": "value",
            "date": date(2020, 1, 1),
        }

        def builder(frame, *extra):
            return pd.DataFrame(
                {
                    column: [values.get(spec.expected_types.get(column), 1)]
                    for column in spec.required_columns
                }
            )

        return builder

    fact_frame = pd.DataFrame(
        {
            "sales_order_detail_id": [1],
            "sales_order_id": [1],
            "order_date_id": [20200101],
            "customer_id": [1],
            "product_id": [1],
            "territory_id": [1],
            "salesperson_id": [1],
            "order_qty": [1],
            "unit_price": [1.0],
            "discount_amount": [0.0],
            "line_total": [1.0],
            "net_sales": [1.0],
        }
    )

    def fact_batch_reader(*, source_snapshot_id, batch_size):
        reads.append(("fact", source_snapshot_id))
        yield FactBatch(
            dataframe=fact_frame,
            batch_number=1,
            lower_bound=0,
            upper_bound=1,
            batch_id=f"batch-{source_snapshot_id}",
            content_hash="hash",
        )

    job = SalesGoldJob(
        settings=SimpleNamespace(batch_size=100),
        reader=reader,
        builders={
            spec.target_table: builder_for(spec.target_table)
            for spec in GOLD_TABLE_SPECS
        },
        constraint_manager=_Constraints(),
        publisher=publisher or _Publisher(),
        audit=audit,
        fact_batch_reader=fact_batch_reader,
        silver_snapshot_loader=loader,
    )
    return job, reads


def _runner(gold_job, stage=None):
    return PipelineRunner(
        health_service=_Health(),
        bootstrap_job=_Bootstrap(),
        bronze_to_silver_pipeline=stage
        or _BronzeSilverStage(_published_silver()["silver"]),
        gold_pipeline=gold_job,
    )


class _Loader:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error
        self.calls = []

    def __call__(self, snapshot_id):
        self.calls.append(snapshot_id)
        if self.error is not None:
            raise self.error
        return self.result


# --- standalone Gold happy path --------------------------------------------


def test_standalone_gold_loads_published_silver_and_publishes():
    loader = _Loader(result=_published_silver())
    audit = _Audit()
    publisher = _Publisher()
    job, reads = _gold_job(loader=loader, audit=audit, publisher=publisher)
    stage = _BronzeSilverStage(_published_silver()["silver"])

    result = _runner(job, stage).run(stage="gold", source_snapshot_id=SNAPSHOT)

    assert result["status"] == "SUCCESS", result["error"]
    assert result["failed_stage"] is None
    assert stage.called is False
    assert loader.calls == [SNAPSHOT]
    assert result["gold"]["source_snapshot_id"] == SNAPSHOT
    assert result["gold"]["published"] is True
    assert all(snapshot == SNAPSHOT for _, snapshot in reads)
    assert len(audit.records) == 1
    # B3 fencing token flows runner -> job -> publisher.
    assert publisher.publish_calls[0]["lease_owner_id"] == result["lease_owner_id"]


def test_standalone_gold_with_real_silver_loader_and_fake_database(monkeypatch):
    database = FakeSilverDatabase().install(monkeypatch)
    database.publish_pointer("silver_vsnap_abcd1234", SNAPSHOT)
    service = PostgresSilverPublishService(settings=SimpleNamespace())
    job, _ = _gold_job(loader=service.load_published_snapshot, audit=_Audit())

    result = _runner(job).run(stage="gold", source_snapshot_id=SNAPSHOT)

    assert result["status"] == "SUCCESS", result["error"]
    assert result["gold"]["source_snapshot_id"] == SNAPSHOT


# --- standalone Gold failures are audited FAILED results -------------------


@pytest.mark.parametrize(
    "arrange, error_type",
    [
        (
            lambda db: db.publish_pointer("silver_vother", "other-snapshot"),
            "SilverSnapshotUnavailable",
        ),
        (lambda db: None, "SilverSnapshotUnavailable"),
        (
            lambda db: db.publish_pointer(
                "silver_vpartial", SNAPSHOT, tables={"customer_clean"}
            ),
            "SilverSnapshotUnavailable",
        ),
    ],
    ids=["pointer-serves-other-snapshot", "never-published", "incomplete-schema"],
)
def test_standalone_gold_unavailable_silver_returns_audited_failure(
    monkeypatch, arrange, error_type
):
    database = FakeSilverDatabase().install(monkeypatch)
    arrange(database)
    service = PostgresSilverPublishService(settings=SimpleNamespace())
    audit = _Audit()
    publisher = _Publisher()
    job, reads = _gold_job(
        loader=service.load_published_snapshot, audit=audit, publisher=publisher
    )

    result = _runner(job).run(stage="gold", source_snapshot_id=SNAPSHOT)

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "gold"
    assert result["gold"]["status"] == "FAILED"
    assert result["gold"]["error_type"] == error_type
    assert result["gold"]["source_snapshot_id"] == SNAPSHOT
    assert len(audit.records) == 1
    assert audit.records[0].status.value == "FAILED"
    assert publisher.publish_calls == []
    assert reads == []


def test_standalone_gold_loader_with_incomplete_metadata_fails_gate():
    broken = _published_silver()
    del broken["silver"]["product_clean"]
    audit = _Audit()
    job, _ = _gold_job(loader=_Loader(result=broken), audit=audit)

    result = _runner(job).run(stage="gold", source_snapshot_id=SNAPSHOT)

    assert result["status"] == "FAILED"
    assert result["gold"]["error_type"] == "SilverSnapshotError"
    assert "missing targets" in result["gold"]["error_message"]
    assert len(audit.records) == 1


def test_standalone_gold_without_loader_fails_cleanly():
    audit = _Audit()
    job, _ = _gold_job(loader=None, audit=audit)

    result = _runner(job).run(stage="gold", source_snapshot_id=SNAPSHOT)

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "gold"
    assert result["gold"]["error_type"] == "SilverSnapshotError"
    assert "loader" in result["gold"]["error_message"]
    assert len(audit.records) == 1


def test_standalone_gold_without_snapshot_id_is_a_configuration_failure():
    loader = _Loader(result=_published_silver())
    job, _ = _gold_job(loader=loader)

    result = _runner(job).run(stage="gold")

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "configuration"
    assert loader.calls == []


# --- full run: in-run Silver result, gate failure audited ------------------


def test_full_run_uses_in_run_silver_result_and_not_the_loader():
    loader = _Loader(result=_published_silver("must-not-be-used"))
    job, _ = _gold_job(loader=loader, audit=_Audit())

    result = _runner(job).run(stage="full")

    assert result["status"] == "SUCCESS", result["error"]
    assert loader.calls == []
    assert result["gold"]["source_snapshot_id"] == SNAPSHOT


@pytest.mark.parametrize(
    "silver",
    [
        {},
        {t: {"status": "FAILED", "published": False} for t in SILVER_TARGETS},
        {
            t: {"status": "SUCCESS", "published": True, "source_snapshot_id": "x"}
            for t in SILVER_TARGETS
        },
    ],
    ids=["empty", "not-published", "foreign-snapshot"],
)
def test_full_run_gate_failure_is_audited_failed_gold(silver):
    audit = _Audit()
    publisher = _Publisher()
    job, reads = _gold_job(loader=None, audit=audit, publisher=publisher)

    result = _runner(job, _BronzeSilverStage(silver)).run(stage="full")

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "gold"
    assert result["gold"]["error_type"] == "SilverSnapshotError"
    assert len(audit.records) == 1
    assert publisher.publish_calls == []
    assert reads == []


def test_default_gold_job_wires_published_silver_loader():
    from scripts.warehouse.postgres.gold import sales_gold_load

    job = sales_gold_load._build_default_gold_job(SimpleNamespace(batch_size=100))

    loader = job.silver_snapshot_loader
    assert loader is not None
    assert getattr(loader, "__name__", "") == "load_published_snapshot"
    assert isinstance(loader.__self__, PostgresSilverPublishService)


def test_publisher_without_fencing_support_does_not_publish_when_owner_given():
    class _LegacyPublisher(_Publisher):
        def publish(self, candidate, identity):
            self.publish_calls.append({"legacy": True})
            return {"gold_version": "v001", "candidate_schema": "gold_v001"}

    publisher = _LegacyPublisher()
    job, _ = _gold_job(loader=_Loader(result=_published_silver()), publisher=publisher)

    result = _runner(job).run(stage="gold", source_snapshot_id=SNAPSHOT)

    assert publisher.publish_calls == []
    assert result["status"] == "FAILED"

from datetime import date

import pandas as pd
import pytest

from scripts.warehouse.postgres.gold import sales_gold_load

from src.features.Sales_Performance.jobs.sales_gold_job import (
    FactBatch,
    GOLD_TABLE_SPECS,
    SalesGoldJob,
    SilverSnapshotError,
    SilverSnapshotGate,
)
from src.shared.ingestion.checkpoint_manager import CheckpointManager


def _silver_result(snapshot_id="silver-1"):
    return {
        "snapshot_id": snapshot_id,
        "silver": {
            spec.source_table: {
                "status": "SUCCESS",
                "published": True,
                "run_id": snapshot_id,
                "load_id": snapshot_id,
            }
            for spec in GOLD_TABLE_SPECS
        },
    }


class _Publisher:
    def __init__(self, report=None, on_write=None):
        self.report = report or {"validation_passed": True}
        self.on_write = on_write
        self.fact_keys = []
        self.published = False

    def prepare_streaming(self, frames, identity, specs):
        assert "fact_sales" not in frames
        return {"candidate_schema": "gold_v001", "frames": frames}

    def write_fact_batch(self, candidate, batch, identity):
        self.fact_keys.extend(batch.dataframe["sales_order_detail_id"])
        if self.on_write:
            self.on_write(batch)

    def validate_candidate(self, candidate, identity, specs):
        return self.report

    def finalize_streaming(self, candidate, specs):
        return {"constraints_verified": True}

    def publish(self, candidate, **kwargs):
        self.published = True
        return {
            "gold_version": "v001",
            "candidate_schema": candidate["candidate_schema"],
            "previous_version": None,
            "kpi_passed": True,
        }


class _Constraints:
    def verify(self, candidate, specs):
        return {"constraints_verified": True}


def _job(
    publisher=None,
    checkpoint_manager=None,
):
    calls = []
    publisher = publisher or _Publisher()

    def reader(table, *, source_snapshot_id):
        calls.append(("read", table, source_snapshot_id))
        return pd.DataFrame({"source": [table]})

    def builder_for(target):
        def builder(frame, *extra):
            calls.append(("build", len(extra)))
            spec = next(
                item for item in GOLD_TABLE_SPECS if item.target_table == target
            )
            values = {
                "integer": 1,
                "number": 1.0,
                "boolean": True,
                "string": "value",
                "date": date(2020, 1, 1),
            }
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
        calls.append(("fact_batch", source_snapshot_id, batch_size))
        yield FactBatch(
            dataframe=fact_frame,
            batch_number=1,
            lower_bound=0,
            upper_bound=1,
            batch_id=f"batch-{source_snapshot_id}",
            content_hash="content-hash",
        )

    builders = {
        spec.target_table: builder_for(spec.target_table) for spec in GOLD_TABLE_SPECS
    }
    return (
        SalesGoldJob(
            reader=reader,
            builders=builders,
            constraint_manager=_Constraints(),
            publisher=publisher,
            fact_batch_reader=fact_batch_reader,
            checkpoint_manager=checkpoint_manager,
        ),
        calls,
        publisher,
    )


def test_silver_gate_requires_all_published_targets_with_one_snapshot():
    gate = SilverSnapshotGate()

    result = gate.validate(_silver_result("snapshot-7"))

    assert result == {
        "status": "SUCCESS",
        "source_snapshot_id": "snapshot-7",
        "target_count": 6,
    }

    incomplete = _silver_result()
    del incomplete["silver"]["product_clean"]
    with pytest.raises(SilverSnapshotError, match="missing targets"):
        gate.validate(incomplete)


def test_gold_job_builds_six_tables_and_propagates_snapshot_identity():
    job, calls, publisher = _job()

    result = job.run(
        pipeline_snapshot_id="pipeline-9",
        silver_result=_silver_result("silver-9"),
    )

    assert result["status"] == "SUCCESS"
    assert result["pipeline_snapshot_id"] == "pipeline-9"
    assert result["source_snapshot_id"] == "silver-9"
    assert set(result["tables"]) == {spec.target_table for spec in GOLD_TABLE_SPECS}
    assert publisher.published is True
    assert [call[0] for call in calls] == [
        "read",
        "build",
        "read",
        "build",
        "read",
        "build",
        "read",
        "build",
        "read",
        "build",
        "fact_batch",
    ]


def test_gold_validation_failure_does_not_publish():
    publisher = _Publisher(
        {"validation_passed": False, "error_message": "duplicate fact key"}
    )
    job, _, _ = _job(publisher=publisher)

    result = job.run(
        pipeline_snapshot_id="pipeline-9",
        silver_result=_silver_result("silver-9"),
    )

    assert result["status"] == "FAILED"
    assert result["error_message"] == "duplicate fact key"
    assert publisher.published is False


def test_legacy_gold_run_only_delegates_to_injected_job():
    class Delegate:
        def __init__(self):
            self.arguments = None

        def run(self, **kwargs):
            self.arguments = kwargs
            return {"status": "SUCCESS", "delegated": True}

    delegate = Delegate()
    silver = _silver_result("silver-delegate")

    result = sales_gold_load.run(
        pipeline_snapshot_id="pipeline-delegate",
        silver_result=silver,
        job=delegate,
    )

    assert result == {"status": "SUCCESS", "delegated": True}
    assert delegate.arguments == {
        "pipeline_snapshot_id": "pipeline-delegate",
        "silver_result": silver,
    }


def test_legacy_gold_run_rejects_ungated_invocation():
    with pytest.raises(ValueError, match="requires the gated"):
        sales_gold_load.run()


def test_fact_commit_precedes_checkpoint_advance():
    events = []
    checkpoint_manager = CheckpointManager()

    def on_write(batch):
        events.append(("commit", batch.batch_id))

    original_mark = checkpoint_manager.mark_committed
    original_advance = checkpoint_manager.advance

    def mark_committed(batch_id):
        events.append(("mark_committed", batch_id))
        return original_mark(batch_id)

    def advance(batch_id, upper_bound):
        events.append(("advance", batch_id, upper_bound))
        return original_advance(batch_id, upper_bound)

    checkpoint_manager.mark_committed = mark_committed
    checkpoint_manager.advance = advance
    job, _, _ = _job(
        publisher=_Publisher(on_write=on_write),
        checkpoint_manager=checkpoint_manager,
    )

    result = job.run(
        pipeline_snapshot_id="pipeline-9",
        silver_result=_silver_result("silver-9"),
    )

    assert result["status"] == "SUCCESS"
    assert [event[0] for event in events] == ["commit", "mark_committed", "advance"]


def test_gold_job_writes_each_batch_without_materializing_fact_frame():
    job, _, publisher = _job()
    batch = next(job.fact_batch_reader(source_snapshot_id="s", batch_size=1))
    second = batch.dataframe.assign(sales_order_detail_id=2)
    job.fact_batch_reader = lambda **_: iter(
        [batch, FactBatch(second, 2, 1, 2, "batch-2", "hash-2")]
    )

    result = job.run(
        pipeline_snapshot_id="pipeline-stream",
        silver_result=_silver_result("silver-stream"),
    )

    assert result["status"] == "SUCCESS"
    assert result["tables"]["fact_sales"]["rows_written"] == 2
    assert publisher.fact_keys == [1, 2]

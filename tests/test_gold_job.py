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
    def __init__(self):
        self.prepared = None
        self.published = False

    def prepare(self, frames, identity, specs):
        self.prepared = (frames, identity, specs)
        return {"candidate_schema": "gold_v001", "staging_identity": "candidate-1"}

    def publish(self, candidate, identity):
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
    validator=None,
    calls=None,
    fact_batch_writer=None,
    checkpoint_manager=None,
):
    calls = calls if calls is not None else []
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

    def validate(frames, specs, identity):
        calls.append(("validate", identity.source_snapshot_id))
        return (
            validator(frames, specs, identity)
            if validator
            else {"validation_passed": True}
        )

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
            validator=validate,
            constraint_manager=_Constraints(),
            publisher=publisher,
            fact_batch_reader=fact_batch_reader,
            fact_batch_writer=fact_batch_writer,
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
        "validate",
    ]


def test_gold_validation_failure_does_not_publish():
    publisher = _Publisher()
    job, _, _ = _job(
        publisher=publisher,
        validator=lambda *_: {
            "validation_passed": False,
            "error_message": "duplicate fact key",
        },
    )

    result = job.run(
        pipeline_snapshot_id="pipeline-9",
        silver_result=_silver_result("silver-9"),
    )

    assert result["status"] == "FAILED"
    assert result["error_message"] == "duplicate fact key"
    assert publisher.prepared is None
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

    def writer(batch, identity):
        events.append(("commit", batch.batch_id, identity.gold_load_id))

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
        fact_batch_writer=writer,
        checkpoint_manager=checkpoint_manager,
    )

    result = job.run(
        pipeline_snapshot_id="pipeline-9",
        silver_result=_silver_result("silver-9"),
    )

    assert result["status"] == "SUCCESS"
    assert [event[0] for event in events] == ["commit", "mark_committed", "advance"]


def test_streaming_gold_job_writes_each_batch_without_materializing_fact_frame():
    class StreamingPublisher(_Publisher):
        def __init__(self):
            super().__init__()
            self.fact_keys = []
            self.validated = False
            self.finalized = False

        def prepare_streaming(self, frames, identity, specs):
            assert "fact_sales" not in frames
            self.streaming_candidate = {
                "candidate_schema": "gold_v_stream",
                "frames": frames,
            }
            return self.streaming_candidate

        def write_fact_batch(self, candidate, batch, identity):
            self.fact_keys.extend(batch.dataframe["sales_order_detail_id"].tolist())

        def validate_candidate(self, candidate, identity, specs):
            self.validated = True
            return {
                "validation_passed": True,
                "kpi_passed": True,
                "kpi_report": {"kpi_passed": True, "actual": {}},
            }

        def finalize_streaming(self, candidate, specs):
            self.finalized = True
            return {"constraints_verified": True}

    publisher = StreamingPublisher()
    job, _, _ = _job(publisher=publisher)
    template = pd.DataFrame(
        {
            "sales_order_detail_id": [1],
            "sales_order_id": [1],
            "order_date_id": [20200101],
            "customer_id": [1],
            "product_id": [1],
            "territory_id": [1],
            "salesperson_id": [None],
            "order_qty": [1],
            "unit_price": [1.0],
            "discount_amount": [0.0],
            "line_total": [1.0],
            "net_sales": [1.0],
        }
    )
    job.fact_batch_reader = lambda **_: iter(
        [
            FactBatch(template, 1, 0, 1, "batch-1", "hash-1"),
            FactBatch(
                template.assign(sales_order_detail_id=2),
                2,
                1,
                2,
                "batch-2",
                "hash-2",
            ),
        ]
    )

    result = job.run(
        pipeline_snapshot_id="pipeline-stream",
        silver_result=_silver_result("silver-stream"),
    )

    assert result["status"] == "SUCCESS"
    assert result["tables"]["fact_sales"]["rows_written"] == 2
    assert publisher.fact_keys == [1, 2]
    assert publisher.validated is True
    assert publisher.finalized is True
    assert "fact_sales" not in publisher.streaming_candidate["frames"]

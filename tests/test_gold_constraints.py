from src.features.Sales_Performance.jobs.sales_gold_job import (
    GOLD_TABLE_SPECS,
    GoldConstraintError,
    GoldConstraintManager,
    GoldExecutionIdentity,
)
from tests.test_gold_validation import _frames


def test_constraint_manager_adds_metadata_and_builds_pk_fk_ddl():
    manager = GoldConstraintManager()
    identity = GoldExecutionIdentity.create("pipeline-1", "silver-1")

    candidate = manager.create_candidate_schema(
        _frames(), identity, GOLD_TABLE_SPECS, gold_version="v009"
    )
    report = candidate["constraint_report"]

    assert candidate["candidate_schema"] == "gold_v009"
    assert candidate["source_snapshot_id"] == "silver-1"
    assert report["constraints_verified"] is True
    assert set(report["metadata_columns"]) == {
        "created_at",
        "gold_version",
        "source_snapshot_id",
    }
    assert "gold_version" in candidate["frames"]["dim_product"].columns
    assert any(
        "CREATE TABLE IF NOT EXISTS" in statement
        for statement in candidate["tables"]["fact_sales"]["ddl"]
    )
    assert any(
        '"source_snapshot_id" VARCHAR(128) NOT NULL' in statement
        for statement in candidate["tables"]["fact_sales"]["ddl"]
    )
    assert any(
        "pk_fact_sales" in statement
        for statement in candidate["tables"]["fact_sales"]["ddl"]
    )
    assert any(
        "fk_fact_sales_customer_id" in statement
        for statement in candidate["tables"]["fact_sales"]["ddl"]
    )


def test_constraint_manager_rejects_missing_foreign_key_contract():
    manager = GoldConstraintManager()
    identity = GoldExecutionIdentity.create("pipeline-1", "silver-1")
    candidate = manager.create_candidate_schema(_frames(), identity, GOLD_TABLE_SPECS)
    candidate["tables"]["fact_sales"]["foreign_keys"] = {}

    report = manager.verify(candidate, GOLD_TABLE_SPECS)

    assert report["constraints_verified"] is False
    assert any(
        "foreign-key declaration mismatch" in issue for issue in report["issues"]
    )


def test_constraint_manager_fails_when_candidate_table_is_missing():
    manager = GoldConstraintManager()
    identity = GoldExecutionIdentity.create("pipeline-1", "silver-1")
    frames = _frames()
    del frames["dim_product"]

    try:
        manager.create_candidate_schema(frames, identity, GOLD_TABLE_SPECS)
    except GoldConstraintError as exc:
        assert "candidate is missing table: dim_product" in str(exc)
    else:
        raise AssertionError("missing candidate table should fail closed")

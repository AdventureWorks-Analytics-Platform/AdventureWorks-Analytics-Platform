import json
from datetime import datetime, timezone
from decimal import Decimal

import numpy as np
import pytest

from src.app.cli import main
from src.app.reporter import PipelineReporter


class _Runner:
    def run(self, **kwargs):
        assert kwargs["mode"] == "full"
        assert kwargs["stage"] == "bronze"
        return {
            "run_id": "run-1",
            "status": "SUCCESS",
            "mode": kwargs["mode"],
            "requested_stages": ["bronze"],
            "failed_stage": None,
            "duration_ms": 1,
        }


class _App:
    pipeline_runner = _Runner()


def test_cli_writes_json_report_and_returns_success(tmp_path):
    report = tmp_path / "report.json"

    code = main(
        ["--mode", "full", "--stage", "bronze", "--report", str(report)],
        app_factory=_App,
    )

    assert code == 0
    payload = json.loads(report.read_text(encoding="utf-8"))
    assert payload["run_id"] == "run-1"
    assert payload["report_paths"] == [str(report)]
    assert payload["report_schema_version"] == "1"
    assert payload["report_format"] == "json"


@pytest.mark.parametrize(
    ("status", "expected_code"),
    [
        ("SUCCESS", 0),
        ("SUCCESS_WITH_REJECTIONS", 0),
        ("PARTIAL_SUCCESS", 2),
        ("FAILED", 1),
    ],
)
def test_cli_maps_terminal_statuses_to_exit_codes(status, expected_code):
    class StatusRunner:
        def run(self, **kwargs):
            return {"status": status}

    class StatusApp:
        pipeline_runner = StatusRunner()

    assert main([], app_factory=StatusApp) == expected_code


def test_cli_writes_markdown_from_structured_result(tmp_path):
    report = tmp_path / "report.md"

    class MarkdownRunner:
        def run(self, **kwargs):
            return {
                "run_id": "run-md",
                "status": "SUCCESS_WITH_REJECTIONS",
                "mode": "full",
                "requested_stages": ["bronze", "silver"],
                "failed_stage": None,
                "duration_ms": 4,
                "counts": {
                    "bronze": {"rows_read": 10, "rows_written": 9, "rows_rejected": 1}
                },
                "gold": {"status": "NOT_REQUESTED"},
            }

    class MarkdownApp:
        pipeline_runner = MarkdownRunner()

    assert (
        main(
            ["--report", str(report), "--report-format", "markdown"],
            app_factory=MarkdownApp,
        )
        == 0
    )
    content = report.read_text(encoding="utf-8")
    assert "SUCCESS_WITH_REJECTIONS" in content
    assert "| bronze | 10 | 9 | 1 |" in content


def test_report_delivery_failure_is_non_success(tmp_path):
    class FailingReporter:
        def write(self, result, output, fmt):
            raise OSError("cannot write report")

    assert (
        main(
            [
                "--mode",
                "full",
                "--stage",
                "bronze",
                "--report",
                str(tmp_path / "report.json"),
            ],
            app_factory=_App,
            reporter_factory=FailingReporter,
        )
        == 1
    )


def test_invalid_cli_option_fails_before_runner():
    called = False

    class NeverApp:
        class pipeline_runner:
            def run(self, **kwargs):
                nonlocal called
                called = True
                return {"status": "SUCCESS"}

    with pytest.raises(SystemExit):
        main(["--stage", "unsupported"], app_factory=NeverApp)
    assert called is False


def test_reporter_json_and_markdown_share_the_same_result():
    result = {
        "run_id": "same-result",
        "status": "FAILED",
        "failed_stage": "silver",
        "requested_stages": ["bronze", "silver"],
        "counts": {"silver": {"rows_read": 2, "rows_written": 1, "rows_rejected": 1}},
        "gold": {"status": "NOT_REQUESTED"},
    }

    assert json.loads(PipelineReporter.render(result, "json")) == result
    markdown = PipelineReporter.render(result, "markdown")
    assert "same-result" in markdown
    assert "silver" in markdown


def test_reporter_json_serializes_database_and_numeric_scalar_values():
    result = {
        "published_at": datetime(2026, 10, 10, tzinfo=timezone.utc),
        "revenue": Decimal("12.34"),
        "rows_written": np.int64(2),
    }

    rendered = json.loads(PipelineReporter.render(result, "json"))

    assert rendered == {
        "published_at": "2026-10-10T00:00:00+00:00",
        "revenue": 12.34,
        "rows_written": 2,
    }

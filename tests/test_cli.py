from src.app.cli import main


class _Runner:
    def __init__(self):
        self.arguments = None

    def run(self, **kwargs):
        self.arguments = kwargs
        return {"status": "SUCCESS"}


class _App:
    def __init__(self):
        self.pipeline_runner = _Runner()


def test_cli_passes_external_lease_owner_to_pipeline_runner():
    app = _App()

    exit_code = main(
        argv=[
            "--lease-owner-id",
            "airflow/dag-run-1",
            "--stage",
            "silver",
            "--recovery-snapshot-id",
            "snapshot-1",
        ],
        app_factory=lambda: app,
    )

    assert exit_code == 0
    assert app.pipeline_runner.arguments["lease_owner_id"] == "airflow/dag-run-1"
    assert app.pipeline_runner.arguments["recovery_snapshot_id"] == "snapshot-1"

from src.app.pipeline_runner import PipelineRunner


class _Health:
    def __init__(self, status):
        self.status = status

    def check_all(self):
        return {"status": self.status}


class _InvalidSettingsHealth(_Health):
    def validate_settings(self):
        return {
            "phase": "pre_bootstrap",
            "status": "failed",
            "checks": [
                {
                    "name": "settings",
                    "category": "configuration",
                    "status": "failed",
                    "reason": "invalid configuration",
                }
            ],
        }


class _Called:
    def __init__(self):
        self.called = False

    def run(self, **kwargs):
        self.called = True
        return {"status": "SUCCESS"}


def test_failed_health_prevents_bootstrap_and_data_mutation():
    bootstrap = _Called()
    pipeline = _Called()

    result = PipelineRunner(_Health("degraded"), bootstrap, pipeline).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "health"
    assert bootstrap.called is False
    assert pipeline.called is False


def test_invalid_settings_prevents_health_and_bootstrap_calls():
    health = _InvalidSettingsHealth("ok")
    bootstrap = _Called()
    pipeline = _Called()

    result = PipelineRunner(health, bootstrap, pipeline).run()

    assert result["status"] == "FAILED"
    assert result["failed_stage"] == "settings"
    assert result["settings"]["phase"] == "pre_bootstrap"
    assert bootstrap.called is False
    assert pipeline.called is False


class _Connector:
    def __init__(self, **kwargs):
        pass

    def connect(self):
        raise RuntimeError("password=secret host=db")

    def disconnect(self):
        pass


def test_connection_diagnostics_do_not_expose_exception_details():
    from src.shared.services.connection_health_service import ConnectionHealthService

    service = ConnectionHealthService(
        settings=object(),
        sql_connector_factory=_Connector,
        postgres_connector_factory=_Connector,
    )

    result = service.check_all()

    assert result["status"] == "degraded"
    assert "secret" not in str(result)
    assert all(item["category"] == "connectivity" for item in result["checks"])

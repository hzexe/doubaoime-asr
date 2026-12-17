from pathlib import Path
import tomllib


import server

ROOT = Path(__file__).resolve().parents[1]


def test_project_metadata_has_supported_python_baseline():
    metadata = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert metadata["project"]["name"] == "doubaoime-asr"
    assert metadata["project"]["version"]
    assert metadata["project"]["requires-python"] == ">=3.11"


def test_lockfile_project_version_matches_metadata():
    metadata = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    locked_project = next(
        package for package in lock["package"]
        if package["name"] == metadata["project"]["name"]
    )
    assert locked_project["version"] == metadata["project"]["version"]
    assert lock["requires-python"] == metadata["project"]["requires-python"]


def test_environment_example_documents_all_server_settings():
    example = (ROOT / ".env.example").read_text(encoding="utf-8")
    for setting in ("API_KEY=", "CREDENTIAL_PATH=", "HOST=", "PORT="):
        assert setting in example
    assert "change-me" in example


def test_container_has_persistent_credentials_and_healthcheck():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "./data:/data" in compose
    assert "HEALTHCHECK" in dockerfile
    assert "/healthz" in dockerfile


def test_health_endpoints_do_not_initialize_asr_credentials(monkeypatch):
    import asyncio

    def fail_if_initialized():
        raise AssertionError("health probes must not initialize ASR credentials")

    for factory_name in ("get_config", "get_engine"):
        if hasattr(server, factory_name):
            monkeypatch.setattr(server, factory_name, fail_if_initialized)
    routes = {route.path for route in server.app.routes}

    assert "/healthz" in routes
    assert "/readyz" in routes
    assert asyncio.run(server.healthz())["status"] == "ok"
    assert asyncio.run(server.readyz())["status"] == "ready"

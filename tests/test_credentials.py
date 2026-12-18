import json

import pytest

from doubaoime_asr.config import ASRConfig
from doubaoime_asr.device import DeviceCredentials


def test_missing_credentials_registers_and_persists_once(tmp_path, monkeypatch):
    path = tmp_path / "nested" / "credentials.json"
    calls = []

    def register():
        calls.append("register")
        return DeviceCredentials(
            device_id="device-123", cdid="cdid-123", openudid="open-123"
        )

    def get_token(device_id, cdid):
        calls.append(("token", device_id, cdid))
        return "asr-token"

    monkeypatch.setattr("doubaoime_asr.config.register_device", register)
    monkeypatch.setattr("doubaoime_asr.config.get_asr_token", get_token)

    config = ASRConfig(credential_path=path)
    assert config.get_token() == "asr-token"
    assert calls == ["register", ("token", "device-123", "cdid-123")]
    saved = json.loads(path.read_text(encoding="utf-8"))
    assert saved["device_id"] == "device-123"
    assert saved["token"] == "asr-token"

    second = ASRConfig(credential_path=path)
    assert second.get_token() == "asr-token"
    assert calls == ["register", ("token", "device-123", "cdid-123")]


def test_existing_credentials_are_reused_without_registration(tmp_path, monkeypatch):
    path = tmp_path / "credentials.json"
    path.write_text(
        json.dumps({"device_id": "cached-device", "token": "cached-token"}),
        encoding="utf-8",
    )
    monkeypatch.setattr(
        "doubaoime_asr.config.register_device",
        lambda: pytest.fail("existing credentials must not trigger registration"),
    )
    monkeypatch.setattr(
        "doubaoime_asr.config.get_asr_token",
        lambda *_: pytest.fail("cached token must be reused"),
    )

    config = ASRConfig(credential_path=path)
    assert config.get_token() == "cached-token"
    assert config.device_id == "cached-device"


def test_existing_credentials_without_token_refreshes_and_saves(tmp_path, monkeypatch):
    path = tmp_path / "credentials.json"
    path.write_text(json.dumps({"device_id": "cached-device"}), encoding="utf-8")
    monkeypatch.setattr(
        "doubaoime_asr.config.register_device",
        lambda: pytest.fail("existing device_id must not be registered again"),
    )
    monkeypatch.setattr(
        "doubaoime_asr.config.get_asr_token",
        lambda device_id, cdid: "refreshed-token",
    )

    config = ASRConfig(credential_path=path)
    assert config.get_token() == "refreshed-token"
    assert json.loads(path.read_text(encoding="utf-8"))["token"] == "refreshed-token"


@pytest.mark.parametrize(
    "contents",
    ["not-json", "{}", json.dumps({"token": "orphan-token"})],
)
def test_invalid_existing_credentials_fail_closed_without_overwrite(
    tmp_path, monkeypatch, contents
):
    path = tmp_path / "credentials.json"
    path.write_text(contents, encoding="utf-8")
    original = path.read_bytes()
    monkeypatch.setattr(
        "doubaoime_asr.config.register_device",
        lambda: pytest.fail("invalid existing credentials must not be replaced"),
    )

    with pytest.raises(ValueError, match="Credentials file exists"):
        ASRConfig(credential_path=path).get_token()

    assert path.read_bytes() == original


def test_explicit_credentials_still_override_cached_values(tmp_path):
    path = tmp_path / "credentials.json"
    path.write_text(
        json.dumps({"device_id": "cached-device", "token": "cached-token"}),
        encoding="utf-8",
    )
    config = ASRConfig(
        credential_path=path, device_id="override-device", token="override-token"
    )
    assert config.get_token() == "override-token"
    assert config.device_id == "override-device"

import io
import json
from pathlib import Path

import pytest
from fastapi import HTTPException
from starlette.datastructures import UploadFile

import server
from doubaoime_asr.engine import EngineError, EngineEvent, EngineEventType


class FileEngine:
    def __init__(self, event):
        self.event = event
        self.path = None
        self.file_bytes = None

    async def transcribe_file(self, audio):
        self.path = Path(audio)
        self.file_bytes = self.path.read_bytes()
        yield self.event



@pytest.mark.asyncio
async def test_file_api_consumes_normalized_final_event_and_cleans_temp_file(monkeypatch):
    engine = FileEngine(EngineEvent(EngineEventType.FINAL, text="recognized"))
    monkeypatch.setattr(server, "get_engine", lambda: engine)
    upload = UploadFile(filename="voice.wav", file=io.BytesIO(b"sample-audio"))

    response = await server.transcribe(
        file=upload,
        model="doubao-asr",
        language=None,
        response_format="json",
        key="",
    )

    assert json.loads(response.body) == {"text": "recognized"}
    assert engine.file_bytes == b"sample-audio"
    assert engine.path is not None and not engine.path.exists()


@pytest.mark.asyncio
async def test_file_api_preserves_unknown_error_source_without_custom_code(monkeypatch):
    error = EngineError(
        message="receive timed out",
        source="unknown",
        exception_type="TimeoutError",
        raw=TimeoutError("receive timed out"),
    )
    engine = FileEngine(EngineEvent(EngineEventType.ERROR, error=error))
    monkeypatch.setattr(server, "get_engine", lambda: engine)
    upload = UploadFile(filename="voice.wav", file=io.BytesIO(b"sample-audio"))

    with pytest.raises(HTTPException) as caught:
        await server.transcribe(
            file=upload,
            model="doubao-asr",
            language=None,
            response_format="json",
            key="",
        )

    assert caught.value.status_code == 502
    assert caught.value.detail["source"] == "unknown"
    assert caught.value.detail["exception_type"] == "TimeoutError"
    assert "code" not in caught.value.detail
    assert engine.path is not None and not engine.path.exists()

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
        prompt=None,
        temperature=None,
        timestamp_granularities=None,
        key="",
    )

    assert json.loads(response.body) == {"text": "recognized"}
    assert engine.file_bytes == b"sample-audio"
    assert engine.path is not None and not engine.path.exists()


@pytest.mark.asyncio
async def test_file_api_concatenates_multiple_final_segments(monkeypatch):
    class MultiFinalEngine:
        async def transcribe_file(self, audio):
            yield EngineEvent(EngineEventType.FINAL, text="第一段。")
            yield EngineEvent(EngineEventType.FINAL, text="第二段。")
            yield EngineEvent(EngineEventType.SESSION_FINISHED)

    monkeypatch.setattr(server, "get_engine", lambda: MultiFinalEngine())
    upload = UploadFile(filename="long.wav", file=io.BytesIO(b"sample-audio"))

    response = await server.transcribe(
        file=upload,
        model="doubao-asr",
        language=None,
        response_format="json",
        prompt=None,
        temperature=None,
        timestamp_granularities=None,
        key="",
    )

    assert json.loads(response.body) == {"text": "第一段。第二段。"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"model": "whisper-1"}, "Unsupported model"),
        ({"language": "en"}, "language is not supported"),
        ({"response_format": "srt"}, "only 'json' and 'text'"),
        ({"response_format": "vtt"}, "only 'json' and 'text'"),
        ({"response_format": "verbose_json"}, "only 'json' and 'text'"),
        ({"prompt": "context"}, "prompt is not supported"),
        ({"temperature": 0.2}, "temperature is not supported"),
        ({"timestamp_granularities": ["segment"]}, "timestamp_granularities is not supported"),
    ],
)
async def test_file_api_rejects_unsupported_compatibility_options(kwargs, expected):
    upload = UploadFile(filename="voice.wav", file=io.BytesIO(b"sample-audio"))
    args = {
        "file": upload, "model": "doubao-asr", "language": None,
        "response_format": "json", "prompt": None, "temperature": None,
        "timestamp_granularities": None, "key": "",
    }
    args.update(kwargs)
    with pytest.raises(HTTPException) as caught:
        await server.transcribe(**args)
    assert caught.value.status_code == 422
    assert expected in caught.value.detail


@pytest.mark.asyncio
async def test_file_api_returns_plain_text_for_text_format(monkeypatch):
    engine = FileEngine(EngineEvent(EngineEventType.FINAL, text="recognized"))
    monkeypatch.setattr(server, "get_engine", lambda: engine)
    upload = UploadFile(filename="voice.wav", file=io.BytesIO(b"sample-audio"))
    response = await server.transcribe(
        file=upload, model="doubao-asr", language=None, response_format="text",
        prompt=None, temperature=None, timestamp_granularities=None, key="",
    )
    assert response.body == b"recognized"
    assert response.media_type == "text/plain"


@pytest.mark.asyncio
async def test_file_api_rejects_empty_upload():
    upload = UploadFile(filename="empty.wav", file=io.BytesIO(b""))
    with pytest.raises(HTTPException) as caught:
        await server.transcribe(
            file=upload, model="doubao-asr", language=None, response_format="json",
            prompt=None, temperature=None, timestamp_granularities=None, key="",
        )
    assert caught.value.status_code == 422


@pytest.mark.asyncio
async def test_file_api_enforces_upload_size_limit(monkeypatch):
    monkeypatch.setattr(server, "MAX_UPLOAD_BYTES", 4)
    upload = UploadFile(filename="large.wav", file=io.BytesIO(b"12345"))
    with pytest.raises(HTTPException) as caught:
        await server.transcribe(
            file=upload, model="doubao-asr", language=None, response_format="json",
            prompt=None, temperature=None, timestamp_granularities=None, key="",
        )
    assert caught.value.status_code == 413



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
            prompt=None,
            temperature=None,
            timestamp_granularities=None,
            key="",
        )

    assert caught.value.status_code == 502
    assert caught.value.detail["source"] == "unknown"
    assert caught.value.detail["exception_type"] == "TimeoutError"
    assert "code" not in caught.value.detail
    assert engine.path is not None and not engine.path.exists()

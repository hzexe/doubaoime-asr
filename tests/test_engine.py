import asyncio

import pytest

from doubaoime_asr.asr import ASRError, ASRResponse, ResponseType
from doubaoime_asr.engine import (
    DoubaoIMEEngine,
    EngineEventType,
)


class FakeClient:
    def __init__(self, config, file_events=None, stream_events=None):
        self.file_events = file_events or []
        self.stream_events = stream_events or []
        self.entered = False
        self.exited = False
        self.file_input = None
        self.stream_input = None

    async def __aenter__(self):
        self.entered = True
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.exited = True

    def transcribe_stream(self, audio):
        self.file_input = audio
        return self._events(self.file_events)

    def transcribe_realtime(self, audio_source):
        self.stream_input = audio_source
        return self._events(self.stream_events)

    @staticmethod
    async def _events(events):
        for event in events:
            yield event


def sdk_response(kind, text="", error_msg=""):
    return ASRResponse(type=kind, text=text, error_msg=error_msg)


@pytest.mark.asyncio
async def test_file_adapter_maps_partial_final_and_session_finished_and_releases_client():
    client = FakeClient(None, file_events=[
        sdk_response(ResponseType.INTERIM_RESULT, "hello"),
        sdk_response(ResponseType.FINAL_RESULT, "hello world"),
        sdk_response(ResponseType.SESSION_FINISHED),
    ])
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    events = [event async for event in engine.transcribe_file("sample.wav")]

    assert [event.type for event in events] == [
        EngineEventType.PARTIAL,
        EngineEventType.FINAL,
        EngineEventType.SESSION_FINISHED,
    ]
    assert events[1].text == "hello world"
    assert client.file_input == "sample.wav"
    assert client.entered and client.exited


@pytest.mark.asyncio
async def test_stream_adapter_maps_vad_and_passes_async_audio_source():
    client = FakeClient(None, stream_events=[
        sdk_response(ResponseType.VAD_START),
        sdk_response(ResponseType.INTERIM_RESULT, "partial"),
        sdk_response(ResponseType.FINAL_RESULT, "final"),
        sdk_response(ResponseType.SESSION_FINISHED),
    ])
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    async def audio_source():
        yield b"pcm"

    events = [event async for event in engine.transcribe_stream(audio_source())]

    assert [event.type for event in events] == [
        EngineEventType.VAD_START,
        EngineEventType.PARTIAL,
        EngineEventType.FINAL,
        EngineEventType.SESSION_FINISHED,
    ]
    assert client.stream_input is not None
    assert client.entered and client.exited


@pytest.mark.asyncio
async def test_stream_ending_without_terminal_event_fails_closed():
    client = FakeClient(None, file_events=[
        sdk_response(ResponseType.FINAL_RESULT, "partial-result-only")
    ])
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    events = [event async for event in engine.transcribe_file("truncated.wav")]

    assert events[0].type is EngineEventType.FINAL
    assert events[-1].type is EngineEventType.ERROR
    assert events[-1].error.source == "unknown"
    assert "without a terminal" in events[-1].error.message
    assert client.entered and client.exited

@pytest.mark.asyncio
async def test_sdk_error_preserves_source_raw_response_and_does_not_invent_code():
    sdk_error = sdk_response(ResponseType.ERROR, error_msg="upstream rejected request")
    client = FakeClient(None, file_events=[sdk_error])
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    events = [event async for event in engine.transcribe_file(b"audio")]

    error = events[0].error
    assert events[0].type is EngineEventType.ERROR
    assert error.message == "upstream rejected request"
    assert error.source == "doubaoime_asr"
    assert error.code is None
    assert error.raw is sdk_error
    assert "code" not in error.to_public_dict()


@pytest.mark.asyncio
async def test_sdk_exception_preserves_original_response_context():
    raw_response = sdk_response(ResponseType.ERROR, error_msg="denied")
    client = FakeClient(None)

    async def fail(_audio):
        raise ASRError("request failed", raw_response)
        yield  # pragma: no cover

    client.transcribe_stream = fail
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    events = [event async for event in engine.transcribe_file("broken.wav")]

    assert events[0].error.source == "doubaoime_asr"
    assert events[0].error.raw is raw_response
    assert events[0].error.code is None


@pytest.mark.asyncio
async def test_timeout_is_reported_as_unknown_source_with_exception_type():
    client = FakeClient(None)

    async def timeout(_audio):
        raise asyncio.TimeoutError("receive timed out")
        yield  # pragma: no cover

    client.transcribe_stream = timeout
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    events = [event async for event in engine.transcribe_file("slow.wav")]

    assert events[0].type is EngineEventType.ERROR
    assert events[0].error.source == "unknown"
    assert events[0].error.exception_type.endswith("TimeoutError")
    assert events[0].error.raw.args == ("receive timed out",)


@pytest.mark.asyncio
async def test_cancellation_closes_sdk_generator_and_client_context():
    started = asyncio.Event()
    closed = asyncio.Event()

    class BlockingClient(FakeClient):
        def transcribe_realtime(self, audio_source):
            async def stream():
                try:
                    started.set()
                    await asyncio.Event().wait()
                    yield sdk_response(ResponseType.FINAL_RESULT, "never")
                finally:
                    closed.set()
            return stream()

    client = BlockingClient(None)
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    async def consume():
        async for _ in engine.transcribe_stream(_empty_audio()):
            pass

    task = asyncio.create_task(consume())
    await asyncio.wait_for(started.wait(), timeout=1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert closed.is_set()
    assert client.exited


async def _empty_audio():
    if False:
        yield b""


@pytest.mark.asyncio
async def test_sdk_transient_error_is_flagged_retryable_without_inventing_code():
    transient = ASRResponse(
        type=ResponseType.ERROR,
        error_msg="read backend response: rpc error: code = 2 desc = service discovery failure",
        status_code=50700000,
    )
    client = FakeClient(None, file_events=[transient])
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    events = [event async for event in engine.transcribe_file(b"audio")]

    error = events[0].error
    assert error.retryable is True
    public = error.to_public_dict()
    assert public["retryable"] is True
    assert "code" not in public


@pytest.mark.asyncio
async def test_sdk_non_transient_error_is_not_flagged_retryable():
    sdk_error = sdk_response(ResponseType.ERROR, error_msg="unauthorized token")
    client = FakeClient(None, file_events=[sdk_error])
    engine = DoubaoIMEEngine(client_factory=lambda config: client)

    events = [event async for event in engine.transcribe_file(b"audio")]

    error = events[0].error
    assert error.retryable is False
    assert "retryable" not in error.to_public_dict()

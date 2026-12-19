import asyncio
import base64
import json

import pytest

import doubaoime_asr.websocket_api as websocket_api
from doubaoime_asr.asr import ASRResponse, DoubaoASR, ResponseType
from doubaoime_asr.config import ASRConfig
from doubaoime_asr.engine import DoubaoIMEEngine, EngineError, EngineEvent, EngineEventType

DELTA = "conversation.item.input_audio_transcription.delta"
COMPLETED = "conversation.item.input_audio_transcription.completed"
FAILED = "conversation.item.input_audio_transcription.failed"


class FakeWebSocket:
    def __init__(self, headers=None):
        self.headers = headers or {}
        self.inbound = asyncio.Queue()
        self.outbound = asyncio.Queue()
        self.accepted = False
        self.closed = False
        self.close_code = None
        self.negotiated_subprotocol = None

    async def accept(self, subprotocol=None):
        self.accepted = True
        self.negotiated_subprotocol = subprotocol

    async def receive(self):
        return await self.inbound.get()

    async def send_json(self, value):
        await self.outbound.put(value)

    async def close(self, code=1000, reason=None):
        self.closed = True
        self.close_code = code

    async def send_bytes(self, value):
        await self.inbound.put({"type": "websocket.receive", "bytes": value})

    async def send_text(self, value):
        await self.inbound.put({"type": "websocket.receive", "text": value})

    async def send_message(self, value):
        await self.send_text(json.dumps(value))

    async def disconnect(self):
        await self.inbound.put({"type": "websocket.disconnect", "code": 1000})

    async def next_event(self):
        return await asyncio.wait_for(self.outbound.get(), timeout=1)

    async def handshake(self):
        created = await self.next_event()
        assert created["type"] == "session.created"
        assert created["session"]["input_audio_format"] == "pcm16"
        greeting = await self.next_event()
        assert greeting["type"] == "conversation.created"


class RecordingEngine:
    def __init__(self):
        self.calls = 0

    async def transcribe_stream(self, audio_source):
        self.calls += 1
        call = self.calls
        yield EngineEvent(EngineEventType.VAD_START)
        chunk_count = 0
        async for _chunk in audio_source:
            chunk_count += 1
            yield EngineEvent(EngineEventType.PARTIAL, text=f"round-{call}:snapshot-{chunk_count}")
        yield EngineEvent(EngineEventType.PARTIAL, text=f"round-{call}:revised")
        yield EngineEvent(EngineEventType.FINAL, text=f"round-{call}:final:{chunk_count}")
        yield EngineEvent(EngineEventType.SESSION_FINISHED)


class BlockingEngine:
    def __init__(self):
        self.closed = asyncio.Event()

    async def transcribe_stream(self, audio_source):
        yield EngineEvent(EngineEventType.VAD_START)
        try:
            async for _chunk in audio_source:
                pass
        finally:
            self.closed.set()
        yield EngineEvent(EngineEventType.SESSION_FINISHED)


async def collect_until(ws, terminal_type):
    events = []
    while True:
        event = await ws.next_event()
        events.append(event)
        if event["type"] == terminal_type:
            return events


@pytest.mark.asyncio
async def test_websocket_streams_snapshots_and_supports_multiple_commits():
    engine = RecordingEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(
        ws, lambda: engine, configured_api_key=""
    ))
    await ws.handshake()

    await ws.send_message({
        "type": "session.update",
        "session": {
            "input_audio_format": "pcm16",
            "sample_rate": 16000,
            "channels": 1,
        },
    })
    assert (await ws.next_event())["type"] == "session.updated"

    for round_number in (1, 2):
        await ws.send_bytes(b"\x01\x00" * 320)
        assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
        await ws.send_message({"type": "input_audio_buffer.commit"})
        events = await collect_until(ws, "conversation.item.done")
        assert any(event["type"] == "input_audio_buffer.committed" for event in events)
        assert any(event["type"] == "conversation.item.created" for event in events)
        deltas = [event for event in events if event["type"] == DELTA]
        assert [event["delta"] for event in deltas] == [
            f"round-{round_number}:snapshot-1", f"round-{round_number}:revised"
        ]
        assert deltas[-1]["snapshot"] == f"round-{round_number}:revised"
        final = next(event for event in events if event["type"] == COMPLETED)
        assert final["transcript"] == f"round-{round_number}:final:1"
        assert any(event["type"] == "input_audio_buffer.speech_stopped" for event in events)
        assert next(i for i, event in enumerate(events) if event["type"] == COMPLETED) < next(
            i for i, event in enumerate(events) if event["type"] == "input_audio_buffer.speech_stopped"
        )
    assert engine.calls == 2

    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_reports_malformed_json_empty_commit_and_invalid_base64():
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, RecordingEngine, configured_api_key=""))
    await ws.handshake()
    await ws.send_text("{")
    assert (await ws.next_event())["type"] == "error"
    await ws.send_message({"type": "input_audio_buffer.commit"})
    error = await ws.next_event()
    assert error["type"] == "error"
    assert "empty" in error["error"]["message"]
    await ws.send_message({"type": "input_audio_buffer.append", "audio": "not base64!"})
    assert (await ws.next_event())["type"] == "error"
    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_rejects_unsupported_audio_configuration_and_odd_pcm():
    engine = RecordingEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, lambda: engine, configured_api_key=""))
    await ws.handshake()
    await ws.send_message({"type": "session.update", "session": {"sample_rate": 24000}})
    error = await ws.next_event()
    assert error["type"] == "error"
    assert "16000" in error["error"]["message"]
    await ws.send_bytes(b"\x01")
    error = await ws.next_event()
    assert error["type"] == "error"
    assert "even number" in error["error"]["message"]
    assert engine.calls == 0
    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_clear_cancels_uncommitted_upstream_session():
    engine = BlockingEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, lambda: engine, configured_api_key=""))
    await ws.handshake()
    await ws.send_bytes(b"\x01\x00" * 320)
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
    await ws.send_message({"type": "input_audio_buffer.clear"})
    assert (await ws.next_event())["type"] == "input_audio_buffer.cleared"
    await asyncio.wait_for(engine.closed.wait(), timeout=1)
    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_disconnect_cancels_upstream_session():
    engine = BlockingEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, lambda: engine, configured_api_key=""))
    await ws.handshake()
    await ws.send_bytes(b"\x01\x00" * 320)
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
    await ws.disconnect()
    await task
    assert engine.closed.is_set()


@pytest.mark.asyncio
async def test_websocket_idle_timeout_is_reported_as_unknown_engine_error(monkeypatch):
    monkeypatch.setattr(websocket_api, "AUDIO_IDLE_TIMEOUT_SECONDS", 0.02)
    engine = RecordingEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, lambda: engine, configured_api_key=""))
    await ws.handshake()
    await ws.send_bytes(b"\x01\x00" * 320)
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
    events = await collect_until(ws, "error")
    error = events[-1]["error"]
    assert error["source"] == "unknown"
    assert "Timed out" in error["message"]

    await ws.send_bytes(b"\x01\x00" * 320)
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
    await ws.send_message({"type": "input_audio_buffer.commit"})
    recovered = await collect_until(ws, "conversation.item.done")
    assert any(event["type"] == COMPLETED for event in recovered)
    assert engine.calls == 2
    await ws.disconnect()
    await task


class ErrorEventEngine:
    async def transcribe_stream(self, audio_source):
        yield EngineEvent(EngineEventType.VAD_START)
        yield EngineEvent(
            EngineEventType.ERROR,
            error=EngineError(
                message="upstream rejected session", source="doubao_sdk", code=1234, retryable=True
            ),
        )


@pytest.mark.asyncio
async def test_websocket_preserves_sdk_error_source_and_code():
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, ErrorEventEngine, configured_api_key=""))
    await ws.handshake()
    await ws.send_bytes(b"\x00\x00")
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
    failed = await ws.next_event()
    assert failed["type"] == FAILED
    error = await ws.next_event()
    assert error["type"] == "error"
    assert error["error"]["source"] == "doubao_sdk"
    assert error["error"]["code"] == 1234
    assert error["error"]["message"] == "upstream rejected session"
    assert error["error"]["retryable"] is True
    await ws.disconnect()
    await task


class FailingEngine:
    async def transcribe_stream(self, audio_source):
        yield EngineEvent(EngineEventType.VAD_START)
        raise RuntimeError("upstream-secret-token-must-not-leak")


@pytest.mark.asyncio
async def test_websocket_sanitizes_unexpected_exception_messages():
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, FailingEngine, configured_api_key=""))
    await ws.handshake()
    await ws.send_bytes(b"\x00\x00")
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
    error = await ws.next_event()
    assert error["type"] == "error"
    assert error["error"]["message"] == "ASR engine request failed"
    assert error["error"]["exception_type"].endswith("RuntimeError")
    assert "secret-token" not in str(error)
    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_idle_connection_times_out_and_closes(monkeypatch):
    monkeypatch.setattr(websocket_api, "WS_IDLE_TIMEOUT_SECONDS", 0.02)
    ws = FakeWebSocket()
    await websocket_api.handle_realtime_asr(ws, RecordingEngine, configured_api_key="")
    assert (await ws.next_event())["type"] == "session.created"
    assert (await ws.next_event())["type"] == "conversation.created"
    error = await ws.next_event()
    assert error["type"] == "error"
    assert "idle timeout" in error["error"]["message"]
    assert ws.closed and ws.close_code == 4408


@pytest.mark.asyncio
async def test_websocket_requires_bearer_auth_when_api_key_is_configured():
    ws = FakeWebSocket()
    await websocket_api.handle_realtime_asr(ws, RecordingEngine, configured_api_key="secret")
    assert not ws.accepted
    assert ws.closed and ws.close_code == 4401


@pytest.mark.asyncio
async def test_websocket_accepts_openai_insecure_api_key_subprotocol():
    ws = FakeWebSocket(headers={"sec-websocket-protocol": "realtime, openai-insecure-api-key.secret"})
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, RecordingEngine, configured_api_key="secret"))
    await ws.handshake()
    assert ws.negotiated_subprotocol == "realtime"
    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_rejects_oversized_base64_before_decoding(monkeypatch):
    monkeypatch.setattr(websocket_api, "MAX_WS_CHUNK_BYTES", 4)
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, RecordingEngine, configured_api_key=""))
    await ws.handshake()
    oversized = base64.b64encode(b"\x00\x00" * 8).decode("ascii")
    await ws.send_message({"type": "input_audio_buffer.append", "audio": oversized})
    error = await ws.next_event()
    assert error["type"] == "error"
    assert "Encoded audio chunk exceeds" in error["error"]["message"]
    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_accepts_base64_audio_append():
    engine = RecordingEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(websocket_api.handle_realtime_asr(ws, lambda: engine, configured_api_key=""))
    await ws.handshake()
    audio = b"\x00\x00" * 160
    await ws.send_message({
        "type": "input_audio_buffer.append",
        "audio": base64.b64encode(audio).decode("ascii"),
    })
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"
    await ws.send_message({"type": "input_audio_buffer.commit"})
    events = await collect_until(ws, "conversation.item.done")
    assert any(event["type"] == COMPLETED for event in events)
    assert engine.calls == 1
    await ws.disconnect()
    await task


def _scripted_retry_engine(monkeypatch, *, retry_drain_timeout=1.0):
    sdk_client = DoubaoASR(
        ASRConfig(
            token="test-token",
            device_id="test-device",
            max_attempts=2,
            retry_backoff=0,
            retry_drain_timeout=retry_drain_timeout,
        )
    )
    state = {"attempts": 0}

    async def fake_once(audio_source):
        state["attempts"] += 1
        attempt = state["attempts"]
        total_bytes = 0
        async for chunk in audio_source:
            total_bytes += len(chunk)
            if attempt == 1:
                yield ASRResponse(ResponseType.VAD_START)
                yield ASRResponse(
                    ResponseType.ERROR,
                    error_msg=(
                        "read backend response: rpc error: code = 2 "
                        "desc = service discovery failure"
                    ),
                    status_code=50700000,
                )
                return
        yield ASRResponse(ResponseType.FINAL_RESULT, text=f"recovered:{total_bytes}")
        yield ASRResponse(ResponseType.SESSION_FINISHED)

    monkeypatch.setattr(sdk_client, "_transcribe_realtime_once", fake_once)
    engine = DoubaoIMEEngine(
        config=ASRConfig(token="test-token", device_id="test-device"),
        client_factory=lambda config: sdk_client,
    )
    return engine, state


@pytest.mark.asyncio
async def test_websocket_transient_error_waits_for_commit_then_replays_and_succeeds(monkeypatch):
    engine, state = _scripted_retry_engine(monkeypatch)
    ws = FakeWebSocket()
    task = asyncio.create_task(
        websocket_api.handle_realtime_asr(ws, lambda: engine, configured_api_key="")
    )
    await ws.handshake()

    await ws.send_bytes(b"\x01\x00" * 320)
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"

    await ws.send_bytes(b"\x02\x00" * 160)
    await ws.send_message({"type": "input_audio_buffer.commit"})
    events = await collect_until(ws, "conversation.item.done")

    assert [event["type"] for event in events].count("error") == 0
    finals = [event["transcript"] for event in events if event["type"] == COMPLETED]
    assert finals == ["recovered:960"]
    assert state["attempts"] == 2
    await ws.disconnect()
    await task


@pytest.mark.asyncio
async def test_websocket_reports_retryable_error_when_source_drain_times_out(monkeypatch):
    engine, state = _scripted_retry_engine(monkeypatch, retry_drain_timeout=0.05)
    ws = FakeWebSocket()
    task = asyncio.create_task(
        websocket_api.handle_realtime_asr(ws, lambda: engine, configured_api_key="")
    )
    await ws.handshake()

    await ws.send_bytes(b"\x01\x00" * 320)
    assert (await ws.next_event())["type"] == "input_audio_buffer.speech_started"

    failed = await ws.next_event()
    assert failed["type"] == FAILED
    error = await ws.next_event()
    assert error["type"] == "error"
    assert error["error"]["retryable"] is True
    assert state["attempts"] == 1
    await ws.disconnect()
    await task

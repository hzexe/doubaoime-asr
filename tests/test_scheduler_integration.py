import asyncio
import io
import json

import pytest
from fastapi import HTTPException
from starlette.datastructures import UploadFile

import server
from doubaoime_asr.engine import EngineEvent, EngineEventType
from doubaoime_asr.scheduler import TaskScheduler
from doubaoime_asr.websocket_api import handle_realtime_asr


class FileEngine:
    def __init__(self, fail=False):
        self.calls = 0
        self.fail = fail

    async def transcribe_file(self, audio):
        self.calls += 1
        if self.fail:
            raise RuntimeError("simulated engine failure")
        yield EngineEvent(EngineEventType.FINAL, text="file-result")


class StreamEngine:
    def __init__(self):
        self.calls = 0
        self.byte_counts = []

    async def transcribe_stream(self, audio_source):
        self.calls += 1
        yield EngineEvent(EngineEventType.VAD_START)
        total_bytes = 0
        async for chunk in audio_source:
            total_bytes += len(chunk)
            yield EngineEvent(EngineEventType.PARTIAL, text=f"bytes:{total_bytes}")
        self.byte_counts.append(total_bytes)
        yield EngineEvent(EngineEventType.FINAL, text=f"bytes:{total_bytes}")
        yield EngineEvent(EngineEventType.SESSION_FINISHED)


class FakeWebSocket:
    def __init__(self):
        self.headers = {}
        self.inbound = asyncio.Queue()
        self.outbound = asyncio.Queue()
        self.closed = False

    async def accept(self):
        pass

    async def receive(self):
        return await self.inbound.get()

    async def send_json(self, value):
        await self.outbound.put(value)

    async def close(self, code=1000, reason=None):
        self.closed = True

    async def send_bytes(self, value):
        await self.inbound.put({"type": "websocket.receive", "bytes": value})

    async def send_message(self, value):
        await self.inbound.put({"type": "websocket.receive", "text": json.dumps(value)})

    async def disconnect(self):
        await self.inbound.put({"type": "websocket.disconnect", "code": 1000})

    async def next_event(self):
        return await asyncio.wait_for(self.outbound.get(), timeout=2)


async def wait_for_queued(scheduler, expected):
    for _ in range(1000):
        if (await scheduler.snapshot())["queued"] == expected:
            return
        await asyncio.sleep(0)
    raise AssertionError(f"scheduler did not reach queued={expected}")


async def collect_until(ws, terminal):
    events = []
    while True:
        event = await ws.next_event()
        events.append(event)
        if event["type"] == terminal:
            return events


@pytest.mark.asyncio
async def test_http_file_transcription_returns_503_when_scheduler_queue_is_full(monkeypatch):
    scheduler = TaskScheduler(max_concurrency=1, max_queue=0, queue_timeout_seconds=1)
    await scheduler.acquire()
    monkeypatch.setattr(server, "_scheduler", scheduler)
    engine = FileEngine()
    monkeypatch.setattr(server, "get_engine", lambda: engine)
    upload = UploadFile(filename="voice.wav", file=io.BytesIO(b"sample-audio"))

    with pytest.raises(HTTPException) as caught:
        await server.transcribe(
            file=upload, model="doubao-asr", language=None, response_format="json",
            prompt=None, temperature=None, timestamp_granularities=None, key="",
        )

    assert caught.value.status_code == 503
    assert caught.value.headers == {"Retry-After": "1"}
    assert engine.calls == 0
    assert upload.file.closed
    await scheduler.release()


@pytest.mark.asyncio
async def test_http_file_transcription_releases_scheduler_slot_after_success(monkeypatch):
    scheduler = TaskScheduler(max_concurrency=1, max_queue=1, queue_timeout_seconds=1)
    monkeypatch.setattr(server, "_scheduler", scheduler)
    engine = FileEngine()
    monkeypatch.setattr(server, "get_engine", lambda: engine)
    upload = UploadFile(filename="voice.wav", file=io.BytesIO(b"sample-audio"))

    response = await server.transcribe(
        file=upload, model="doubao-asr", language=None, response_format="json",
        prompt=None, temperature=None, timestamp_granularities=None, key="",
    )

    assert json.loads(response.body) == {"text": "file-result"}
    assert engine.calls == 1
    assert (await scheduler.snapshot())["active"] == 0


@pytest.mark.asyncio
async def test_http_engine_failure_still_releases_scheduler_slot(monkeypatch):
    scheduler = TaskScheduler(max_concurrency=1, max_queue=1, queue_timeout_seconds=1)
    monkeypatch.setattr(server, "_scheduler", scheduler)
    engine = FileEngine(fail=True)
    monkeypatch.setattr(server, "get_engine", lambda: engine)
    upload = UploadFile(filename="voice.wav", file=io.BytesIO(b"sample-audio"))

    with pytest.raises(HTTPException) as caught:
        await server.transcribe(
            file=upload, model="doubao-asr", language=None, response_format="json",
            prompt=None, temperature=None, timestamp_granularities=None, key="",
        )

    assert caught.value.status_code == 502
    assert (await scheduler.snapshot())["active"] == 0


@pytest.mark.asyncio
async def test_websocket_buffers_audio_while_waiting_and_processes_commit_after_slot_grant():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=2, queue_timeout_seconds=2)
    await scheduler.acquire()
    engine = StreamEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(handle_realtime_asr(
        ws, lambda: engine, configured_api_key="", scheduler=scheduler
    ))
    assert (await ws.next_event())["type"] == "session.created"
    assert (await ws.next_event())["type"] == "conversation.created"

    # More than the bounded in-memory queue capacity: the waiting worker must
    # spool chunks while the receive loop continues far enough to read commit.
    for _ in range(125):
        await ws.send_bytes(b"\x01\x00" * 320)
    await ws.send_message({"type": "input_audio_buffer.commit"})
    await wait_for_queued(scheduler, 1)
    for _ in range(1000):
        if ws.inbound.empty():
            break
        await asyncio.sleep(0)
    assert ws.inbound.empty()
    assert engine.calls == 0

    await scheduler.release()
    events = await collect_until(ws, "conversation.item.done")
    assert any(
        event["type"] == "conversation.item.input_audio_transcription.completed"
        and event["transcript"] == "bytes:80000"
        for event in events
    )
    assert engine.byte_counts == [80000]

    await ws.disconnect()
    await task
    assert (await scheduler.snapshot())["active"] == 0


@pytest.mark.asyncio
async def test_websocket_queue_full_reports_scheduler_error_and_drains_until_commit():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=0, queue_timeout_seconds=1)
    await scheduler.acquire()
    engine = StreamEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(handle_realtime_asr(
        ws, lambda: engine, configured_api_key="", scheduler=scheduler
    ))
    assert (await ws.next_event())["type"] == "session.created"
    assert (await ws.next_event())["type"] == "conversation.created"

    await ws.send_bytes(b"\x01\x00" * 320)
    error = await ws.next_event()
    assert error["type"] == "error"
    assert error["error"]["source"] == "scheduler"
    assert "queue is full" in error["error"]["message"]
    assert engine.calls == 0

    await ws.send_message({"type": "input_audio_buffer.commit"})
    await ws.send_message({"type": "session.close"})
    closed_events = await collect_until(ws, "session.closed")
    assert closed_events[-1]["type"] == "session.closed"
    await task
    await scheduler.release()


@pytest.mark.asyncio
async def test_websocket_clear_cancels_waiting_scheduler_ticket():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=1, queue_timeout_seconds=2)
    await scheduler.acquire()
    ws = FakeWebSocket()
    task = asyncio.create_task(handle_realtime_asr(
        ws, StreamEngine, configured_api_key="", scheduler=scheduler
    ))
    assert (await ws.next_event())["type"] == "session.created"
    assert (await ws.next_event())["type"] == "conversation.created"

    await ws.send_bytes(b"\x01\x00" * 320)
    await wait_for_queued(scheduler, 1)
    await ws.send_message({"type": "input_audio_buffer.clear"})
    assert (await ws.next_event())["type"] == "input_audio_buffer.cleared"
    snapshot = await scheduler.snapshot()
    assert snapshot["active"] == 1
    assert snapshot["queued"] == 0

    await ws.disconnect()
    await task
    await scheduler.release()


@pytest.mark.asyncio
async def test_websocket_queue_timeout_reports_scheduler_error_and_drains_until_commit():
    scheduler = TaskScheduler(max_concurrency=1, max_queue=1, queue_timeout_seconds=0.01)
    await scheduler.acquire()
    engine = StreamEngine()
    ws = FakeWebSocket()
    task = asyncio.create_task(handle_realtime_asr(
        ws, lambda: engine, configured_api_key="", scheduler=scheduler
    ))
    assert (await ws.next_event())["type"] == "session.created"
    assert (await ws.next_event())["type"] == "conversation.created"

    await ws.send_bytes(b"\x01\x00" * 320)
    error = await ws.next_event()
    assert error["type"] == "error"
    assert error["error"]["source"] == "scheduler"
    assert "Timed out" in error["error"]["message"]
    assert engine.calls == 0

    await ws.send_message({"type": "input_audio_buffer.commit"})
    await ws.send_message({"type": "session.close"})
    closed_events = await collect_until(ws, "session.closed")
    assert closed_events[-1]["type"] == "session.closed"
    await task
    await scheduler.release()

"""Project-owned WebSocket protocol for streaming PCM audio to the Doubao IME engine.

The upstream Doubao IME wire protocol remains encapsulated by the SDK adapter.
This module defines only the service-facing JSON/binary transport contract.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import os
import uuid
import tempfile
from collections.abc import AsyncIterator, Callable
from typing import Any

from doubaoime_asr.constants import ASR_CHANNELS, ASR_SAMPLE_RATE
from doubaoime_asr.scheduler import SchedulerQueueFull, SchedulerQueueTimeout, TaskScheduler
from fastapi import WebSocket, WebSocketDisconnect

MAX_WS_CHUNK_BYTES = int(os.environ.get("MAX_WS_CHUNK_BYTES", str(64 * 1024)))
MAX_WS_UTTERANCE_BYTES = int(os.environ.get("MAX_WS_UTTERANCE_BYTES", str(25 * 1024 * 1024)))
AUDIO_IDLE_TIMEOUT_SECONDS = float(os.environ.get("AUDIO_IDLE_TIMEOUT_SECONDS", "30"))
WS_IDLE_TIMEOUT_SECONDS = float(os.environ.get("WS_IDLE_TIMEOUT_SECONDS", "120"))
AUDIO_QUEUE_CHUNKS = 100

PCM_FORMAT = "pcm_s16le"
PCM_SAMPLE_RATE = ASR_SAMPLE_RATE
PCM_CHANNELS = ASR_CHANNELS

def _id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:24]}"


async def _send(ws: WebSocket, event_type: str, **fields: Any) -> None:
    await ws.send_json({"type": event_type, "event_id": _id("evt"), **fields})


async def _protocol_error(ws: WebSocket, message: str, event: str | None = None) -> None:
    fields: dict[str, Any] = {"error": {"message": message}}
    if event:
        fields["event"] = event
    await _send(ws, "protocol.error", **fields)


async def handle_realtime_asr(
    ws: WebSocket,
    engine_factory: Callable[[], Any],
    *,
    configured_api_key: str,
    query_api_key: str | None = None,
    scheduler: TaskScheduler | None = None,
) -> None:
    """Serve one client connection; each commit owns one upstream SDK session."""
    scheduler = scheduler or TaskScheduler()

    key = query_api_key
    if not key:
        authorization = ws.headers.get("authorization", "")
        if authorization.startswith("Bearer "):
            key = authorization[7:]
    if configured_api_key and key != configured_api_key:
        await ws.close(code=4401, reason="Invalid or missing API key")
        return

    await ws.accept()
    session_id = _id("session")
    audio_config = {
        "format": PCM_FORMAT,
        "sample_rate": PCM_SAMPLE_RATE,
        "channels": PCM_CHANNELS,
    }
    queue: asyncio.Queue[bytes | None] | None = None
    worker: asyncio.Task | None = None
    utterance_id: str | None = None
    utterance_bytes = 0
    audio_started = False

    async def audio_source(source_queue: asyncio.Queue[bytes | None]) -> AsyncIterator[bytes]:
        while True:
            try:
                chunk = await asyncio.wait_for(
                    source_queue.get(), timeout=AUDIO_IDLE_TIMEOUT_SECONDS
                )
            except asyncio.TimeoutError as exc:
                raise TimeoutError("Timed out waiting for more audio or audio.commit") from exc
            if chunk is None:
                return
            yield chunk

    async def stop_worker(*, cancel: bool) -> None:
        nonlocal queue, worker, utterance_id, utterance_bytes, audio_started
        current = worker
        if queue is not None and not cancel:
            await queue.put(None)
        if current is not None:
            if cancel and not current.done():
                current.cancel()
            try:
                await current
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
        queue = None
        worker = None
        utterance_id = None
        utterance_bytes = 0
        audio_started = False

    async def run_utterance(
        source_queue: asyncio.Queue[bytes | None], current_utterance_id: str
    ) -> bool:
        from doubaoime_asr.engine import EngineEventType

        failed = False
        terminal_seen = False
        source_finished = False
        acquired = False
        spool = tempfile.SpooledTemporaryFile(max_size=1024 * 1024, mode="w+b")
        acquire_task = asyncio.create_task(scheduler.acquire())

        async def discard_until_commit() -> None:
            if source_finished:
                return
            while True:
                try:
                    chunk = await asyncio.wait_for(
                        source_queue.get(), timeout=AUDIO_IDLE_TIMEOUT_SECONDS
                    )
                except asyncio.TimeoutError:
                    return
                if chunk is None:
                    return

        async def buffered_audio_source() -> AsyncIterator[bytes]:
            spool.seek(0)
            while chunk := spool.read(MAX_WS_CHUNK_BYTES):
                yield chunk
            if not source_finished:
                async for chunk in audio_source(source_queue):
                    yield chunk

        try:
            loop = asyncio.get_running_loop()
            last_audio_at = loop.time()
            # While waiting for a global slot, drain the bounded WS queue into a
            # spooled file. This keeps reading the socket so audio.commit can arrive
            # and avoids deadlocking the producer behind a full queue.
            while not acquire_task.done():
                remaining = AUDIO_IDLE_TIMEOUT_SECONDS - (loop.time() - last_audio_at)
                if remaining <= 0:
                    raise TimeoutError("Timed out waiting for more audio or audio.commit")
                try:
                    chunk = await asyncio.wait_for(
                        source_queue.get(), timeout=min(remaining, 0.1)
                    )
                except asyncio.TimeoutError:
                    continue
                if chunk is None:
                    source_finished = True
                    break
                spool.write(chunk)
                last_audio_at = loop.time()

            await acquire_task
            acquired = True
            async for event in engine_factory().transcribe_stream(buffered_audio_source()):
                if event.type is EngineEventType.VAD_START:
                    await _send(
                        ws, "transcription.speech_started",
                        session_id=session_id, utterance_id=current_utterance_id,
                    )
                elif event.type is EngineEventType.PARTIAL:
                    # PARTIAL is an upstream full-text snapshot, not a guaranteed delta.
                    await _send(
                        ws, "transcription.partial",
                        session_id=session_id, utterance_id=current_utterance_id,
                        text=event.text or "",
                    )
                elif event.type is EngineEventType.FINAL:
                    await _send(
                        ws, "transcription.final",
                        session_id=session_id, utterance_id=current_utterance_id,
                        text=event.text or "",
                    )
                elif event.type is EngineEventType.SESSION_FINISHED:
                    terminal_seen = True
                    await _send(
                        ws, "transcription.finished",
                        session_id=session_id, utterance_id=current_utterance_id,
                    )
                elif event.type is EngineEventType.ERROR:
                    failed = True
                    detail = event.error.to_public_dict() if event.error else {
                        "message": "ASR engine failed", "source": "unknown"
                    }
                    await _send(
                        ws, "transcription.error",
                        session_id=session_id, utterance_id=current_utterance_id,
                        error=detail,
                    )
                    break
            if not terminal_seen and not failed:
                failed = True
                await _send(
                    ws, "transcription.error",
                    session_id=session_id, utterance_id=current_utterance_id,
                    error={
                        "message": "ASR stream ended without a terminal event",
                        "source": "unknown",
                    },
                )
        except (SchedulerQueueFull, SchedulerQueueTimeout) as exc:
            failed = True
            await _send(
                ws, "transcription.error",
                session_id=session_id, utterance_id=current_utterance_id,
                error={"message": str(exc), "source": "scheduler"},
            )
            await discard_until_commit()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failed = True
            try:
                await _send(
                    ws, "transcription.error",
                    session_id=session_id, utterance_id=current_utterance_id,
                    error={
                        "message": (
                            "Timed out waiting for more audio or audio.commit"
                            if isinstance(exc, TimeoutError)
                            else "ASR engine request failed"
                        ),
                        "source": "unknown",
                        "exception_type": f"{type(exc).__module__}.{type(exc).__qualname__}",
                    },
                )
            except Exception:
                pass
        finally:
            if not acquire_task.done():
                acquire_task.cancel()
            try:
                await acquire_task
                acquired = True
            except (asyncio.CancelledError, SchedulerQueueFull, SchedulerQueueTimeout):
                pass
            if acquired:
                await scheduler.release()
            spool.close()
        return not failed

    async def append_audio(chunk: bytes) -> None:
        nonlocal queue, worker, utterance_id, utterance_bytes, audio_started
        if not chunk:
            await _protocol_error(ws, "Audio chunk must not be empty", "audio.append")
            return
        if len(chunk) > MAX_WS_CHUNK_BYTES:
            await _protocol_error(
                ws, f"Audio chunk exceeds {MAX_WS_CHUNK_BYTES} bytes", "audio.append"
            )
            return
        if len(chunk) % 2:
            await _protocol_error(ws, "PCM16 audio chunks must contain an even number of bytes", "audio.append")
            return
        if worker is not None and worker.done():
            # An upstream timeout/error may terminate the consumer before the client commits.
            try:
                await worker
            except Exception:
                pass
            queue = None
            worker = None
            utterance_id = None
            utterance_bytes = 0
            audio_started = False
        if queue is None:
            queue = asyncio.Queue(maxsize=AUDIO_QUEUE_CHUNKS)
            utterance_id = _id("utterance")
            utterance_bytes = 0
            audio_started = False
            worker = asyncio.create_task(run_utterance(queue, utterance_id))
        if utterance_bytes + len(chunk) > MAX_WS_UTTERANCE_BYTES:
            await _protocol_error(
                ws, f"Utterance exceeds {MAX_WS_UTTERANCE_BYTES} bytes", "audio.append"
            )
            await stop_worker(cancel=True)
            return
        utterance_bytes += len(chunk)
        audio_started = True
        await queue.put(chunk)

    await _send(
        ws, "session.ready",
        session_id=session_id,
        audio=audio_config,
        limits={
            "max_chunk_bytes": MAX_WS_CHUNK_BYTES,
            "max_utterance_bytes": MAX_WS_UTTERANCE_BYTES,
        },
    )

    close_sent = False
    try:
        while True:
            try:
                raw = await asyncio.wait_for(ws.receive(), timeout=WS_IDLE_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                await _protocol_error(ws, "WebSocket connection idle timeout")
                await ws.close(code=4408, reason="Idle timeout")
                close_sent = True
                break
            if raw["type"] == "websocket.disconnect":
                break

            if raw.get("bytes") is not None:
                await append_audio(raw["bytes"])
                continue

            text = raw.get("text")
            if text is None:
                continue
            try:
                message = json.loads(text)
            except (json.JSONDecodeError, TypeError):
                await _protocol_error(ws, "Message must be a valid JSON object")
                continue
            if not isinstance(message, dict) or not isinstance(message.get("type"), str):
                await _protocol_error(ws, "Message must be an object with a string 'type'")
                continue

            message_type = message["type"]
            if message_type == "session.configure":
                if queue is not None:
                    await _protocol_error(ws, "Audio configuration is immutable after audio starts", message_type)
                    continue
                audio = message.get("audio", {})
                if not isinstance(audio, dict):
                    await _protocol_error(ws, "'audio' must be an object", message_type)
                    continue
                unknown = set(audio) - {"format", "sample_rate", "channels"}
                if unknown:
                    await _protocol_error(
                        ws, f"Unsupported audio settings: {', '.join(sorted(unknown))}", message_type
                    )
                    continue
                requested = {
                    "format": audio.get("format", PCM_FORMAT),
                    "sample_rate": audio.get("sample_rate", PCM_SAMPLE_RATE),
                    "channels": audio.get("channels", PCM_CHANNELS),
                }
                if requested != audio_config:
                    await _protocol_error(
                        ws,
                        "Only 16 kHz mono signed 16-bit little-endian PCM is supported",
                        message_type,
                    )
                    continue
                await _send(ws, "session.configured", session_id=session_id, audio=audio_config)

            elif message_type == "audio.append":
                encoded = message.get("audio")
                if not isinstance(encoded, str):
                    await _protocol_error(ws, "'audio' must be a base64 string", message_type)
                    continue
                max_encoded_bytes = ((MAX_WS_CHUNK_BYTES + 2) // 3) * 4
                if len(encoded) > max_encoded_bytes:
                    await _protocol_error(ws, f"Encoded audio chunk exceeds the {MAX_WS_CHUNK_BYTES}-byte limit", message_type)
                    continue
                try:
                    chunk = base64.b64decode(encoded, validate=True)
                except (binascii.Error, ValueError):
                    await _protocol_error(ws, "'audio' is not valid base64", message_type)
                    continue
                await append_audio(chunk)

            elif message_type == "audio.commit":
                if queue is None or not audio_started or worker is None:
                    await _protocol_error(ws, "Cannot commit an empty audio utterance", message_type)
                    continue
                current_id = utterance_id
                current_queue = queue
                current_worker = worker
                if not current_worker.done():
                    await current_queue.put(None)
                succeeded = False
                try:
                    succeeded = await current_worker
                except asyncio.CancelledError:
                    raise
                finally:
                    queue = None
                    worker = None
                    utterance_id = None
                    utterance_bytes = 0
                    audio_started = False
                if succeeded:
                    await _send(
                        ws, "audio.committed",
                        session_id=session_id, utterance_id=current_id,
                    )

            elif message_type == "audio.clear":
                await stop_worker(cancel=True)
                await _send(ws, "audio.cleared", session_id=session_id)

            elif message_type == "session.close":
                await stop_worker(cancel=True)
                await _send(ws, "session.closed", session_id=session_id)
                await ws.close(code=1000)
                close_sent = True
                return

            else:
                await _protocol_error(ws, f"Unknown message type '{message_type}'", message_type)

    except WebSocketDisconnect:
        pass
    finally:
        await stop_worker(cancel=True)
        if not close_sent:
            try:
                await ws.close()
            except Exception:
                pass

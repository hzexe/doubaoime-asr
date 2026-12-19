"""OpenAI Realtime API compatible WebSocket transport for streaming ASR.

This module implements the OpenAI Realtime event contract over WebSocket for
a transcription-only session.  The upstream Doubao IME wire protocol (device
auth, Opus frames, Protobuf ``AsrRequest``/``AsrResponse``) stays encapsulated
in the SDK adapter and is never exposed to clients.

Supported subset: session lifecycle, input audio buffer, VAD events mirrored
from the upstream engine, and input audio transcription events.  Audio output
and model response generation are intentionally out of scope: this is an ASR
service, not a speech-to-speech voice agent.

Non-standard additions are marked as extensions in docs/realtime-websocket.md
and are ignored by standard OpenAI Realtime clients.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import os
import tempfile
import uuid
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

PCM_FORMAT = "pcm16"
PCM_SAMPLE_RATE = ASR_SAMPLE_RATE
PCM_CHANNELS = ASR_CHANNELS
REALTIME_MODEL = os.environ.get("REALTIME_MODEL", "doubao-asr-realtime")


def _id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:24]}"


def _error_object(
    message: str,
    *,
    error_type: str = "server_error",
    code: str | int | None = None,
    param: str | None = None,
    event_id: str | None = None,
    source: str | None = None,
    retryable: bool = False,
    exception_type: str | None = None,
) -> dict[str, Any]:
    """Build an OpenAI Realtime error object, keeping project diagnostics as extensions."""
    result: dict[str, Any] = {
        "type": error_type,
        "code": code,
        "message": message,
        "param": param,
        "event_id": event_id,
    }
    if source is not None:
        result["source"] = source
    if retryable:
        result["retryable"] = True
    if exception_type:
        result["exception_type"] = exception_type
    return result


async def _send(ws: WebSocket, event_type: str, **fields: Any) -> None:
    await ws.send_json({"type": event_type, "event_id": _id("evt"), **fields})


async def _send_error(
    ws: WebSocket,
    message: str,
    *,
    error_type: str = "invalid_request_error",
    code: str | int | None = None,
    param: str | None = None,
    related_event_id: str | None = None,
    source: str | None = None,
    retryable: bool = False,
    exception_type: str | None = None,
) -> None:
    await _send(
        ws,
        "error",
        error=_error_object(
            message,
            error_type=error_type,
            code=code,
            param=param,
            event_id=related_event_id,
            source=source,
            retryable=retryable,
            exception_type=exception_type,
        ),
    )


def _session_object(session_id: str, audio_config: dict[str, Any]) -> dict[str, Any]:
    """OpenAI Realtime session object plus project audio-contract extensions."""
    return {
        "id": session_id,
        "object": "realtime.session",
        "type": "realtime",
        "model": REALTIME_MODEL,
        "modalities": ["text"],
        "instructions": "Transcribe the user's audio. This service has no audio output.",
        "voice": None,
        "input_audio_format": PCM_FORMAT,
        "output_audio_format": None,
        "input_audio_transcription": {"model": REALTIME_MODEL},
        "turn_detection": None,
        "tools": [],
        "tool_choice": "none",
        "audio": dict(audio_config),
        "max_chunk_bytes": MAX_WS_CHUNK_BYTES,
        "max_utterance_bytes": MAX_WS_UTTERANCE_BYTES,
    }


def _conversation_object(conversation_id: str) -> dict[str, Any]:
    return {"id": conversation_id, "object": "conversation"}


def _input_audio_item(item_id: str, transcript: str | None = None) -> dict[str, Any]:
    return {
        "id": item_id,
        "object": "realtime.item",
        "type": "message",
        "role": "user",
        "status": "completed",
        "content": [
            {
                "type": "input_audio",
                "transcript": transcript,
            }
        ],
    }


async def handle_realtime_asr(
    ws: WebSocket,
    engine_factory: Callable[[], Any],
    *,
    configured_api_key: str,
    query_api_key: str | None = None,
    scheduler: TaskScheduler | None = None,
) -> None:
    """Serve one OpenAI Realtime style connection; each commit owns one upstream SDK session."""
    scheduler = scheduler or TaskScheduler()

    requested_protocols = [
        protocol.strip()
        for protocol in ws.headers.get("sec-websocket-protocol", "").split(",")
        if protocol.strip()
    ]

    key = query_api_key
    if not key:
        authorization = ws.headers.get("authorization", "")
        if authorization.startswith("Bearer "):
            key = authorization[7:]
    if not key:
        for protocol in requested_protocols:
            if protocol.startswith("openai-insecure-api-key."):
                key = protocol.split(".", 1)[1]
                break
    if configured_api_key and key != configured_api_key:
        await ws.close(code=4401, reason="Invalid or missing API key")
        return

    if "realtime" in requested_protocols:
        await ws.accept(subprotocol="realtime")
    else:
        await ws.accept()

    session_id = _id("sess")
    conversation_id = _id("conv")
    audio_config: dict[str, Any] = {
        "format": PCM_FORMAT,
        "sample_rate": PCM_SAMPLE_RATE,
        "channels": PCM_CHANNELS,
    }
    transcription_enabled = True
    queue: asyncio.Queue[bytes | None] | None = None
    worker: asyncio.Task | None = None
    item_id: str | None = None
    item_bytes = 0
    audio_started = False
    # Upstream produces PARTIAL while audio is still streaming. OpenAI Realtime
    # starts transcription only after the buffer is committed, so hold early
    # transcription events and flush them in commit order.
    pending_transcription: list[tuple[str, dict[str, Any]]] = []
    buffer_committed = False

    async def audio_source(source_queue: asyncio.Queue[bytes | None]) -> AsyncIterator[bytes]:
        while True:
            try:
                chunk = await asyncio.wait_for(
                    source_queue.get(), timeout=AUDIO_IDLE_TIMEOUT_SECONDS
                )
            except asyncio.TimeoutError as exc:
                raise TimeoutError("Timed out waiting for more audio or input_audio_buffer.commit") from exc
            if chunk is None:
                return
            yield chunk

    async def stop_worker(*, cancel: bool) -> None:
        nonlocal queue, worker, item_id, item_bytes, audio_started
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
        item_id = None
        item_bytes = 0
        audio_started = False

    async def run_utterance(
        source_queue: asyncio.Queue[bytes | None], current_item_id: str
    ) -> bool:
        from doubaoime_asr.engine import EngineEventType

        failed = False
        terminal_seen = False
        source_finished = False
        speech_started_sent = False
        last_transcript = ""
        acquired = False
        spool = tempfile.SpooledTemporaryFile(max_size=1024 * 1024, mode="w+b")
        acquire_task = asyncio.create_task(scheduler.acquire())

        async def emit_transcription(event_type: str, **fields: Any) -> None:
            if buffer_committed:
                await _send(ws, event_type, **fields)
            else:
                pending_transcription.append((event_type, fields))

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
            while not acquire_task.done():
                remaining = AUDIO_IDLE_TIMEOUT_SECONDS - (loop.time() - last_audio_at)
                if remaining <= 0:
                    raise TimeoutError("Timed out waiting for more audio or input_audio_buffer.commit")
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
                    speech_started_sent = True
                    await _send(
                        ws, "input_audio_buffer.speech_started",
                        item_id=current_item_id, audio_start_ms=0,
                    )
                elif event.type is EngineEventType.PARTIAL:
                    # Upstream PARTIAL is a full snapshot, not a guaranteed delta.
                    if transcription_enabled:
                        text = event.text or ""
                        if text.startswith(last_transcript):
                            delta = text[len(last_transcript):]
                        else:
                            delta = text
                        last_transcript = text
                        await emit_transcription(
                            "conversation.item.input_audio_transcription.delta",
                            item_id=current_item_id, content_index=0,
                            delta=delta, snapshot=text,
                        )
                elif event.type is EngineEventType.FINAL:
                    if transcription_enabled:
                        await emit_transcription(
                            "conversation.item.input_audio_transcription.completed",
                            item_id=current_item_id, content_index=0,
                            transcript=event.text or "",
                        )
                    last_transcript = ""
                elif event.type is EngineEventType.SESSION_FINISHED:
                    terminal_seen = True
                    if speech_started_sent:
                        await _send(
                            ws, "input_audio_buffer.speech_stopped",
                            item_id=current_item_id, audio_end_ms=0,
                        )
                        speech_started_sent = False
                elif event.type is EngineEventType.ERROR:
                    failed = True
                    detail = event.error.to_public_dict() if event.error else {
                        "message": "ASR engine failed", "source": "unknown"
                    }
                    if transcription_enabled:
                        await _send(
                            ws, "conversation.item.input_audio_transcription.failed",
                            item_id=current_item_id, content_index=0,
                            error=_error_object(
                                detail.get("message", "ASR transcription failed"),
                                error_type="server_error",
                                code=detail.get("code"),
                                source=detail.get("source"),
                                retryable=bool(detail.get("retryable")),
                                exception_type=detail.get("exception_type"),
                            ),
                        )
                    await _send_error(
                        ws, detail.get("message", "ASR engine failed"),
                        error_type="server_error",
                        code=detail.get("code"),
                        source=detail.get("source"),
                        retryable=bool(detail.get("retryable")),
                        exception_type=detail.get("exception_type"),
                    )
                    break
            if not terminal_seen and not failed:
                failed = True
                await _send_error(
                    ws, "ASR stream ended without a terminal event",
                    error_type="server_error", source="unknown",
                )
        except (SchedulerQueueFull, SchedulerQueueTimeout) as exc:
            failed = True
            await _send_error(ws, str(exc), error_type="server_error", source="scheduler")
            await discard_until_commit()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failed = True
            try:
                await _send_error(
                    ws,
                    (
                        "Timed out waiting for more audio or input_audio_buffer.commit"
                        if isinstance(exc, TimeoutError)
                        else "ASR engine request failed"
                    ),
                    error_type="server_error",
                    source="unknown",
                    exception_type=f"{type(exc).__module__}.{type(exc).__qualname__}",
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
        nonlocal queue, worker, item_id, item_bytes, audio_started, buffer_committed
        if not chunk:
            await _send_error(ws, "Audio chunk must not be empty", param="audio")
            return
        if len(chunk) > MAX_WS_CHUNK_BYTES:
            await _send_error(
                ws, f"Audio chunk exceeds {MAX_WS_CHUNK_BYTES} bytes", param="audio"
            )
            return
        if len(chunk) % 2:
            await _send_error(
                ws, "PCM16 audio chunks must contain an even number of bytes", param="audio"
            )
            return
        if worker is not None and worker.done():
            try:
                await worker
            except Exception:
                pass
            queue = None
            worker = None
            item_id = None
            item_bytes = 0
            audio_started = False
        if queue is None:
            queue = asyncio.Queue(maxsize=AUDIO_QUEUE_CHUNKS)
            item_id = _id("item")
            item_bytes = 0
            audio_started = False
            buffer_committed = False
            pending_transcription.clear()
            worker = asyncio.create_task(run_utterance(queue, item_id))
        if item_bytes + len(chunk) > MAX_WS_UTTERANCE_BYTES:
            await _send_error(
                ws, f"Utterance exceeds {MAX_WS_UTTERANCE_BYTES} bytes", param="audio"
            )
            await stop_worker(cancel=True)
            return
        item_bytes += len(chunk)
        audio_started = True
        await queue.put(chunk)

    await _send(
        ws, "session.created",
        session=_session_object(session_id, audio_config),
    )
    await _send(
        ws, "conversation.created",
        conversation=_conversation_object(conversation_id),
    )

    close_sent = False
    try:
        while True:
            try:
                raw = await asyncio.wait_for(ws.receive(), timeout=WS_IDLE_TIMEOUT_SECONDS)
            except asyncio.TimeoutError:
                await _send_error(ws, "WebSocket connection idle timeout")
                await ws.close(code=4408, reason="Idle timeout")
                close_sent = True
                break
            if raw["type"] == "websocket.disconnect":
                break

            if raw.get("bytes") is not None:
                # Extension: raw PCM16 frames, equivalent to input_audio_buffer.append.
                await append_audio(raw["bytes"])
                continue

            text = raw.get("text")
            if text is None:
                continue
            try:
                message = json.loads(text)
            except (json.JSONDecodeError, TypeError):
                await _send_error(ws, "Message must be a valid JSON object")
                continue
            if not isinstance(message, dict) or not isinstance(message.get("type"), str):
                await _send_error(ws, "Message must be an object with a string 'type'")
                continue

            message_type = message["type"]
            related_event_id = message.get("event_id")

            if message_type == "session.update":
                session = message.get("session")
                if not isinstance(session, dict):
                    await _send_error(
                        ws, "'session' must be an object", param="session",
                        related_event_id=related_event_id,
                    )
                    continue
                allowed_session_keys = {
                    "type", "model", "modalities", "instructions", "voice",
                    "input_audio_format", "output_audio_format",
                    "input_audio_transcription", "turn_detection", "tools",
                    "tool_choice", "sample_rate", "channels",
                }
                unknown = set(session) - allowed_session_keys
                if unknown:
                    await _send_error(
                        ws, f"Unsupported session settings: {', '.join(sorted(unknown))}",
                        param="session", related_event_id=related_event_id,
                    )
                    continue
                if session.get("input_audio_format", PCM_FORMAT) != PCM_FORMAT:
                    await _send_error(
                        ws,
                        "Only pcm16 (16 kHz mono signed 16-bit little-endian) is supported",
                        param="session.input_audio_format",
                        related_event_id=related_event_id,
                    )
                    continue
                if session.get("sample_rate", PCM_SAMPLE_RATE) != PCM_SAMPLE_RATE:
                    await _send_error(
                        ws, "Only 16000 Hz sample rate is supported",
                        param="session.sample_rate", related_event_id=related_event_id,
                    )
                    continue
                if session.get("channels", PCM_CHANNELS) != PCM_CHANNELS:
                    await _send_error(
                        ws, "Only mono audio is supported",
                        param="session.channels", related_event_id=related_event_id,
                    )
                    continue
                if "input_audio_transcription" in session:
                    value = session["input_audio_transcription"]
                    if value is not None and not isinstance(value, dict):
                        await _send_error(
                            ws, "'input_audio_transcription' must be an object or null",
                            param="session.input_audio_transcription",
                            related_event_id=related_event_id,
                        )
                        continue
                    transcription_enabled = value is not None
                await _send(
                    ws, "session.updated",
                    session=_session_object(session_id, audio_config),
                )

            elif message_type == "input_audio_buffer.append":
                encoded = message.get("audio")
                if not isinstance(encoded, str):
                    await _send_error(
                        ws, "'audio' must be a base64 string", param="audio",
                        related_event_id=related_event_id,
                    )
                    continue
                max_encoded_bytes = ((MAX_WS_CHUNK_BYTES + 2) // 3) * 4
                if len(encoded) > max_encoded_bytes:
                    await _send_error(
                        ws, f"Encoded audio chunk exceeds the {MAX_WS_CHUNK_BYTES}-byte limit",
                        param="audio", related_event_id=related_event_id,
                    )
                    continue
                try:
                    chunk = base64.b64decode(encoded, validate=True)
                except (binascii.Error, ValueError):
                    await _send_error(
                        ws, "'audio' is not valid base64", param="audio",
                        related_event_id=related_event_id,
                    )
                    continue
                await append_audio(chunk)

            elif message_type == "input_audio_buffer.commit":
                if queue is None or not audio_started or worker is None:
                    await _send_error(
                        ws, "Cannot commit an empty input audio buffer",
                        related_event_id=related_event_id,
                    )
                    continue
                current_id = item_id
                current_queue = queue
                current_worker = worker
                await _send(
                    ws, "input_audio_buffer.committed",
                    item_id=current_id, previous_item_id=None,
                )
                await _send(
                    ws, "conversation.item.created",
                    item=_input_audio_item(current_id), previous_item_id=None,
                )
                buffer_committed = True
                for event_type, fields in pending_transcription:
                    await _send(ws, event_type, **fields)
                pending_transcription.clear()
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
                    item_id = None
                    item_bytes = 0
                    audio_started = False
                if succeeded:
                    await _send(
                        ws, "conversation.item.done",
                        item=_input_audio_item(current_id), previous_item_id=None,
                    )

            elif message_type == "input_audio_buffer.clear":
                await stop_worker(cancel=True)
                await _send(ws, "input_audio_buffer.cleared")

            elif message_type == "session.close":
                # Extension: graceful close; OpenAI clients close the socket directly.
                await stop_worker(cancel=True)
                await _send(ws, "session.closed")
                await ws.close(code=1000)
                close_sent = True
                return

            elif message_type in ("response.create", "response.cancel"):
                await _send_error(
                    ws,
                    "This transcription-only service does not generate model responses",
                    error_type="invalid_request_error",
                    param=message_type,
                    related_event_id=related_event_id,
                )

            else:
                await _send_error(
                    ws, f"Unknown event type '{message_type}'",
                    param="type", related_event_id=related_event_id,
                )

    except WebSocketDisconnect:
        pass
    finally:
        await stop_worker(cancel=True)
        if not close_sent:
            try:
                await ws.close()
            except Exception:
                pass

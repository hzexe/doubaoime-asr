"""Doubao IME ASR service.

The file endpoint implements a deliberately bounded faster-whisper-style
transcription contract. The realtime WebSocket is a service protocol, not an
OpenAI Realtime compatibility claim.
"""

import asyncio
import base64
import json
import os
import tempfile
import time
import uuid
from pathlib import Path

from fastapi import (
    FastAPI,
    File,
    Form,
    HTTPException,
    Query,
    Security,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
import uvicorn

app = FastAPI(title="Doubao IME ASR")

API_KEY = os.environ.get("API_KEY", "")
CREDENTIAL_PATH = os.environ.get("CREDENTIAL_PATH", "./credentials.json")
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8000"))
MAX_UPLOAD_BYTES = int(os.environ.get("MAX_UPLOAD_BYTES", str(25 * 1024 * 1024)))
UPLOAD_CHUNK_BYTES = 1024 * 1024
security = HTTPBearer(auto_error=False)


def verify_key(credentials: HTTPAuthorizationCredentials = Security(security)):
    """验证 Bearer Token"""
    if not API_KEY:
        return ""
    if credentials is None or credentials.credentials != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")
    return credentials.credentials


def _gen_id(prefix: str = "evt") -> str:
    return f"{prefix}_{uuid.uuid4().hex[:24]}"


_engine = None


def get_engine():
    """获取 SDK 无关的 ASR engine adapter 单例。"""
    global _engine
    if _engine is None:
        from doubaoime_asr.engine import create_engine

        _engine = create_engine(credential_path=CREDENTIAL_PATH)
    return _engine

def build_session_object(
    model: str,
    input_format: str = "audio/pcm",
    rate: int = 24000,
    language: str = "zh",
) -> dict:
    """构建 OpenAI Realtime 转写会话配置（不含 id/object，由调用方补充）"""
    return {
        "model": model,
        "modalities": ["text"],
        "audio": {
            "input": {
                "format": {"type": input_format, "rate": rate},
                "noise_reduction": {"type": "near_field"},
                "transcription": {
                    "model": model,
                    "language": language,
                    "prompt": "",
                },
                "turn_detection": {
                    "type": "server_vad",
                    "threshold": 0.5,
                    "prefix_padding_ms": 300,
                    "silence_duration_ms": 500,
                },
            },
        },
        "input_audio_format": "pcm16",
        "input_audio_transcription": {"model": model},
        "turn_detection": {
            "type": "server_vad",
            "threshold": 0.5,
            "prefix_padding_ms": 300,
            "silence_duration_ms": 500,
        },
    }


# ── 基础路由 ──────────────────────────────────────────────


@app.get("/healthz")
async def healthz():
    """进程存活探针；不触发设备注册或上游网络请求。"""
    return {"status": "ok", "service": "doubaoime-asr"}


@app.get("/readyz")
async def readyz():
    """应用就绪探针；表示 HTTP 路由已加载，不代表豆包上游可用。"""
    return {"status": "ready", "service": "doubaoime-asr"}


@app.get("/")
async def root():
    return {
        "status": "ok",
        "service": "doubaoime-asr",
        "endpoints": ["/v1/audio/transcriptions", "/v1/realtime"],
    }

@app.get("/v1/models")
async def list_models(key: str = Security(verify_key)):
    return {
        "object": "list",
        "data": [
            {
                "id": "doubao-asr",
                "object": "model",
                "created": 1700000000,
                "owned_by": "bytedance",
            }
        ],
    }


# ── 非流式识别 ────────────────────────────────────────────


@app.post("/v1/audio/transcriptions")
async def transcribe(
    file: UploadFile = File(...),
    model: str = Form(default="doubao-asr"),
    language: str | None = Form(default=None),
    response_format: str = Form(default="json"),
    prompt: str | None = Form(default=None),
    temperature: float | None = Form(default=None),
    timestamp_granularities: list[str] | None = Form(default=None),
    key: str = Security(verify_key),
):
    """Transcribe an uploaded file using the supported faster-whisper-style subset."""
    if model != "doubao-asr":
        raise HTTPException(status_code=422, detail="Unsupported model; expected 'doubao-asr'")
    if language is not None:
        raise HTTPException(
            status_code=422,
            detail="language is not supported by the current Doubao IME SDK adapter",
        )
    if response_format not in {"json", "text"}:
        raise HTTPException(
            status_code=422,
            detail=(
                f"response_format '{response_format}' is not supported; "
                "only 'json' and 'text' are available because the engine does not expose timestamps"
            ),
        )
    if prompt not in (None, ""):
        raise HTTPException(status_code=422, detail="prompt is not supported by the current ASR engine")
    if temperature is not None:
        raise HTTPException(status_code=422, detail="temperature is not supported by the current ASR engine")
    if timestamp_granularities:
        raise HTTPException(
            status_code=422,
            detail="timestamp_granularities is not supported because the engine does not expose timestamps",
        )

    tmp_path = None
    total_bytes = 0
    try:
        suffix = Path(file.filename or "audio.wav").suffix or ".wav"
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as tmp:
            tmp_path = tmp.name
            while chunk := await file.read(UPLOAD_CHUNK_BYTES):
                total_bytes += len(chunk)
                if total_bytes > MAX_UPLOAD_BYTES:
                    raise HTTPException(
                        status_code=413,
                        detail=f"Uploaded audio exceeds the {MAX_UPLOAD_BYTES}-byte limit",
                    )
                tmp.write(chunk)

        if total_bytes == 0:
            raise HTTPException(status_code=422, detail="Uploaded audio file is empty")

        from doubaoime_asr.engine import EngineEventType

        result = ""
        async for event in get_engine().transcribe_file(tmp_path):
            if event.type is EngineEventType.FINAL:
                result = event.text
            elif event.type is EngineEventType.ERROR:
                detail = event.error.to_public_dict() if event.error else {
                    "message": "ASR engine failed", "source": "unknown"
                }
                raise HTTPException(status_code=502, detail=detail)

        if response_format == "text":
            return PlainTextResponse(result)
        return JSONResponse({"text": result})
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=502, detail="ASR engine request failed")
    finally:
        await file.close()
        if tmp_path is not None:
            Path(tmp_path).unlink(missing_ok=True)
# ── 转写会话创建 ──────────────────────────────────────────


@app.post("/v1/realtime/transcription_sessions")
async def create_transcription_session(key: str = Security(verify_key)):
    """创建转写会话，返回 client_secret 供 WebSocket 认证"""
    session_id = _gen_id("sess")
    return JSONResponse({
        "id": session_id,
        "object": "realtime.transcription_session",
        "model": "doubao-asr",
        "client_secret": {
            "value": API_KEY,
            "expires_at": int(time.time()) + 3600,
        },
        **build_session_object("doubao-asr"),
    })


# ── 实时流式识别 WebSocket ────────────────────────────────


@app.websocket("/v1/realtime")
async def realtime_asr(
    ws: WebSocket,
    model: str = Query(default="doubao-asr"),
    api_key: str = Query(default=None),
    intent: str = Query(default="transcription"),
):
    """
    OpenAI Realtime API 兼容的 WebSocket 端点

    客户端事件：
      input_audio_buffer.append / commit / clear
      session.update / transcription_session.update
    服务端事件：
      session.created / updated
      input_audio_buffer.speech_started / speech_stopped / committed / cleared
      conversation.item.input_audio_transcription.delta / completed / failed
      error
    """
    # ── 认证 ──
    key = api_key
    if not key:
        auth_header = ws.headers.get("authorization", "")
        if auth_header.startswith("Bearer "):
            key = auth_header[7:]
    if not key:
        protocol = ws.headers.get("sec-websocket-protocol", "")
        known_protocols = {"realtime", "openai-realtime", "openai-beta.realtime-v1"}
        for p in (x.strip() for x in protocol.split(",")):
            if p and p not in known_protocols:
                key = p
                break

    if API_KEY and key != API_KEY:
        await ws.close(code=4001, reason="Invalid or missing API key")
        return

    # ── 子协议协商 ──
    subprotocol = None
    supported = ("openai-beta.realtime-v1", "openai-realtime", "realtime")
    requested = [x.strip() for x in ws.headers.get("sec-websocket-protocol", "").split(",") if x.strip()]
    for sp in supported:
        if sp in requested:
            subprotocol = sp
            break
    await ws.accept(subprotocol=subprotocol)

    # ── 会话状态 ──
    session_id = _gen_id("sess")
    current_item_id = _gen_id("item")
    total_audio_ms = 0
    audio_start_ts = 0
    input_rate = 24000
    language = "zh"

    await ws.send_json({
        "event_id": _gen_id(),
        "type": "session.created",
        "session": {
            "id": session_id,
            "object": "realtime.session",
            "type": "transcription",
            **build_session_object(model, rate=input_rate, language=language),
        },
    })

    audio_queue: asyncio.Queue = asyncio.Queue(maxsize=1000)
    stop_event = asyncio.Event()
    transcription_task = None

    async def audio_producer():
        """从队列中读取音频块，供 transcribe_realtime 消费"""
        while not stop_event.is_set():
            try:
                chunk = await asyncio.wait_for(audio_queue.get(), timeout=60.0)
                if chunk is None:
                    break
                yield chunk
            except asyncio.TimeoutError:
                continue

    async def run_transcription():
        """运行实时转写，将统一事件映射为 WebSocket 事件。"""
        nonlocal current_item_id, audio_start_ts, total_audio_ms
        try:
            from doubaoime_asr.engine import EngineEventType

            content_index = 0
            previous_text = ""
            previous_item_id = None

            async for response in get_engine().transcribe_stream(audio_producer()):
                try:
                    if response.type is EngineEventType.VAD_START:
                        current_item_id = _gen_id("item")
                        audio_start_ts = total_audio_ms
                        previous_text = ""
                        await ws.send_json({
                            "event_id": _gen_id(),
                            "type": "input_audio_buffer.speech_started",
                            "audio_start_ms": audio_start_ts,
                            "item_id": current_item_id,
                        })

                    elif response.type is EngineEventType.PARTIAL:
                        full_text = response.text or ""
                        if full_text.startswith(previous_text):
                            delta = full_text[len(previous_text):]
                            previous_text = full_text
                            if delta:
                                await ws.send_json({
                                    "event_id": _gen_id(),
                                    "type": "conversation.item.input_audio_transcription.delta",
                                    "item_id": current_item_id,
                                    "content_index": content_index,
                                    "delta": delta,
                                })
                        else:
                            # SDK 没有提供可验证的 replace/offset 语义；保留最新快照，等待 final。
                            previous_text = full_text

                    elif response.type is EngineEventType.FINAL:
                        await ws.send_json({
                            "event_id": _gen_id(),
                            "type": "input_audio_buffer.committed",
                            "item_id": current_item_id,
                            "previous_item_id": previous_item_id,
                        })
                        await ws.send_json({
                            "event_id": _gen_id(),
                            "type": "conversation.item.input_audio_transcription.completed",
                            "item_id": current_item_id,
                            "content_index": content_index,
                            "transcript": response.text,
                        })
                        previous_item_id = current_item_id
                        current_item_id = _gen_id("item")
                        content_index += 1
                        previous_text = ""

                    elif response.type is EngineEventType.SESSION_FINISHED:
                        if previous_text:
                            await ws.send_json({
                                "event_id": _gen_id(),
                                "type": "input_audio_buffer.committed",
                                "item_id": current_item_id,
                                "previous_item_id": previous_item_id,
                            })
                            await ws.send_json({
                                "event_id": _gen_id(),
                                "type": "conversation.item.input_audio_transcription.completed",
                                "item_id": current_item_id,
                                "content_index": content_index,
                                "transcript": previous_text,
                            })

                        await ws.send_json({
                            "event_id": _gen_id(),
                            "type": "input_audio_buffer.speech_stopped",
                            "audio_end_ms": total_audio_ms,
                            "item_id": current_item_id,
                        })

                    elif response.type is EngineEventType.ERROR:
                        error = response.error.to_public_dict() if response.error else {
                            "message": "ASR engine failed", "source": "unknown"
                        }
                        await ws.send_json({
                            "event_id": _gen_id(),
                            "type": "conversation.item.input_audio_transcription.failed",
                            "item_id": current_item_id,
                            "content_index": content_index,
                            "error": {"type": "transcription_error", **error},
                        })

                except Exception:
                    break
        except Exception as exc:
            try:
                await ws.send_json({
                    "event_id": _gen_id(),
                    "type": "error",
                    "error": {
                        "type": "server_error",
                        "code": "internal_error",
                        "message": str(exc),
                    },
                })
            except Exception:
                pass
    try:
        transcription_task = asyncio.create_task(run_transcription())

        while True:
            try:
                raw = await ws.receive()
            except WebSocketDisconnect:
                break

            if raw["type"] == "websocket.disconnect":
                break

            # 二进制音频帧
            if "bytes" in raw:
                await audio_queue.put(raw["bytes"])
                bytes_per_ms = (input_rate * 2) / 1000
                total_audio_ms += int(len(raw["bytes"]) / bytes_per_ms)
                continue

            if "text" not in raw:
                continue

            try:
                msg = json.loads(raw["text"])
            except json.JSONDecodeError:
                await ws.send_json({
                    "event_id": _gen_id(),
                    "type": "error",
                    "error": {
                        "type": "invalid_request_error",
                        "code": "invalid_json",
                        "message": "Failed to parse JSON message",
                    },
                })
                continue

            msg_type = msg.get("type", "")

            if msg_type == "input_audio_buffer.append":
                audio_b64 = msg.get("audio", "")
                if audio_b64:
                    try:
                        audio_bytes = base64.b64decode(audio_b64)
                        await audio_queue.put(audio_bytes)
                        bytes_per_ms = (input_rate * 2) / 1000
                        total_audio_ms += int(len(audio_bytes) / bytes_per_ms)
                    except Exception:
                        pass

            elif msg_type == "input_audio_buffer.commit":
                await audio_queue.put(None)
                # committed 由 SESSION_FINISHED 统一发送，避免重复

            elif msg_type == "input_audio_buffer.clear":
                while not audio_queue.empty():
                    try:
                        audio_queue.get_nowait()
                    except asyncio.QueueEmpty:
                        break
                await ws.send_json({
                    "event_id": _gen_id(),
                    "type": "input_audio_buffer.cleared",
                })

            elif msg_type in ("session.update", "transcription_session.update"):
                session_data = msg.get("session", {})
                audio_input = session_data.get("audio", {}).get("input", {})
                if audio_input:
                    fmt = audio_input.get("format", {})
                    if "rate" in fmt:
                        input_rate = fmt["rate"]
                    tcfg = audio_input.get("transcription", {})
                    if "language" in tcfg:
                        language = tcfg["language"]
                if "input_audio_transcription" in session_data:
                    tcfg = session_data["input_audio_transcription"]
                    if "language" in tcfg:
                        language = tcfg["language"]

                await ws.send_json({
                    "event_id": _gen_id(),
                    "type": "session.updated",
                    "session": {
                        "id": session_id,
                        "object": "realtime.session",
                        "type": "transcription",
                        **build_session_object(
                            model, rate=input_rate, language=language
                        ),
                    },
                })

            elif msg_type == "response.create":
                await ws.send_json({
                    "event_id": _gen_id(),
                    "type": "response.created",
                })

    except WebSocketDisconnect:
        pass
    except Exception as e:
        try:
            await ws.send_json({
                "event_id": _gen_id(),
                "type": "error",
                "error": {
                    "type": "server_error",
                    "code": "internal_error",
                    "message": str(e),
                },
            })
        except Exception:
            pass
    finally:
        stop_event.set()
        await audio_queue.put(None)
        if transcription_task:
            transcription_task.cancel()
            try:
                await transcription_task
            except (asyncio.CancelledError, Exception):
                pass
        try:
            await ws.close()
        except Exception:
            pass


if __name__ == "__main__":
    uvicorn.run(app, host=HOST, port=PORT)
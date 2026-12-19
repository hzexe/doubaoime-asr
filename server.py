"""Doubao IME ASR service.

The file endpoint implements a deliberately bounded faster-whisper-style
transcription contract. The realtime WebSocket implements an OpenAI Realtime
API compatible event contract for a transcription-only session.
"""

import logging
import os
import tempfile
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
)
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from dotenv import load_dotenv
import uvicorn
from doubaoime_asr.websocket_api import handle_realtime_asr
from doubaoime_asr.scheduler import SchedulerQueueFull, SchedulerQueueTimeout, TaskScheduler

app = FastAPI(title="Doubao IME ASR")

logger = logging.getLogger(__name__)

# 与 Docker Compose 的 env_file 行为保持一致：本地运行也会读取项目根目录的
# .env。已存在的进程环境变量优先级更高（load_dotenv 默认不覆盖），因此容器
# 注入的 env_file 值和 shell/IDE 显式设置的变量不会被 .env 改写。
load_dotenv()

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

API_KEY = os.environ.get("API_KEY", "")
CREDENTIAL_PATH = os.environ.get("CREDENTIAL_PATH", "./credentials.json")
HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8000"))
MAX_UPLOAD_BYTES = int(os.environ.get("MAX_UPLOAD_BYTES", str(25 * 1024 * 1024)))
UPLOAD_CHUNK_BYTES = 1024 * 1024
ASR_MAX_CONCURRENCY = int(os.environ.get("ASR_MAX_CONCURRENCY", "1"))
ASR_MAX_QUEUE = int(os.environ.get("ASR_MAX_QUEUE", "32"))
ASR_QUEUE_TIMEOUT_SECONDS = float(os.environ.get("ASR_QUEUE_TIMEOUT_SECONDS", "30"))
security = HTTPBearer(auto_error=False)


def verify_key(credentials: HTTPAuthorizationCredentials = Security(security)):
    """验证 Bearer Token"""
    if not API_KEY:
        return ""
    if credentials is None or credentials.credentials != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")
    return credentials.credentials




_engine = None
_scheduler = None


def get_engine():
    """获取 SDK 无关的 ASR engine adapter 单例。"""
    global _engine
    if _engine is None:
        from doubaoime_asr.engine import create_engine

        _engine = create_engine(credential_path=CREDENTIAL_PATH)
    return _engine


def get_scheduler() -> TaskScheduler:
    """获取当前进程共享的 FIFO ASR 调度器。"""
    global _scheduler
    if _scheduler is None:
        _scheduler = TaskScheduler(
            max_concurrency=ASR_MAX_CONCURRENCY,
            max_queue=ASR_MAX_QUEUE,
            queue_timeout_seconds=ASR_QUEUE_TIMEOUT_SECONDS,
        )
    return _scheduler


def _warn_ignored_compat_param(name: str, value) -> None:
    """为兼容其它客户端而忽略不支持的参数时，记录一条告警日志。

    language / prompt / temperature 不属于当前 Doubao IME SDK adapter 实现的
    识别子集。为了兼容把 OpenAI Audio 风格参数一并转发过来的客户端，这里不再
    返回 422，而是接受传值、忽略它，并在控制台/日志中明确告警——静默丢弃会掩盖
    客户端的无效配置，直接报 422 又会中断本来可以正常识别的调用。
    """
    logger.warning(
        "Ignoring compatibility parameter '%s'=%r: unsupported by the current ASR engine",
        name,
        value,
    )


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

    # 兼容其它客户端：language / prompt / temperature 允许传值但被忽略，仅告警。
    # 这三个参数底层 SDK 均不支持（详见 _warn_ignored_compat_param 的注释），
    # 不再因它们返回 422，避免客户端的无害透传中断识别请求。
    if language is not None:
        _warn_ignored_compat_param("language", language)
    if prompt not in (None, ""):
        _warn_ignored_compat_param("prompt", prompt)
    if temperature is not None:
        _warn_ignored_compat_param("temperature", temperature)

    if response_format not in {"json", "text"}:
        raise HTTPException(
            status_code=422,
            detail=(
                f"response_format '{response_format}' is not supported; "
                "only 'json' and 'text' are available because the engine does not expose timestamps"
            ),
        )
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

        result_parts: list[str] = []
        async with get_scheduler().slot():
            async for event in get_engine().transcribe_file(tmp_path):
                if event.type is EngineEventType.FINAL:
                    # 长音频按 VAD 分段输出多个 FINAL 事件，逐段拼接而非覆盖。
                    result_parts.append(event.text or "")
                elif event.type is EngineEventType.ERROR:
                    detail = event.error.to_public_dict() if event.error else {
                        "message": "ASR engine failed", "source": "unknown"
                    }
                    raise HTTPException(status_code=502, detail=detail)
        result = "".join(result_parts)
        if response_format == "text":
            return PlainTextResponse(result)
        return JSONResponse({"text": result})
    except HTTPException:
        raise
    except (SchedulerQueueFull, SchedulerQueueTimeout) as exc:
        raise HTTPException(
            status_code=503, detail=str(exc), headers={"Retry-After": "1"}
        ) from exc
    except Exception:
        raise HTTPException(status_code=502, detail="ASR engine request failed")
    finally:
        await file.close()
        if tmp_path is not None:
            Path(tmp_path).unlink(missing_ok=True)


@app.websocket("/v1/realtime")
async def realtime_asr(ws: WebSocket, api_key: str | None = Query(default=None)):
    """OpenAI Realtime compatible transcription session; see docs/realtime-websocket.md."""
    await handle_realtime_asr(
        ws, get_engine, configured_api_key=API_KEY, query_api_key=api_key,
        scheduler=get_scheduler(),
    )


if __name__ == "__main__":
    uvicorn.run(
        app, host=HOST, port=PORT,
        ws_max_size=128 * 1024,
        ws_ping_interval=20.0,
        ws_ping_timeout=20.0,
    )
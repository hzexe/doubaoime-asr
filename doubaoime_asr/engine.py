"""Stable internal ASR engine boundary.

The API layer depends on these normalized events, not on SDK response classes.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, AsyncIterator, Protocol, TypeAlias

from .config import ASRConfig

AudioInput: TypeAlias = str | Path | bytes


class EngineEventType(str, Enum):
    VAD_START = "vad_start"
    PARTIAL = "partial"
    FINAL = "final"
    SESSION_FINISHED = "session_finished"
    ERROR = "error"


@dataclass(frozen=True)
class EngineError:
    """Error information with its origin and original diagnostic object."""

    message: str
    source: str = "unknown"
    code: str | int | None = None
    exception_type: str | None = None
    retryable: bool = False
    raw: Any = field(default=None, repr=False, compare=False)

    def to_public_dict(self) -> dict[str, Any]:
        """Return safe, serializable diagnostics without inventing an error code."""
        result: dict[str, Any] = {
            "message": self.message,
            "source": self.source,
        }
        if self.code is not None:
            result["code"] = self.code
        if self.exception_type:
            result["exception_type"] = self.exception_type
        if self.retryable:
            result["retryable"] = True
        return result


@dataclass(frozen=True)
class EngineEvent:
    type: EngineEventType
    text: str = ""
    error: EngineError | None = None
    raw: Any = field(default=None, repr=False, compare=False)


class ASREngine(Protocol):
    """Adapter contract consumed by HTTP and WebSocket API handlers."""

    def transcribe_file(self, audio: AudioInput) -> AsyncIterator[EngineEvent]: ...

    def transcribe_stream(
        self, audio_source: AsyncIterator[bytes]
    ) -> AsyncIterator[EngineEvent]: ...


class DoubaoIMEEngine:
    """Normalize the existing Doubao IME SDK behind :class:`ASREngine`."""

    def __init__(self, config: ASRConfig | None = None, client_factory=None) -> None:
        self.config = config or ASRConfig()
        if client_factory is None:
            from .asr import DoubaoASR

            client_factory = DoubaoASR
        self._client_factory = client_factory

    async def transcribe_file(self, audio: AudioInput) -> AsyncIterator[EngineEvent]:
        async for event in self._run("transcribe_stream", audio):
            yield event

    async def transcribe_stream(
        self, audio_source: AsyncIterator[bytes]
    ) -> AsyncIterator[EngineEvent]:
        async for event in self._run("transcribe_realtime", audio_source):
            yield event

    async def _run(self, method_name: str, source) -> AsyncIterator[EngineEvent]:
        from .asr import ASRError, ResponseType, is_transient_asr_error

        terminal_event_seen = False
        try:
            async with self._client_factory(self.config) as client:
                sdk_stream = getattr(client, method_name)(source)
                try:
                    async for response in sdk_stream:
                        event = self._normalize_response(response, ResponseType)
                        if event is None:
                            continue
                        yield event
                        if event.type in (
                            EngineEventType.ERROR,
                            EngineEventType.SESSION_FINISHED,
                        ):
                            terminal_event_seen = True
                            break
                finally:
                    close = getattr(sdk_stream, "aclose", None)
                    if close is not None:
                        await close()
            if not terminal_event_seen:
                error = EngineError(
                    message="ASR stream ended without a terminal session event",
                    source="unknown",
                    raw={"method": method_name},
                )
                yield EngineEvent(type=EngineEventType.ERROR, error=error, raw=error.raw)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            if isinstance(exc, ASRError):
                error = EngineError(
                    message=str(exc) or "ASR SDK operation failed",
                    source="doubaoime_asr",
                    exception_type=f"{type(exc).__module__}.{type(exc).__qualname__}",
                    retryable=is_transient_asr_error(exc),
                    raw=exc.response if exc.response is not None else exc,
                )
            else:
                error = EngineError(
                    message=str(exc) or type(exc).__name__,
                    source="unknown",
                    exception_type=f"{type(exc).__module__}.{type(exc).__qualname__}",
                    raw=exc,
                )
            yield EngineEvent(type=EngineEventType.ERROR, error=error, raw=error.raw)
    @staticmethod
    def _normalize_response(response, response_type) -> EngineEvent | None:
        kind = response.type
        if kind in (response_type.TASK_STARTED, response_type.SESSION_STARTED,
                    response_type.HEARTBEAT):
            return None
        if kind == response_type.VAD_START:
            return EngineEvent(type=EngineEventType.VAD_START, raw=response)
        if kind == response_type.INTERIM_RESULT:
            return EngineEvent(
                type=EngineEventType.PARTIAL,
                text=response.text or "",
                raw=response,
            )
        if kind == response_type.FINAL_RESULT:
            return EngineEvent(
                type=EngineEventType.FINAL,
                text=response.text or "",
                raw=response,
            )
        if kind == response_type.SESSION_FINISHED:
            return EngineEvent(type=EngineEventType.SESSION_FINISHED, raw=response)
        if kind == response_type.ERROR:
            from .asr import is_transient_upstream_error

            error = EngineError(
                message=response.error_msg or "ASR SDK reported an error",
                source="doubaoime_asr",
                retryable=is_transient_upstream_error(response),
                raw=response,
            )
            return EngineEvent(type=EngineEventType.ERROR, error=error, raw=response)
        error = EngineError(
            message="ASR SDK returned an unrecognized response",
            source="doubaoime_asr",
            raw=response,
        )
        return EngineEvent(type=EngineEventType.ERROR, error=error, raw=response)


def create_engine(credential_path: str | Path | None = None) -> ASREngine:
    """Build the default SDK-backed adapter without exposing SDK config to callers."""
    return DoubaoIMEEngine(config=ASRConfig(credential_path=credential_path))

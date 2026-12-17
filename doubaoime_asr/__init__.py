from .asr import (
    DoubaoASR,
    ASRResponse,
    ASRResult,
    ASRAlternative,
    ASRWord,
    ASRExtra,
    OIDecodingInfo,
    ASRError,
    ResponseType,
    AudioChunk,
    transcribe,
    transcribe_stream,
    transcribe_realtime,
)
from .config import ASRConfig
from .engine import (
    ASREngine,
    DoubaoIMEEngine,
    EngineError,
    EngineEvent,
    EngineEventType,
)


def __getattr__(name):
    """Load optional NER functionality only when it is requested."""
    if name in {"NerResponse", "NerResult", "NerWord", "ner"}:
        from importlib import import_module

        module = import_module(".ner", __name__)
        return getattr(module, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = [
    "DoubaoASR",
    "ASRConfig",
    "ASRResponse",
    "ASRResult",
    "ASRAlternative",
    "ASRWord",
    "ASRExtra",
    "OIDecodingInfo",
    "ASRError",
    "ResponseType",
    "AudioChunk",
    "transcribe",
    "transcribe_stream",
    "transcribe_realtime",
    "ASREngine",
    "DoubaoIMEEngine",
    "EngineError",
    "EngineEvent",
    "EngineEventType",
    "NerResponse",
    "NerResult",
    "NerWord",
    "ner",
]
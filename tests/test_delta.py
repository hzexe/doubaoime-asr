"""Mock WebSocket smoke test for the API-to-engine event mapping.

Run with: python tests/test_delta.py
"""

import asyncio
import json
import sys
import socket
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from websockets.asyncio.client import connect as ws_connect

from doubaoime_asr.engine import EngineEvent, EngineEventType


MOCK_EVENTS = [
    EngineEvent(EngineEventType.VAD_START),
    EngineEvent(EngineEventType.PARTIAL, text="你"),
    EngineEvent(EngineEventType.PARTIAL, text="你好"),
    EngineEvent(EngineEventType.PARTIAL, text="你好世界"),
    EngineEvent(EngineEventType.FINAL, text="你好世界"),
    EngineEvent(EngineEventType.SESSION_FINISHED),
]


class MockEngine:
    async def transcribe_stream(self, audio_source):
        async for _chunk in audio_source:
            pass
        for event in MOCK_EVENTS:
            yield event
            await asyncio.sleep(0.01)


async def run_test():
    import uvicorn
    import server

    server.API_KEY = ""
    server._engine = MockEngine()

    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(128)
    sock.setblocking(False)
    port = sock.getsockname()[1]

    config = uvicorn.Config(
        server.app, host="127.0.0.1", port=port, log_level="warning"
    )
    srv = uvicorn.Server(config)
    task = asyncio.create_task(srv.serve(sockets=[sock]))
    await asyncio.sleep(0.5)
    try:
        deltas = []
        transcripts = []
        event_types = []

        async with ws_connect(f"ws://127.0.0.1:{port}/v1/realtime") as ws:
            created = json.loads(await ws.recv())
            await ws.send(json.dumps({
                "type": "input_audio_buffer.append",
                "audio": "AAAA",
            }))
            await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))

            while True:
                message = json.loads(await asyncio.wait_for(ws.recv(), timeout=3))
                event_type = message["type"]
                event_types.append(event_type)
                if event_type == "conversation.item.input_audio_transcription.delta":
                    deltas.append(message["delta"])
                elif event_type == "conversation.item.input_audio_transcription.completed":
                    transcripts.append(message["transcript"])
                elif event_type == "input_audio_buffer.speech_stopped":
                    break
                elif event_type == "error":
                    raise AssertionError(message)

        assert deltas == ["你", "好", "世界"], deltas
        assert transcripts == ["你好世界"], transcripts
        assert event_types.index("input_audio_buffer.committed") < event_types.index(
            "conversation.item.input_audio_transcription.completed"
        )
        print("API/engine WebSocket event mapping: passed")
    finally:
        srv.should_exit = True
        await task


if __name__ == "__main__":
    try:
        asyncio.run(run_test())
    except Exception as exc:
        print(f"API/engine WebSocket event mapping: failed: {exc}")
        sys.exit(1)

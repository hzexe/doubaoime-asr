"""Mock end-to-end smoke test for the project WebSocket protocol.

Run with: python tests/test_delta.py
"""

import asyncio
import json
import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from websockets.asyncio.client import connect as ws_connect

from doubaoime_asr.engine import EngineEvent, EngineEventType


class MockEngine:
    async def transcribe_stream(self, audio_source):
        yield EngineEvent(EngineEventType.VAD_START)
        async for _chunk in audio_source:
            yield EngineEvent(EngineEventType.PARTIAL, text="你好")
            yield EngineEvent(EngineEventType.PARTIAL, text="你好世界")
        yield EngineEvent(EngineEventType.FINAL, text="你好世界")
        yield EngineEvent(EngineEventType.SESSION_FINISHED)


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

    srv = uvicorn.Server(uvicorn.Config(server.app, host="127.0.0.1", port=port, log_level="warning"))
    task = asyncio.create_task(srv.serve(sockets=[sock]))
    await asyncio.sleep(0.5)
    try:
        partials = []
        finals = []
        async with ws_connect(f"ws://127.0.0.1:{port}/v1/realtime") as ws:
            ready = json.loads(await ws.recv())
            assert ready["type"] == "session.ready"
            await ws.send(b"\x00\x00" * 320)
            started = json.loads(await asyncio.wait_for(ws.recv(), timeout=3))
            assert started["type"] == "transcription.speech_started"
            await ws.send(json.dumps({"type": "audio.commit"}))

            while True:
                event = json.loads(await asyncio.wait_for(ws.recv(), timeout=3))
                if event["type"] == "transcription.partial":
                    partials.append(event["text"])
                elif event["type"] == "transcription.final":
                    finals.append(event["text"])
                elif event["type"] == "transcription.error":
                    raise AssertionError(event)
                elif event["type"] == "audio.committed":
                    break

        assert partials == ["你好", "你好世界"], partials
        assert finals == ["你好世界"], finals
        print("Project WebSocket protocol smoke test: passed")
    finally:
        srv.should_exit = True
        await task


if __name__ == "__main__":
    try:
        asyncio.run(run_test())
    except Exception as exc:
        print(f"Project WebSocket protocol smoke test: failed: {exc}")
        sys.exit(1)

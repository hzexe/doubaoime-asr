"""Mock end-to-end smoke test for the OpenAI Realtime compatible WebSocket protocol.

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
        deltas = []
        snapshots = []
        finals = []
        async with ws_connect(f"ws://127.0.0.1:{port}/v1/realtime") as ws:
            created = json.loads(await ws.recv())
            assert created["type"] == "session.created"
            greeting = json.loads(await ws.recv())
            assert greeting["type"] == "conversation.created"
            await ws.send(b"\x00\x00" * 320)
            started = json.loads(await asyncio.wait_for(ws.recv(), timeout=3))
            assert started["type"] == "input_audio_buffer.speech_started"
            await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))

            while True:
                event = json.loads(await asyncio.wait_for(ws.recv(), timeout=3))
                event_type = event["type"]
                if event_type == "conversation.item.input_audio_transcription.delta":
                    deltas.append(event["delta"])
                    snapshots.append(event["snapshot"])
                elif event_type == "conversation.item.input_audio_transcription.completed":
                    finals.append(event["transcript"])
                elif event_type == "error":
                    raise AssertionError(event)
                elif event_type == "conversation.item.done":
                    break

        assert deltas == ["你好", "世界"], deltas
        assert snapshots == ["你好", "你好世界"], snapshots
        assert finals == ["你好世界"], finals
        print("OpenAI Realtime compatible WebSocket smoke test: passed")
    finally:
        srv.should_exit = True
        await task


if __name__ == "__main__":
    try:
        asyncio.run(run_test())
    except Exception as exc:
        print(f"Project WebSocket protocol smoke test: failed: {exc}")
        sys.exit(1)

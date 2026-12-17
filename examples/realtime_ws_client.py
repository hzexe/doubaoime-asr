"""Send a raw 16 kHz mono PCM16 file to the project WebSocket protocol."""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from websockets.asyncio.client import connect


async def run(args: argparse.Namespace) -> None:
    audio = Path(args.pcm_file).read_bytes()
    if len(audio) % 2:
        raise ValueError("PCM16 file length must be an even number of bytes")
    chunk_bytes = args.chunk_ms * 16_000 * 2 // 1000
    if chunk_bytes <= 0:
        raise ValueError("--chunk-ms must be positive")
    if chunk_bytes % 2:
        chunk_bytes += 1

    headers = {"Authorization": f"Bearer {args.api_key}"} if args.api_key else {}
    async with connect(args.url, additional_headers=headers, max_size=2 * 1024 * 1024) as ws:
        ready = json.loads(await ws.recv())
        if ready.get("type") != "session.ready":
            raise RuntimeError(f"Unexpected handshake event: {ready}")
        print(f"Connected: {ready['session_id']} ({ready['audio']})")

        await ws.send(json.dumps({
            "type": "session.configure",
            "audio": {"format": "pcm_s16le", "sample_rate": 16000, "channels": 1},
        }))
        configured = json.loads(await ws.recv())
        if configured.get("type") != "session.configured":
            raise RuntimeError(f"Audio configuration rejected: {configured}")

        for offset in range(0, len(audio), chunk_bytes):
            chunk = audio[offset:offset + chunk_bytes]
            if chunk:
                await ws.send(chunk)
                if args.realtime:
                    await asyncio.sleep(len(chunk) / (16_000 * 2))

        await ws.send(json.dumps({"type": "audio.commit"}))
        while True:
            event = json.loads(await ws.recv())
            event_type = event.get("type")
            if event_type == "transcription.partial":
                print(f"partial: {event['text']}")
            elif event_type == "transcription.final":
                print(f"final: {event['text']}")
            elif event_type == "transcription.error":
                raise RuntimeError(f"ASR failed: {event['error']}")
            elif event_type == "audio.committed":
                break
            else:
                print(event)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("url")
    parser.add_argument("pcm_file")
    parser.add_argument("--api-key", default="")
    parser.add_argument("--chunk-ms", type=int, default=100)
    parser.add_argument("--realtime", action="store_true", help="pace chunks at their audio duration")
    asyncio.run(run(parser.parse_args()))


if __name__ == "__main__":
    main()

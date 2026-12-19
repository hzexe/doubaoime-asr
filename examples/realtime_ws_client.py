"""Send a raw 16 kHz mono PCM16 file using OpenAI Realtime events."""

from __future__ import annotations

import argparse
import asyncio
import base64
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
        created = json.loads(await ws.recv())
        if created.get("type") != "session.created":
            raise RuntimeError(f"Unexpected handshake event: {created}")
        session_id = created["session"]["id"]
        print(f"Connected: {session_id}")

        greeting = json.loads(await ws.recv())
        if greeting.get("type") != "conversation.created":
            raise RuntimeError(f"Missing conversation.created: {greeting}")

        await ws.send(json.dumps({
            "type": "session.update",
            "session": {
                "type": "realtime",
                "modalities": ["text"],
                "input_audio_format": "pcm16",
                "input_audio_transcription": {"model": "doubao-asr"},
                "turn_detection": None,
            },
        }))
        updated = json.loads(await ws.recv())
        if updated.get("type") != "session.updated":
            raise RuntimeError(f"Session configuration rejected: {updated}")

        for offset in range(0, len(audio), chunk_bytes):
            chunk = audio[offset:offset + chunk_bytes]
            if chunk:
                await ws.send(json.dumps({
                    "type": "input_audio_buffer.append",
                    "audio": base64.b64encode(chunk).decode("ascii"),
                }))
                if args.realtime:
                    await asyncio.sleep(len(chunk) / (16_000 * 2))

        await ws.send(json.dumps({"type": "input_audio_buffer.commit"}))
        while True:
            event = json.loads(await ws.recv())
            event_type = event.get("type")
            if event_type == "conversation.item.input_audio_transcription.delta":
                print(f"delta: {event.get('delta')!r}")
            elif event_type == "conversation.item.input_audio_transcription.completed":
                print(f"completed: {event['transcript']}")
            elif event_type == "input_audio_buffer.speech_started":
                print("speech started")
            elif event_type == "error":
                raise RuntimeError(f"ASR failed: {event['error']}")
            elif event_type == "conversation.item.done":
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

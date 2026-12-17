"""Manual live-upstream smoke test for the project PCM WebSocket protocol.

Usage:
  python tests/test_realtime.py [ws_url] [api_key] [pcm16_file]

The input file must be raw 16 kHz mono signed PCM16. Use the documented example
client for a more complete CLI.
"""

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from examples.realtime_ws_client import run
import argparse


async def main():
    ws_url = sys.argv[1] if len(sys.argv) > 1 else "ws://localhost:8000/v1/realtime"
    api_key = sys.argv[2] if len(sys.argv) > 2 else ""
    pcm_file = sys.argv[3] if len(sys.argv) > 3 else ""
    if not pcm_file:
        raise SystemExit("Provide a raw 16 kHz mono PCM16 file as the third argument.")
    args = argparse.Namespace(
        url=ws_url,
        pcm_file=pcm_file,
        api_key=api_key,
        chunk_ms=100,
        realtime=True,
    )
    await run(args)


if __name__ == "__main__":
    asyncio.run(main())

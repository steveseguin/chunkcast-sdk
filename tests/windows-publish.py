"""Publish a half-second 440 Hz AAC tone to a loopback-only relay.
Fixture generated from FFmpeg's sine source with -movflags
+empty_moov+default_base_moof+skip_trailer -frag_duration 100000.
"""
import asyncio
import json
import sys
from pathlib import Path

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed


async def exercise():
    audio = Path(__file__).with_name("tone.mp4").read_bytes()
    frames = []
    ready = asyncio.Event()

    async def relay(socket):
        for message in ({"type": "welcome", "peerId": "local"},
                        {"type": "relay-ingest", "demand": True}):
            await socket.send(b"\x05" + json.dumps(message).encode())
        try:
            while True:
                frame = await socket.recv()
                if frame[0] == 5:
                    ready.set()
                elif frame[0] != 2:
                    frames.append(frame)
        except ConnectionClosed:
            return

    async with serve(relay, "127.0.0.1", 0) as server:
        port = server.sockets[0].getsockname()[1]
        proc = await asyncio.create_subprocess_exec(
            sys.argv[1], "-relay", f"ws://127.0.0.1:{port}",
            "-watch", f"http://127.0.0.1:{port}/watch",
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
        try:
            start = audio.index(b"moof") - 4
            proc.stdin.write(audio[:start])
            await proc.stdin.drain()
            await asyncio.wait_for(ready.wait(), 15)
            out, _ = await asyncio.wait_for(proc.communicate(audio[start:]), 20)
            assert proc.returncode == 0
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
    events = [json.loads(line) for line in out.splitlines()]
    assert any(e["type"] == "live" and e["link"] for e in events)
    count = events[-1]["signedChunksSent"]
    assert count > 1 and [f[0] for f in frames] == [0] + [4, 1] * count
    assert b"".join(f[1:] for f in frames if f[0] == 1) == audio
    print(f"Publisher delivered all {count} signed chunks and the complete input.")


asyncio.run(exercise())

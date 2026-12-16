"""Publish an AAC tone and optionally live H.264 to a loopback-only relay.
Fixture generated from FFmpeg's sine source with -movflags
+empty_moov+default_base_moof+skip_trailer -frag_duration 100000.
"""
import asyncio
import json
import subprocess
import sys
from pathlib import Path

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed


async def publish_video(proc, ffmpeg, frames):
    source = await asyncio.create_subprocess_exec(
        ffmpeg, "-nostdin", "-loglevel", "error", "-filter_threads", "1",
        "-re", "-f", "lavfi", "-i", "testsrc2=size=320x180:rate=12",
        "-frames:v", "36", "-c:v", "libx264", "-threads", "1", "-g", "12",
        "-tune", "zerolatency", "-movflags", "+empty_moov+default_base_moof+skip_trailer",
        "-frag_duration", "250000", "-flush_packets", "1", "-f", "mp4", "pipe:1",
        stdout=asyncio.subprocess.PIPE)
    sent = bytearray()
    live = False
    try:
        while data := await source.stdout.read(65536):
            # Observe a media fragment beyond initialization before sending the rest.
            if len(frames) >= 5:
                live = True
            sent.extend(data)
            proc.stdin.write(data)
            await proc.stdin.drain()
        assert await source.wait() == 0
        assert live, "No video delivered while encoding"
        return sent
    finally:
        if source.returncode is None:
            source.kill()
            await source.communicate()


async def exercise(ffmpeg=None):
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
            if ffmpeg:
                media = await asyncio.wait_for(publish_video(proc, ffmpeg, frames), 25)
                tail = b""
            else:
                media = Path(__file__).with_name("tone.mp4").read_bytes()
                start = media.index(b"moof") - 4
                proc.stdin.write(media[:start])
                await proc.stdin.drain()
                await asyncio.wait_for(ready.wait(), 15)
                tail = media[start:]
            out, _ = await asyncio.wait_for(proc.communicate(tail), 20)
            assert proc.returncode == 0
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
    events = [json.loads(line) for line in out.splitlines()]
    assert any(e["type"] == "live" and e["link"] for e in events)
    count = events[-1]["signedChunksSent"]
    assert count > 1 and [f[0] for f in frames] == [0] + [4, 1] * count
    received = b"".join(f[1:] for f in frames if f[0] == 1)
    assert received == media
    if ffmpeg:
        decoded = subprocess.check_output([
            ffmpeg, "-v", "error", "-xerror", "-threads", "1", "-filter_threads", "1",
            "-i", "pipe:0", "-threads", "1", "-pix_fmt", "gray", "-f", "rawvideo", "pipe:1"
        ], input=received, timeout=15)
        size = 320 * 180
        assert len(decoded) == 36 * size and decoded[:size] != decoded[-size:]
        print("Received live H.264 before EOF and decoded all 36 frames.")
    print(f"Publisher delivered all {count} signed chunks and the complete input.")


asyncio.run(exercise())
if len(sys.argv) == 3:
    asyncio.run(exercise(sys.argv[2]))

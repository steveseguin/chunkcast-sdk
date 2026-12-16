"""Send a live fragmented MP4 pipe to the native Chunkcast publisher."""

import json
import os
import subprocess
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import BinaryIO, Iterator


@dataclass(frozen=True)
class Event:
    type: str
    viewer_count: int
    mesh_open_peers: int
    signed_chunks_sent: int
    mesh_bytes_sent: int
    relay_ingest_bytes_sent: int
    link: str = field(default="", repr=False)
    relay_resume_chunks: int = 0
    relay_resume_misses: int = 0


def _events(child: subprocess.Popen) -> Iterator[Event]:
    link = ""
    for line in child.stdout:
        try:
            data = json.loads(line)
            kind = data["type"]
            counts = [data[key] for key in (
                "viewerCount", "meshOpenPeers", "signedChunksSent",
                "meshBytesSent", "relayIngestBytesSent",
            )]
            resumed = data.get("relayResumeChunks", 0)
            misses = data.get("relayResumeMisses", 0)
            if kind not in ("live", "stats", "reconnecting") or any(
                type(n) is not int or n < 0 for n in (*counts, resumed, misses)
            ):
                raise ValueError
            if kind == "live":
                value = data["link"]
                if not isinstance(value, str) or not value or (link and value != link):
                    raise ValueError
                link = value
        except (KeyError, TypeError, ValueError):
            raise RuntimeError("Invalid Chunkcast publisher event") from None
        yield Event(kind, *counts, link=link if kind == "live" else "",
                    relay_resume_chunks=resumed, relay_resume_misses=misses)

    status = child.wait()
    if status:
        raise RuntimeError(f"Chunkcast publisher exited with status {status}")


@contextmanager
def publish(source: BinaryIO, *, executable="chunkcast-publish", max_peers: int = 5,
            relay_url: str = "", watch_url: str = "",
            extended_recovery: bool = False) -> Iterator[Iterator[Event]]:
    """Yield live, stats and reconnecting events. The caller owns the input pipe.

    Pass an unread binary file descriptor such as FFmpeg's stdout. Leaving
    the context stops this publisher, including when the event loop exits early.
    """
    if type(max_peers) is not int or not 1 <= max_peers <= 5:
        raise ValueError("max_peers must be an integer from 1 to 5")
    if bool(relay_url) != bool(watch_url):
        raise ValueError("Set both relay_url and watch_url for a custom endpoint")
    args = [os.fspath(executable), "-peers", str(max_peers)]
    if type(extended_recovery) is not bool:
        raise ValueError("extended_recovery must be a boolean")
    if extended_recovery:
        args.append("-extended-recovery")
    if relay_url:
        args.extend(["-relay", relay_url, "-watch", watch_url])
    # The native process reads the pipe directly. Python only handles status.
    with subprocess.Popen(args, stdin=source, stdout=subprocess.PIPE,
                          creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as child:
        try:
            yield _events(child)
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    child.kill()

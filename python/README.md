# Publish from Python

Copy [chunkcast.py](chunkcast.py) next to your script. Use Python 3.8 or newer and put FFmpeg and the [native publisher](../go/#install-the-command) on your PATH. You can also pass an absolute path with `executable=`.

Save this as `broadcast.py`. The helper reads a live fragmented MP4 pipe directly. Python receives status events.

```python
import sys
from chunkcast import publish

with publish(sys.stdin.buffer) as events:
    for event in events:
        if event.type == "live":
            print(event.link, flush=True)
        elif event.type == "reconnecting":
            print("Reconnecting", flush=True)
        elif event.type == "stats":
            print(event.viewer_count, "viewers", flush=True)
```

Run in bash or Windows Command Prompt with an H.264 file that has a keyframe at least every two seconds.

```sh
ffmpeg -nostdin -re -i input.mp4 -map 0:v:0 -map "0:a:0?" -c:v copy -c:a aac -profile:a aac_low -movflags +frag_keyframe+delay_moov+default_base_moof+skip_trailer -frag_duration 400000 -frag_size 1200000 -flush_packets 1 -f mp4 pipe:1 | python broadcast.py
```

Share the full link with viewers. Keep it out of public logs. It stays the same through reconnects. Leaving the `with` block stops the helper. Your code owns the input pipe and encoder.

Pass an unread file or pipe with a file descriptor, such as an FFmpeg process's `stdout`. Set `max_peers` from 1 to 5 to limit direct connections. For self-hosting, set both `relay_url` and `watch_url`. Use differences in `mesh_bytes_sent` and `relay_ingest_bytes_sent` to measure upload. Read `relay_resume_chunks` and `relay_resume_misses` to track paced recovery with beta.3 or newer. A failed helper raises `RuntimeError` and writes details to stderr.

For high-bitrate streams, pass `extended_recovery=True` to let the helper hold up to 16 MiB of unsent media per connected peer during brief upload stalls. Use the beta.3 helper or newer. This also allows up to 56 MiB of shared history for relay recovery.

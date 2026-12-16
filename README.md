# Chunkcast SDK

Publish signed, one-time [Chunkcast](https://chunkcast.com) broadcasts from a desktop app, encoder or script. Send H.264 video, AAC-LC audio or both. Viewers open a link in their browser.

- **Any language** - [Download the native publisher](https://github.com/steveseguin/chunkcast-sdk/releases) for Windows, macOS or Linux. Pipe fragmented MP4 into its standard input and read one JSON event per line from standard output.
- **Go** - [Embed the publisher](go/#use-the-go-package) in your app or build the command with Go 1.26 or newer.
- **Python** - [Read live events from a native publisher](python/) using the standard library.

## Try it with FFmpeg

Extract the publisher, install FFmpeg and open a terminal in the extracted directory. Use an H.264 file named `input.mp4` with keyframes at least every two seconds.

```sh
ffmpeg -nostdin -re -i input.mp4 -map 0:v:0 -map "0:a:0?" -c:v copy -c:a aac -profile:a aac_low -movflags +frag_keyframe+delay_moov+default_base_moof+skip_trailer -frag_duration 400000 -frag_size 1200000 -flush_packets 1 -f mp4 pipe:1 | ./chunkcast-publish
```

On Windows use Command Prompt and replace `./chunkcast-publish` with `chunkcast-publish.exe`.

When the publisher prints a `live` event, open its full `link`, including everything after `#`. Anyone with the link can watch. Stop FFmpeg to end the broadcast.

For audio only, replace the two `-map` options and `-c:v copy` with `-map 0:a:0`.

## Integrate with your app

Start one publisher per destination. The helper handles signing, WebRTC peer connections and relay fallback. It keeps the same viewer link during a reconnect. Starting a new process creates a new broadcast.

See the [integration guide](go/#embed-in-a-desktop-app) for events, upload counters, input limits and self-hosted endpoints.

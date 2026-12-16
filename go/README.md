# Native Chunkcast publisher

Publish H.264 video, AAC-LC audio or both from Go or any app that
can start a child process. This experimental publisher creates signed,
one-time broadcasts. The relay assigns WebRTC peers and requests media
when fallback is needed.

## Install the command

Use Go 1.26 or newer.

```sh
go install github.com/steveseguin/chunkcast-sdk/go/cmd/chunkcast-publish@v0.1.0-beta.4
```

To build a local checkout, run `go build ./cmd/chunkcast-publish` from this directory.
You can also [download the publisher](https://github.com/steveseguin/chunkcast-sdk/releases).

## Publish with FFmpeg

Run this example in a shell with binary pipes, such as bash or Windows
Command Prompt. Use an H.264 file with keyframes at least every two seconds.

```sh
ffmpeg -nostdin -re -i input.mp4 -map 0:v:0 -map "0:a:0?" -c:v copy -c:a aac -profile:a aac_low -movflags +frag_keyframe+delay_moov+default_base_moof+skip_trailer -frag_duration 400000 -frag_size 1200000 -flush_packets 1 -f mp4 pipe:1 | ./chunkcast-publish
```

On Windows, use `chunkcast-publish.exe` after the pipe. Share the entire
`link` from the first `live` event, including the part after `#`. Stop FFmpeg
or close the input to end the broadcast. Omit `-re` for a live source.
Use `-c:a copy` when the audio is already AAC-LC.

For audio only, replace the two `-map` options and `-c:v copy` with
`-map 0:a:0`.

For high-bitrate streams with brief upload stalls, use `-extended-recovery`
or call `PublishWithExtendedRecovery` in Go. This raises the unsent media
limit per connected peer from 4 MiB to 16 MiB. Both modes keep at most
16 unsent pairs and use the same live send queue.

The publisher shares one history across viewers. When the 8 MiB startup cache
fills, peer repairs can use up to 2.5 seconds of recent media. Viewers switching
to relay can resume from that history independently when the relay supports
per-viewer replay. Older relays pace only the first viewer's recovery.
Extended recovery increases the relay resume window to 4.5 seconds.
The total history limit is 32 MiB by default or 56 MiB with extended
recovery, with at most 160 signed pairs in either mode.

Check `relayResumeChunks` for paced replay and `relayResumeMisses` for
requests that fell back to keyframe startup. For peer repairs, check
`repairCacheMisses` and `repairQueueRejects`.

## Embed in a desktop app

Start one helper per destination using an absolute path. Pipe FFmpeg's
binary stdout into the helper's stdin with backpressure. Keep FFmpeg logs
and progress on stderr. The helper handles framing, signing, WebRTC and
reconnects. No local listener is required.

Read one JSON object per line from stdout. Keep the link out of logs.

| Event | Action |
| --- | --- |
| `live` | Enable sharing of `link`. The same link returns after reconnecting. |
| `stats` | Show `viewerCount` and `meshOpenPeers`. Use changes in `meshBytesSent` and `relayIngestBytesSent` to calculate upload rates. |
| `reconnecting` | Keep supplying live media. Video resumes at the next keyframe. |

The byte counters measure media submitted to each transport, including
replays. `signedChunksSent` counts signed chunks, including initialization.
An idle broadcast can sign media with zero upload. Use player counters
to confirm delivery. Clear the link when the process exits. A nonzero
exit signals an error on stderr.

In Electron, package the helper outside ASAR for each platform and launch
it from the main process. Pass only status and the viewer link to your UI.
Stop the helper with the destination and wait for it to exit.

## Use the Go package

Add the module to your application.

```sh
go get github.com/steveseguin/chunkcast-sdk/go@v0.1.0-beta.4
```

Pass a live fragmented MP4 reader to `Publish` and use the callback to show the link.

```go
package broadcaster

import (
	"context"
	"io"

	chunkcast "github.com/steveseguin/chunkcast-sdk/go"
)

func broadcast(ctx context.Context, input io.ReadCloser, showLink func(string)) error {
	return chunkcast.Publish(ctx, input, chunkcast.Config{}, func(e chunkcast.Event) {
		if e.Type == "live" {
			showLink(e.Link)
		}
	})
}
```

Supply a paced reader whose `Close` interrupts reads. The publisher owns
the reader. Cancel the context to stop and keep callbacks short.

## Input and connection settings

- Use a fixed track layout. Send one `ftyp/moov` pair up to 1 MiB, then
  `moof/mdat` pairs up to 1,999,999 bytes each. Use the FFmpeg flags above
  for 32-bit box sizes and moof-relative offsets. Restart the broadcast
  if the codec configuration changes.
- The default endpoints are `wss://chunkcast.com` and
  `https://chunkcast.com/watch.html`. For self-hosting, set both
  `-relay` and `-watch` or both `Config.RelayURL` and `Config.WatchURL`.
  Plain WS and HTTP are limited to loopback.
- `-peers` or `Config.MaxPeers` limits direct connections to 1 through 5.
  The default is 5. Viewers can forward to other viewers.

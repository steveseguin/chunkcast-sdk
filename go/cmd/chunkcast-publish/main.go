// Command chunkcast-publish reads live fragmented MP4 from stdin and
// emits one JSON event per line on stdout.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"

	chunkcast "github.com/steveseguin/chunkcast-sdk/go"
)

func main() {
	var cfg chunkcast.Config
	flag.StringVar(&cfg.RelayURL, "relay", "", "Fastcast base URL")
	flag.StringVar(&cfg.WatchURL, "watch", "", "watch page URL")
	flag.IntVar(&cfg.MaxPeers, "peers", 5, "direct viewer limit (1-5)")
	extended := flag.Bool("extended-recovery", false, "retain up to 16 MiB of unsent media per peer for high-bitrate streams")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	out := json.NewEncoder(os.Stdout)
	publish := chunkcast.Publish
	if *extended {
		publish = chunkcast.PublishWithExtendedRecovery
	}
	err := publish(ctx, os.Stdin, cfg, func(e chunkcast.Event) {
		if out.Encode(e) != nil {
			cancel()
		}
	})
	if err != nil && ctx.Err() == nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

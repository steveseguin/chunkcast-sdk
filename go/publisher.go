// Package chunkcast publishes a live fragmented MP4 stream as a signed,
// one-time Chunkcast broadcast. No browser or local HTTP server is needed.
package chunkcast

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// Config's zero value uses the public relay, watch page and five direct
// peers. Set both URLs for a self-hosted deployment.
type Config struct {
	RelayURL string
	WatchURL string
	MaxPeers int
}

// Event reports live, reconnecting, or stats. Only live carries a viewer
// link. Byte counts measure submitted media frames, not delivery receipts.
type Event struct {
	Type                 string `json:"type"`
	Link                 string `json:"link,omitempty"`
	ViewerCount          uint32 `json:"viewerCount"`
	MeshOpenPeers        int    `json:"meshOpenPeers"`
	SignedChunksSent     uint64 `json:"signedChunksSent"`
	MeshBytesSent        uint64 `json:"meshBytesSent"`
	RelayIngestBytesSent uint64 `json:"relayIngestBytesSent"`
	RepairCacheMisses    uint64 `json:"repairCacheMisses"`
	RepairQueueRejects   uint64 `json:"repairQueueRejects"`
	RepairHistoryHits    uint64 `json:"repairHistoryHits"`
	RepairHistoryBytes   int    `json:"repairHistoryBytes"`
	RelayResumeChunks    uint64 `json:"relayResumeChunks"`
	RelayResumeMisses    uint64 `json:"relayResumeMisses"`
}

func local(u *url.URL) bool {
	switch u.Hostname() {
	case "localhost", "127.0.0.1", "::1":
		return true
	}
	return false
}

func (c *Config) validate() error {
	if c.RelayURL == "" && c.WatchURL == "" {
		c.RelayURL = "wss://chunkcast.com"
		c.WatchURL = "https://chunkcast.com/watch.html"
	}
	if c.MaxPeers == 0 {
		c.MaxPeers = 5
	}
	if c.MaxPeers < 1 || c.MaxPeers > 5 {
		return errors.New("max peers must be between 1 and 5")
	}
	c.RelayURL = strings.TrimRight(c.RelayURL, "/")
	for _, addr := range []struct{ raw, scheme string }{{c.RelayURL, "ws"}, {c.WatchURL, "http"}} {
		u, err := url.Parse(addr.raw)
		if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(addr.raw, "?#") ||
			!(u.Scheme == addr.scheme+"s" || local(u) && u.Scheme == addr.scheme) {
			return errors.New("set both relay and watch URLs, using wss and https outside loopback")
		}
	}
	return nil
}

type input struct {
	data []byte
	err  error
}

func readMP4(ctx context.Context, r io.Reader, out chan<- input) {
	first, second, limit := "ftyp", "moov", initLimit
	for {
		data, err := readPair(r, first, second, limit)
		select {
		case <-ctx.Done():
			return
		case out <- input{data, err}:
		}
		if err != nil {
			return
		}
		first, second, limit = "moof", "mdat", mediaLimit
	}
}

type publisher struct {
	unsentLimit int
	cfg         Config
	stream      *broadcast
	init        []byte
	tracks      tracks
	source      <-chan input
	notify      func(Event)
	stats       Event
}

// Publish owns src and closes it on return. Supply a paced, live stream
// whose Close unblocks Read. The callback runs serially and must return
// promptly. Cancel ctx to stop. Each call creates a fresh signing identity.
func Publish(ctx context.Context, src io.ReadCloser, cfg Config, notify func(Event)) error {
	return publish(ctx, src, cfg, notify, 4<<20)
}

// PublishWithExtendedRecovery allows 16 MiB of unsent media per established
// peer and up to 56 MiB of shared history for short high-bitrate stalls.
// The per-peer queue still holds at most 16 pairs.
func PublishWithExtendedRecovery(ctx context.Context, src io.ReadCloser, cfg Config, notify func(Event)) error {
	return publish(ctx, src, cfg, notify, extendedPeerLimit)
}

func publish(ctx context.Context, src io.ReadCloser, cfg Config, notify func(Event), unsentLimit int) error {
	if src == nil {
		return errors.New("missing fragmented MP4 input")
	}
	defer src.Close()
	if err := cfg.validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	source := make(chan input)
	go readMP4(ctx, src, source)
	var first input
	select {
	case <-ctx.Done():
		return ctx.Err()
	case first = <-source:
	}
	if first.err != nil {
		return errFormat
	}
	t, err := parseTracks(first.data)
	if err != nil {
		return err
	}
	b, err := newBroadcast(cfg)
	if err != nil {
		return err
	}
	p := publisher{cfg: cfg, stream: b, init: first.data, tracks: t, source: source, notify: notify, unsentLimit: unsentLimit}
	for attempts := 0; ; attempts++ {
		s := session{publisher: &p, peers: make(map[string]*peer)}
		done, err := s.run(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if done {
			return err
		}
		if s.live && s.feedback.Sub(s.welcome) >= 5*time.Second {
			attempts = 0
		}
		if attempts >= 6 {
			return errors.New("Chunkcast connection failed after retries")
		}
		p.stats.MeshOpenPeers, p.stats.ViewerCount = 0, 0
		p.stats.RepairHistoryBytes = 0
		p.emit("reconnecting")
		// Drain live input during the outage. A new connection starts a
		// new signed segment on a fresh keyframe, with the same link.
		delay := time.NewTimer(time.Duration(min(1<<attempts, 5)) * time.Second)
	wait:
		for {
			select {
			case <-ctx.Done():
				delay.Stop()
				return ctx.Err()
			case <-delay.C:
				break wait
			case frag := <-source:
				if frag.err != nil {
					delay.Stop()
					return errors.New("input ended while reconnecting")
				}
			}
		}
	}
}

func (p *publisher) emit(kind string) {
	if p.notify == nil {
		return
	}
	event := p.stats
	event.Type = kind
	if kind == "live" {
		event.Link = p.stream.link
	}
	p.notify(event)
}

// Only the session loop mutates peers, signs media or writes to Fastcast.
type session struct {
	*publisher
	ctx               context.Context
	ws                *websocket.Conn
	id                string
	epoch             uint64
	peers             map[string]*peer
	welcome, feedback time.Time
	live, demand      bool
	header            []byte
	initPair          pair
	cache             []pair
	cacheBytes        int
	repairTail        []pair
	repairTailBytes   int
	resumeNext        uint32
	resumeTick        <-chan time.Time
	resumeMark        object
}

// done is false only for a transport failure that can be retried.
func (s *session) run(ctx context.Context) (done bool, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s.ctx = ctx
	addr := s.cfg.RelayURL + "/" + s.stream.room + "/publisher?meshBootstrap=assigned&relayMedia=fallback"
	dial, stop := context.WithTimeout(ctx, 8*time.Second)
	conn, _, err := websocket.Dial(dial, addr, nil)
	stop()
	if err != nil {
		return false, err
	}
	s.ws = conn
	conn.SetReadLimit(128 << 10)
	defer conn.CloseNow()
	defer func() {
		for _, p := range s.peers {
			p.close()
		}
	}()
	messages := make(chan []byte, 16)
	go func() {
		defer close(messages)
		for {
			typ, b, err := conn.Read(ctx)
			if err != nil {
				return
			}
			if typ == websocket.MessageBinary && len(b) > 0 {
				select {
				case messages <- b:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
	pump := time.NewTicker(20 * time.Millisecond)
	defer pump.Stop()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	s.feedback = time.Now()
	// Hold the initial keyframe until the relay acknowledges the publisher.
	var media <-chan input
	for {
		select {
		case <-ctx.Done():
			return true, ctx.Err()
		case msg, ok := <-messages:
			if !ok {
				return false, io.EOF
			}
			if err := s.receive(msg); err != nil {
				return false, err
			}
			if s.id != "" {
				media = s.source
			}
		case now := <-tick.C:
			if now.Sub(s.feedback) > 10*time.Second {
				return false, context.DeadlineExceeded
			}
			if s.id != "" && !s.live && now.Sub(s.welcome) > 15*time.Second {
				return true, errKey
			}
			if err := s.write([]byte{frameHeartbeat}); err != nil {
				return false, err
			}
			s.emit("stats")
		case <-s.resumeTick:
			if err := s.resumeRelay(); err != nil {
				return false, err
			}
		case <-pump.C:
			if err := s.pumpPeers(); err != nil {
				return false, err
			}
		case in := <-media:
			if in.err != nil {
				if in.err == io.EOF {
					if !s.live {
						return true, errKey
					}
					if err := s.finishResume(); err != nil {
						return true, err
					}
					s.emit("stats")
					return true, nil
				}
				return true, in.err
			}
			if done, err := s.publish(in.data); err != nil {
				return done, err
			}
			if err := s.pumpPeers(); err != nil {
				return false, err
			}
		}
	}
}

func (s *session) publish(data []byte) (bool, error) {
	key := s.tracks.randomAccess(data)
	if !s.live && !key {
		return false, nil
	}
	if !s.live {
		_, limit := s.relayHistoryLimits()
		s.header = s.stream.begin(s.tracks, limit)
		var err error
		s.initPair, err = s.stream.sign(s.init, false)
		if err != nil {
			return true, err
		}
		s.stats.SignedChunksSent++
		if s.demand {
			if err := s.relay(s.header, s.initPair.signature, s.initPair.media); err != nil {
				return false, err
			}
		}
	}
	next, err := s.stream.sign(data, key)
	if err != nil {
		return true, err
	}
	s.stats.SignedChunksSent++
	s.cachePair(next)
	if s.demand && s.resumeTick == nil {
		if err := s.relay(next.signature, next.media); err != nil {
			return false, err
		}
	}
	if !s.live {
		s.live = true
		s.emit("live")
	}
	return false, nil
}

const (
	repairWindow              = 2500 * time.Millisecond
	extendedPeerLimit         = 16 << 20
	relayReplayBytesPerSecond = 28 << 20
)

func (s *session) relayHistoryLimits() (time.Duration, int) {
	if s.unsentLimit == extendedPeerLimit {
		return 4500 * time.Millisecond, 56 << 20
	}
	return repairWindow, 32 << 20
}

// Startup uses the ordinary cache. Exact repairs and targeted relay
// resumes can also read the bounded prefix evicted by high bitrates.
func (s *session) cachePair(next pair) {
	window, limit := s.relayHistoryLimits()
	s.cache = append(s.cache, next)
	s.cacheBytes += next.size()
	for len(s.cache) > 160 || s.cacheBytes > 8<<20 {
		if len(s.cache) <= 160 {
			for _, p := range s.peers {
				p.retainUnsent(s.cache[0], s.unsentLimit)
			}
			if next.signedAt.Sub(s.cache[0].signedAt) < window {
				s.repairTail = append(s.repairTail, s.cache[0])
				s.repairTailBytes += s.cache[0].size()
			}
		}
		s.cacheBytes -= s.cache[0].size()
		s.cache[0] = pair{}
		s.cache = s.cache[1:]
	}
	for len(s.repairTail) > 0 && (len(s.repairTail)+len(s.cache) > 160 ||
		s.repairTailBytes+s.cacheBytes > limit || next.signedAt.Sub(s.repairTail[0].signedAt) >= window) {
		s.repairTailBytes -= s.repairTail[0].size()
		s.repairTail[0] = pair{}
		s.repairTail = s.repairTail[1:]
	}
	s.stats.RepairHistoryBytes = s.cacheBytes + s.repairTailBytes
}

func (s *session) write(b []byte) error {
	ctx, cancel := context.WithTimeout(s.ctx, 3*time.Second)
	defer cancel()
	return s.ws.Write(ctx, websocket.MessageBinary, b)
}

func (s *session) signal(fields object) error { return s.write(jsonFrame(frameSignal, fields)) }

func (s *session) relay(frames ...[]byte) error {
	for _, b := range frames {
		if err := s.write(b); err != nil {
			return err
		}
		s.stats.RelayIngestBytesSent += uint64(len(b))
	}
	return nil
}

func (s *session) cached(seq uint32) *pair {
	if len(s.cache) == 0 || seq < s.cache[0].seq || seq >= s.stream.seq {
		return nil
	}
	return &s.cache[seq-s.cache[0].seq]
}

func (s *session) startup() uint32 {
	for i := len(s.cache) - 1; i >= 0; i-- {
		if s.cache[i].keyframe {
			return s.cache[i].seq
		}
	}
	return s.stream.seq
}

type signal struct {
	Type, PeerID, From, Mode string
	Epoch                    uint64
	DownstreamPeerIDs        []string
	Data                     peerSignal
	Demand, ReplayBaseOnly   bool
	ActiveRelaySeeders       int
	ReplayTargetPeerID       string
	ReplaySegmentID          int64
	ReplayFromSequence       uint32
}

func (s *session) receive(frame []byte) error {
	if frame[0] == frameFeedback && len(frame) >= 10 {
		s.feedback = time.Now()
		s.stats.ViewerCount = le.Uint32(frame[1:])
		return nil
	}
	var m signal
	if frame[0] != frameSignal || json.Unmarshal(frame[1:], &m) != nil {
		return nil
	}
	switch m.Type {
	case "welcome":
		if s.id == "" && m.PeerID != "" {
			s.id = m.PeerID
			s.welcome = time.Now()
			s.feedback = s.welcome
			return s.signal(object{"type": "mesh-capacity", "seedRole": "publisher", "topologyMode": "server-assigned", "maxDownstreamPeers": s.cfg.MaxPeers})
		}
	case "mesh-topology":
		if s.id != "" && m.PeerID == s.id && m.Mode == "server-assigned" && m.Epoch > s.epoch {
			s.epoch = m.Epoch
			s.assign(m.DownstreamPeerIDs)
		}
	case "peer-left":
		if p := s.peers[m.PeerID]; p != nil {
			p.close()
			delete(s.peers, m.PeerID)
		}
	case "signal":
		if p := s.peers[m.From]; p != nil && p.pc != nil {
			p.receive(m.Data, s.stream)
		}
	case "relay-ingest":
		replay := m.Demand && (!s.demand || m.ReplayTargetPeerID != "")
		first := !s.demand && m.ActiveRelaySeeders == 1
		s.demand = m.Demand
		if !s.demand && s.resumeTick != nil {
			return s.endResume()
		}
		if replay && s.live {
			if err := s.finishResume(); err != nil {
				return err
			}
			return s.replay(m, first)
		}
	}
	return nil
}

// Targeted replay markers keep another active relay seed from receiving
// the joining seed's initialization and history.
func (s *session) replay(m signal, first bool) error {
	mark := object{"type": "relay-ingest-replay", "targetPeerId": m.ReplayTargetPeerID, "replayId": rand.Text(), "action": "start"}
	if m.ReplayTargetPeerID != "" {
		if err := s.signal(mark); err != nil {
			return err
		}
	}
	if err := s.relay(s.header, s.initPair.signature, s.initPair.media); err != nil {
		return err
	}
	start := s.startup()
	if m.ReplayBaseOnly && m.ReplaySegmentID == s.stream.segment {
		seq := m.ReplayFromSequence
		if first && m.ReplayTargetPeerID != "" && s.resumePair(seq) != nil {
			s.resumeNext, s.resumeMark = seq, mark
			return s.resumeRelay()
		}
		if s.cached(seq) != nil || seq == s.stream.seq {
			start = seq
		} else if seq > 0 {
			s.stats.RelayResumeMisses++
		}
	}
	for i := start; i < s.stream.seq; i++ {
		p := s.cached(i)
		if err := s.relay(p.signature, p.media); err != nil {
			return err
		}
	}
	if m.ReplayTargetPeerID != "" {
		mark["action"] = "end"
		return s.signal(mark)
	}
	return nil
}

// A targeted replay excludes other relay viewers, so only pace a lone
// seed. Continue signing and pumping WebRTC while the relay catches up.
func (s *session) resumePair(seq uint32) *pair {
	if p := s.cached(seq); p != nil {
		return p
	}
	window, _ := s.relayHistoryLimits()
	return s.historyPair(seq, time.Now(), window)
}

func (s *session) historyPair(seq uint32, now time.Time, window time.Duration) *pair {
	if len(s.repairTail) == 0 {
		return nil
	}
	i := seq - s.repairTail[0].seq
	if i >= uint32(len(s.repairTail)) || s.repairTail[i].seq != seq {
		return nil
	}
	if now.Sub(s.repairTail[i].signedAt) >= window {
		return nil
	}
	return &s.repairTail[i]
}

func (s *session) endResume() error {
	mark := s.resumeMark
	s.resumeTick, s.resumeMark = nil, nil
	mark["action"] = "end"
	return s.signal(mark)
}

func (s *session) resumeRelay() error {
	p := s.resumePair(s.resumeNext)
	if p == nil {
		s.stats.RelayResumeMisses++
		s.resumeNext = s.startup()
		p = s.cached(s.resumeNext)
		if p == nil {
			return s.endResume()
		}
	}
	if err := s.relay(p.signature, p.media); err != nil {
		return err
	}
	s.stats.RelayResumeChunks++
	s.resumeNext++
	if s.resumeNext == s.stream.seq {
		return s.endResume()
	}
	// Leave space between pairs instead of submitting the full retained
	// range to the relay's per-viewer queue in one burst.
	s.resumeTick = time.After(time.Duration(p.size()) * time.Second / relayReplayBytesPerSecond)
	return nil
}

// Finish the ordered range before a second seed's marker or end of input.
func (s *session) finishResume() error {
	for s.resumeTick != nil {
		select {
		case <-s.ctx.Done():
			return s.ctx.Err()
		case <-s.resumeTick:
			if err := s.resumeRelay(); err != nil {
				return err
			}
		}
	}
	return nil
}

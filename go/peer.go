package chunkcast

import (
	"crypto/rand"
	"encoding/json"
	"net/url"
	"time"

	"github.com/pion/webrtc/v4"
)

type peerSignal struct {
	ConnectionID   string
	Description    *webrtc.SessionDescription
	Candidate      *webrtc.ICECandidateInit
	StartupRequest json.RawMessage
	Capabilities   struct {
		MeshResume struct {
			SID string
			SG  int64
			Seq uint32
		}
	}
}

type peer struct {
	pc                                     *webrtc.PeerConnection
	dc                                     *webrtc.DataChannel
	connection                             string
	created, retry, lastReplay, lastRepair time.Time
	local                                  chan webrtc.ICECandidateInit
	pending                                []webrtc.ICECandidateInit
	requests                               chan []byte
	next, message                          uint32
	started                                bool
	stats                                  *Event
}

func (s *session) assign(ids []string) {
	assigned := make(map[string]*peer)
	for _, id := range ids {
		if id == "" || len(assigned) >= s.cfg.MaxPeers {
			continue
		}
		p := s.peers[id]
		if p == nil {
			p = &peer{stats: &s.stats}
		}
		assigned[id] = p
	}
	for id, p := range s.peers {
		if assigned[id] == nil {
			p.close()
		}
	}
	s.peers = assigned
}

func (p *peer) close() {
	if p.pc != nil {
		_ = p.pc.Close()
	}
}

func (p *peer) offer(relay string) (webrtc.SessionDescription, error) {
	cfg := webrtc.Configuration{}
	if u, _ := url.Parse(relay); !local(u) {
		cfg.ICEServers = []webrtc.ICEServer{{URLs: []string{"stun:stun.l.google.com:19302"}}}
	}
	pc, err := webrtc.NewPeerConnection(cfg)
	if err != nil {
		return webrtc.SessionDescription{}, err
	}
	p.pc = pc
	p.connection = rand.Text()
	p.created = time.Now()
	// Callbacks capture only this connection's bounded mailboxes.
	candidates := make(chan webrtc.ICECandidateInit, 64)
	p.local = candidates
	pc.OnICECandidate(func(c *webrtc.ICECandidate) {
		if c != nil {
			select {
			case candidates <- c.ToJSON():
			default:
			}
		}
	})
	dc, err := pc.CreateDataChannel("chunkcast-media", nil)
	if err != nil {
		return webrtc.SessionDescription{}, err
	}
	p.dc = dc
	requests := make(chan []byte, 8)
	p.requests = requests
	dc.OnMessage(func(m webrtc.DataChannelMessage) {
		b := m.Data
		if len(b) == 21 && b[0] == frameControl && string(b[1:5]) == "CA\x01\x02" {
			select {
			case requests <- b:
			default:
			}
		}
	})
	offer, err := pc.CreateOffer(nil)
	if err == nil {
		err = pc.SetLocalDescription(offer)
	}
	return offer, err
}

func (p *peer) receive(in peerSignal, b *broadcast) {
	if in.ConnectionID != "" && in.ConnectionID != p.connection {
		return
	}
	switch {
	case in.Description != nil && in.Description.Type == webrtc.SDPTypeAnswer && p.pc.RemoteDescription() == nil:
		if p.pc.SetRemoteDescription(*in.Description) != nil {
			return
		}
		for _, c := range p.pending {
			_ = p.pc.AddICECandidate(c)
		}
		p.pending = nil
		resume := in.Capabilities.MeshResume
		if resume.SID == b.stream && resume.SG == b.segment && resume.Seq > 0 && resume.Seq <= b.seq {
			p.next = resume.Seq
		}
	case in.Candidate != nil:
		if p.pc.RemoteDescription() != nil {
			_ = p.pc.AddICECandidate(*in.Candidate)
		} else if len(p.pending) < 64 {
			p.pending = append(p.pending, *in.Candidate)
		}
	case len(in.StartupRequest) > 0 && p.started && time.Since(p.lastReplay) > 2*time.Second:
		p.lastReplay = time.Now()
		p.started = false
		p.next = 0
	}
}

func (s *session) toPeer(id string, p *peer, data object) error {
	data["connectionId"] = p.connection
	data["capabilities"] = object{"version": 1, "meshFragmentFrameType": frameFragment, "meshFragmentReassembly": true, "meshRepair": true, "meshControlFrameType": frameControl}
	return s.signal(object{"type": "signal", "to": id, "data": data})
}

func (s *session) pumpPeers() error {
	s.stats.MeshOpenPeers = 0
	for id, p := range s.peers {
		if time.Now().Before(p.retry) {
			continue
		}
		if p.pc == nil {
			offer, err := p.offer(s.cfg.RelayURL)
			if err != nil {
				p.close()
				s.peers[id] = &peer{stats: &s.stats, retry: time.Now().Add(2 * time.Second)}
				continue
			}
			if err = s.toPeer(id, p, object{"description": offer}); err != nil {
				return err
			}
		}
		for len(p.local) > 0 {
			if err := s.toPeer(id, p, object{"candidate": <-p.local}); err != nil {
				return err
			}
		}
		if !s.pump(p) {
			p.close()
			s.peers[id] = &peer{stats: &s.stats, retry: time.Now().Add(2 * time.Second)}
		}
	}
	return nil
}

const maxBuffered = 4 << 20

func (s *session) pump(p *peer) bool {
	if p.pc.ConnectionState() == webrtc.PeerConnectionStateFailed || p.dc.ReadyState() == webrtc.DataChannelStateClosed {
		return false
	}
	if p.dc.ReadyState() != webrtc.DataChannelStateOpen {
		return !p.started && time.Since(p.created) < 15*time.Second
	}
	s.stats.MeshOpenPeers++
	if !s.live {
		return true
	}
	for range len(p.requests) {
		if !s.repair(p, <-p.requests) {
			return false
		}
	}
	if !p.started {
		if p.dc.BufferedAmount() > 512<<10 {
			return true
		}
		if s.cached(p.next) == nil && p.next != s.stream.seq {
			// An exact resume at the live edge may wait for its next
			// delta. A new decoder must wait for an independent picture.
			first := s.startup()
			if first == s.stream.seq {
				return true
			}
			p.next = first
		}
		if !p.send(s.header) || !p.sendPair(s.initPair) {
			return false
		}
		p.started = true
	}
	if p.next < s.cache[0].seq {
		return false
	}
	for next := s.cached(p.next); next != nil; next = s.cached(p.next) {
		if p.dc.BufferedAmount()+uint64(next.size()) > maxBuffered {
			break
		}
		if !p.sendPair(*next) {
			return false
		}
		p.next++
	}
	return true
}

// Serve only a complete cached range on this ordered channel.
func (s *session) repair(p *peer, req []byte) bool {
	first, last := le.Uint32(req[13:]), le.Uint32(req[17:])
	if le.Uint32(req[9:]) != uint32(s.stream.segment) || last < first || last-first >= 16 || time.Since(p.lastRepair) < 250*time.Millisecond {
		return true
	}
	p.lastRepair = time.Now()
	result := append([]byte(nil), req...)
	result[4] = 4
	budget := p.dc.BufferedAmount()
	for i := uint32(0); i <= last-first; i++ {
		item := s.cached(first + i)
		if item == nil {
			return p.dc.Send(append(result, 0)) == nil
		}
		budget += uint64(item.size())
	}
	if budget > maxBuffered {
		return p.dc.Send(append(result, 0)) == nil
	}
	for i := uint32(0); i <= last-first; i++ {
		if !p.sendPair(*s.cached(first + i)) {
			return false
		}
	}
	return p.dc.Send(append(result, 1)) == nil
}

func (p *peer) sendPair(item pair) bool { return p.send(item.signature) && p.send(item.media) }

func (p *peer) write(b []byte) bool {
	if p.dc.Send(b) != nil {
		return false
	}
	p.stats.MeshBytesSent += uint64(len(b))
	return true
}

func (p *peer) send(frame []byte) bool {
	const maxMessage = 16384
	const capacity = maxMessage - 17
	if len(frame) <= maxMessage {
		return p.write(frame)
	}
	p.message++
	count := (len(frame) + capacity - 1) / capacity
	for i := 0; i < count; i++ {
		begin := i * capacity
		end := min(begin+capacity, len(frame))
		packet := make([]byte, 17+end-begin)
		copy(packet, "\x06CF\x01")
		if i == 0 {
			packet[4] |= 1
		}
		if i+1 == count {
			packet[4] |= 2
		}
		le.PutUint32(packet[5:], p.message)
		le.PutUint16(packet[9:], uint16(i))
		le.PutUint16(packet[11:], uint16(count))
		le.PutUint32(packet[13:], uint32(len(frame)))
		copy(packet[17:], frame[begin:end])
		if !p.write(packet) {
			return false
		}
	}
	return true
}

package chunkcast

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net/url"
	"time"
)

const (
	frameHeader byte = iota
	frameMedia
	frameHeartbeat
	frameFeedback
	frameSignature
	frameSignal
	frameFragment
	frameControl
	algorithm = "ECDSA-P256-SHA256"
)

var le = binary.LittleEndian

type object map[string]any

// All messages here are protocol records made from JSON primitives.
func jsonFrame(kind byte, fields object) []byte {
	b, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	return append([]byte{kind}, b...)
}

type broadcast struct {
	key                *ecdsa.PrivateKey
	public             []byte
	room, stream, link string
	segment            int64
	seq                uint32
	previous           [32]byte
}

func newBroadcast(cfg Config) (*broadcast, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	public, err := key.PublicKey.Bytes()
	if err != nil {
		return nil, err
	}
	b := &broadcast{key: key, public: public, room: "live-" + rand.Text(), stream: "stream-" + rand.Text()}
	query := url.Values{"room": {b.room}, "relay": {cfg.RelayURL}, "sig": {"1"}, "autoplay": {"1"}}
	pk := url.QueryEscape(base64.StdEncoding.EncodeToString(public))
	b.link = cfg.WatchURL + "?" + query.Encode() + "#pk=" + pk + "&alg=" + algorithm + "&sid=" + url.QueryEscape(b.stream)
	return b, nil
}

func (b *broadcast) begin(t tracks, relayResumeBytes int) []byte {
	b.seq = 0
	b.previous = [32]byte{}
	b.segment = max(b.segment+1, time.Now().UnixMilli())
	return jsonFrame(frameHeader, object{
		"relayResumeBytes": relayResumeBytes,
		"type":             "chunkcast-webm", "version": 1, "room": b.room, "streamId": b.stream,
		"timestamp": b.segment, "mimeType": t.mime, "hasVideo": t.video != 0, "hasAudio": t.audio != 0,
		"signature": object{"enabled": true, "version": 1, "alg": algorithm, "publicKey": b.public,
			"streamId": b.stream, "segmentId": b.segment},
	})
}

type pair struct {
	seq              uint32
	keyframe         bool
	signature, media []byte
	signedAt         time.Time
}

func (p pair) size() int { return len(p.signature) + len(p.media) }

// Chunkcast v1 signs the media hash, its predecessor, both identities and
// the segment cursor. WebCrypto expects fixed-width r || s, not ASN.1.
func (b *broadcast) sign(data []byte, keyframe bool) (pair, error) {
	signedAt := time.Now()
	now := signedAt.UnixMilli()
	hash := sha256.Sum256(data)
	buf := le.AppendUint16([]byte{1}, uint16(len(b.room)))
	buf = le.AppendUint16(buf, uint16(len(b.stream)))
	buf = le.AppendUint64(buf, uint64(b.segment))
	buf = le.AppendUint32(buf, b.seq)
	buf = le.AppendUint64(buf, uint64(now))
	buf = append(buf, hash[:]...)
	buf = append(buf, b.previous[:]...)
	buf = append(buf, b.room...)
	buf = append(buf, b.stream...)
	digest := sha256.Sum256(buf)
	r, s, err := ecdsa.Sign(rand.Reader, b.key, digest[:])
	if err != nil {
		return pair{}, err
	}
	raw := make([]byte, 64)
	r.FillBytes(raw[:32])
	s.FillBytes(raw[32:])
	sig := jsonFrame(frameSignature, object{
		"v": 1, "alg": algorithm, "sid": b.stream, "sg": b.segment, "seq": b.seq, "ts": now,
		"ch": hash[:], "ph": b.previous[:], "sig": raw,
	})
	result := pair{b.seq, keyframe, sig, append([]byte{frameMedia}, data...), signedAt}
	b.previous = hash
	b.seq++
	return result, nil
}

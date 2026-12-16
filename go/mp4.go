package chunkcast

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// These limits include both boxes. Fastcast's default 2,000,000 byte
// packet limit also needs one byte for the Chunkcast frame type.
const (
	initLimit  = 1 << 20
	mediaLimit = 1_999_999
)

var (
	errFormat = errors.New("expected fragmented MP4 with H.264 video, AAC-LC audio or both")
	errKey    = errors.New("no complete startup fragment (video requires an H.264 keyframe)")
	be        = binary.BigEndian
)

// Read exactly two 32-bit boxes. Reading the next header can block, so
// never read past mdat to detect the end of the current fragment.
func readPair(r io.Reader, first, second string, limit int) ([]byte, error) {
	var data []byte
	for _, typ := range []string{first, second} {
		var head [8]byte
		if _, err := io.ReadFull(r, head[:]); err != nil {
			if err == io.EOF && len(data) > 0 {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
		n := be.Uint32(head[:])
		if n < 8 || n > uint32(limit-len(data)) || string(head[4:]) != typ {
			return nil, errFormat
		}
		offset := len(data)
		data = append(data, make([]byte, int(n))...)
		copy(data[offset:], head[:])
		if _, err := io.ReadFull(r, data[offset+8:]); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	return data, nil
}

// boxes returns only the payloads of matching direct children. Never
// infer a track or codec from a byte string inside media or metadata.
func boxes(b []byte, name string) [][]byte {
	var found [][]byte
	for len(b) > 0 {
		if len(b) < 8 {
			return nil
		}
		n := be.Uint32(b)
		if n < 8 || n > uint32(len(b)) {
			return nil
		}
		if string(b[4:8]) == name {
			found = append(found, b[8:n])
			if len(found) > 2 {
				return nil
			}
		}
		b = b[n:]
	}
	return found
}

func child(b []byte, path ...string) []byte {
	for _, name := range path {
		list := boxes(b, name)
		if len(list) != 1 {
			return nil
		}
		b = list[0]
	}
	return b
}

type tracks struct {
	video, audio uint32
	mime         string
}

func parseTracks(init []byte) (tracks, error) {
	var t tracks
	moov := child(init, "moov")
	if len(child(moov, "mvex")) == 0 {
		return t, errFormat
	}
	for _, trak := range boxes(moov, "trak") {
		header := child(trak, "tkhd")
		if len(header) < 16 || header[0] > 1 {
			return t, errFormat
		}
		idAt := 12 + int(header[0])*8
		if len(header) < idAt+4 {
			return t, errFormat
		}
		id := be.Uint32(header[idAt:])
		mdia := child(trak, "mdia")
		handler := child(mdia, "hdlr")
		stsd := child(mdia, "minf", "stbl", "stsd")
		if id == 0 || len(handler) < 12 || len(stsd) < 8 || be.Uint32(stsd[4:]) != 1 {
			return t, errFormat
		}
		switch string(handler[8:12]) {
		case "vide":
			avc := child(stsd[8:], "avc1")
			if t.video != 0 || len(avc) < 78 {
				return t, errFormat
			}
			config := child(avc[78:], "avcC")
			if len(config) < 7 || config[0] != 1 || config[4]&3 != 3 {
				return t, errFormat
			}
			t.video = id
			t.mime = fmt.Sprintf("video/mp4;codecs=\"avc1.%x", config[1:4])
		case "soun":
			audio := child(stsd[8:], "mp4a")
			if t.audio != 0 || len(audio) < 28 || !aacLC(child(audio[28:], "esds")) {
				return t, errFormat
			}
			t.audio = id
		default:
			return t, errFormat
		}
	}
	if t.audio == t.video {
		return t, errFormat
	}
	if t.video == 0 {
		t.mime = "audio/mp4;codecs=\"mp4a.40.2"
	} else if t.audio != 0 {
		t.mime += ",mp4a.40.2"
	}
	t.mime += "\""
	return t, nil
}

// FFmpeg's ES descriptor has no optional stream dependency, URL or OCR.
func aacLC(esds []byte) bool {
	descriptor := func(b []byte, at int, tag byte) []byte {
		if len(b) <= at || b[at] != tag {
			return nil
		}
		size := 0
		for i := at + 1; i <= at+4 && i < len(b); i++ {
			size = size<<7 | int(b[i]&127)
			if b[i]&128 == 0 {
				if size > len(b)-i-1 {
					return nil
				}
				return b[i+1 : i+1+size]
			}
		}
		return nil
	}
	es := descriptor(esds, 4, 3)
	if len(es) < 3 || es[2]&0xe0 != 0 {
		return false
	}
	decoder := descriptor(es, 3, 4)
	config := descriptor(decoder, 13, 5)
	return len(config) >= 2 && decoder[0] == 0x40 && config[0]>>3 == 2
}

// Start or replay only at a complete fragment containing every declared
// track. If video is present, its first picture must be an IDR. FFmpeg writes moof-relative
// offsets and four-byte AVC NAL lengths with the documented muxer flags.
func (t tracks) randomAccess(pair []byte) bool {
	var video, audio bool
	start := int(be.Uint32(pair)) + 8
	for _, traf := range boxes(child(pair, "moof"), "traf") {
		h, run := child(traf, "tfhd"), child(traf, "trun")
		if len(h) < 8 || be.Uint32(h)&0x20001 != 0x20000 || len(run) < 12 || run[3]&1 == 0 || be.Uint32(run[4:]) == 0 {
			return false
		}
		pos := int(be.Uint32(run[8:]))
		if pos < start || pos >= len(pair) {
			return false
		}
		id := be.Uint32(h[4:])
		switch {
		case id == t.audio && id != 0 && !audio:
			audio = true
		case id == t.video && id != 0 && !video:
			for pos+5 <= len(pair) {
				n := be.Uint32(pair[pos:])
				if n == 0 || n > uint32(len(pair)-pos-4) {
					return false
				}
				typ := pair[pos+4] & 31
				if typ == 5 {
					video = true
					break
				}
				if typ >= 1 && typ <= 4 {
					return false
				}
				pos += 4 + int(n)
			}
		default:
			return false
		}
	}
	return (t.video == 0 || video) && (t.audio == 0 || audio)
}

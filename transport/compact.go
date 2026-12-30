package transport

import (
	"encoding/binary"
	"math"
	"time"
)

const packedHeader = 10
const packedTag = 0xb2

// PackedHeadroom is the prefix reserved for expanding a borrowed record in place.
const PackedHeadroom = Header - packedHeader

// Same contract as Encode followed by packRecord. Only caller-owned ring
// slots with the payload already at Header can use this path. Unrepresentable
// frames take the full validated path, including its existing error handling.
func packRingHeader(prefix []byte, f Frame) bool {
	if len(prefix) != Header || f.Kind != Stream || !valid(f) ||
		f.Flags > 1 || f.PN <= 1 || f.PN > math.MaxUint32 || f.Flow > math.MaxUint8 ||
		f.Offset/Payload > math.MaxUint32 {
		return false
	}
	writePackedHeader(prefix[PackedHeadroom:], f)
	return true
}

func writePackedHeader(dst []byte, f Frame) {
	dst[0] = packedTag | f.Flags
	dst[1] = byte(f.Flow)
	binary.BigEndian.PutUint32(dst[2:], uint32(f.PN))
	binary.BigEndian.PutUint32(dst[6:], uint32(f.Offset/Payload))
}

// Only within the authenticated synthetic transfer. The matched-build
// Settings record already binds the payload size. The record ciphertext,
// nonce, authentication tag and replay window are never modified.
// Explicit fields keep reordering and selective retransmissions independent.
func packRecord(dst, raw []byte) ([]byte, error) {
	f, e := Decode(raw)
	if e != nil {
		return nil, e
	}
	if f.Kind == Settings {
		return raw, nil
	}
	if f.Kind != Stream || f.Flags > 1 || f.PN > math.MaxUint32 || f.PN <= 1 || f.Offset/Payload > math.MaxUint32 || len(dst) < packedHeader+len(f.Data) {
		return nil, ErrFrame
	}
	writePackedHeader(dst, f)
	copy(dst[packedHeader:], f.Data)
	return dst[:packedHeader+len(f.Data)], nil
}

// ExpandPackedRecord restores one already authenticated stream header.
// dst may begin Header-packedHeader bytes before body to avoid copying data.
func ExpandPackedRecord(dst, body []byte) ([]byte, error) {
	if len(body) == Header+4 && body[0] == Version && body[1] == Settings {
		_, e := Decode(body)
		if e != nil {
			return nil, e
		}
		return body, nil
	}
	if len(body) <= packedHeader || len(body) > Payload+packedHeader || body[0]&0xfe != packedTag {
		return nil, ErrFrame
	}
	pn := uint64(binary.BigEndian.Uint32(body[2:]))
	if pn <= 1 {
		return nil, ErrFrame
	}
	f := Frame{Kind: Stream, Flags: body[0] & 1, PN: pn, Flow: uint32(body[1]), Offset: uint64(binary.BigEndian.Uint32(body[6:])) * Payload, Data: body[packedHeader:]}
	n, e := Encode(dst, f)
	if e != nil {
		return nil, e
	}
	return dst[:n], nil
}

// WritePackedDue uses exactly the same owner, expiry, flow credit and
// synchronous lifetime as WriteDue. The shortened header is written in
// sender-owned headroom. Neither stored payload nor the writer's slices
// are mutated by the writer. A retry always rebuilds a fresh header.
// The standalone profile is stream-only. No fallback to ambiguous framing.
func (s *Sender) WritePackedDue(now time.Duration, write func([][]byte) error) (int, error) {
	if (Payload != 1366 && Payload != 1334) || !s.control.opt.sparse() || s.control.opt.AdaptiveFEC {
		return 0, ErrState
	}
	return s.writeDue(now, write, true)
}

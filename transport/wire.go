// Package transport implements an experimental one-way session over an already
// authenticated packet channel. No sockets, routing or cryptography live here.
package transport

import (
	"encoding/binary"
	"errors"
	"math"
	"sync"
)

const (
	Version             = 2
	Header              = 24
	MaxWire             = Header*2 + Payload
	MaxFlows            = 64
	MaxQueued           = MaxOutstanding * Payload
	MaxReorder          = MaxOutstanding * Payload
	MaxOutstanding      = 4096
	MaxRanges           = 16
	MaxBatch            = 16
	MaxWideBatch        = 46
	Settings       byte = 1
	Stream         byte = 2
	Datagram       byte = 3
	Ack            byte = 4
	Parity         byte = 8
	AckMask        byte = 16
)

var (
	ErrFrame   = errors.New("invalid ACE frame")
	ErrState   = errors.New("invalid session state")
	ErrFull    = errors.New("queue or credit exhausted")
	ErrTimeout = errors.New("delivery budget exhausted")
	ErrExpired = errors.New("authorization expired")
	be         = binary.BigEndian
)

type Frame struct {
	Kind, Flags byte
	PN          uint64
	Flow        uint32
	Offset      uint64
	Data        []byte
}

func valid(f Frame) bool {
	if f.PN == 0 || f.PN == math.MaxUint64 || len(f.Data) > MaxWire-Header {
		return false
	}
	stream := f.Flow > 0 && f.Flow <= MaxFlows*2
	switch f.Kind {
	case Settings:
		return f.PN == 1 && f.Flow == 0 && (f.Flags == 0 || f.Flags == 1 || f.Flags == 3 || f.Flags == 7 || f.Flags == 15 || f.Flags == 31) && f.Offset == 0 && len(f.Data) == 4 && be.Uint16(f.Data) == Payload && be.Uint16(f.Data[2:]) == MaxFlows
	case Stream:
		return stream && f.Flags <= 3 && len(f.Data) > 0 && len(f.Data) <= Payload && (len(f.Data) == Payload || f.Flags == 1) && f.Offset%Payload == 0 && f.Offset <= math.MaxInt64-Payload
	case Datagram:
		return stream && f.Flags == 0 && f.Offset == 0 && len(f.Data) > 0 && len(f.Data) <= Payload
	case Parity:
		return f.Flow == 0 && (f.Flags == 8 || f.Flags == 16 || f.Flags == 32) && len(f.Data) == Header+Payload && f.PN > uint64(f.Flags)+1 && f.Offset == f.PN-uint64(f.Flags)
	case AckMask:
		return validMask(f)
	case Ack:
		if f.Flow != 0 || f.Flags > 1 || (f.Flags == 0) != (f.Offset == 0) || len(f.Data) < 17 || f.Data[0] == 0 || f.Data[0] > MaxRanges || len(f.Data) != 1+16*int(f.Data[0]) {
			return false
		}
		prev := uint64(math.MaxUint64)
		for d := f.Data[1:]; len(d) > 0; d = d[16:] {
			lo, hi := be.Uint64(d), be.Uint64(d[8:])
			if lo == 0 || hi < lo || hi >= prev || hi-lo >= MaxOutstanding {
				return false
			}
			prev = lo
		}
		return true
	}
	return false
}

// Decode borrows the input until the caller returns it to its owner.
func Decode(b []byte) (Frame, error) {
	if len(b) < Header || len(b) > MaxWire || b[0] != Version || b[3] != 0 {
		return Frame{}, ErrFrame
	}
	f := Frame{b[1], b[2], be.Uint64(b[4:]), be.Uint32(b[12:]), be.Uint64(b[16:]), b[24:]}
	if !valid(f) {
		return Frame{}, ErrFrame
	}
	return f, nil
}
func Encode(dst []byte, f Frame) (int, error) {
	if len(dst) < Header+len(f.Data) || !valid(f) {
		return 0, ErrFrame
	}
	writeHeader(dst, f)
	return Header + copy(dst[Header:], f.Data), nil
}
func writeHeader(dst []byte, f Frame) {
	dst[0] = Version
	dst[1] = f.Kind
	dst[2] = f.Flags
	dst[3] = 0
	be.PutUint64(dst[4:], f.PN)
	be.PutUint32(dst[12:], f.Flow)
	be.PutUint64(dst[16:], f.Offset)

}

type Packet struct {
	rescue  uint8
	pinned  bool
	compact bool
	raw     [MaxWire]byte
	n       int
}

var pool = sync.Pool{New: func() any { return new(Packet) }}

func packet(f Frame) *Packet {
	p := pool.Get().(*Packet)
	p.rescue = 0
	n, e := Encode(p.raw[:], f)
	if e != nil {
		panic("internal invalid output")
	}
	p.n = n
	return p
}
func (p *Packet) Bytes() []byte { return p.raw[:p.n:p.n] }

// Release exactly once, after the transport has consumed the datagram.
func (p *Packet) Release() { clear(p.raw[:p.n]); p.n = 0; pool.Put(p) }
func xorInto(dst, src []byte) {
	for len(src) >= 8 {
		be.PutUint64(dst, be.Uint64(dst)^be.Uint64(src))
		dst = dst[8:]
		src = src[8:]
	}
	for i, b := range src {
		dst[i] ^= b
	}
}

package transport

import (
	"bytes"
	"math"
	"testing"
)

func TestPackedRoundTrip(tst *testing.T) {
	var a, b, c [MaxWire]byte
	f := Frame{Kind: Stream, Flow: 127, PN: math.MaxUint32, Offset: math.MaxUint32 * Payload, Data: bytes.Repeat([]byte{7}, Payload)}
	for _, n := range []int{Payload, 1, 7, 101} {
		f.Data = f.Data[:n]
		if n != Payload {
			f.Flags = 1
		}
		used, e := Encode(a[:], f)
		if e != nil {
			tst.Fatal(e)
		}
		raw, e := packRecord(b[:], a[:used])
		if e != nil || len(raw) != n+10 {
			tst.Fatal(e)
		}
		v, e := ExpandPackedRecord(c[:], raw)
		if e != nil || !bytes.Equal(v, a[:used]) {
			tst.Fatal("changed record", e)
		}
		raw[1] = 0
		if _, e = ExpandPackedRecord(c[:], raw); e == nil {
			tst.Fatal("flow")
		}
	}
	f.PN++
	used, e := Encode(a[:], f)
	if e != nil {
		tst.Fatal(e)
	}
	if _, e = packRecord(b[:], a[:used]); e == nil {
		tst.Fatal("truncation")
	}
	if _, e = ExpandPackedRecord(c[:], b[:10]); e == nil {
		tst.Fatal("truncated")
	}
}

func TestPackedDirectRingEquivalent(t *testing.T) {
	var want, raw, ring [MaxWire]byte
	for i := Header; i < len(ring); i++ {
		ring[i] = byte(i * 31)
	}
	for _, flow := range []uint32{1, 2, 113, MaxFlows * 2} {
		for _, pn := range []uint64{2, 256, 1 << 20, math.MaxUint32} {
			for _, n := range []int{Payload, Payload - 1, 48, 1} {
				data := ring[Header : Header+n]
				f := Frame{Kind: Stream, Flow: flow, PN: pn, Data: data, Offset: math.MaxUint32 * Payload}
				if n != Payload || pn%2 != 0 {
					f.Flags = 1
				}
				used, e := Encode(raw[:], f)
				if e != nil {
					t.Fatal(e)
				}
				expected, e := packRecord(want[:], raw[:used])
				if e != nil || !packRingHeader(ring[:Header], f) || !bytes.Equal(expected, ring[PackedHeadroom:used]) {
					t.Fatal(e, flow, pn, n)
				}
			}
		}
	}
	for _, issue := range []string{"pn", "prefix", "flow", "datagram", "fec", "tail", "offset", "first", "align"} {
		f := Frame{Kind: Stream, Flow: 1, PN: 2, Data: ring[Header : Header+Payload]}
		h := ring[:Header]
		switch issue {
		case "pn":
			f.PN = math.MaxUint32 + 1
		case "prefix":
			h = h[:Header-1]
		case "flow":
			f.Flow = MaxFlows*2 + 1
		case "datagram":
			f.Kind = Datagram
		case "fec":
			f.Flags = 2
		case "tail":
			f.Data = f.Data[:2]
		case "offset":
			f.Offset = (math.MaxUint32 + 1) * Payload
		case "first":
			f.PN = 1
		case "align":
			f.Offset = 1
		}
		before := ring
		if packRingHeader(h, f) || before != ring {
			t.Fatal(issue)
		}
	}
}

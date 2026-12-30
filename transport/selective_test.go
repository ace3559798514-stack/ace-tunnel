package transport

import (
	"testing"
	"time"
)

func TestSelectiveWordsAfterWrap(t *testing.T) {
	r := NewReceiver(Selective(), time.Minute)
	for pn := uint64(1); pn <= history*3+1; pn++ {
		if pn%7 != 0 {
			r.window.accept(pn)
			r.schedule(pn, true)
		}
		if pn%37 != 0 && pn > 67 {
			continue
		}
		a := r.AckDue(0)
		if a == nil {
			continue
		}
		f, err := Decode(a.Bytes())
		if err != nil || f.Kind != AckMask {
			t.Fatalf("top=%d %v", pn, err)
		}
		for j := uint64(0); j < maskWords && j <= f.Offset/64; j++ {
			word := be.Uint64(f.Data[8*j:])
			for b := uint64(0); b < 64; b++ {
				n := (f.Offset/64-j)*64 + b
				if (word&(1<<b) != 0) != (n > 0 && n <= f.Offset && n%7 != 0) {
					t.Fatal(n, f.Offset)
				}
			}
		}
		a.Release()
	}
}
func TestSelectiveMalformed(t *testing.T) {
	data := make([]byte, 8*maskWords)
	f := Frame{Kind: AckMask, PN: 10, Offset: 63, Data: data}
	if valid(f) {
		t.Fatal("absent high")
	}
	be.PutUint64(data, 1<<63)
	if !valid(f) {
		t.Fatal("high")
	}
	data[10] = 2
	if valid(f) {
		t.Fatal("pre-zero")
	}
	data[10] = 0
	data[7] = 1
	if valid(f) {
		t.Fatal("zero PN")
	}
	data[7] = 0
	f.Offset = 62
	if valid(f) {
		t.Fatal("future PN")
	}
	f.Offset = 63
	p := packet(f)
	defer p.Release()
	for _, o := range []Options{DeepResilient(), Selective()} {
		s := NewSender(o, time.Minute)
		s.sequence = 62
		if s.Feedback(0, p.Bytes()) != ErrFrame {
			t.Fatal("unissued")
		}
		s.sequence = 63
		if (s.Feedback(0, p.Bytes()) == nil) != o.MaskACK {
			t.Fatal("negotiation")
		}
	}
}
func TestMaskRestoresLateAckOnce(t *testing.T) {
	s := NewSender(Selective(), time.Minute)
	s.hello = true
	s.active = true
	s.sequence = 1
	id, e := s.Begin(0, 2*Payload, false)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Append(0, id, make([]byte, 2*Payload), true); e != nil {
		t.Fatal(e)
	}
	var out [4]*Packet
	for _, tm := range []time.Duration{0, 20 * ms, 125 * ms} {
		n, e := s.Poll(tm, out[:])
		if e != nil {
			t.Fatal(e)
		}
		for _, p := range out[:n] {
			p.Release()
		}
	}
	if s.Stats.Retransmits == 0 {
		t.Fatal("expected retry")
	}
	var data [8 * maskWords]byte
	be.PutUint64(data[:], 12)
	for i := uint64(1); i <= 2; i++ {
		p := packet(Frame{Kind: AckMask, PN: i, Offset: 3, Data: data[:]})
		if e = s.Feedback(140*ms, p.Bytes()); e != nil {
			t.Fatal(e)
		}
		p.Release()
	}
	if !s.Done() || len(s.aliases) > 0 || s.Stats.LateACKs == 0 || s.control.epochCount > 2 {
		t.Fatal(s.Stats, len(s.index))
	}
}

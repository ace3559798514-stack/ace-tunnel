package transport

import (
	"testing"
	"time"
)

func TestV07RingBitmapWrappedCredit(t *testing.T) {
	s := NewSender(DeepResilient(), time.Minute)
	id, e := s.Begin(0, Payload*4, false)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Append(0, id, make([]byte, Payload*4), false); e != nil {
		t.Fatal(e)
	}
	j := s.jobs[0]
	// Out-of-order completion cannot free a gap; contiguous release clears bits.
	finish := func(off int) { s.finish(&outstanding{owner: j, frame: Frame{Offset: uint64(off)}}) }
	finish(Payload)
	finish(3 * Payload)
	if s.Credit(id) != 0 {
		t.Fatal("premature credit")
	}
	finish(0)
	if s.Credit(id) != 2*Payload {
		t.Fatal("contiguous credit", s.Credit(id))
	}
	if e = s.Append(0, id, make([]byte, 2*Payload), false); e != nil {
		t.Fatal(e)
	}
	finish(2 * Payload)
	if s.Credit(id) != 2*Payload {
		t.Fatal("second contiguous credit", s.Credit(id))
	}
	finish(5 * Payload)
	if s.Credit(id) != 2*Payload {
		t.Fatal("wrapped gap credit")
	}
	finish(4 * Payload)
	if s.Credit(id) != 4*Payload {
		t.Fatal("wrapped complete credit")
	}
}
func TestV07AggregateCleanACK(t *testing.T) {
	a, b := newControl(DeepResilient()), newControl(DeepResilient())
	a.RTT = 75 * time.Millisecond
	b.RTT = a.RTT
	a.MinRTT = a.RTT
	b.MinRTT = b.RTT
	now := time.Millisecond
	for i := 0; i < 32; i++ {
		a.ack(now, Payload+Header)
	}
	b.ackCount(now, 32, 32*(Payload+Header))
	if a.Window != b.Window || a.path.delivered != b.path.delivered || a.epochBytes != b.epochBytes {
		t.Fatal(a.Model, b.Model)
	}
}

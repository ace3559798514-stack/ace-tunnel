package transport

import (
	"testing"
	"time"
)

func TestCohortAccounting(t *testing.T) {
	s := NewSender(Cohort(), time.Minute)
	s.confirmed[0] = ackWord{0, ^uint64(1)}
	s.confirmed[1] = ackWord{1, 65535}
	s.ageMasks(7)
	if s.control.meter.width != 0 {
		t.Fatal("premature")
	}
	for _, n := range []uint64{8, 9, 9, 8} {
		s.ageMasks(n)
	}
	m := &s.control.meter
	if m.width != 127 || m.missing != 48 || m.next != 2 {
		t.Fatal(m)
	}
	s.confirmed[3] = ackWord{3, ^uint64(0)}
	s.ageMasks(2008)
	if m.width != 2001*64-1 || m.missing != m.width-79 {
		t.Fatal("jump or stale", m)
	}
	s.control.reportRound(80*time.Millisecond, 70*time.Millisecond, 4096, false)
	if m.width != 0 || m.missing != 0 || m.next != 2001 {
		t.Fatal("reset", m)
	}
}

package transport

import (
	"testing"
	"time"
)

func TestNewAckOnlyReopensTimedOutFlight(t *testing.T) {
	opt := Clocked()
	opt.Rejoin = true
	s := NewSender(opt, time.Minute)
	s.active = true
	s.sequence = 512
	s.first = &outstanding{frame: Frame{PN: 452}}
	s.slots = 129
	s.control.RTT = 72 * time.Millisecond
	s.control.MinRTT = s.control.RTT
	s.control.Window = 2
	s.control.path.lastAck = time.Second
	s.rejoinACK(2*time.Second, 50, 50, s.control.RTT)
	s.restoreCredit()
	if s.rejoin.fence != 512 || s.control.Window != 2 {
		t.Fatal("old ACK granted credit")
	}
	s.control.path.lastAck = 2 * time.Second
	s.rejoinACK(2*time.Second+time.Millisecond, 30, 0, 0)
	s.restoreCredit()
	if s.control.Window != 2 {
		t.Fatal("late ACK")
	}
	s.rejoinACK(2*time.Second+73*time.Millisecond, 4, 2, 73*time.Millisecond)
	s.restoreCredit()
	if s.control.Window != 4 {
		t.Fatal(s.control.Window)
	}
	s.control.Window = 2
	s.rejoinACK(2*time.Second+76*time.Millisecond, 50, 20, 110*time.Millisecond)
	s.restoreCredit()
	if s.control.Window != 2 {
		t.Fatal("ACK in queue")
	}
	s.first.frame.PN = 520
	s.rejoinACK(2*time.Second+99*time.Millisecond, 1, 1, 71*time.Millisecond)
	if s.rejoin != (rejoin{}) {
		t.Fatal("epoch did not end")
	}
}

package fusion

import (
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
	"testing"
	"time"
)

func TestBusyIsObservedEvenBySparseSenders(test *testing.T) {
	s := scheduler{lanes: make([]lane, 2)}
	for i := range s.lanes {
		s.lanes[i].s = t.NewSender(t.FusedLane(), time.Minute)
		s.lanes[i].due = time.Second
	}
	calls := 0
	load := true
	h := Hooks{Busy: func() bool { calls++; return load }}
	s.checkPressure(0, h)
	if calls != 1 || !s.hostBusy || s.lanes[0].due != 0 || s.lanes[1].due != 0 {
		test.Fatal("unsampled at startup")
	}
	load = false
	s.checkPressure(time.Millisecond, h)
	if calls != 1 || !s.hostBusy {
		test.Fatal("per-packet sample")
	}
	s.checkPressure(time.Minute, h)
	if calls != 2 || s.hostBusy {
		test.Fatal("stale protection after idle")
	}
}

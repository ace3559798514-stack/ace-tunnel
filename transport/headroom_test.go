package transport

import (
	"testing"
	"time"
)

func TestHostPressureKeepsRequiredRecovery(t *testing.T) {
	s, o := repairSeed()
	exp, mode, window := s.expiry, s.control.opt, s.control.Window
	s.SetHostBusy(true)
	if s.nextRepair(time.Second+4*time.Millisecond) != nil || !s.control.hostBusy || s.activeAt(o.frame.PN) != o || s.expiry != exp || s.terminal != nil || s.control.conserve || s.control.Window != window || s.control.opt != mode {
		t.Fatal("host advice affected the session")
	}
	s.scheduleRepair(time.Second+5*time.Millisecond, o)
	s.SetHostBusy(false)
	if s.nextRepair(time.Second+10*time.Millisecond) != nil {
		t.Fatal("stale extra copy")
	}
	s.scheduleRepair(time.Second+11*time.Millisecond, o)
	pkt := s.nextRepair(time.Second + 15*time.Millisecond)
	if pkt == nil {
		t.Fatal("fallback did not clear")
	}
	pkt.Release()
	s.SetHostBusy(true)
	if e := s.check(exp); e != ErrExpired {
		t.Fatal("lease extended", e)
	}
}

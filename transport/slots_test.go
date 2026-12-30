package transport

import (
	"testing"
	"time"
)

func TestFastSlotWrapAndSpill(t *testing.T) {
	s := NewSender(Indexed(), time.Minute)
	if len(s.fast) < 8192 {
		t.Fatal(len(s.fast))
	}
	a := &outstanding{frame: Frame{PN: 1}}
	b := &outstanding{frame: Frame{PN: 1 + uint64(len(s.fast))}}
	s.putActive(a)
	s.putActive(b)
	if s.activeAt(1) != a || s.activeAt(b.frame.PN) != b || s.countActive() != 2 || len(s.index) != 1 {
		t.Fatal("collision")
	}
	s.removeActive(a)
	if s.activeAt(1) != nil || s.activeAt(b.frame.PN) != b || s.countActive() != 1 {
		t.Fatal("remove")
	}
	s.putActive(a)
	s.removeActive(b)
	if s.activeAt(b.frame.PN) != nil || s.activeAt(1) != a || s.countActive() != 1 {
		t.Fatal("spill")
	}
	s.removeActive(a)
	if s.countActive() != 0 {
		t.Fatal("leak")
	}
}

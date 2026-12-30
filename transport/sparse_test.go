package transport

import (
	"testing"
	"time"
)

func TestSparseLeaseAndLogicalWindow(t *testing.T) {
	b := new(Budget)
	s, e := newSession(b, grant(), 0, Client, Sparse())
	if e != nil || b.InUse() != SparseBytes+(16<<20) || b.InUse() > PayloadBudget {
		t.Fatal(b.InUse(), e)
	}
	if _, e = newSession(b, grant(), 0, Server, Sparse()); e != ErrFull {
		t.Fatal("second session", e)
	}
	id, e := s.Begin(0, SparseBytes, false)
	if e != nil || s.Credit(id) != SparseBytes/2 {
		t.Fatal(e, s.Credit(id))
	}
	if _, e = s.Begin(0, Payload, false); e != ErrFull {
		t.Fatal("logical cap", e)
	}
	var p [1]*Packet
	n, e := s.tx.Poll(0, p[:])
	if n != 1 || e != nil {
		t.Fatal(e)
	}
	defer p[0].Release()
	old := NewReceiver(Indexed(), time.Minute)
	if old.Input(0, p[0].Bytes(), func(uint32, []byte, bool, bool) error { return nil }) != ErrFrame {
		t.Fatal("old peer accepted new credit")
	}
	s.Close()
	if b.InUse() != 0 {
		t.Fatal("budget")
	}
}

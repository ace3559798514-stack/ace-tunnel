package transport

import (
	"testing"
	"time"
)

func TestDeepResilientNegotiationAndBounds(t *testing.T) {
	o := DeepResilient()
	if o.flight() != 8192 || o.capacity() != 16384*Payload || o.setting() != 3 || Resilient().capacity() != 8192*Payload {
		t.Fatal("bad profile bounds")
	}
	s := NewSender(o, time.Minute)
	if _, e := s.Begin(0, 16384*Payload, false); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Begin(0, Payload, false); e != ErrFull {
		t.Fatal("capacity not bounded", e)
	}
	var out [MaxWideBatch]*Packet
	n, e := s.Poll(0, out[:])
	if n != 1 || e != nil {
		t.Fatal(n, e)
	}
	defer out[0].Release()
	f, e := Decode(out[0].Bytes())
	if e != nil || f.Flags != 3 {
		t.Fatal(e, f.Flags)
	}
	old := NewReceiver(Resilient(), time.Minute)
	if e = old.Input(0, out[0].Bytes(), func(uint32, []byte, bool, bool) error { return nil }); e != ErrFrame {
		t.Fatal("old peer accepted incompatible deep credit", e)
	}
	rx := NewReceiver(o, time.Minute)
	if e = rx.Input(0, out[0].Bytes(), func(uint32, []byte, bool, bool) error { return nil }); e != nil {
		t.Fatal(e)
	}
}

package transport

import (
	"testing"
	"time"
)

func TestRapidSettingsNeverLeakData(t *testing.T) {
	s := NewSender(Rapid(), time.Second)
	if _, e := s.Enqueue([]byte("held"), false, false); e != nil {
		t.Fatal(e)
	}
	for _, d := range []time.Duration{0, 24, 72, 372} {
		var batch [MaxWideBatch]*Packet
		if due := s.NextWake(); due != d*time.Millisecond {
			t.Fatalf("wake %s wanted %d ms", due, d)
		}
		n, e := s.Poll(d*time.Millisecond, batch[:])
		if e != nil || n != 1 {
			t.Fatal(n, e)
		}
		f, e := Decode(batch[0].Bytes())
		if e != nil || f.Kind != Settings || f.PN != 1 || s.active || s.countActive() != 1 {
			t.Fatal("before ACK")
		}
		batch[0].Release()
	}
	var batch [MaxWideBatch]*Packet
	if n, e := s.Poll(time.Second, batch[:]); n != 0 || e != ErrExpired {
		t.Fatal(n, e)
	}
}

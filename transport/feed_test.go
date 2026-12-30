package transport

import (
	"bytes"
	"testing"
	"time"
)

func TestRingCredit(t *testing.T) {
	s := NewSender(Wide(), time.Minute)
	id, e := s.Begin(0, 3*Payload, false)
	if e != nil {
		t.Fatal(e)
	}
	d := bytes.Repeat([]byte{1}, 3*Payload)
	if s.Append(0, id, d, false) != nil || s.Credit(id) != 0 || s.Append(0, id, d[:1], true) != ErrFull {
		t.Fatal("credit")
	}
	s.active = true
	s.hello = true
	s.sequence = 1
	var sent []*outstanding
	for i := 0; i < 3; i++ {
		p, e := s.produce(time.Duration(i) * ms)
		if e != nil || p == nil {
			t.Fatal(e)
		}
		p.Release()
		sent = append(sent, s.last)
	}
	finish := func(i int) { s.pop(sent[i]); s.finish(sent[i]) }
	finish(1)
	if s.Credit(id) != 0 {
		t.Fatal("reused unacked prefix")
	}
	finish(0)
	if s.Credit(id) != 2*Payload {
		t.Fatal("credit not reclaimed")
	}
	if s.Append(3*ms, id, d[:1], false) != ErrFrame {
		t.Fatal("split write")
	}
	if s.Append(3*ms, id, bytes.Repeat([]byte{2}, Payload+1), true) != nil {
		t.Fatal("last")
	}
	if !bytes.Equal(sent[2].frame.Data, d[:Payload]) {
		t.Fatal("overwrite")
	}
	finish(2)
	for i, size := range []int{Payload, 1} {
		p, e := s.produce(4 * ms)
		if e != nil || p == nil {
			t.Fatal(e)
		}
		f, e := Decode(p.Bytes())
		if e != nil || f.Offset != uint64(3+i)*Payload || len(f.Data) != size || f.Flags != byte(i) || f.Data[0] != 2 {
			t.Fatal("wrap or FIN")
		}
		p.Release()
		o := s.last
		s.pop(o)
		s.finish(o)
	}
	if !s.Done() || s.Append(5*ms, id, d, true) != ErrState {
		t.Fatal("stream reopened")
	}
}
func TestWideReservation(t *testing.T) {
	b := new(Budget)
	var peers []*Session
	count := PayloadBudget / (2 * reserve)
	for i := 0; i < count; i++ {
		s, e := NewWideSession(b, grant(), 0, Client)
		if e != nil {
			t.Fatal(e)
		}
		peers = append(peers, s)
	}
	if b.InUse() != int64(count*2*reserve) {
		t.Fatal(b.InUse())
	}
	// Some negotiated payload sizes leave room for one narrow peer.
	if PayloadBudget-2*count*reserve >= reserve {
		tail, e := NewSession(b, grant(), 0, Client)
		if e != nil || b.InUse() != int64((count*2+1)*reserve) {
			t.Fatal("unused narrow slot", e)
		}
		peers = append(peers, tail)
	}
	if _, e := NewSession(b, grant(), 0, Client); e != ErrFull {
		t.Fatal("shared limit")
	}
	for _, s := range peers {
		s.Close()
	}
	if b.InUse() != 0 {
		t.Fatal("budget")
	}
}
func TestRejectMismatchedWindows(t *testing.T) {
	for _, o := range []Options{Wide(), Efficient()} {
		s := NewSender(o, time.Second)
		o.Wide = !o.Wide
		r := NewReceiver(o, time.Second)
		var batch [1]*Packet
		if n, e := s.Poll(0, batch[:]); n != 1 || e != nil {
			t.Fatal(n, e)
		}
		e := r.Input(0, batch[0].Bytes(), func(uint32, []byte, bool, bool) error { return nil })
		batch[0].Release()
		if e != ErrFrame || r.active {
			t.Fatal("incompatible peer")
		}
	}
}

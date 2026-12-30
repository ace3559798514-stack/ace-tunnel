package transport

import (
	"testing"
	"time"
)

func TestArrivalRequiresNegotiation(t *testing.T) {
	o := Clocked()
	if o.setting() != 15 {
		t.Fatal("old setting changed")
	}
	o.Arrival = true
	if o.setting() != 31 {
		t.Fatal("missing negotiation")
	}
	s := NewSender(o, time.Minute)
	r := NewReceiver(o, time.Minute)
	const now = time.Millisecond
	if _, e := s.Begin(0, 256*Payload, false); e != nil {
		t.Fatal(e)
	}
	var xs [MaxWideBatch]*Packet
	n, e := s.Poll(now, xs[:])
	if e != nil || n != 1 {
		t.Fatal(n, e)
	}
	defer xs[0].Release()
	deliver := func(uint32, []byte, bool, bool) error { return nil }
	if e := NewReceiver(Clocked(), time.Minute).Input(now, xs[0].Bytes(), deliver); e != ErrFrame {
		t.Fatal("old peer accepted", e)
	}
	if e := r.Input(now, xs[0].Bytes(), deliver); e != nil {
		t.Fatal(e)
	}
	p := r.AckDue(now)
	if p == nil {
		t.Fatal("missing ack")
	}
	defer p.Release()
	f, e := Decode(p.Bytes())
	if e != nil || f.Flags != 1 || len(f.Data) != 80 || be.Uint64(f.Data[64:]) != 1000 || be.Uint64(f.Data[72:]) != 1 {
		t.Fatal(f, e)
	}
	if e := s.Feedback(now+72*time.Millisecond, p.Bytes()); e != nil || !s.active {
		t.Fatal(e)
	}
	f.Flags = 0
	if validMask(f) {
		t.Fatal("unknown legacy extension accepted")
	}
	f.Flags = 1
	be.PutUint64(f.Data[72:], 2)
	if validMask(f) {
		t.Fatal("impossible count accepted")
	}
	be.PutUint64(f.Data[72:], 1)
	be.PutUint64(f.Data[64:], ^uint64(0))
	if validMask(f) {
		t.Fatal("time overflow")
	}
}
func TestArrivalRejectsClockRegressionAndCompressedSample(t *testing.T) {
	var h arrivalControl
	h.observe(arrivalPoint{1, 500, 50, 60, time.Millisecond}, 72*time.Millisecond)
	h.observe(arrivalPoint{2, 200500, 5550, 6060, 201 * time.Millisecond}, 72*time.Millisecond)
	if h.pace <= 0 {
		t.Fatal("did not sample")
	}
	good := h
	h.observe(arrivalPoint{1, 500, 50, 60, time.Millisecond}, 72*time.Millisecond)
	if good != h {
		t.Fatal("reordered ACK overwrote rate")
	}
	h.observe(arrivalPoint{3, 400500, 11050, 12060, 210 * time.Millisecond}, 72*time.Millisecond)
	if h.pace != 0 {
		t.Fatal("compressed ACK")
	}
	h = good
	h.observe(arrivalPoint{3, 10, 5551, 6061, 210 * time.Millisecond}, 72*time.Millisecond)
	if h.pace != 0 {
		t.Fatal("peer time rollback")
	}
}

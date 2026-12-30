package transport

import (
	"testing"
	"time"
)

func TestStripeDecision(t *testing.T) {
	for _, v := range []struct {
		name        string
		total, miss int
		expect      int
	}{{"gain", 75, 170, 2}, {"flat", 61, 170, 1}, {"loss", 74, 460, 1}, {"blackhole", 75, 1000, 1}} {
		var a StripeAdvisor
		for j := 1; j <= 6; j++ {
			w := StripeWindow{At: time.Duration(j) * 2 * time.Second, Span: 2 * time.Second, RTT: 78 * time.Millisecond, Floor: 69 * time.Millisecond, Sent: [2]uint64{2000, 0}, Miss: [2]uint64{350, 0}, Bytes: 60 << 20}
			if j >= 3 {
				w.Sent = [2]uint64{1000, 1000}
				w.Miss = [2]uint64{175, uint64(v.miss)}
				w.Bytes = v.total << 20
			}
			if j >= 5 {
				w.Bytes = 53 << 20
			}
			d := a.Observe(w)
			if j == 1 && d.Lanes != 1 || j == 2 && d.Lanes != 2 || j == 4 && d.Lanes != v.expect || j == 6 && d.Lanes != 1 {
				t.Fatalf("%s step %d %+v", v.name, j, d)
			}
		}
	}
}
func TestStripeGuards(t *testing.T) {
	var a StripeAdvisor
	w := StripeWindow{Span: 2 * time.Second, RTT: 75 * time.Millisecond, Floor: 67 * time.Millisecond, Sent: [2]uint64{4000}, Miss: [2]uint64{600}, Bytes: 60 << 20}
	for i := 1; i <= 2; i++ {
		w.At += w.Span
		if a.Observe(w).Lanes != i {
			t.Fatal("initial state")
		}
	}
	w.At += w.Span
	w.Busy = true
	if a.Observe(w).Lanes != 1 {
		t.Fatal("pressure")
	}
	if a.Observe(w).Reason != "stale" {
		t.Fatal("duplicate feedback")
	}
}
func TestStripePrefix(t *testing.T) {
	s := NewSender(TimedRecovery(), time.Minute)
	id, e := s.Begin(0, 100*Payload, false)
	if e != nil {
		t.Fatal(e)
	}
	for _, i := range []uint32{0, 2, 3, 100} {
		if _, ok := s.ConfirmedPrefix(i); ok {
			t.Fatal(i)
		}
	}
	if n, ok := s.ConfirmedPrefix(id); !ok || n != 0 {
		t.Fatal(n, ok)
	}
}
func TestStripeSparse(t *testing.T) {
	o := TimedRecovery()
	o.ProbeSparse = true
	c := newControl(o)
	c.MinRTT = 67 * time.Millisecond
	c.RTT = 82 * time.Millisecond
	c.path.samples = 8
	c.path.floor = 70 * time.Millisecond
	c.path.delivered = 500
	tick := func(n int) { c.probeSparse(time.Duration(n)*time.Second, c.RTT, c.RTT, 7*time.Millisecond, c.Window) }
	c.Window = 900
	tick(1)
	c.path.samples = 1
	c.path.floor = 76 * time.Millisecond
	c.path.delivered = 2
	c.Window = 2
	tick(2)
	tick(3)
	if c.Window <= 2 || c.Window > 3 {
		t.Fatal(c.Window)
	}
	c.Window = 2
	c.path.floor = 110 * time.Millisecond
	tick(4)
	tick(5)
	if c.Window != 2 {
		t.Fatal("queue")
	}
	c.path.floor = 75 * time.Millisecond
	c.hostBusy = true
	tick(6)
	tick(7)
	if c.Window != 2 {
		t.Fatal("busy")
	}
	c.hostBusy = false
	tick(8)
	tick(9)
	if c.Window != 2 {
		t.Fatal("pressure must discard credit")
	}
}

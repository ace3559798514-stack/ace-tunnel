package transport

import (
	"testing"
	"time"
)

func TestRecoveryRoundDecisions(t *testing.T) {
	c := newControl(Resilient())
	c.MinRTT = 70 * ms
	c.RTT = c.MinRTT
	c.Window = 100
	c.threshold = 2
	c.path.start = ms
	c.path.lastAck = ms
	c.path.priorLoss = .14
	round := func(rtt time.Duration, delivered, loss int) {
		at := c.path.start
		for i := 0; i < loss; i++ {
			c.loss(at + 2*ms)
		}
		for i := 0; i < delivered; i++ {
			c.sample(rtt)
			c.ack(at+3*ms, Payload)
		}
		c.ack(at+120*ms, Payload)
	}
	round(70*ms, 82, 14)
	if c.Window <= 100 || c.Probes != 1 {
		t.Fatal("flat feedback", c.Model)
	}
	high := c.Window
	round(102*ms, 98, 11)
	if c.Window >= high || c.Cuts != 1 {
		t.Fatal("standing queue", c.Model)
	}
	high = c.Window
	round(70*ms, 40, 37)
	if c.Window >= high || c.Cuts != 2 {
		t.Fatal("burst", c.Model)
	}
	high = c.Window
	c.loss(c.path.lastAck + 2*time.Second)
	if c.Window >= high {
		t.Fatal("feedback outage", c.Model)
	}
}
func TestRecoveryDoesNotAcknowledgeHoles(t *testing.T) {
	r := NewReceiver(Resilient(), time.Minute)
	r.Stats.Received = 151
	r.gapAt = 151
	for _, n := range []uint64{1, 3, 4, 7, 10, 11, 14} {
		r.window.accept(n)
	}
	r.schedule(14, true)
	a := r.AckDue(0)
	if a == nil {
		t.Fatal("missing confirmation")
	}
	defer a.Release()
	f, e := Decode(a.Bytes())
	if e != nil {
		t.Fatal(e)
	}
	seen := map[uint64]bool{}
	for d := f.Data[1:]; len(d) > 0; d = d[16:] {
		for i := be.Uint64(d); i <= be.Uint64(d[8:]); i++ {
			if !r.window.seen(i) || seen[i] {
				t.Fatal("unseen or duplicate", i)
			}
			seen[i] = true
		}
	}
	if len(seen) != 7 {
		t.Fatal(seen)
	}
}
func TestTailProbeRequiresNewEvidence(t *testing.T) {
	s := NewSender(Resilient(), time.Minute)
	s.control.RTT = 70 * ms
	el := &outstanding{frame: Frame{Kind: Stream, PN: 15}, sent: 100 * ms, retries: 3}
	slow := s.lossDue(el)
	s.control.path.lastAck = el.sent
	if s.lossDue(el) != slow {
		t.Fatal("stale ACK")
	}
	s.control.path.lastAck += ms
	if got := s.lossDue(el); got >= slow || got < el.sent+100*ms {
		t.Fatal(got)
	}
}

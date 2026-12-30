package transport

import (
	"testing"
	"time"
)

// The peer provides elapsed time, never an absolute timestamp or authority
// to retire a byte. Newly acknowledged local records limit every estimate.
func TestDualIntervals(t *testing.T) {
	seed := func() dualClock {
		var h dualClock
		h.observe(arrivalPoint{1, 1 << 50, 1001, 1500, 2 * time.Second}, 1900*ms, 130)
		return h
	}
	for _, why := range []string{"good", "lag", "old", "reorder", "jump", "burst", "clockback", "moved", "alias", "above", "zero", "stale"} {
		h := seed()
		a := arrivalPoint{2, 1<<50 + 158000, 1001 + 6400, 1500 + 8000, 2160 * ms}
		sent := 2060 * ms
		now := a.at
		ack := 6100
		switch why {
		case "lag":
			now += 105 * ms
		case "old":
			a.seq = 1
		case "reorder":
			a.high = 1300
		case "jump":
			a.us += 1100000
		case "burst":
			a.us = 1<<50 + 80000
		case "clockback":
			a.us = 1 << 45
		case "moved":
			sent = 1901 * ms
		case "alias":
			sent = 0
		case "above":
			a.unique = 12001
		case "zero":
			ack = 0
		case "stale":
			now = 2005 * ms
		}
		h.observe(a, sent, ack)
		d, ok := h.window(now, 77*ms)
		if why != "good" {
			if ok {
				t.Error("invalid timing", why, d)
			}
			continue
		}
		if !ok || d.packets != 8000 || d.delivered != 6100 || d.acked != 160*ms || d.sent != 160*ms || d.received != 158*ms {
			t.Fatal(d, ok)
		}
		if _, ok = h.window(now+ms, 77*ms); ok {
			t.Fatal("used twice")
		}
	}
}

func TestDualPlateauAndPressure(t *testing.T) {
	h := dualClock{pace: 42000, offer: 41000, useful: 34200, loss: .17}
	d := serviceWindow{160 * ms, 160 * ms, 160 * ms, 7300, 5400}
	if to := h.target(d, 42000, false); to >= 42000 {
		t.Error("bought nothing", to)
	}
	for _, why := range []string{"busy", "stale", "gap", "severe", "queue", "idle", "expired", "quiet"} {
		c := newControl(DualClock())
		c.Window = 3900
		c.RTT = 78 * ms
		c.MinRTT = 75 * ms
		c.path.start = time.Second - c.RTT
		c.path.samples = 20
		c.path.floor = 76 * ms
		c.path.delivered = 2400
		c.meter.width = 3024
		c.meter.missing = 583
		c.dual = dualClock{at: 920 * ms, pace: 38600, early: 18}
		c.dual.end.at = time.Second
		switch why {
		case "busy":
			c.hostBusy = true
		case "stale":
			c.dual.end.at = 777 * ms
		case "gap":
			c.path.samples = 0
		case "severe":
			c.meter.missing = 1440
		case "idle":
			c.conserve = true
		case "expired":
			c.dual.at = 400 * ms
		}
		if active := c.dualRound(c.RTT, c.RTT, 7*ms, why == "queue"); active != (why == "quiet") {
			t.Error("invalid handoff", why)
		}
		if why != "quiet" && c.dual.pace > 0 {
			t.Error("stale pace", why)
		}
	}
	if !(DualClock().setting() == 31 && TimedRecovery().setting() == 15) {
		t.Fatal("profile mismatch")
	}
}

func TestDualNoBacklogOnHostSignal(t *testing.T) {
	s := NewSender(DualClock(), time.Minute)
	s.control.clock = deliveryClock{dual: true, pace: 30000}
	s.control.dual = dualClock{pace: 30000}
	s.SetHostBusy(true)
	s.SetHostBusy(false)
	if s.control.clock.pace != 0 || s.control.dual.pace != 0 || s.control.clock.dual {
		t.Fatal("stale pace")
	}
}

// Model an ACK bottleneck independently of the full simulator. Recalculate
// real delivery each time instead of pretending each offered packet arrived.
func TestDualClosedFeedback(t *testing.T) {
	for _, loss := range []float64{.148, .177, .209, .229} {
		h := dualClock{pace: 30000}
		good := 0
		peak := 0.
		for i := 0; i < 75; i++ {
			offer := int(h.pace * .16)
			ack := int(float64(min(offer, 7860)) * (1 - loss))
			d := serviceWindow{160 * ms, 160 * ms, 160 * ms, uint64(offer), uint64(ack)}
			next := h.target(d, h.pace, i%13 == 11)
			if next <= 0 {
				t.Fatalf("collapse %.3f epoch %d offer %d delivered %d", loss, i, offer, ack)
			}
			h.pace = next
			peak = max(peak, next)
			if i >= 25 && ack >= int(7860*.92*(1-loss)) {
				good++
			}
		}
		if good < 42 || peak > 67500 {
			t.Errorf("loss %.3f good %d/50 peak %.0f", loss, good, peak)
		}
		if n := h.target(serviceWindow{160 * ms, 160 * ms, 160 * ms, 8000, 2500}, h.pace, false); n != 0 {
			t.Error("no exit on bottleneck", n)
		}
	}
}

func TestDualDoesNotCarryStalePace(t *testing.T) {
	c := newControl(DualClock())
	c.MinRTT = 71 * ms
	c.RTT = 73 * ms
	c.Window = 4200
	c.path.start = time.Second
	c.clock = deliveryClock{dual: true, pace: 47000}
	c.dual = dualClock{at: time.Second, pace: 47000, early: 8}
	clockSample(&c, 5*c.RTT, 250, 1810, 2560, 1260, false)
	if c.clock.dual || c.dual.pace != 0 || c.clock.pace != 0 {
		t.Fatal("unearned state")
	}
}

func TestDualNoPromotionOnLateACK(t *testing.T) {
	for _, initial := range []float64{0, 40000} {
		h := dualClock{pace: initial}
		r := h.target(serviceWindow{160 * ms, 160 * ms, 160 * ms, 7600, 6050}, 39000, true)
		if r <= 0 || r > 39000 {
			t.Fatal("promotion without prompt ACKs", r)
		}
	}
}

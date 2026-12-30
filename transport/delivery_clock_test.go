package transport

import (
	"testing"
	"time"
)

func clockSample(c *controller, elapsed time.Duration, n, drops, span, lost int, queued bool) {
	p := &c.path
	p.delivered = n - 1
	p.drops = drops
	p.samples = 8
	p.floor = c.MinRTT
	if queued {
		p.floor += 20 * time.Millisecond
	}
	p.noisy = true
	c.meter.width, c.meter.missing = uint64(span), uint64(lost)
	c.advancePathCount(p.start+elapsed, 1)
}

func TestClockLeavesPartialSampleAfterBlackout(t *testing.T) {
	c := newControl(Clocked())
	c.Window = 3800
	c.MinRTT = 68 * time.Millisecond
	c.RTT = 71 * time.Millisecond
	c.Loss = .16
	c.path.start = time.Second
	c.clock = deliveryClock{pace: 48000, rate: 40000, seen: 4}
	clockSample(&c, 4*c.RTT, 125, 900, 0, 0, false)
	if c.clock.pace != 0 || c.Window > 1900 {
		t.Fatal(c.Window, c.clock)
	}
	c.Window = 297
	clockSample(&c, 90*time.Millisecond, 152, 61, 192, 29, false)
	if c.Window < 220 || c.clock.pace != 0 {
		t.Fatal(c.Window, c.clock)
	}
	for i := 0; i < 9 && c.Window < 1400; i++ {
		n := int(c.Window * .8)
		clockSample(&c, c.RTT, n, n/6, 64*(n/64), 64*(n/64)/7, false)
	}
	if c.Window < 1400 {
		t.Fatal("stuck in recovery", c.Window)
	}
}

func TestClockRejectsThinFirstRound(t *testing.T) {
	c := newControl(Clocked())
	c.Window = 5776
	c.MinRTT = 69 * time.Millisecond
	c.RTT = 73 * time.Millisecond
	c.path.start = time.Second
	clockSample(&c, 102*time.Millisecond, 559, 1382, 1792, 490, false)
	if c.clock.seen != 0 || c.clock.pace != 0 {
		t.Fatal("starved round is not capacity", c.clock)
	}
	clockSample(&c, 74*time.Millisecond, 3897, 2013, 6912, 2148, false)
	if c.clock.pace != 0 {
		t.Fatal("cannot set pace on one round")
	}
	clockSample(&c, 77*time.Millisecond, 3375, 337, 3968, 412, false)
	if c.Window < 1800 {
		t.Fatal(c.Window)
	}
}
func TestRateUsesWallTimeAndAges(t *testing.T) {
	var h deliveryClock
	h.service(100*time.Millisecond, 1000)
	if v := h.service(50*time.Millisecond, 3500); v < 29999 || v > 30001 {
		t.Fatal(v)
	}
	for i := 0; i < 4; i++ {
		h.service(80*time.Millisecond, 2048)
	}
	if v := h.service(80*time.Millisecond, 2048); v < 25599 || v > 25601 {
		t.Fatal(v)
	}
}
func TestClockDrainsDuringQueue(t *testing.T) {
	c := newControl(Clocked())
	c.Window = 4000
	c.MinRTT = 70 * time.Millisecond
	c.RTT = 71 * time.Millisecond
	c.path.start = time.Second
	for i := 0; i < 3; i++ {
		clockSample(&c, c.RTT, 3000, 1050, 4096, 1100, false)
	}
	if c.clock.pace <= 0 || c.Window > float64(c.opt.flight()) {
		t.Fatal(c.Window, c.clock)
	}
	old := c.Window
	clockSample(&c, c.RTT, 1500, 1700, 3072, 1650, true)
	if c.clock.pace != 0 || c.Window >= old {
		t.Fatal("queue", c.Window, c.clock)
	}
}

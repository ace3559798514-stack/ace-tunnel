package transport

import (
	"testing"
	"time"
)

func laneFixture() controller {
	c := fusedFixture()
	c.opt = FusedLane()
	c.clock = deliveryClock{}
	c.path.samples = 30
	c.path.nearSamples = 1
	c.path.floor = 79 * ms
	c.MinRTT = 76 * ms
	c.RTT = 86 * ms
	c.meter.width, c.meter.missing = 832, 50
	c.path.delivered, c.path.drops = 782, 50
	c.Window = 920
	return c
}
func laneTurn(c *controller, turn int) bool {
	return c.fusedRound(time.Second+time.Duration(turn)*90*ms, 90*ms, 86*ms, 7600*time.Microsecond, c.Window, false)
}
func TestSmallerIndependentFlightsStillHaveToEarnPacing(t *testing.T) {
	x := laneFixture()
	for n := 0; n < 25; n++ {
		if laneTurn(&x, n) != (n >= 3) {
			t.Fatal(n, x.hy2Stats)
		}
		if x.clock.pace > 1.429*782/.09 {
			t.Fatal("inflated")
		}
	}
	if x.hy2Stats.Rounds != 22 || x.hy2Stats.Coasts == 0 || x.hy2Stats.Backoff != 0 {
		t.Fatal(x.hy2Stats)
	}
	if x.hy2Stats.Drain > x.hy2Stats.Up {
		t.Fatal("unmatched drain")
	}
	inactive := laneFixture()
	inactive.opt = Fused()
	for n := 0; n < 12; n++ {
		if laneTurn(&inactive, n) {
			t.Fatal("altered original")
		}
	}
	for _, mode := range []string{"busy", "loss", "stale", "queue", "few", "outage", "timeout", "delay"} {
		y := x
		switch mode {
		case "busy":
			y.hostBusy = true
		case "loss":
			y.meter.missing = 345
		case "stale":
			y.hy2.end -= time.Second
		case "queue":
			y.path.floor = 85 * ms
		case "few":
			y.meter.width = 192
		case "outage":
			y.path.delivered = 12
		case "timeout":
			y.lastCut = y.hy2.end
		case "delay":
			y.RTT = 109 * ms
		}
		if laneTurn(&y, 25) || y.hy2.active || y.clock.pace > 0 {
			t.Fatal(mode)
		}
	}
}
func TestLanesDoNotShareState(t *testing.T) {
	a, b := laneFixture(), laneFixture()
	for n := 0; n < 13; n++ {
		laneTurn(&a, n)
		laneTurn(&b, n)
	}
	b.path.floor += 14 * time.Millisecond
	if !laneTurn(&a, 13) || laneTurn(&b, 13) || a.clock.pace <= 0 || b.clock.pace != 0 {
		t.Fatal("coupled")
	}
	now := a.hy2.end
	a.path.lastAck = now
	if !a.laneBatch(now) || a.laneBatch(now+a.RTT*2) {
		t.Fatal("stale burst")
	}
	a.hostBusy = true
	if a.laneBatch(now) {
		t.Fatal("busy")
	}
}

func TestIndependentTrainHorizon(t *testing.T) {
	c := laneFixture()
	for i := 0; i < 10; i++ {
		laneTurn(&c, i)
	}
	now := c.hy2.end
	c.path.lastAck = now
	c.hy2.boosted = false
	c.RTT = c.MinRTT + 4*ms
	c.Loss = .13
	if c.laneLead(now) != 1250*time.Microsecond || c.trainAt(now, 50*time.Microsecond) != 25 || c.trainAt(now, 10*time.Microsecond) > 43 {
		t.Fatal(c.laneLead(now))
	}
	for _, cause := range []string{"boost", "queue", "loss", "ack"} {
		b := c
		switch cause {
		case "boost":
			b.hy2.boosted = true
		case "queue":
			b.RTT = b.MinRTT + b.MinRTT/6
		case "loss":
			b.Loss = .23
		case "ack":
			b.path.lastAck = now - b.MinRTT/5
		}
		if b.laneLead(now) > time.Millisecond {
			t.Fatal(cause)
		}
	}
	if c.laneLead(now+c.RTT*2) > 0 {
		t.Fatal("stale")
	}
	c.hostBusy = true
	if c.laneLead(now) > 0 {
		t.Fatal("CPU protection")
	}
}

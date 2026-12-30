package transport

import (
	"testing"
	"time"
)

func freshFixture() controller {
	c := timingFixture().control
	c.opt.ProbeSparse, c.opt.EfficientTrain, c.opt.FreshReturn = true, true, true
	c.path.noisy = true
	c.MinRTT, c.RTT, c.Window, c.Loss = 76*ms, 80*ms, 4350, .15
	c.path.floor, c.path.samples, c.path.nearSamples = 77*ms, 42, 34
	c.clock.pace, c.clock.trial.requested = 45000, 45000
	c.meter.width, c.meter.missing = 3600, 648
	c.path.delivered, c.path.drops = 2952, 648
	return c
}

func serviceRound(c *controller, n int) {
	c.resumeMeasured(time.Second+time.Duration(n)*80*ms, 80*ms, 80*ms, 8*ms, c.Window, false)
}
func learnedFixture() controller {
	c := freshFixture()
	for n := 0; n < 4; n++ {
		serviceRound(&c, n)
	}
	c.clock.pace, c.clock.trial.requested = 33100, 33100
	c.Window = 3200
	c.meter.width, c.meter.missing = 2648, 293
	c.path.delivered, c.path.drops = 2355, 293
	return c
}

func TestFreshReturnRequiresIndependentDelivery(t *testing.T) {
	c := freshFixture()
	for i := range 3 {
		serviceRound(&c, i)
		if c.verifiedService.proven != 0 {
			t.Fatal("one full sample")
		}
	}
	serviceRound(&c, 3)
	if got := c.verifiedService.proven; got != 36900 {
		t.Fatal(got)
	}
	x := learnedFixture()
	for i := 4; i <= 6; i++ {
		serviceRound(&x, i)
	}
	if x.clock.pace != 33100 {
		t.Fatal("one weak flight")
	}
	serviceRound(&x, 7)
	if x.clock.pace <= 33100 || x.clock.pace > 33100*1.127 || x.clock.pace != x.clock.trial.requested || x.verifiedService.recoveries != 1 || x.Window > 3200*1.18 {
		t.Fatal(x.clock.pace, x.verifiedService)
	}
	for i := 8; i < 15; i++ {
		serviceRound(&x, i)
	}
	if x.clock.pace > 36900*1.125 || x.verifiedService.recoveries > 3 {
		t.Fatal("unbounded")
	}
}
func TestFreshReturnVetoAndExpiry(t *testing.T) {
	for _, kind := range []string{"host", "load", "queue", "weak", "loss", "stale", "hold", "no-proof", "timing", "underfilled", "outage", "no-feature", "stale-clock"} {
		x := learnedFixture()
		switch kind {
		case "host":
			x.hostBusy = true
		case "load":
			x.conserve = true
		case "queue":
			x.path.floor = 85 * ms
		case "weak":
			x.path.nearSamples = 2
		case "loss":
			x.meter.missing = 492
		case "stale":
			x.verifiedService.until = time.Second + 301*ms
		case "hold":
			x.clock.trial.hold = 1
		case "no-proof":
			x.verifiedService = verifiedService{}
		case "timing":
			x.RTT = 89 * ms
		case "underfilled":
			x.path.delivered = 1400
		case "outage":
			x.verifiedService.end -= time.Millisecond
		case "no-feature":
			x.opt.FreshReturn = false
		case "stale-clock":
			x.clock.trial.requested = 12000
		}
		for i := 4; i < 10; i++ {
			serviceRound(&x, i)
		}
		if x.clock.pace != 33100 || x.Window != 3200 {
			t.Fatal(kind, x.clock.pace)
		}
	}
}
func TestFreshAcquisitionNoBlindBoost(t *testing.T) {
	x := freshFixture()
	x.Window = 100
	x.clock = deliveryClock{}
	x.path.drops, x.path.delivered = 6, 52
	x.meter.width, x.meter.missing = 0, 0
	y := x
	y.opt.FreshReturn = false
	x.acquireRound(80*ms, 80*ms, 8*ms, 100, false)
	y.acquireRound(80*ms, 80*ms, 8*ms, 100, false)
	if x.Window <= y.Window || x.Window > 292 {
		t.Fatal(x.Window, y.Window)
	}
	for _, kind := range []string{"pressure", "queue", "delay", "too-late", "loss"} {
		z := freshFixture()
		z.Window = 100
		z.clock = deliveryClock{}
		z.path.drops, z.path.delivered = 6, 52
		switch kind {
		case "pressure":
			z.hostBusy = true
		case "delay":
			z.path.floor += 6 * ms
		case "too-late":
			z.acquire.rounds = 8
		case "loss":
			z.path.drops = 15
		}
		prior := z
		prior.opt.FreshReturn = false
		for _, v := range []*controller{&z, &prior} {
			v.acquireRound(80*ms, 80*ms, 8*ms, 100, kind == "queue")
		}
		if z.Window != prior.Window {
			t.Fatal(kind, z.Window)
		}
	}
}

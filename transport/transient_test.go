package transport

import (
	"testing"
	"time"
)

// Controller-only traces taken at the scale of three Singapore transfers.
// A feedback interval is NOT an RTT measurement; the RTTs below sweep the
// observed jitter band. Regenerate losses and ACK counts from the new offers
// instead of replaying old packet counts as if they were fresh capacity.
func TestTransientService(t *testing.T) {
	for _, scenario := range []struct {
		name                 string
		minMS, spike, length int
		loss                 float64
	}{
		{"sg-2128", 75, 12, 14, .151}, {"sg-2129", 66, 10, 21, .178}, {"sg-2130", 75, 9, 9, .204},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			c := newControl(TimedRecovery())
			c.MinRTT = time.Duration(scenario.minMS) * ms
			c.RTT = c.MinRTT + 2*ms
			c.path.start = time.Second
			c.Window = 3800
			c.Loss = scenario.loss
			c.threshold = 2
			c.acquire.done = true
			c.clock = deliveryClock{pace: 39000, trial: pathTrial{requested: 39000, baseLoss: .17, earned: true, offered: 39000, service: 31590, loss: .19}}
			capRate := 45500.
			rate := c.clock.pace
			worst := rate
			calm := 0
			for i := 0; i < scenario.length+39; i++ {
				r := scenario.minMS + 2
				if i < scenario.length {
					r = scenario.minMS + scenario.spike - i%3
				}
				c.RTT = time.Duration(r) * ms
				n := int(rate*c.RTT.Seconds()+32) / 64 * 64
				ok := int(min(float64(n), capRate*c.RTT.Seconds()) * (1 - scenario.loss))
				clockSample(&c, c.RTT, ok, n-ok, n, n-ok, false)
				rate = float64(time.Second) / float64(c.spacing())
				if i < scenario.length {
					worst = min(worst, rate)
				}
				if i >= scenario.length+23 && rate >= capRate*.72 {
					calm++
				}
				if rate > 1.42*capRate {
					t.Fatalf("excess at %d %.0f", i, rate)
				}
			}
			t.Logf("lowest=%.0f final=%.0f sustained=%d/16", worst, rate, calm)
			if worst < .6*39000 || calm < 13 {
				t.Error("repeatedly cut after a jitter episode or failed to recover")
			}
		})
	}
}

// A reduction must not license a permanent cap if disjoint intervals show
// each subsequent offer bought more unique delivery with no extra queue.
func TestTrialCeilingCanExpire(t *testing.T) {
	a := pathTrial{baseLoss: .17, requested: 7900, offered: 8533, loss: .18, service: 7000, ceiling: 8532, hold: 2}
	for i := 0; i < 34; i++ {
		w := uint64(a.requested*.079 + .5)
		miss := w * 18 / 100
		if _, ok := a.sample(79*ms, w, miss, int(w-miss), true); !ok {
			t.Fatal("lost feedback", i)
		}
	}
	if a.requested < 22000 {
		t.Errorf("stuck at %.0f pkt/s", a.requested)
	}
}

// Once fresh ACKs support a recovery step there cannot be two independent
// and inconsistent limits for the same clock.
func TestReboundTransfersPace(t *testing.T) {
	c := newControl(TimedRecovery())
	c.Window = 760
	c.MinRTT = 75 * ms
	c.RTT = 78 * ms
	c.path.floor = c.MinRTT
	c.path.samples = 12
	c.path.delivered = 538
	c.meter.width = 640
	c.meter.missing = 102
	c.rebound = rebound{reference: 2750, until: 4 * time.Second, ready: 2}
	c.clock = deliveryClock{pace: 7800, trial: pathTrial{requested: 7800, offered: 8000, loss: .16, service: 6720, baseLoss: .16, ceiling: 8400, skip: 1}}
	c.returnToService(2*time.Second, c.RTT, c.RTT, 7*ms, c.Window, false)
	if c.Window <= 760 || c.clock.pace <= 7800 {
		t.Fatal("precondition")
	}
	if a := c.clock.trial; a.requested > 0 && a.requested != c.clock.pace {
		t.Fatal("stale limiter", a.requested, c.clock.pace)
	}
}

// A held RTT signal must never authorize a larger offer. Exercise its actual
// boundaries separately from the short fixed-flight regression.
func TestJitterNeedsFreshDelivery(t *testing.T) {
	stable := func() controller {
		c := newControl(TimedRecovery())
		c.Window = 3650
		c.MinRTT = 75 * ms
		c.RTT = 86 * ms
		c.path.start = time.Second
		c.path.samples = 9
		c.path.floor = 76 * ms
		c.path.delivered = 2310
		c.meter.width = 2880
		c.meter.missing = 570
		c.clock = deliveryClock{pace: 32500, trial: pathTrial{baseLoss: .17, requested: 32500, offered: 35000, loss: .20, service: 26800, hold: 2, jitter: 1}}
		return c
	}
	apply := func(c *controller, q bool) bool {
		return c.tryPath(c.RTT, c.RTT, c.MinRTT/10, q)
	}
	c := stable()
	for j := 0; j < 8; j++ {
		if !apply(&c, false) || c.clock.pace != 32500 || c.Window != 3650 || c.clock.trial.jitter != j+2 {
			t.Fatal("neutral", j, c.clock.pace, c.Window)
		}
	}
	if !apply(&c, false) || c.clock.pace >= 32500 {
		t.Fatal("indefinite freeze")
	}
	for _, bad := range []string{"heavy", "delay", "thin", "empty", "busy", "conserve", "queue", "gap", "deviant", "cold"} {
		s := stable()
		switch bad {
		case "heavy":
			s.meter.missing = 890
		case "delay":
			s.path.floor = 81 * ms
		case "thin":
			s.path.delivered = 1250
		case "empty":
			s.path.samples = 0
		case "busy":
			s.hostBusy = true
		case "conserve":
			s.conserve = true
		case "gap":
			s.RTT = 119 * ms
		case "deviant":
			s.meter.missing = 700
		case "cold":
			s.path.floor = 0
		}
		if apply(&s, bad == "queue") && (s.clock.pace >= 32500 || s.clock.trial.earned) {
			t.Error("reused unsupported rate", bad, s.clock.pace)
		}
	}
}

// Initial delivery is lumpy on a path with non-negligible loss. A small
// early dip may postpone acquisition but may not increase the flight,
// forgive repeated deficits or bypass the existing growth bound.
func TestTimedStartupRequiresProgress(t *testing.T) {
	init := func() controller {
		c := newControl(TimedRecovery())
		c.MinRTT = 72 * ms
		c.RTT = 74 * ms
		c.Window = 186
		c.path.floor = 73 * ms
		c.path.samples = 3
		c.path.delivered = 120
		c.path.drops = 44
		c.path.priorLoss = .17
		return c
	}
	step := func(c *controller, prior float64) { c.acquireRound(c.RTT, c.RTT, 7*ms, prior, false) }
	c := init()
	step(&c, 200)
	if c.acquire.done || c.Window != 186 {
		t.Fatal("unearned credit or premature exit")
	}
	c.path.drops = 20
	c.path.delivered = 90
	step(&c, 186)
	if c.Window <= 186 || c.Window > 186*2.42 {
		t.Fatal("missed restart or unbounded growth", c.Window)
	}
	d := init()
	step(&d, 200)
	d.path.priorLoss = .28
	d.Window = 171
	step(&d, 186)
	if !d.acquire.done || d.Window != 171 {
		t.Fatal("persistent loss did not stop startup")
	}
	for _, why := range []string{"short", "busy", "queue", "severe", "no-acks"} {
		e := init()
		switch why {
		case "short":
			e.MinRTT = 18 * ms
			e.RTT = e.MinRTT
			e.path.floor = e.MinRTT
		case "busy":
			e.hostBusy = true
		case "queue":
			e.path.floor = 82 * ms
		case "severe":
			e.path.drops = 99
		case "no-acks":
			e.path.samples = 0
		}
		step(&e, 200)
		if !e.acquire.done || e.Window != 186 {
			t.Fatal("accepted invalid recovery", why)
		}
	}
}

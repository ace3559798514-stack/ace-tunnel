package transport

import (
	"testing"
	"time"
)

// Real counts from a low-rate interval of the SG downlink, grouped by
// feedback epoch. No packet contents or identifiers. These open-loop
// samples only verify the decision; they cannot predict new throughput.
var lowTrace = [...][4]int{
	{78, 499, 640, 135}, {78, 439, 576, 123}, {78, 423, 576, 142}, {83, 433, 576, 143}, {81, 460, 576, 132},
	{79, 413, 576, 123}, {79, 433, 512, 128}, {81, 413, 512, 83}, {80, 385, 448, 96}, {79, 433, 640, 143},
	{77, 578, 768, 208}, {79, 615, 832, 210}, {83, 573, 768, 208}, {78, 478, 640, 129}, {83, 425, 512, 133}, {79, 540, 704, 153},
}

func TestObservedLossProbe(t *testing.T) {
	var path pathTrial
	maxRate := 0.
	for _, q := range lowTrace {
		r, ok := path.sample(time.Duration(q[0])*ms, uint64(q[2]), uint64(q[3]), q[1], true)
		if ok {
			maxRate = max(maxRate, r)
		}
	}
	if maxRate <= 8000 || path.requested <= 0 || path.baseLoss < .17 {
		t.Fatalf("no valid trial %.1f %+v", maxRate, path)
	}
	// Repeated evidence of fixed loss never licenses unbounded spending
	// on the exact same offer when no extra ACKs arrive.
	for i := 0; i < 40; i++ {
		r, ok := path.sample(80*ms, 640, 143, 497, true)
		if !ok || r > 8000*1.186 || r < 8000*.70 {
			t.Fatal("collapsed or no proof", r)
		}
	}
}
func TestAdaptiveFloorNeedsService(t *testing.T) {
	var a pathTrial
	for i := 0; i < 2; i++ {
		a.sample(80*ms, 2048, 460, 1588, true)
	}
	if a.requested <= 25600 || a.earned || a.baseLoss > .174 {
		t.Fatal("assumed background", a)
	}
	for i := 0; i < 3; i++ {
		a.sample(80*ms, 2240, 488, 1752, true)
	}
	if !a.earned || a.baseLoss < .209 || a.baseLoss > .225 || a.requested <= 28000 {
		t.Fatal("did not learn", a)
	}
	old := a.requested
	for i := 0; i < 3; i++ {
		a.sample(80*ms, 2540, 765, 1750, true)
	}
	if a.requested >= old || a.earned {
		t.Fatal("flat service ignored", a)
	}
	if _, ok := a.sample(80*ms, 2048, 800, 1248, true); ok || a != (pathTrial{}) {
		t.Fatal("severe loss retained")
	}
}
func TestTrialCannotSurviveBlock(t *testing.T) {
	for _, why := range []string{"outage", "host", "ceiling", "queue", "no proofs"} {
		s := NewSender(Tracked(), time.Minute)
		c := &s.control
		c.MinRTT = 74 * ms
		c.RTT = 76 * ms
		c.Window = 4200
		c.path.start = time.Second
		c.clock.trial = pathTrial{requested: 44000, earned: true, baseLoss: .22}
		switch why {
		case "outage":
			clockSample(c, 4*c.RTT, 237, 90, 448, 114, false)
		case "queue":
			clockSample(c, c.RTT, 2400, 760, 3264, 745, true)
		case "host":
			s.SetHostBusy(true)
		case "ceiling":
			clockSample(c, c.RTT, 1520, 1728, 3200, 1680, false)
		case "no proofs":
			clockSample(c, c.RTT, 13, 4, 64, 2, false)
		}
		if c.clock.trial != (pathTrial{}) {
			t.Fatal(why, c.clock.trial)
		}
	}
}
func TestTrialFullFeedbackLoop(t *testing.T) {
	for _, loss := range []float64{.19, .215, .227, .245} {
		c := newControl(Tracked())
		c.Window = 720
		c.MinRTT = 75 * ms
		c.RTT = 78 * ms
		c.Loss = loss
		c.path.start = time.Second
		requested := 620.
		for i := 0; i < 55; i++ {
			submitted := int(requested)
			acked := int(min(3920., requested) * (1 - loss))
			clockSample(&c, 78*ms, acked, submitted-acked, submitted, submitted-acked, false)
			if c.Window < 2 || c.Window > 8192 {
				t.Fatal("flight", i, c.Window)
			}
			requested = float64(78*ms) / float64(c.spacing())
		}
		if requested < 2920 || requested > 4870 {
			t.Fatal("loss/plateau", loss, requested)
		}
	}
}

func TestTrialFeedbackMustRemainFresh(t *testing.T) {
	stable := func() pathTrial {
		var a pathTrial
		for i := 0; i < 2; i++ {
			a.sample(78*ms, 1280, 280, 1000, true)
		}
		for i := 0; i < 3; i++ {
			a.sample(78*ms, 1410, 313, 1097, true)
		}
		if !a.earned || a.requested == 0 {
			t.Fatal("precondition", a)
		}
		return a
	}
	for _, bad := range []struct {
		dt         time.Duration
		seen, lost uint64
		n          int
	}{
		{0, 1400, 320, 1080}, {78 * ms, 0, 0, 0}, {78 * ms, 1408, 1408, 0}, {78 * ms, 1408, 500, 908}, {78 * ms, 1408, 300, 7},
	} {
		a := stable()
		if _, ok := a.sample(bad.dt, bad.seen, bad.lost, bad.n, true); ok || a != (pathTrial{}) {
			t.Fatal("reuse without proof", bad, a)
		}
	}
	for _, why := range []string{"queue", "loss"} {
		a := stable()
		// A partial measurement must not dilute a fresh congestion signal.
		for a.skip > 0 {
			a.sample(78*ms, 1600, 325, 1275, true)
		}
		a.sample(78*ms, 1600, 320, 1280, true)
		before := a.requested
		if why == "queue" {
			a.sample(78*ms, 1536, 328, 1208, false)
		} else {
			a.sample(78*ms, 1580, 488, 1092, true)
		}
		if a.requested >= before || a.earned {
			t.Fatal("ignored pressure", why, a, before)
		}
	}
}

func TestTrialBatchAndBacklog(t *testing.T) {
	c := newControl(Tracked())
	c.MinRTT, c.RTT = 75*ms, 78*ms
	c.Window = 3800
	c.Loss = .22
	c.path.lastAck = time.Second
	for _, dt := range []time.Duration{time.Microsecond, 17 * time.Microsecond, 22 * time.Microsecond, 180 * time.Microsecond} {
		g := c.train(dt)
		if g < 1 || g+max(2, g/3) > 30 {
			t.Fatal("excess train", dt, g)
		}
	}
	c.clock.pace = 45000
	c.next = time.Second - 80*ms
	dt := c.spacing()
	c.debit(time.Second, Header+Payload)
	if c.next < time.Second-dt*time.Duration(c.train(dt)/2) {
		t.Fatal("banked delay")
	}
	c.hostBusy = true
	if c.train(dt) != 0 {
		t.Fatal("pressure did not disable short groups")
	}
}

func TestTrialReturnsToCleanClock(t *testing.T) {
	var a pathTrial
	for i := 0; i < 2; i++ {
		a.sample(75*ms, 3000, 665, 2335, true)
	}
	if a.requested <= 0 {
		t.Fatal("no noisy observation")
	}
	for i := 0; i < 12; i++ {
		a.sample(75*ms, 3120, 25, 3095, true)
	}
	if a.requested > 0 || a.earned {
		t.Fatal("kept high loss policy on clean path", a)
	}
}

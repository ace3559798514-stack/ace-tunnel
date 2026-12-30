package transport

import (
	"testing"
	"time"
)

func testProbeController() controller {
	o := TimedRecovery()
	o.ProbeSparse = true
	c := newControl(o)
	c.MinRTT = 74 * ms
	c.RTT = 135 * ms
	c.Window = 2
	c.threshold = 2
	c.path.samples = 2
	c.path.floor = 76 * ms
	c.path.delivered = 3
	return c
}
func TestSparseFreshEvidence(t *testing.T) {
	// A small flight draining after a delay spike. Do not reset the RTT
	// estimator to the minimum or jump back to an old bandwidth.
	c := testProbeController()
	for i := 1; i <= 13; i++ {
		previous := c.Window
		c.smallAck.current = 77 * ms
		c.useSmallAck(time.Duration(i)*157*ms, 157*ms, c.RTT, 7*ms, previous)
		if c.RTT != 135*ms || c.Window != float64(min(10, i+1)) {
			t.Fatal(i, c.RTT, c.Window)
		}
	}
	if c.rescues != 8 {
		t.Fatal("rescue count", c.rescues)
	}
	for _, bad := range []string{"queue", "no sample", "no delivery", "old", "gap", "loss", "host", "conserve", "compressed", "heavy", "stale"} {
		d := testProbeController()
		d.smallAck.current = 76 * ms
		d.useSmallAck(200*ms, 200*ms, d.RTT, 7*ms, 2)
		d.smallAck.current = 76 * ms
		now := time.Duration(400) * ms
		switch bad {
		case "queue":
			d.path.floor = 126 * ms
		case "no sample":
			d.path.samples = 0
		case "no delivery":
			d.path.delivered = 0
		case "old":
			d.smallAck.current = 0
		case "gap":
			now += 720 * ms
		case "loss":
			d.path.drops = 2
		case "host":
			d.hostBusy = true
		case "conserve":
			d.conserve = true
		case "compressed":
			d.smallAck.current = 12 * ms
		case "heavy":
			d.meter.width = 512
			d.meter.missing = 270
		case "stale":
			d.smallAck.current = 190 * ms
		}
		d.useSmallAck(now, 200*ms, d.RTT, 7*ms, 2)
		if d.rescues > 0 || d.Window != 2 {
			t.Fatal(bad, d.Window)
		}
	}
}

func TestSparseCountsOnlyCurrentACK(t *testing.T) {
	s := timingFixture()
	s.control.opt.ProbeSparse = true
	s.control.Window = 2
	s.control.path.start = 80 * ms
	s.control.path.noisy = true
	o := queueRetry(s, time.Second, 0)
	a := exactACK(true, 1, o.frame.PN)
	defer a.Release()
	var rows []RoundSample
	s.ObserveRounds(func(r RoundSample) { rows = append(rows, r) })
	if err := s.Feedback(time.Second+77*ms, a.Bytes()); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0][2] != 77000 || s.control.path.samples != 0 || s.control.smallAck.current != 0 {
		t.Fatal("timing charged to wrong round", rows, s.control.path)
	}
	if err := s.Feedback(time.Second+80*ms, a.Bytes()); err != nil || len(rows) != 1 || s.control.path.samples != 0 {
		t.Fatal("duplicate ACK", err)
	}
}

func TestPromptOpeningACKsOnly(t *testing.T) {
	o := TimedRecovery()
	o.ProbeSparse = true
	for _, received := range []uint64{1, 2, 32, 33, 512} {
		r := NewReceiver(o, time.Second)
		r.Stats.Received = received
		r.now = 60 * ms
		r.cadence = 8
		r.schedule(received, false)
		if (r.due == r.now) != (received <= 32) {
			t.Fatalf("got due=%v for %d", r.due, received)
		}
	}
}
func TestPartialACKTrainBounded(t *testing.T) {
	makeTrial := func() pathTrial {
		return pathTrial{requested: 36000, loss: .19, service: 28500, offered: 36000, baseLoss: .174}
	}
	step := func(a *pathTrial, n uint64, flat bool) (float64, bool) {
		return a.sampleObserved(85*ms, n, n/5, int(n)*4/5, flat, true)
	}
	a := makeTrial()
	step(&a, 3072, true)
	if rate, ok := step(&a, 1152, true); !ok || rate != 36000 || a.rounds != 2 {
		t.Fatal("first partial", rate, a)
	}
	if rate, ok := step(&a, 4880, true); !ok || rate > 36000 || a.rounds != 0 {
		t.Fatal("overpriced catchup", rate, a)
	}
	for _, bad := range []bool{true, false} {
		b := makeTrial()
		step(&b, 3072, true)
		step(&b, 1152, true)
		if rate, ok := step(&b, 1152, bad); ok && (rate >= 36000 || b.rounds != 0) {
			t.Fatal("persistent shortfall", bad, rate, b)
		}
	}
	d := makeTrial()
	step(&d, 3072, true)
	if rate, ok := step(&d, 1152, false); ok && rate >= 36000 {
		t.Fatal("held through pressure")
	}
}

func jitterProbeFixture() controller {
	c := testProbeController()
	c.Window = 3800
	c.MinRTT = 70 * ms
	c.RTT = 81 * ms
	c.path.start = time.Second
	c.path.samples = 36
	c.path.nearSamples = 9
	c.path.floor = 74 * ms
	c.path.delivered = 2400
	c.meter.width = 3008
	c.meter.missing = 571
	c.clock = deliveryClock{pace: 36000, trial: pathTrial{requested: 36000, offered: 36000, loss: .19, service: 29000, baseLoss: .174}}
	return c
}
func TestBoundedJitterUnderLoad(t *testing.T) {
	step := func(c *controller) bool {
		ok := c.tryPath(c.RTT, c.RTT, 7*ms, false)
		c.path.start += c.RTT
		return ok
	}
	c := jitterProbeFixture()
	if !step(&c) || c.clock.pace >= 36000 {
		t.Fatal("first response")
	}
	first := c.clock.pace
	for i := 0; i < 7; i++ {
		if !step(&c) || c.clock.pace != first {
			t.Fatal("compounded", i, first, c.clock.pace)
		}
	}
	for i := 0; i < 3; i++ {
		step(&c)
	}
	if c.clock.pace >= first {
		t.Fatal("held indefinitely")
	}
	for _, bad := range []string{"early", "floor", "sparse", "starved", "pressure", "skip", "drift", "old"} {
		d := jitterProbeFixture()
		if !step(&d) {
			t.Fatal("setup")
		}
		switch bad {
		case "early":
			d.path.nearSamples = 1
		case "floor":
			d.path.floor = 76 * ms
		case "sparse":
			d.path.samples = 4
		case "starved":
			d.path.delivered = 1890
		case "pressure":
			d.hostBusy = true
		case "skip":
			d.path.start += 3 * time.Second
		case "drift":
			d.meter.missing = 850
		case "old":
			d.opt.ProbeSparse = false
		}
		if step(&d) && d.clock.pace >= first {
			t.Fatal(bad, d.clock.pace)
		}
	}
}

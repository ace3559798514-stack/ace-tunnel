package transport

import (
	"testing"
	"time"
)

func TestV43PacingAndDrain(t *testing.T) {
	var h v43Shape
	for range 3 {
		h.observe(true, 2<<20, 30000, 75*ms, 78*ms)
	}
	if h.gain(1, false) != .75 || h.gain(0, false) != 1.125 || h.gain(1, false) != .875 || h.gain(1, false) != .75 {
		t.Fatal("pair")
	}
	h.observe(true, 2<<20, 300000, 75*ms, 78*ms)
	if h.steady != 0 {
		t.Fatal("loss")
	}
	var peak v43Peak
	peak.update(2<<20, 250000, true, 75*ms, 97*ms)
	if peak.rate(50000, 40000) > 40000 || peak.rate(24000, 40000) != 24000 {
		t.Fatal("pressure")
	}
	var burst v43Burst
	for i := 0; i < 3; i++ {
		burst.add(2<<20, 160000)
		if got := burst.next(true, 75*ms, 76*ms); i >= 1 && got <= 0 {
			t.Fatal("burst", i)
		}
	}
}
func TestFusionFiltersAndAges(t *testing.T) {
	h := fusionClock{}
	r := deliverySpan{80 * ms, 4000, 800, 3200}
	for range 4 {
		h.sample(r)
	}
	spike := r
	spike.retired *= 6
	if best, v, _, _ := h.sample(spike); best != 40000 || v != 40000 {
		t.Fatal("compressed", best, v)
	}
	x := deliverySpan{80 * ms, 3000, 450, 2550}
	for range 12 {
		h.sample(x)
	}
	if best, v, _, _ := h.sample(x); best != 31875 || v != best {
		t.Fatal("expired", best, v)
	}
}
func fusedFixture() controller {
	c := freshFixture()
	c.opt = Fused()
	return c
}
func runFusion(c *controller, n int) bool {
	return c.fusedRound(time.Second+time.Duration(n)*80*ms, 80*ms, 80*ms, 8*ms, c.Window, false)
}
func TestFusionSignalBoundedAndReversible(t *testing.T) {
	x := fusedFixture()
	for i := range 30 {
		old := x.Window
		if runFusion(&x, i) != (i >= 3) {
			t.Fatal(i, x.hy2)
		}
		if x.Window > float64(x.opt.flight()) || x.Window > old*1.295 || x.clock.pace > 36900*1.429 {
			t.Fatal(i, x.Window, x.clock.pace)
		}
	}
	if x.hy2Stats.Up < 1 || x.hy2Stats.Drain < 1 || x.hy2Stats.Rounds != 27 {
		t.Fatal(x.hy2Stats)
	}
	for _, k := range []string{"queue", "expiry", "sparse", "delay", "busy", "loss", "pressure", "stale"} {
		y := x
		switch k {
		case "queue":
			y.path.floor = 85 * ms
		case "expiry":
			y.hy2.end -= time.Millisecond
		case "sparse":
			y.meter.width = 2
		case "delay":
			y.RTT = 130 * ms
		case "busy":
			y.hostBusy = true
		case "loss":
			y.meter.missing = 1600
		case "pressure":
			y.conserve = true
		case "stale":
			y.path.samples = 0
		}
		if runFusion(&y, 30) || y.clock.pace > 0 || y.hy2.active || y.hy2Stats.Resets != 1 {
			t.Fatal(k, y.hy2Stats)
		}
	}
	x.meter.missing = 1100
	x.path.delivered = 2500
	if !runFusion(&x, 30) || x.hy2Stats.Backoff != 1 || x.clock.pace >= 45000 {
		t.Fatal("backoff", x.hy2Stats, x.clock.pace)
	}
}
func TestFusionLeavesOrdinaryClockAlone(t *testing.T) {
	x := freshFixture()
	start := x.clock.pace
	for i := range 15 {
		if runFusion(&x, i) || x.clock.pace != start {
			t.Fatal("opt-in", i)
		}
	}
	x.opt = Fused()
	for i := range 12 {
		runFusion(&x, i)
	}
	s := Sender{control: x}
	s.SetHostBusy(true)
	if s.control.hy2.active || s.control.clock.pace != 0 || s.FusionStats().Resets != 1 {
		t.Fatal("held credit")
	}
}

package transport

import (
	"testing"
	"time"
)

func TestThirdAdmission(t *testing.T) {
	for _, tc := range []struct {
		name       string
		two, three int
		expected   []int
	}{
		{"flat", 60, 100, []int{1, 2, 2, 1}},
		{"third-high", 70, 78, []int{1, 2, 2, 3, 3, 3, 3, 2}},
		{"third-not-enough-vs-two", 70, 72, []int{1, 2, 2, 3, 3, 2}},
	} {
		var a StripeSet
		live := 1
		for i, want := range tc.expected {
			w := StripeWindow{At: time.Duration(i+1) * 2 * time.Second, Span: 2 * time.Second, RTT: 75 * time.Millisecond, Floor: 70 * time.Millisecond, Bytes: 60 << 20, Sent: [2]uint64{3000}, Miss: [2]uint64{450}}
			var n, k uint64
			if live >= 2 {
				w.Bytes = tc.two << 20
				w.Sent[1] = 3000
				w.Miss[1] = 450
			}
			if live == 3 {
				w.Bytes = tc.three << 20
				n = 3000
				k = 450
			}
			if i >= 6 {
				w.Bytes = 58 << 20
			}
			d := a.Choose(w, n, k, true)
			if d.Lanes != want {
				t.Fatalf("%s step %d got %v want %d", tc.name, i, d, want)
			}
			live = d.Lanes
		}
	}
}
func TestThirdSafety(t *testing.T) {
	for _, kind := range []string{"pressure", "stale", "weak", "invalid", "loss"} {
		a := StripeSet{top: true, two: StripeAdvisor{kept: true}, three: StripeAdvisor{last: time.Second, testing: true}}
		w := StripeWindow{At: 3 * time.Second, Span: 2 * time.Second, RTT: 75 * time.Millisecond, Floor: 70 * time.Millisecond, Sent: [2]uint64{2250, 2250}, Bytes: 64 << 20}
		third, miss, want := uint64(2240), uint64(250), 1
		switch kind {
		case "pressure":
			w.Busy = true
		case "stale":
			w.At = time.Second
		case "weak":
			miss = 1800
			want = 2
		case "invalid":
			miss = 3000
		case "loss":
			w.Miss[1] = 1890
		}
		d := a.Choose(w, third, miss, true)
		if d.Lanes != want || a.top {
			t.Fatal(kind, d)
		}
	}
}

func TestLowRateAfterStall(t *testing.T) {
	o := TimedRecovery()
	o.ProbeSparse = true
	c := newControl(o)
	c.RTT = 83 * ms
	c.MinRTT = 69 * ms
	c.Window = 1000
	c.path.floor = 71 * ms
	c.path.samples = 7
	c.path.delivered = 600
	c.probeSparse(1000*ms, 80*ms, c.RTT, 7*ms, 1000)
	c.Window = 2
	c.path.floor = 178 * ms
	c.path.samples = 1
	c.path.delivered = 4
	c.path.drops = 510
	c.probeSparse(2100*ms, 1100*ms, c.RTT, 7*ms, 2)
	if c.Window != 2 {
		t.Fatal("blackout")
	}
	c.path.floor = 83 * ms
	c.path.samples = 2
	for i := 0; i < 18; i++ {
		prior := c.Window
		c.path.delivered = max(2, int(prior*.75))
		c.path.drops = c.path.delivered / 4
		c.Window = max(2, prior*.64)
		c.probeSparse(2200*ms+time.Duration(i)*83*ms, 83*ms, c.RTT, 7*ms, prior)
		if c.Window > 32 {
			t.Fatal("unbounded")
		}
	}
	if c.Window < 12 {
		t.Fatal("stuck", c.Window)
	}
}
func TestNoPromotionOnStartupDistortion(t *testing.T) {
	var a StripeSet
	w := StripeWindow{Span: 1700 * ms, At: 3 * time.Second, RTT: 75 * ms, Floor: 69 * ms, Bytes: 5 << 20, Sent: [2]uint64{6000, 0}, Miss: [2]uint64{1100, 0}}
	a.Choose(w, 0, 0, true)
	w.Bytes = 64 << 20
	w.At += w.Span
	if d := a.Choose(w, 0, 0, true); d.Lanes != 1 {
		t.Fatal("inconsistent reference", d)
	}
	w.At += w.Span
	if d := a.Choose(w, 0, 0, true); d.Lanes != 2 {
		t.Fatal("stable", d)
	}
	w.Sent = [2]uint64{3000, 3000}
	w.Miss = [2]uint64{500, 600}
	w.At += w.Span
	w.Bytes = 21 << 20
	if d := a.Choose(w, 0, 0, true); d.Lanes != 1 {
		t.Fatal("slow path", d)
	}
	for i := 0; i < 6; i++ {
		w.At += w.Span
		w.Bytes = 64 << 20
		w.Sent = [2]uint64{6000, 0}
		w.Miss = [2]uint64{1100, 0}
		if d := a.Choose(w, 0, 0, true); d.Lanes != 1 {
			t.Fatal("probe loop")
		}
	}
}

func TestFiveRoundLossAgesOut(t *testing.T) {
	var p sparseProbe
	p.remember(1, 3)
	for i := 0; i < 4; i++ {
		p.remember(1, 0)
	}
	if p.delivered != 5 || p.dropped != 3 {
		t.Fatal(p)
	}
	p.remember(1, 0)
	if p.delivered != 5 || p.dropped != 0 {
		t.Fatal(p)
	}
	for i := 0; i < 100; i++ {
		p.remember(2, 0)
	}
	if p.delivered != 10 || p.dropped != 0 {
		t.Fatal(p)
	}
}
func TestThirdRetestAfterFreshDualBaseline(t *testing.T) {
	var a StripeSet
	w := StripeWindow{Span: 2 * time.Second, RTT: 75 * ms, Floor: 70 * ms, Bytes: 55 << 20, Sent: [2]uint64{6000, 0}, Miss: [2]uint64{900, 0}}
	step := func(mb int, want int) {
		t.Helper()
		w.At += w.Span
		w.Bytes = mb << 20
		n := uint64(0)
		if a.top {
			n = 2000
		}
		d := a.Choose(w, n, n*15/100, true)
		if d.Lanes != want {
			t.Fatal(w.At, mb, d, want)
		}
	}
	step(55, 1)
	step(55, 2)
	w.Sent = [2]uint64{3000, 3000}
	w.Miss = [2]uint64{450, 450}
	step(65, 2)
	step(65, 3)
	step(42, 2)
	for j := 0; j < 11; j++ {
		step(66, 2)
	}
	step(66, 3)
	step(68, 3)
	step(68, 2)
}
func TestNoCreditForSlowThenBurst(t *testing.T) {
	var a StripeSet
	w := StripeWindow{At: 2 * time.Second, Span: 2 * time.Second, RTT: 75 * ms, Floor: 70 * ms, Bytes: 60 << 20, Sent: [2]uint64{5000, 0}, Miss: [2]uint64{1000, 0}}
	a.Choose(w, 0, 0, true)
	w.At += w.Span
	a.Choose(w, 0, 0, true)
	w.At += w.Span
	w.Sent = [2]uint64{2500, 2500}
	w.Miss = [2]uint64{500, 500}
	w.Bytes = 48 << 20
	if d := a.Choose(w, 0, 0, true); d.Lanes != 1 {
		t.Fatal("accepted poor trial", d)
	}
}

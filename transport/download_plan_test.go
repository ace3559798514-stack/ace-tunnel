package transport

import (
	"testing"
	"time"
)

func TestMoreWorkOnlyForSustainedGains(t *testing.T) {
	for _, test := range []struct {
		first, second int
		want          bool
	}{{52, 48, true}, {53, 41, false}, {43, 43, false}} {
		a := NewDownloadAdvisor(3, 4)
		trialStep(a, 40)
		trialStep(a, 40)
		for _, rate := range []int{test.first, test.second} {
			b := rate * 500000
			a.Observe(DownloadEvidence{At: a.last + time.Second, Span: time.Second, Queue: 7 * time.Millisecond, Retry: .18, Bytes: [3]int{b, b}})
		}
		if (a.Plan().Lanes() == 2) != test.want {
			t.Fatal(test, a.Plan())
		}
	}
}

func trialStep(a *DownloadAdvisor, rate int) (DownloadPlan, string) {
	w := DownloadEvidence{At: a.last + time.Second, Span: time.Second, Retry: .11, Queue: 5 * time.Millisecond}
	for i := 0; i < a.current.Lanes(); i++ {
		w.Bytes[i] = rate * 1000000 / a.current.Lanes()
	}
	return a.Observe(w)
}
func TestIndependentProbesNeedEvidence(t *testing.T) {
	a := NewDownloadAdvisor(3, 4)
	for i, k := range []struct {
		rate int
		want DownloadPlan
		why  string
	}{
		{35, DownloadPlan{1}, "sample"}, {35, DownloadPlan{1, 1}, "trial"},
		{44, DownloadPlan{1, 1}, "sample"}, {45, DownloadPlan{1, 1}, "keep"},
		{44, DownloadPlan{1, 1}, "sample"}, {45, DownloadPlan{1, 1, 1}, "trial"},
		{42, DownloadPlan{1, 1, 1}, "sample"}, {41, DownloadPlan{1, 1}, "no-gain"},
		{44, DownloadPlan{1, 1}, "sample"}, {44, DownloadPlan{2, 2}, "trial"},
		{48, DownloadPlan{2, 2}, "sample"}, {49, DownloadPlan{2, 2}, "keep"},
	} {
		q, r := trialStep(a, k.rate)
		if q != k.want || r != k.why {
			t.Fatal(i, q, r)
		}
	}
	p, r := a.Observe(DownloadEvidence{At: a.last + time.Second, Span: time.Second, Busy: true})
	if p.Count() != 1 || r != "protect" {
		t.Fatal(p, r)
	}
}
func TestIndependentProbesDoNotStrandOrInflate(t *testing.T) {
	for _, reason := range []string{"late", "silent", "retries", "pressure", "cost", "drop"} {
		a := NewDownloadAdvisor(3, 4)
		trialStep(a, 40)
		trialStep(a, 40)
		w := DownloadEvidence{At: a.last + time.Second, Span: time.Second, Bytes: [3]int{25000000, 25000000}, Queue: 5 * time.Millisecond, Retry: .11}
		switch reason {
		case "late":
			w.Span = 2100 * time.Millisecond
		case "silent":
			w.Bytes[1] = 0
		case "retries":
			w.Retry = .45
		case "pressure":
			w.Busy = true
		case "cost":
			w.Queue = 45 * time.Millisecond
		case "drop":
			w.Bytes = [3]int{13500000, 13500000}
		}
		if n, _ := a.Observe(w); n != (DownloadPlan{1}) {
			t.Fatal(reason, n)
		}
	}
	for n := 1; n <= 3; n++ {
		for k := 1; k <= 4; k++ {
			a := NewDownloadAdvisor(n, k)
			for i := 0; i < 60; i++ {
				before := a.Plan()
				q, _ := trialStep(a, before.Count()*24)
				if q.Count() > 8 || q.Lanes() > n || q.Lanes() > before.Lanes()+1 || q.Count() < 1 || q[0] > k || q[1] > k || q[2] > k {
					t.Fatal(n, k, before, q)
				}
			}
		}
	}
}
func TestExtraStreamsDespiteSlowSecondary(t *testing.T) {
	a := NewDownloadAdvisor(3, 4)
	trialStep(a, 40)
	trialStep(a, 40)
	trialStep(a, 17)
	trialStep(a, 41)
	p, _ := trialStep(a, 41)
	if p != (DownloadPlan{2}) {
		t.Fatal(p)
	}
}

func TestBulkAdvisorRetainsARecentHealthyBaseline(t *testing.T) {
	a := NewDownloadAdvisor(3, 4)
	observe := func(rate int, remaining int) (DownloadPlan, string) {
		w := DownloadEvidence{At: a.last + time.Second, Span: time.Second, Remaining: remaining, Retry: .105, Queue: 7 * time.Millisecond}
		for i := 0; i < a.current.Lanes(); i++ {
			w.Bytes[i] = rate * 125000 / a.current.Lanes()
		}
		return a.Observe(w)
	}
	for i, row := range []struct {
		rate int
		want DownloadPlan
		why  string
	}{
		{290, DownloadPlan{2}, "bulk-trial"}, {366, DownloadPlan{2}, "sample"}, {364, DownloadPlan{2}, "keep"},
		{368, DownloadPlan{2}, "sample"}, {370, DownloadPlan{2, 2}, "trial"},
		{427, DownloadPlan{2, 2}, "sample"}, {401, DownloadPlan{2, 2}, "keep"},
		{247, DownloadPlan{2, 2}, "sample"}, {286, DownloadPlan{2, 2, 2}, "trial"},
		{409, DownloadPlan{2, 2, 2}, "sample"}, {423, DownloadPlan{2, 2}, "no-gain"},
	} {
		if q, r := observe(row.rate, 512<<20); q != row.want || r != row.why {
			t.Fatal(i, q, r)
		}
	}
	observe(401, 126<<20)
	if q, r := observe(402, 108<<20); q != (DownloadPlan{2, 2}) || r != "finish" {
		t.Fatal(q, r)
	}
}
func TestSmallJobsStaySingle(t *testing.T) {
	for _, rem := range []int{64 << 20, 120 << 20} {
		a := NewDownloadAdvisor(3, 4)
		for i := 1; i <= 4; i++ {
			q, _ := a.Observe(DownloadEvidence{At: time.Duration(i) * time.Second, Span: time.Second, Remaining: rem, Bytes: [3]int{40000000}})
			if q.Count() != 1 {
				t.Fatal(i, q)
			}
		}
	}
}

func TestDeliveredRatePremiumAndLimits(t *testing.T) {
	for _, test := range []struct {
		first, second int
		retry         float64
		queue         int
		keep          bool
	}{{366, 384, .248, 7, true}, {435, 358, .232, 6, true}, {366, 278, .248, 7, false}, {366, 384, .248, 12, false}, {366, 384, .32, 6, false}, {366, 384, .28, 6, false}} {
		a := NewDownloadAdvisor(2, 2)
		for i, mbps := range []int{297, 325, test.first, test.second} {
			w := DownloadEvidence{At: a.last + time.Second, Span: time.Second, Queue: 5 * time.Millisecond, Retry: .087, Bytes: [3]int{mbps * 125000}}
			if i >= 2 {
				w.Retry = test.retry
				w.Queue = time.Duration(test.queue) * time.Millisecond
				w.Bytes = [3]int{mbps * 62500, mbps * 62500}
			}
			a.Observe(w)
		}
		if (a.best.Lanes() == 2) != test.keep {
			t.Fatal(test, a.best)
		}
	}
}

func TestFreshBaselineAfterTransientPressure(t *testing.T) {
	a := NewDownloadAdvisor(3, 4)
	trialStep(a, 30)
	trialStep(a, 30)
	for j := 0; j < 3; j++ {
		busy := func() { a.Observe(DownloadEvidence{At: a.last + time.Second, Span: time.Second, Busy: true}) }
		busy()
		trialStep(a, 40)
		trialStep(a, 40)
		busy()
		for i := 0; i < 3; i++ {
			if q, _ := trialStep(a, 40); q != (DownloadPlan{1}) {
				t.Fatal(j, i, q)
			}
		}
		q, _ := trialStep(a, 40)
		if (q.Lanes() == 2) != (j < 2) {
			t.Fatal(j, q)
		}
	}
}

func TestRecentlyProvenStreamRecheckedWithFreshEvidence(t *testing.T) {
	for _, bad := range []string{"", "queue", "pressure", "short", "jitter", "old"} {
		a := NewDownloadAdvisor(3, 4)
		step := func(rate int, kind string) (DownloadPlan, string) {
			w := DownloadEvidence{At: a.last + time.Second, Span: time.Second, Remaining: 384 << 20, Queue: 5 * time.Millisecond, Retry: .10, Bytes: [3]int{rate * 125000}}
			switch kind {
			case "queue":
				w.Queue = 23 * time.Millisecond
			case "pressure":
				w.Busy = true
			case "short":
				w.Remaining = 16 << 20
			case "jitter":
				w.Bytes[0] /= 2
			case "old":
				w.At += 21 * time.Second
			}
			return a.Observe(w)
		}
		step(240, "")
		step(400, "")
		step(420, "")
		if a.twoAt == 0 {
			t.Fatal("lost proof")
		}
		step(0, "pressure")
		step(250, "")
		got, why := step(270, bad)
		if bad != "" {
			if got.Count() != 1 {
				t.Fatal(bad, got, why)
			}
			continue
		}
		if got != (DownloadPlan{2}) || why != "recheck" || a.best.Count() != 1 {
			t.Fatal(got, why)
		}
		if q, r := step(156, ""); q.Count() != 1 || r != "withdraw" {
			t.Fatal("stale rate used", q, r)
		}
	}
}

func TestSettleIsBounded(t *testing.T) {
	a := NewDownloadAdvisor(3, 4)
	w := DownloadEvidence{Span: time.Second, Queue: 4 * time.Millisecond, Retry: .18, Remaining: 512 << 20, Bytes: [3]int{31e6}}
	step := func() string { w.At += time.Second; _, why := a.Observe(w); return why }
	step()
	w.Bytes[0] = 51e6
	step()
	if step() != "keep" {
		t.Fatal("lost good pair")
	}
	for i := 0; i < 2; i++ {
		step()
		if step() != "settle" {
			t.Fatal("too early", i)
		}
	}
	step()
	if step() != "trial" {
		t.Fatal("locked out")
	}
}

func cpuWindow(a *DownloadAdvisor, rate, cost int, large bool) (DownloadPlan, string) {
	w := DownloadEvidence{At: a.last + time.Second, Span: time.Second, CPU: time.Duration(cost) * time.Millisecond, Retry: .11, Queue: 6 * time.Millisecond}
	if large {
		w.Remaining = 490 << 20
	}
	for i := 0; i < a.Plan().Lanes(); i++ {
		w.Bytes[i] = rate * 1000000 / a.Plan().Lanes()
	}
	return a.Observe(w)
}

func TestMeasuredCPUChangesOnlySupportedDecisions(t *testing.T) {
	for _, row := range []struct {
		rate, first, second int
		want                string
	}{
		{44, 270, 270, "cpu-cost"}, // 10% faster, 23% more CPU/byte
		{44, 249, 249, "cpu-cost"}, // 10% faster, 13% more CPU/byte
		{48, 270, 270, "keep"},     // substantial speedup for a bounded extra cost
		{40, 165, 169, "keep"},     // same throughput and less work
		{40, 150, 201, "no-gain"},  // inconsistent CPU evidence
		{40, 0, 160, "no-gain"},    // missing clock cannot buy a saving
		{39, 120, 120, "no-gain"},  // do not accept a slower trial
		{44, 0, 0, "keep"},         // preserve original behavior without telemetry
	} {
		a := NewDownloadAdvisor(3, 4)
		cpuWindow(a, 40, 200, false)
		cpuWindow(a, 40, 200, false)
		cpuWindow(a, row.rate, row.first, false)
		p, why := cpuWindow(a, row.rate, row.second, false)
		if why != row.want || (p.Lanes() == 2) != (row.want == "keep") {
			t.Fatal(row, p, why)
		}
	}
}
func TestWarmRecoveryAndEfficientHold(t *testing.T) {
	a := NewDownloadAdvisor(3, 4)
	cpuWindow(a, 29, 174, true)
	if p, why := a.Observe(DownloadEvidence{At: a.last + time.Second, Span: time.Second, Busy: true}); p.Count() != 1 || why != "protect" {
		t.Fatal(p, why)
	}
	for i := 0; i < 3; i++ {
		if p, _ := cpuWindow(a, 30, 163, true); p.Count() != 1 {
			t.Fatal(i, p)
		}
	}
	if p, why := cpuWindow(a, 30, 163, true); p != (DownloadPlan{2}) || why != "trial" {
		t.Fatal(p, why)
	}
	cpuWindow(a, 49, 258, true)
	if _, why := cpuWindow(a, 50, 260, true); why != "keep" {
		t.Fatal(why)
	}
	cpuWindow(a, 50, 288, true)
	if p, why := cpuWindow(a, 49, 290, true); why != "efficient-hold" || p != (DownloadPlan{2}) {
		t.Fatal(p, why)
	}
	if p, why := cpuWindow(a, 51, 250, true); why != "hold" || p != (DownloadPlan{2}) {
		t.Fatal(p, why)
	}
	cpuWindow(a, 24, 110, true)
	if p, why := cpuWindow(a, 21, 103, true); why != "retreat" || p.Count() != 1 {
		t.Fatal(p, why)
	}
}

func TestSpareCPUCanGrowToThreeSenders(t *testing.T) {
	a := NewDownloadAdvisor(3, 4)
	for _, r := range []int{24, 30, 31, 30, 31, 38, 39, 38, 39, 46, 47} {
		cpuWindow(a, r, 5*r, true)
	}
	if a.best != (DownloadPlan{2, 2, 2}) {
		t.Fatal(a.best)
	}
}

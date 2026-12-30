package transport

import (
	"testing"
	"time"
)

func TestReviewMeasuredGainAndRestore(t *testing.T) {
	for _, cause := range []string{"keep", "restore", "fast", "cost", "clock", "busy", "short", "late", "first-burst"} {
		a := NewDownloadAdvisor(3, 4)
		cpuWindow(a, 30, 150, false)
		cpuWindow(a, 30, 150, false)
		cpuWindow(a, 38, 195, true)
		if p, r := cpuWindow(a, 38, 195, true); p != (DownloadPlan{1, 1}) || r != "keep" {
			t.Fatal(p, r)
		}
		var why string
		for i := 0; i < 3; i++ {
			rate, use := 31, 195
			if cause == "fast" || cause == "first-burst" && i == 1 {
				rate, use = 38, 240
			}
			if cause == "cost" {
				use = 159
			}
			if cause == "clock" && i == 1 {
				use = 0
			}
			if cause == "late" {
				a.savingReview.until = a.last + time.Millisecond
			}
			if cause == "busy" && i == 2 {
				_, why = a.Observe(DownloadEvidence{At: a.last + time.Second, Span: time.Second, Busy: true})
			} else {
				_, why = cpuWindow(a, rate, use, cause != "short")
			}
		}
		if cause == "busy" {
			if why != "protect" || a.Plan().Count() != 1 || a.savingReview.until != 0 {
				t.Fatal(cause, why)
			}
			continue
		}
		if cause != "keep" && cause != "restore" {
			if why == "cost-revert" || a.Plan().Lanes() < 2 {
				t.Fatal(cause, why)
			}
			continue
		}
		if why != "cost-revert" || a.Plan() != (DownloadPlan{1}) {
			t.Fatal(cause, why)
		}
		delivered := 31
		if cause == "restore" {
			delivered = 27
		}
		cpuWindow(a, delivered, 150, true)
		got, reason := cpuWindow(a, delivered, 150, true)
		if (got.Lanes() == 2) != (cause == "restore") || (reason == "restore-gain") != (cause == "restore") {
			t.Fatal(cause, got, reason)
		}
		for j := 0; j < 5; j++ {
			if p, _ := cpuWindow(a, 30, 201, true); p != got {
				t.Fatal("churn", cause, j, p)
			}
		}
	}
}

func TestEnergyProbeAvoidsUnneededSender(t *testing.T) {
	for _, use := range []int{0, 130, 209} {
		a := NewDownloadAdvisor(3, 4)
		step := func(r, c int) DownloadPlan {
			p, _ := a.Observe(DownloadEvidence{At: a.last + time.Second, Span: time.Second, Retry: .135, Remaining: 512 << 20, Queue: 6 * time.Millisecond, CPU: time.Duration(c) * time.Millisecond, Bytes: [3]int{r * 1000000}})
			return p
		}
		step(30, 162)
		step(41, use)
		step(42, use)
		step(40, use)
		q := step(41, use)
		if use >= 190 && q != (DownloadPlan{3}) || use < 190 && q != (DownloadPlan{2, 2}) {
			t.Fatal(use, q)
		}
	}
}

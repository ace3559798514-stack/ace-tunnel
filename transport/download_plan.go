package transport

import "time"

// DownloadPlan allocates independent, resumable work only. It never changes a
// congestion window or moves bytes that are already in flight. Each association
// retains a separate Sender, clock and feedback history.
type DownloadPlan [3]int

func (p DownloadPlan) Count() int { return p[0] + p[1] + p[2] }
func (p DownloadPlan) Lanes() int {
	if p[2] > 0 {
		return 3
	}
	if p[1] > 0 {
		return 2
	}
	if p[0] > 0 {
		return 1
	}
	return 0
}
func (p DownloadPlan) spread(n, total int) DownloadPlan {
	var q DownloadPlan
	if n < 1 || n > len(q) {
		return q
	}
	for i := 0; i < total; i++ {
		q[i%n]++
	}
	return q
}

type DownloadEvidence struct {
	At, Span time.Duration
	// CPU is sender process time used during Span in an isolated transfer.
	// Unknown or shared process measurements must be reported as zero.
	CPU time.Duration
	// Unique confirmed prefix progress, not transmitted wire bytes.
	Bytes [3]int
	// Unassigned bulk bytes. Zero means the application cannot estimate it.
	Remaining int
	Queue     time.Duration
	Retry     float64
	Busy      bool
}
type DownloadAdvisor struct {
	maxLanes, perLane                          int
	current, best                              DownloadPlan
	last                                       time.Duration
	seen                                       map[DownloadPlan]bool
	previous, reference, previousCost, refCost float64
	previousCPU, refCPU, coolCPU               float64
	previousShare                              float64
	savingReview                               trialReview
	refQueue                                   time.Duration
	steady                                     bool
	weak                                       int
	clean, recoveries                          int
	cooling                                    bool
	warm, lastGood                             time.Duration
	provenRate                                 float64
	trialQueue                                 time.Duration
	twoAt                                      time.Duration
	coolRate                                   float64
	shallow                                    int
}

func NewDownloadAdvisor(lanes, per int) *DownloadAdvisor {
	if lanes < 1 || lanes > 3 || per < 1 || per > 4 {
		return nil
	}
	p := DownloadPlan{1}
	return &DownloadAdvisor{maxLanes: lanes, perLane: per, current: p, best: p, seen: map[DownloadPlan]bool{p: true}}
}
func (a *DownloadAdvisor) Plan() DownloadPlan { return a.current }
func (a *DownloadAdvisor) propose(preferLocal bool) bool {
	best := a.best
	n, k := best.Lanes(), best.Count()
	// Grow by one association at a time. A three-path probe cannot be
	// proposed on a single-path baseline. Try extra streams even when adding
	// an association did not pay for itself.
	candidates := [2]DownloadPlan{best.spread(n+1, min(8, (n+1)*best[0])), best.spread(n, min(8, k+n))}
	if preferLocal {
		candidates[0], candidates[1] = candidates[1], candidates[0]
	}
	for _, q := range candidates {
		if q.Lanes() > a.maxLanes || q[0] > a.perLane || q.Count() <= k || a.seen[q] {
			continue
		}
		a.current = q
		a.seen[q] = true
		return true
	}
	a.steady = true
	return false
}
func cpuMean(x, y float64) float64 {
	if x <= 0 || y <= 0 {
		return 0
	}
	return (x + y) / 2
}
func (a *DownloadAdvisor) Observe(w DownloadEvidence) (DownloadPlan, string) {
	stale := w.At <= a.last || w.Span < 700*time.Millisecond || w.Span > 3*time.Second || w.Span > w.At-a.last || a.last > 0 && w.At-a.last > 5*time.Second
	a.last = max(w.At, a.last)
	if w.Busy || stale || w.Queue < 0 || !(w.Retry >= 0 && w.Retry <= 1) {
		a.reset()
		return a.current, "protect"
	}
	n := a.current.Lanes()
	total := 0
	weak := false
	for i := 0; i < n; i++ {
		if w.Bytes[i] < 0 || w.Bytes[i] > 1<<30 {
			return a.reset()
		}
		total += w.Bytes[i]
		if w.Bytes[i] < 128<<10 {
			weak = true
		}
	}
	speed := float64(total) / w.Span.Seconds()
	var cpu, share float64
	if total > 0 && w.CPU > 0 {
		// CPU ns per confirmed byte. Retransmissions do not buy credit.
		cpu = float64(w.CPU) / float64(total)
		share = float64(w.CPU) / float64(w.Span)
	}
	// On large transfers start the second job on the same association
	// once there is proof of rapid delivery. It does not open a new lane
	// or grant any extra pacing credit. Keep a cold single-job baseline
	// for light, lossy, queued or pressured transfers.
	if a.warm == 0 && !a.cooling && a.recoveries == 0 && a.perLane >= 2 &&
		a.current == (DownloadPlan{1}) && a.current == a.best && len(a.seen) == 1 &&
		w.Remaining >= 256<<20 && speed >= 10e6 && w.Queue <= 15*time.Millisecond && w.Retry <= .20 {
		a.warm = w.At
		a.reference, a.refCost, a.refQueue = speed, w.Retry, w.Queue
		a.refCPU = cpu
		a.previous = 0
		a.current = DownloadPlan{2}
		a.seen[a.current] = true
		return a.current, "bulk-trial"
	}
	if a.cooling {
		// A brief CPU peak must not permanently pin a bulk transfer to
		// one stream. Relearn a baseline after three healthy observations.
		// Only two renewed searches per transfer, even with persistent jitter.
		if weak || w.Queue > 16*time.Millisecond || w.Retry > .22 {
			a.clean = 0
		} else {
			a.clean++
		}
		// The host monitor already requires three low CPU readings.
		// With two more consistent low-latency goodput samples we can
		// re-try a recently proven second stream on the original sender.
		// No previous pace or credit survives the CPU warning.
		if a.clean == 2 && a.recoveries < 2 && a.twoAt != 0 && w.At-a.twoAt <= 20*time.Second &&
			w.Remaining >= 128<<20 && speed >= 10e6 && speed >= .80*a.coolRate && speed <= 1.25*a.coolRate &&
			w.Retry <= .18 && w.Queue <= 13*time.Millisecond {
			a.recoveries++
			a.cooling, a.steady = false, false
			a.reference, a.refCost, a.refQueue = (a.coolRate+speed)/2, w.Retry, w.Queue
			a.refCPU = cpuMean(a.coolCPU, cpu)
			a.current = DownloadPlan{2}
			a.seen = map[DownloadPlan]bool{a.best: true, a.current: true}
			return a.current, "recheck"
		}
		a.coolRate = speed
		a.coolCPU = cpu
		if a.clean < 3 || a.recoveries >= 2 {
			return a.current, "cooldown"
		}
		a.recoveries++
		a.cooling, a.steady = false, false
		a.seen = map[DownloadPlan]bool{a.current: true}
	}
	if a.current != a.best {
		// Give an unproven lane no credit for buffered data on older lanes.
		// Judge modest losses by actual delivered bytes over two intervals.
		// A single faster interval is insufficient to retain the trial.
		limit := min(.32, a.refCost+.095)
		if speed >= a.reference*1.08 && w.Queue <= a.refQueue+7*time.Millisecond {
			limit = max(limit, .285)
		}
		if weak || speed < a.reference*.89 || w.Queue > a.refQueue+12*time.Millisecond || w.Retry > limit {
			a.current = a.best
			a.previous = 0
			return a.current, "withdraw"
		}
	} else if weak || w.Queue > 26*time.Millisecond || w.Retry > .35 {
		a.previous = 0
		if a.current.Count() > 1 {
			return a.reset()
		}
		return a.current, "pressure"
	}
	if q, why, stop := a.reconsider(w, speed, cpu); stop {
		return q, why
	}
	if a.steady {
		if a.best.Count() > 1 && speed < a.reference*.74 {
			a.weak++
		} else {
			a.weak = 0
		}
		if a.weak >= 2 {
			return a.reset()
		}
		return a.current, "hold"
	}
	if a.previous == 0 || a.best == a.current && (speed < a.previous*.73 || speed > a.previous*1.37) {
		a.previous = speed
		a.previousCost = w.Retry
		a.previousCPU, a.previousShare = cpu, share
		a.trialQueue = w.Queue
		if a.current == a.best {
			a.refQueue = w.Queue
		}
		return a.current, "sample"
	}
	floor := min(speed, a.previous)
	avg := (a.previous + speed) / 2
	cost := (a.previousCost + w.Retry) / 2
	avgCPU := cpuMean(a.previousCPU, cpu)
	a.previous = 0
	if a.current != a.best {
		// Pay a modest retry premium only when BOTH samples delivered
		// materially more data. An isolated burst cannot buy this allowance.
		limit := min(.30, a.refCost+.045)
		if floor >= a.reference*1.10 && avg >= a.reference*1.16 && w.Queue <= a.refQueue+5*time.Millisecond {
			limit = max(limit, .27)
		}
		// Compare both intervals. Avoid buying a third lane during a
		// temporary trough or accepting a backed-up first interval.
		bound := a.reference
		if a.lastGood != 0 && w.At-a.lastGood <= 7*time.Second {
			bound = max(bound, a.provenRate*.985)
		}
		// Two measured intervals on the new plan, after its warm-up. Never
		// infer savings from an absent clock, a burst or a throughput dip.
		gain := avg >= bound*1.04
		if avgCPU > 0 && a.refCPU > 0 {
			if avgCPU > a.refCPU*1.20 || avgCPU > a.refCPU*1.10 && avg < bound*1.15 {
				a.current = a.best
				return a.current, "cpu-cost"
			}
			if avgCPU <= a.refCPU*.90 && max(cpu, a.previousCPU) <= a.refCPU &&
				avg >= bound && cost <= a.refCost+.015 && w.Queue <= a.refQueue+3*time.Millisecond {
				gain = true
			}
		}
		if floor < bound*.985 || !gain || cost > limit ||
			w.Queue > a.refQueue+7*time.Millisecond || a.trialQueue > a.refQueue+10*time.Millisecond {
			a.current = a.best
			return a.current, "no-gain"
		}
		a.rememberTrial(w, avgCPU)
		a.best = a.current
		a.refCPU = avgCPU
		if a.best == (DownloadPlan{2}) {
			a.twoAt = w.At
		}
		a.provenRate, a.lastGood = avg, w.At
		a.reference = avg
		a.refCost = cost
		a.refQueue = w.Queue
		return a.current, "keep"
	}
	a.reference = avg
	a.refCost = cost
	a.refQueue = max(a.refQueue, w.Queue)
	a.refCPU = avgCPU
	// No new exploration when there is too little work left to repay it.
	if w.Remaining > 0 && float64(w.Remaining) < 4.5*avg {
		a.steady = true
		return a.current, "finish"
	}
	// With two consistently expensive samples, protect the established
	// throughput. Do not wake another sender on a loaded single core.
	// A sustained drop in delivery can still restart exploration.
	if a.current.Count() >= 2 && min(a.previousShare, share) >= .28 && floor >= avg*.9 {
		a.steady = true
		return a.current, "efficient-hold"
	}
	// Delay speculation while two streams can already keep the path
	// busy and retransmission pressure is elevated. This does not set
	// a speed limit or throttle existing transfers.
	if a.current.Count() >= 2 && cost >= .17 && a.shallow < 2 {
		a.shallow++
		return a.current, "settle"
	}
	a.shallow = 0
	// After a transient spike, refill the existing sender first. A fresh
	// association is an alternative only if the cheaper choice failed.
	if a.savingReview.count == 2 && !a.savingReview.checking {
		return a.current, "review"
	}
	localFirst := a.recoveries > 0 && a.current == (DownloadPlan{1}) && w.Remaining > 0 && floor >= 10e6
	// At a high service rate, try one more job on an existing sender
	// before waking a second. Slow links with spare CPU still try a lane first.
	if a.current == (DownloadPlan{2}) && avgCPU > 0 && w.Remaining >= 256<<20 &&
		min(a.previousShare, share) >= .19 && floor >= .90*avg && cost >= .125 {
		localFirst = true
	}
	if a.propose(localFirst) {
		return a.current, "trial"
	}
	return a.current, "hold"
}
func (a *DownloadAdvisor) reset() (DownloadPlan, string) {
	a.best = DownloadPlan{1}
	a.current = a.best
	a.previous = 0
	a.steady = true
	a.weak = 0
	a.clean = 0
	a.shallow, a.coolRate = 0, 0
	a.previousCPU, a.previousShare, a.refCPU, a.coolCPU = 0, 0, 0, 0
	a.savingReview = trialReview{}
	a.cooling = true
	a.provenRate, a.lastGood = 0, 0
	return a.current, "retreat"
}

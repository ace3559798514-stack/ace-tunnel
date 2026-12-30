package transport

import "time"

// An extra lane can be useful for its first few flights but stop adding
// goodput once the peer fills its buffers. Bound the lifetime of comparisons:
// old samples from a different set of active lanes are not a valid reference.
type trialReview struct {
	from, to                   DownloadPlan
	previousSpeed, previousCPU float64
	until                      time.Duration
	count                      int
	checking                   bool
	speed, cpu                 float64
}

func (a *DownloadAdvisor) rememberTrial(w DownloadEvidence, cpu float64) {
	a.savingReview = trialReview{}
	if a.current.Lanes() <= a.best.Lanes() || a.refCPU <= 0 || cpu <= 0 || a.reference <= 0 || w.Remaining <= 0 {
		return
	}
	a.savingReview = trialReview{from: a.best, to: a.current, previousSpeed: a.reference, previousCPU: a.refCPU, until: w.At + 7*time.Second}
}

func (a *DownloadAdvisor) reconsider(w DownloadEvidence, speed, cpu float64) (DownloadPlan, string, bool) {
	r := &a.savingReview
	if r.until == 0 {
		return a.current, "", false
	}
	if r.checking {
		// If the cheaper plan now costs meaningful throughput, put the
		// useful association back once. No repeated toggling on jitter.
		if w.At > r.until || a.current != r.from || speed <= 0 {
			*r = trialReview{}
			return a.current, "", false
		}
		r.count++
		r.speed += speed
		if r.count == 2 {
			old := *r
			*r = trialReview{}
			if old.speed/2 < old.previousSpeed*.92 && w.Remaining > 0 && float64(w.Remaining) > 2.5*speed &&
				w.Retry <= .22 && w.Queue <= 16*time.Millisecond {
				a.best, a.current = old.to, old.to
				a.reference = old.previousSpeed
				a.weak = 0
				return a.current, "restore-gain", true
			}
		}
		return a.current, "", false
	}
	if w.At > r.until || r.to != a.current || cpu <= 0 || speed <= 0 || w.Remaining <= 0 || float64(w.Remaining) < 2.5*speed {
		*r = trialReview{}
		return a.current, "", false
	}
	// Require three consecutive observations of expensive work and
	// no large throughput win. A single weak lane or burst is insufficient.
	if cpu <= r.previousCPU*1.10 || speed >= r.previousSpeed*1.18 {
		r.count, r.speed, r.cpu = 0, 0, 0
		return a.current, "", false
	}
	r.count++
	r.speed += speed
	r.cpu += cpu
	if r.count < 3 {
		return a.current, "", false
	}
	older := *r
	*r = trialReview{}
	if older.speed/3 > older.previousSpeed*1.08 || older.cpu/3 < older.previousCPU*1.16 {
		return a.current, "", false
	}
	// Return only future unassigned work. Existing bytes must drain.
	a.current, a.best = older.from, older.from
	a.previous, a.previousCPU, a.previousShare = 0, 0, 0
	a.reference, a.refCPU = older.previousSpeed, older.previousCPU
	*r = trialReview{from: older.from, to: older.to, previousSpeed: older.speed / 3, until: w.At + 4*time.Second, checking: true}
	a.steady = true
	a.weak = 0
	return a.current, "cost-revert", true
}

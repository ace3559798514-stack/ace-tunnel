package transport

import "time"

// ConfirmedPrefix returns the contiguous prefix retired by authenticated ACKs.
// It is meaningful for an active stream only. It does not give the caller
// extra credit and never counts copies, gaps or not-yet-ACKed transmissions.
func (s *Sender) ConfirmedPrefix(id uint32) (int, bool) {
	if id == 0 || id > uint32(2*len(s.jobs)) {
		return 0, false
	}
	j := s.jobs[(id-1)/2]
	if j.id != id || !j.ring || j.capacity == 0 || (j.final && j.end == 0) {
		return 0, false
	}
	return j.base, true
}

// StripeWindow is for one backlogged stream sharing ONE pacing and flight
// budget across two pre-authenticated data paths. Unlike Advisor (new-flow
// admission), a switch here only changes the route of future data batches.
type StripeWindow struct {
	At, Span, RTT, Floor time.Duration
	Bytes                int
	Sent, Miss           [2]uint64 // aged feedback cohorts, not physical wire losses
	Busy                 bool
}
type StripeAdvisor struct {
	observed                   pathBaseline
	last, cooldown             time.Duration
	rateSum, floorSum          float64
	refRate, refDelay, refLoss float64
	missSum, sentSum           uint64
	count, low                 int
	testing, kept              bool
}

func (a *StripeAdvisor) resetStats() {
	a.rateSum, a.floorSum, a.count, a.missSum, a.sentSum = 0, 0, 0, 0, 0
}
func (a *StripeAdvisor) one(now time.Duration, why string) Decision {
	if a.testing || a.kept {
		a.cooldown = now + 22*time.Second
	}
	a.testing, a.kept, a.low = false, false, 0
	a.resetStats()
	return Decision{1, why}
}
func (a *StripeAdvisor) Observe(w StripeWindow) Decision {
	if w.At <= a.last || w.Span < time.Second || w.Span > 3*time.Second || w.Span > w.At-a.last {
		a.last = max(a.last, w.At)
		return a.one(a.last, "stale")
	}
	if a.last != 0 && w.At-a.last > 4*time.Second {
		a.one(w.At, "gap")
	}
	a.last = w.At
	if w.Busy {
		return a.one(w.At, "pressure")
	}
	for i, n := range w.Sent {
		if n > 1<<22 || w.Miss[i] > n {
			return a.one(w.At, "invalid")
		}
	}
	sent, miss := w.Sent[0]+w.Sent[1], w.Miss[0]+w.Miss[1]
	if w.RTT <= 0 || w.Floor <= 0 || w.Floor > time.Second || w.RTT > w.Floor+max(35*time.Millisecond, w.Floor/2) || w.Bytes < 1<<20 || sent < 1024 || miss*100 > sent*45 {
		return a.one(w.At, "insufficient")
	}
	if a.testing || a.kept {
		if w.Sent[1] < 256 || w.Miss[1]*2 >= w.Sent[1] ||
			(w.Sent[0] > 256 && float64(w.Miss[1])/float64(w.Sent[1]) > float64(w.Miss[0])/float64(w.Sent[0])+.12) {
			return a.one(w.At, "weak-second")
		}
	}
	if w.At < a.cooldown {
		return Decision{1, "cooldown"}
	}
	rate := float64(w.Bytes) * 8e-6 / w.Span.Seconds()
	delay := float64(w.RTT) / 1e6
	if a.kept {
		if rate < a.refRate*1.02 || delay > a.refDelay+9 || float64(miss)/float64(sent) > a.refLoss+.06 {
			a.low++
		} else {
			a.low = 0
		}
		if a.low >= 2 {
			return a.one(w.At, "lost-gain")
		}
		return Decision{2, "keep"}
	}

	// A stalled single stream restarting at a fraction of its normal
	// throughput is not a fair reference for a second or third path.
	if !a.testing && a.count > 0 && (rate < a.rateSum*.8 || rate > a.rateSum*1.25) {
		a.resetStats()
	}
	// Require both intervals to meet the baseline. One fast burst after a
	// slow interval does not establish sustained incremental capacity.
	if a.testing && rate < a.refRate {
		return a.one(w.At, "no-gain")
	}
	a.rateSum += rate
	a.floorSum += delay
	a.sentSum += sent
	a.missSum += miss
	a.count++
	if a.count < 2 {
		if a.testing {
			return Decision{2, "sample-two"}
		}
		return Decision{1, "sample-one"}
	}
	mean := a.rateSum / float64(a.count)
	rtt := a.floorSum / float64(a.count)
	loss := float64(a.missSum) / float64(a.sentSum)
	a.resetStats()
	if !a.testing {
		a.refRate, a.refDelay, a.refLoss = mean, rtt, loss
		a.testing = true
		return Decision{2, "try-two"}
	}
	if rtt > a.refDelay+7 || loss > a.refLoss+.04 {
		return a.one(w.At, "path-cost")
	}
	if mean < a.refRate*1.06 {
		return a.one(w.At, "no-gain")
	}
	a.observed = pathBaseline{mean, rtt, loss}
	a.kept, a.testing = true, false
	return Decision{2, "gain"}
}

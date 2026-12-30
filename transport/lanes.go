package transport

import "time"

// Advisor is an offline admission policy, not a dialer. Windows are
// non-overlapping, 5s long. An unapproved single-lane baseline locks it at 1.
type Advisor struct {
	last, coolUntil time.Duration
	stable, trials  int
	trialBase       Window
	dual, trial     bool
}
type Window struct {
	At                                                           time.Duration
	Backlog, NewFlows, Authorized, Fresh, SinglePassed           bool
	HostCPU, Goodput, P95ms, CPUPerGiB, DeliveryLoss             float64
	RxDrops, QueueGrowing, Emergency, NetworkChanged, Comparable bool
}
type Decision struct {
	Lanes  int
	Reason string
}

func (a *Advisor) one(now time.Duration, why string) Decision {
	if a.dual || a.trial {
		a.coolUntil = now + time.Minute
	}
	a.dual = false
	a.trial = false
	a.stable = 0
	a.trials = 0
	return Decision{1, why}
}
func (a *Advisor) Observe(w Window) Decision {
	if !w.Authorized || w.Emergency {
		a.last = max(w.At, a.last)
		a.one(max(w.At, a.last), "stop")
		return Decision{0, "stop"}
	}
	if w.At <= a.last {
		return a.one(a.last, "stale")
	}
	if a.last != 0 && w.At-a.last != 5*time.Second {
		a.one(w.At, "gap")
	}
	a.last = w.At
	if w.NetworkChanged || !w.Comparable {
		return a.one(w.At, "reset")
	}
	if !w.SinglePassed {
		return a.one(w.At, "single-first")
	}
	if !w.Fresh || !(w.HostCPU >= 0 && w.HostCPU < 75 && w.Goodput > 0 && w.Goodput < 1e7 && w.P95ms >= 0 && w.P95ms < 60000 && w.CPUPerGiB > 0 && w.CPUPerGiB < 1e6 && w.DeliveryLoss >= 0 && w.DeliveryLoss <= 1) || w.RxDrops || w.QueueGrowing {
		return a.one(w.At, "pressure")
	}
	if !w.Backlog || !w.NewFlows {
		return a.one(w.At, "light-load")
	}
	if a.trial || a.dual {
		base := a.trialBase
		if w.P95ms > base.P95ms+5 || w.CPUPerGiB > base.CPUPerGiB*1.05 || w.DeliveryLoss > base.DeliveryLoss {
			return a.one(w.At, "cost")
		}
		if w.Goodput < 1.10*base.Goodput {
			return a.one(w.At, "no-gain")
		}
		a.trials++
		if a.trials >= 2 {
			a.dual = true
			a.trial = false
			return Decision{2, "keep"}
		}
		return Decision{2, "probe"}
	}
	if w.At < a.coolUntil {
		return a.one(w.At, "cooldown")
	}
	if w.HostCPU >= 60 {
		return a.one(w.At, "reserve")
	}
	a.stable++
	if a.stable < 3 {
		return Decision{1, "observe"}
	}
	a.trialBase = w
	a.trial = true
	return Decision{2, "probe"}
}

package transport

import "time"

// StripeSet climbs one step at a time. A third path may carry data only
// after two completed dual windows beat a measured single-lane reference.
// Losing the third lane need not discard a previously proven second.
type StripeSet struct {
	nextThird  time.Duration
	two, three StripeAdvisor
	top        bool
}

func (a *StripeSet) Choose(w StripeWindow, thirdSent, thirdMiss uint64, allowThree bool) Decision {
	if !a.top {
		d := a.two.Observe(w)
		if allowThree && d.Reason == "keep" && a.nextThird > 0 && w.At >= a.nextThird && a.two.low == 0 {
			// Measure two fresh windows instead of reusing an old comparison.
			rate := float64(w.Bytes) * 8e-6 / w.Span.Seconds()
			if rate >= a.two.refRate*1.06 && a.two.count == 0 {
				a.two.rateSum = rate
				a.two.floorSum = float64(w.RTT) / 1e6
				a.two.sentSum = w.Sent[0] + w.Sent[1]
				a.two.missSum = w.Miss[0] + w.Miss[1]
				a.two.count = 1
			} else if a.two.count == 1 {
				ok := rate >= a.two.refRate*1.06 && rate >= .8*a.two.rateSum && rate <= 1.25*a.two.rateSum
				a.two.observed = pathBaseline{(rate + a.two.rateSum) / 2, (float64(w.RTT)/1e6 + a.two.floorSum) / 2, float64(w.Miss[0]+w.Miss[1]+a.two.missSum) / float64(w.Sent[0]+w.Sent[1]+a.two.sentSum)}
				a.two.resetStats()
				if ok {
					d.Reason = "gain"
				}
			}
		} else if d.Reason == "keep" {
			a.two.resetStats()
		}
		if allowThree && d.Reason == "gain" && w.At >= a.nextThird {
			a.nextThird = 0
			a.top = true
			a.three = StripeAdvisor{last: w.At, testing: true, refRate: a.two.observed.rate, refDelay: a.two.observed.rtt, refLoss: a.two.observed.loss}
			return Decision{3, "try-three"}
		}
		return d
	}
	if !allowThree || w.Busy || w.Sent[0] < 128 || w.Sent[1] < 128 ||
		w.Sent[0] > 1<<22 || w.Sent[1] > 1<<22 || w.Miss[0] > w.Sent[0] || w.Miss[1] > w.Sent[1] ||
		w.Miss[1]*2 >= w.Sent[1] {
		*a = StripeSet{two: StripeAdvisor{cooldown: w.At + 22*time.Second}}
		return Decision{1, "reset-three"}
	}
	// Measured trial: compare the share of the third socket against the
	// pooled first two, and the whole stream against two, never against one.
	w.Sent = [2]uint64{w.Sent[0] + w.Sent[1], thirdSent}
	w.Miss = [2]uint64{w.Miss[0] + w.Miss[1], thirdMiss}
	d := a.three.Observe(w)
	if d.Lanes == 2 {
		label := d.Reason
		if label == "sample-two" {
			label = "sample-three"
		}
		if label == "gain" {
			label = "gain-three"
		}
		return Decision{3, label}
	}
	a.top = false
	switch d.Reason {
	case "weak-second", "no-gain", "lost-gain", "path-cost":
		a.nextThird = w.At + 22*time.Second
		a.two.last = w.At
		return Decision{2, "drop-third-" + d.Reason}
	default:
		*a = StripeSet{two: StripeAdvisor{cooldown: w.At + 22*time.Second}}
		return Decision{1, "reset-" + d.Reason}
	}
}

type pathBaseline struct{ rate, rtt, loss float64 }

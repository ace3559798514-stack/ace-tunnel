package transport

import "time"

// Sustained opts into one policy on an already authenticated stream. The
// existing selective ACK, sparse credit, lease and maximum flight still apply.
// No part of the policy knows the desired throughput or an endpoint address.
func Sustained() Options {
	o := Clocked()
	o.Sustain = true
	o.TargetRepair, o.Rebound, o.Rejoin = true, true, true
	o.Acquire, o.ProbeService = true, true
	o.SegmentGroup = MaxWideBatch
	return o
}

// serviceAnchor is short-lived, in delivered frames/s. Never turn a burst
// of compressed ACKs into a permanent rate. Two complete measurements
// must agree before they can raise our reference; weak rounds age it.
type serviceAnchor struct {
	previous, rate float64
	until          time.Duration
	calm           int
}

func (a *serviceAnchor) target(now, base time.Duration, delivered, missing, floor, nominal float64) float64 {
	if base <= 0 || delivered <= 0 || missing >= .27 || (a.rate > 0 && delivered < .72*a.rate) {
		*a = serviceAnchor{}
		return nominal
	}
	if now >= a.until {
		*a = serviceAnchor{}
	}
	if missing > max(.234, floor+.078) {
		// Do not use the pre-congestion reference to override a cut or
		// refresh its lifetime on repeated weak feedback.
		a.calm, a.previous = 0, 0
		a.rate *= .965
		return nominal
	}
	a.calm++
	if a.previous > 0 {
		proven := min(delivered, a.previous)
		switch {
		case a.rate == 0:
			a.rate = proven
		case proven > a.rate:
			a.rate += .52 * (min(proven, a.rate*1.12) - a.rate)
		default:
			a.rate = max(proven, a.rate*.99)
		}
	}
	a.previous, a.until = delivered, now+4*base
	if a.calm < 2 || a.rate <= 0 || delivered < a.rate*.86 {
		return nominal
	}
	// Spend extra packets only while confirmed service remains flat.
	// Both ends of this interval move with the current delivery samples.
	reference := min(a.rate, delivered*1.045) / (1 - min(.17, max(0, floor)))
	low, high := 1.075, 1.115
	if missing > .21 {
		low, high = 1.035, 1.075
	} else if missing < .18 && a.calm%9 == 0 {
		high = 1.145
	}
	return min(max(nominal, low*reference), high*reference)
}

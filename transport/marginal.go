package transport

// Compare the return on the last change in pace. Learn from confirmed
// bytes over six RTTs; never turn a non-growing goodput into an excuse for
// sustained extra sends. Reset on standing delay or missing feedback.
func (z *stride) marginal(offer, good, loss float64) {
	if z.pace == 0 {
		z.pace = offer
	}
	base := z.pace
	if z.good != 0 && good <= z.good*1.025 {
		z.stale++
	} else {
		z.stale = 0
	}
	growing := z.good != 0 && good > z.good*1.025
	if z.good > 0 && offer > 1.02*z.offer && (good-z.good) < .1*(offer-z.offer) {
		z.stale = max(z.stale, 2)
	}
	switch {
	case loss > .36 || good < offer*.58:
		base *= .70
	case loss > .315 || loss > .275 && z.stale > 0:
		base *= .84
	case z.good > 0 && good < .90*z.good:
		base *= .95
	case loss > .255 && !growing:
		base *= .975
	case loss <= .185:
		base *= 1.24
	case growing && loss < .25:
		base *= 1.15
	case loss < .215 && z.stale < 3:
		base *= 1.09
	case z.stale >= 4:
		// Send less on an apparent plateau before a fresh measurement.
		base *= .92
		z.stale = 0
	}
	z.pace = min(base, offer*1.25, good*1.55)
	z.good = good
	z.offer = offer
}

package transport

import "time"

// The sender estimates packets/RTT, including delivery overhead. Only fresh
// rounds with new RTT observations may open the window. Keep six rounds of
// evidence; repeated queuing or a blackout invalidates the fast estimate.
type pathHistory struct {
	rates  [6]float64
	cursor int
	stress int
}

func (c *controller) tuneRound(elapsed, base, delay time.Duration, ratio float64, queued bool) {
	p := &c.path
	h := &p.history
	rate := float64(p.delivered) / elapsed.Seconds()
	n := p.delivered + p.drops
	// A single round may report delayed loss from the preceding flight.
	// Back off once per round instead of stacking a second cap on the cut.
	outage := elapsed > 3*base
	badLoss := n >= 12 && (ratio > .28 || (ratio > max(.22, c.Loss+.105) && p.delivered >= 24))
	severe := outage || (p.samples > 0 && p.floor-c.MinRTT >= max(18*time.Millisecond, c.MinRTT/4)) || (n >= 12 && ratio > .40)
	stress := queued || badLoss || severe
	if stress {
		h.stress++
		p.flatRounds = 0
	} else {
		h.stress = 0
		if p.samples >= 1 && p.delivered >= 4 {
			p.flatRounds++
		}
	}
	h.rates[h.cursor] = 0
	if !outage && !queued && p.samples > 0 && n >= 8 {
		h.rates[h.cursor] = rate * c.MinRTT.Seconds() / max(.8, 1-min(c.Loss, ratio))
	}
	h.cursor = (h.cursor + 1) % len(h.rates)
	best := 0.
	for _, v := range h.rates {
		best = max(best, v)
	}
	old := c.Window
	if stress {
		factor := .87
		if h.stress >= 2 || severe {
			factor = .68
			clear(h.rates[:])
		}
		if outage {
			factor = .5
		}
		c.Window = max(2, old*factor)
		c.Cuts++
	} else if p.samples > 0 && p.delivered >= 2 && ratio < .26 && c.Loss < .24 && c.RTT-c.MinRTT < 2*delay &&
		float64(n) >= .42*old {
		maxFlight := float64(c.opt.flight())
		if c.Loss > .04 || ratio > .08 {
			maxFlight *= .75
		}
		gain := 1.14
		switch {
		case old < 256 && p.flatRounds >= 1:
			gain = 1.78
		case old < 1536 && p.flatRounds >= 2:
			gain = 1.44
		case old < best && p.flatRounds >= 2:
			gain = 1.24
		case p.previousWindow >= 256 && old > p.previousWindow*1.07 && rate < 1.01*p.previousRate:
			gain = 1
		}
		if c.opt.Cohorts && p.flatRounds >= 2 && old < 2560 && old < 1.20*best {
			gain = max(gain, 1.38)
		}
		limit := min(maxFlight, max(512, 1.32*best))
		if old < limit && gain > 1 {
			c.Window = min(limit, old*gain)
			c.Probes++
		}
	} else if p.samples > 0 && p.delivered > 0 && old < 8 && ratio < .26 {
		c.Window++
	}
	p.previousRate = rate
	p.previousWindow = old
}

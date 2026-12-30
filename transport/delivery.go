package transport

import "time"

// Delivery tracking is in ACKed packets per base RTT, independent of
// pacing and repeated transmission IDs. A few intermittent drops must not
// erase the path model, and a stale estimate must never survive a blackout.
type deliveryModel struct {
	idleSent, idleConfirmed time.Duration
	poor                    int
	settle                  int
	rates                   [12]float64
	i                       int
	bad                     int
	quiet                   int
	drain                   int
}

func (c *controller) tuneDelivery(elapsed, base, delay time.Duration, ratio float64, queue bool) {
	p := &c.path
	h := &c.delivery
	old := c.Window
	n := p.delivered + p.drops
	delivered := float64(p.delivered) * float64(c.MinRTT) / float64(elapsed)
	highDelay := p.samples > 0 && p.floor-c.MinRTT > max(14*time.Millisecond, c.MinRTT/5)
	blackout := elapsed >= 3*base
	if c.meter.width >= 512 && n >= 256 {
		ratio = max(float64(c.meter.missing)/float64(c.meter.width), .50*float64(p.drops)/float64(n))
	}
	h.rates[h.i] = 0
	if !queue && !blackout && p.samples > 0 && n >= 8 && ratio < .32 {
		h.rates[h.i] = min(delivered/.80, delivered/max(.8, 1-min(c.Loss, ratio)))
	}
	h.i = (h.i + 1) % len(h.rates)
	var best, runner float64
	for _, v := range h.rates {
		if v > best {
			runner = best
			best = v
		} else if v > runner {
			runner = v
		}
	}
	recent := max(runner, best*.84)
	if !c.hostBusy && c.opt.Pulse && c.opt.RapidProbe && old >= 512 {
		c.pulseRound(elapsed, ratio, recent, delivered, delay, queue, highDelay, blackout)
		return
	}
	// Small flights can be spanned by a delayed feedback word. If we have
	// a complete cohort and no queue use it for recovery; still respond
	// immediately to blackout, severe loss or rising delay.
	if c.opt.ClockPacing && c.opt.Cohorts && c.Window < 512 && !queue && !blackout && p.samples > 0 && c.meter.width >= 64 && ratio < .5 {
		ratio = max(.5*ratio, float64(c.meter.missing)/float64(c.meter.width))
	}
	noisy := n >= 16 && ratio > .255
	if blackout && !queue && old < 20 && c.idleDelivery(elapsed, delay) {
		return
	}
	if blackout || queue || noisy {
		h.bad++
		h.quiet = 0
		back := .93
		if queue || ratio > .36 {
			back = .85
		}
		if blackout || highDelay || h.bad >= 4 || ratio > .60 {
			back = .64
			clear(h.rates[:])
			h.drain = 2
		} else if h.bad >= 2 && queue {
			back = .72
			h.drain = 1
		}
		if blackout {
			back = .50
		}
		c.Window = max(2, old*back)
		c.Cuts++
		return
	}
	h.bad = 0
	if p.samples == 0 || p.delivered < 2 {
		return
	}
	h.quiet++
	if h.drain > 0 {
		h.drain--
		return
	}
	if c.RTT-c.MinRTT >= 2*delay || ratio >= .24 || c.Loss >= .32 {
		return
	}
	if float64(n) < old*.38 && delivered < recent*.58 && old >= 128 {
		return
	}
	gain := 1.05
	switch {
	case old < 512:
		gain = 1.88
	case old < 1800 && h.quiet > 1:
		gain = 1.58
	case old < .92*recent && h.quiet > 1:
		gain = 1.30
	case old < 3300 && h.quiet > 1:
		gain = 1.26
	case ratio < .18 && h.quiet >= 2:
		gain = 1.1
	}
	limit := min(float64(c.opt.flight()), max(768, 1.33*recent))
	if !c.hostBusy && c.opt.RapidProbe && h.quiet >= 2 && ratio < .205 && c.RTT-c.MinRTT < delay && float64(n) >= .48*old {
		// A fresh sample with no persistent queue can establish a new BDP;
		// do not make startup wait for stale delivery estimates to catch up.
		switch {
		case old < 2200:
			gain = 1.78
			limit = max(limit, min(3200, old*gain))
		case old < 4200:
			gain = max(gain, 1.25)
			limit = max(limit, min(4608, old*gain))
		default:
			gain = max(gain, 1.10)
			limit = max(limit, min(6144, old*gain))
		}
	}
	if c.Loss > .05 || ratio > .08 {
		limit = min(limit, 6144)
	}
	if limit > old {
		c.Window = min(limit, old*gain)
		c.Probes++
	}
}

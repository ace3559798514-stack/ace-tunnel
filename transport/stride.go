package transport

import "time"

// Hold an offered rate across several complete feedback rounds. A brief
// compressed ACK train cannot raise it, a standing queue exits immediately.
type stride struct {
	pace, good, offer    float64
	sent, missing, acked int
	span                 time.Duration
	rounds, stale, high  int
}

func (z *stride) clearPeriod() { z.sent = 0; z.missing = 0; z.acked = 0; z.span = 0; z.rounds = 0 }
func (z *stride) advance(offer, good, loss float64) {
	if z.pace == 0 {
		z.pace = offer
	}
	if z.good > 0 && offer >= z.offer*.995 && good < z.good*1.015 {
		z.stale++
	} else {
		z.stale = 0
	}
	// Low flat random loss can coexist with spare service. Require a
	// measurable return before repeating a costly step once losses rise.
	switch {
	case loss > .35 || good < .55*offer:
		z.pace *= .72
	case loss > .305 || (loss > .255 && z.stale > 0):
		z.pace *= .89
	case loss > .24 || (z.good > 0 && good < z.good*.935):
		z.pace *= .975
	case loss < .16:
		z.pace *= 1.19
	case loss < .205:
		z.pace *= 1.115
	case z.stale == 0 && good > 1.015*z.good:
		z.pace *= 1.065
	case z.stale >= 3:
		z.pace *= .965
	}
	z.pace = min(z.pace, offer*1.24, good*1.52)
	z.good = good
	z.offer = offer
}
func (c *controller) strideRound(elapsed, base, delay time.Duration, queue bool) bool {
	z, m, p := &c.stride, &c.meter, &c.path
	clear := func() bool { *z = stride{}; c.clock.pace = 0; return false }
	if queue || c.hostBusy || c.conserve || p.samples == 0 || elapsed > 2*base || c.RTT-c.MinRTT > 2*delay || c.Window < 1024 || m.width < 256 || m.missing*100 > m.width*57 {
		return clear()
	}
	if m.missing*100 > m.width*36 {
		z.high++
	} else {
		z.high = 0
	}
	if z.high >= 2 {
		return clear()
	}
	z.sent += int(m.width)
	z.missing += int(m.missing)
	z.acked += p.delivered
	z.span += elapsed
	z.rounds++
	if z.pace == 0 && c.opt.Marginal && c.Window < 3600 {
		z.clearPeriod()
		return false
	}
	if z.rounds >= 6 || (z.pace == 0 && z.rounds >= 3 && c.Window > 3300) {
		adjust := z.advance
		if c.opt.Marginal {
			adjust = z.marginal
		}
		adjust(float64(z.sent)/z.span.Seconds(), float64(z.acked)/z.span.Seconds(), float64(z.missing)/float64(z.sent))
		z.clearPeriod()
	}
	if z.pace <= 0 {
		return false
	}
	// Clamped by both the maximum outstanding records and the measured RTT.
	z.pace = min(z.pace, float64(c.opt.flight())*.84/base.Seconds())
	if z.pace*base.Seconds() < 800 {
		return clear()
	}
	c.clock.pace = z.pace
	old := c.Window
	c.Window = min(float64(c.opt.flight()), min(old*1.30, max(old*.72, z.pace*base.Seconds()*1.22)))
	if c.Window > old+1 {
		c.Probes++
	} else if c.Window < old-1 {
		c.Cuts++
	}
	return true
}

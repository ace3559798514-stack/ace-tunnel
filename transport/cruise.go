package transport

import "time"

// Preserve a path's measured goodput through scheduler jitter. Estimate
// sustainable service from three full feedback rounds, not a short burst.
// No configured target Mbps. Hard pressure and missing feedback take
// precedence over throughput. All counts include repairs on the wire.
type cruise struct {
	last, span           time.Duration
	sent, missing        uint64
	acked, n, age, drain int
	floor, pace, ref     float64
}

func (a *cruise) clear() { a.span = 0; a.sent = 0; a.missing = 0; a.acked = 0; a.n = 0 }
func (c *controller) cruiseRound(now, elapsed, base, delay time.Duration, queued bool) bool {
	z, p, m := &c.cruise, &c.path, &c.meter
	old := c.Window
	if c.hostBusy || c.conserve || queued || p.samples == 0 || elapsed > 2*base || c.RTT-c.MinRTT > delay*2 || m.width < 128 || old < 256 || p.delivered < 32 || m.missing*100 > 48*m.width {
		*z = cruise{}
		c.clock.pace = 0
		return false
	}
	if z.last > 0 && now-z.last > 3*base {
		*z = cruise{}
	}
	z.last = now
	instant := float64(m.missing) / float64(m.width)
	if z.pace == 0 {
		if z.n == 0 {
			z.floor = min(.175, instant)
		} else if instant < .205 {
			z.floor += (instant - z.floor) / float64(min(4, z.n+1))
		}
		z.n++
		if old < 2400 && instant < .215 || z.n < 2 || float64(p.delivered) < old*.45 {
			c.clock.pace = 0
			return false
		}
		actual := float64(m.width) / elapsed.Seconds()
		rate := float64(p.delivered) / elapsed.Seconds()
		z.pace = min(1.55*rate, max(.91*old/base.Seconds(), min(actual, 1.23*rate)))
		z.ref = min(rate, z.pace*(1-z.floor))
		if z.pace*base.Seconds() < 720 {
			*z = cruise{}
			c.clock.pace = 0
			return false
		}
		z.clear()
	}
	z.span += elapsed
	z.n++
	z.acked += p.delivered
	z.sent += m.width
	z.missing += m.missing
	if z.n >= 3 || instant > .36 {
		z.age++
		delivered := float64(z.acked) / z.span.Seconds()
		offered := float64(z.sent) / z.span.Seconds()
		loss := float64(z.missing) / float64(z.sent)
		if loss < z.floor {
			z.floor = .83*z.floor + .17*loss
		}
		if loss < .185 && (z.age < 4 || loss > z.floor+.015) {
			z.floor = min(.177, .83*z.floor+.17*loss)
		}
		if z.drain > 0 {
			z.drain--
		}
		excess := loss - z.floor
		flat := c.RTT-c.MinRTT <= delay
		low := max(.184, z.floor+.036)
		if loss < .27 && flat {
			z.ref = max(.985*z.ref, min(delivered, z.ref*1.27))
		} else {
			z.ref = max(.96*z.ref, min(delivered, z.ref))
		}
		norm := min(z.ref/max(.80, 1-z.floor), delivered*1.36)
		switch {
		case instant > .36 || loss > .316 || (delivered < .67*z.ref && (loss > .22 || !flat)):
			z.pace = min(z.pace*.77, norm*1.02)
			z.drain = 2
		case loss > .267 || (loss > .20 && excess > .125) || !flat:
			z.pace = min(.937*z.pace, 1.069*norm)
			z.drain = 1
		case loss > max(.22, z.floor+.075):
			z.pace = min(.988*z.pace, 1.085*norm)
		case z.drain == 0 && loss < low && delivered > .58*offered:
			gain := 1.064
			if z.age <= 3 || loss < z.floor+.018 || delivered < .85*z.ref {
				gain = 1.15
			}
			z.pace = min(z.pace*gain, offered*1.225, norm*1.111)
		case z.drain == 0 && loss < .212 && excess < .071 && z.age%5 == 0 && delivered > .86*z.ref:
			z.pace = min(z.pace*1.043, norm*1.095)
		default:
			z.pace = min(z.pace, max(norm*1.094, z.pace*.99))
		}
		z.pace = min(z.pace, 1.49*delivered, 1.32*offered)
		z.clear()
	}
	z.pace = min(z.pace, float64(c.opt.flight())*.835/base.Seconds())
	if z.pace*base.Seconds() < 420 {
		*z = cruise{}
		c.clock.pace = 0
		return false
	}
	c.clock.pace = z.pace
	c.Window = min(float64(c.opt.flight()), min(old*1.37, max(old*.73, z.pace*base.Seconds()*1.17)))
	if c.Window > old+1 {
		c.Probes++
	} else if c.Window < old-1 {
		c.Cuts++
	}
	return true
}

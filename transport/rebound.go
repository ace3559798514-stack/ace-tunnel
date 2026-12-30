package transport

import "time"

// Remember only recent, uncongested delivered bytes. After a partial
// interruption, newly delivered packets (not expired requests) clock the
// return toward that rate. A fresh queue, lack of proof, or a host signal
// abandons the shortcut.
type rebound struct {
	reference float64
	until     time.Duration
	ready     int
}

func (c *controller) returnToService(now, elapsed, base, margin time.Duration, prior float64, queued bool) {
	b, p := &c.rebound, &c.path
	if now >= b.until || c.hostBusy || c.conserve || (queued && p.floor-c.MinRTT >= 2*margin) || elapsed > base*2 {
		*b = rebound{}
	}
	if c.hostBusy || c.conserve || queued || elapsed > base*2 || p.samples == 0 || c.MinRTT == 0 || c.RTT-c.MinRTT > margin || p.floor-c.MinRTT > margin/2 {
		b.ready = 0
		return
	}
	service := float64(p.delivered) * float64(c.MinRTT) / float64(elapsed)
	if c.meter.width >= 512 && c.meter.missing*100 <= 23*c.meter.width && service >= 1024 && service >= b.reference*.85 {
		b.reference = min(float64(c.opt.flight())*.75, max(b.reference*.96, service))
		b.until = now + min(5*time.Second, 52*base)
	}
	good := c.meter.width >= 64 && c.meter.missing*100 <= 26*c.meter.width
	if c.meter.width < 128 {
		good = p.delivered >= 3*p.drops && p.delivered >= 12
	}
	if prior > b.reference*.85 || prior < 10 || !good || service < .435*prior {
		b.ready = 0
		return
	}
	b.ready++
	if b.ready < 2 || b.reference <= 0 || c.Window < .9*prior {
		return
	}
	// Keep the credit, on-wire pacing and flight limits in force.
	goal := min(.91*b.reference, prior*1.52, prior+.79*service, float64(c.opt.flight()))
	if goal > c.Window {
		c.Window = goal
		c.Probes++
		c.delivery.drain = 0
		if c.clock.pace > 0 {
			if next := goal / base.Seconds(); next > c.clock.pace {
				c.clock.pace = next
				if a := &c.clock.trial; a.requested > 0 {
					// The next ACK may still cover the old flight. Discard
					// mixed observations and let just one clock own the step.
					*a = pathTrial{requested: next, baseLoss: a.baseLoss, skip: 1}
				}
			}
		}
	}
}

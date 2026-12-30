package transport

import "time"

// Fit background loss only from modest flights with multiple complete bitmap
// cohorts and fresh, flat latency. A rise in losses accompanied by unchanged
// delivery never buys more sending credit. No fixed line speed or PNs sent
// before acknowledgement of settings. Idle, queue growth and pressure always
// take precedence over the remembered history.
type calibration struct {
	data                            [6]rateSample
	ix, seen, bad, cool, probe      int
	baseLoss, pace, service, before float64
	last                            time.Duration
}

func (h *calibration) signal(span time.Duration, n int, loss, flight float64) float64 {
	if h.seen == 0 {
		h.baseLoss = min(.17, loss)
	}
	if flight < 1650 && h.seen < 7 && loss < .22 {
		h.baseLoss += (loss - h.baseLoss) / float64(min(4, h.seen+1))
	} else if h.seen > 6 && loss < h.baseLoss {
		h.baseLoss += .1 * (loss - h.baseLoss)
	}
	h.baseLoss = min(.18, h.baseLoss)
	h.data[h.ix] = rateSample{span, n}
	h.ix = (h.ix + 1) % len(h.data)
	h.seen++
	var count int
	var dt time.Duration
	for _, r := range h.data {
		count += r.packets
		dt += r.elapsed
	}
	return float64(count) / dt.Seconds()
}
func (c *controller) calibrate(now, elapsed, base, delay time.Duration, queued bool) bool {
	h, m, p := &c.cal, &c.meter, &c.path
	old := c.Window
	if c.hostBusy || c.conserve || queued || p.samples == 0 || elapsed > 2*base || c.RTT-c.MinRTT > 2*delay || old < 256 || m.width < 128 || p.delivered < 64 || m.missing*100 > m.width*43 {
		*h = calibration{}
		c.clock.pace = 0
		return false
	}
	if h.last > 0 && now-h.last > 3*base {
		*h = calibration{}
	}
	h.last = now
	loss := float64(m.missing) / float64(m.width)
	rate := float64(p.delivered) / elapsed.Seconds()
	actual := float64(m.width) / elapsed.Seconds()
	moving := h.signal(elapsed, p.delivered, loss, old)
	if h.seen < 2 || float64(p.delivered) < old*.275 {
		c.clock.pace = 0
		return false
	}
	// While still filling the path an ACK describes the smaller flight
	// from one RTT ago. Feeding that rate back as a new limit causes
	// oscillation and can erase most of the startup gains.
	if h.pace == 0 && loss < .205 && h.seen < 10 && c.RTT-c.MinRTT <= delay && (old < 2850 || float64(p.delivered) < old*.52) {
		c.clock.pace = 0
		return false
	}
	high := max(.215, h.baseLoss+.074)
	if h.pace == 0 {
		h.pace = min(rate/max(.77, 1-loss), actual)
		h.service = rate
		h.pace = max(h.pace, min(old/base.Seconds()*.91, 1.45*rate))
	}
	// Fast rise while both the load and useful delivered rate are still
	// growing. Once a knee is observed use a slower, measured search.
	d := loss - h.baseLoss
	clean := loss < high && c.RTT-c.MinRTT <= delay
	if loss > high || rate < .79*moving {
		h.bad++
	} else {
		h.bad = 0
	}
	if h.cool > 0 {
		h.cool--
	}
	if clean {
		h.service = max(.993*h.service, min(rate, 1.055*moving))
	} else {
		h.service = max(.98*h.service, min(rate, moving))
	}
	ceiling := float64(c.opt.flight()) * .82 / base.Seconds()
	earned := min(max(moving, h.service)/max(.8, 1-h.baseLoss), ceiling)
	switch {
	case loss > .36 || h.bad >= 3 || rate < .61*moving:
		h.pace = min(.80*h.pace, 1.04*earned)
		h.cool = 5
		h.probe = 0
	case loss > high || d > .067:
		h.pace = min(h.pace*.961, earned*1.06)
		h.cool = 3
		h.probe = 0
	case !clean || c.RTT-c.MinRTT > delay:
		h.pace = min(h.pace, earned*1.04)
	case h.seen <= 9 && d < .039 && loss < .19:
		h.pace = min(h.pace*1.25, max(h.pace, rate/max(.78, 1-loss)*1.21), max(h.pace, actual*1.21))
	case h.cool == 0 && d < .043 && rate > .9*moving:
		if h.probe == 0 {
			h.before = moving
		}
		h.probe++
		if h.probe >= 4 {
			if moving < h.before*1.022 {
				h.cool = 4
			}
			h.probe = 0
		}
		h.pace = min(h.pace*1.08, max(earned*1.10, actual*1.034))
	case d < .040:
		h.pace = min(h.pace*1.04, max(earned*1.04, .998*h.pace))
	default:
		h.pace = min(h.pace, earned*1.052)
	}
	h.pace = min(ceiling, h.pace, max(rate, moving)*1.59)
	if h.pace*base.Seconds() < 204 {
		c.clock.pace = 0
		return false
	}
	c.clock.pace = h.pace
	c.Window = min(float64(c.opt.flight()), min(old*1.5, max(old*.73, h.pace*base.Seconds()*1.16)))
	if c.Window > old+1 {
		c.Probes++
	} else if c.Window < old-1 {
		c.Cuts++
	}
	return true
}

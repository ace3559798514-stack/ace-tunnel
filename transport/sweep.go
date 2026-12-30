package transport

import "time"

// A finite diagnostic on the already authenticated, congestion controlled
// stream. Step a *ceiling*, never a floor, from low to higher offered rates.
// All rates are near-term targets, not claims about received application data.
type sweep struct {
	pace float64
	gap  time.Duration
	slow int
}

func (c *controller) step(elapsed, base, delay time.Duration, queued bool) bool {
	h := &c.sweep
	p := c.path
	now := p.start + elapsed
	m := c.meter
	if queued || elapsed > 2*base || p.samples == 0 || c.conserve || c.RTT-c.MinRTT > 2*delay || c.Window < 512 || m.width < 256 || m.missing*100 >= m.width*37 {
		*h = sweep{}
		c.clock.pace = 0
		return false
	}
	rate := float64(p.delivered) / elapsed.Seconds()
	observed := float64(m.width) / elapsed.Seconds()
	loss := float64(m.missing) / float64(m.width)
	if h.pace == 0 {
		h.pace = min(rate/max(.75, 1-loss), observed)
	}
	if loss > .26 {
		h.slow++
	} else {
		h.slow = 0
	}
	if h.slow >= 2 || rate < h.pace*.41 || loss > .315 {
		h.pace *= .76
		h.gap = now + 2*base
		h.slow = 0
	} else if loss > .26 {
		h.pace *= .95
	} else if now >= h.gap && loss < .23 && rate > h.pace*.61 {
		h.pace = min(h.pace*1.1, max(h.pace, observed*1.18))
	}
	// This finite laboratory comparison is separately selectable; it never
	// changes the default dialer or the server's production traffic policy.
	ceiling := float64(760)
	switch {
	case now < 4*time.Second:
		ceiling = 240
	case now < 8*time.Second:
		ceiling = 380
	case now < 12*time.Second:
		ceiling = 480
	case now < 16*time.Second:
		ceiling = 560
	case now < 20*time.Second:
		ceiling = 655
	}
	h.pace = min(h.pace, ceiling*1e6/(Payload*8), float64(c.opt.flight())*.84/base.Seconds())
	if h.pace*base.Seconds() < 410 {
		h.pace = 0
		c.clock.pace = 0
		return false
	}
	c.clock.pace = h.pace
	old := c.Window
	c.Window = min(float64(c.opt.flight()), min(old*1.28, max(old*.69, c.clock.pace*base.Seconds()*1.16)))
	if c.Window < old-1 {
		c.Cuts++
	} else if c.Window > old+1 {
		c.Probes++
	}
	return true
}

package transport

import "time"

// Finite, paired up/down variations for the authenticated lab stream.
// No padding, forced floor, synthetic duplicate, or unauthenticated write.
// An elevated offer is stopped on host stress, standing congestion,
// severe loss or no ACKs. The same test still verifies every file byte.
func envelopeMbps(sec time.Duration) float64 {
	levels := [...]float64{340, 450, 535, 620, 700, 465, 610, 770, 435}
	n := int(sec / (2500 * time.Millisecond))
	if n < 0 || n >= len(levels) {
		return 495
	}
	return levels[n]
}
func (c *controller) responseRound(elapsed, base, delay time.Duration, queued bool) bool {
	h, m, p := &c.sweep, &c.meter, &c.path
	now := p.start + elapsed
	bad := func() bool { *h = sweep{gap: now + 2*base}; c.clock.pace = 0; return false }
	if queued || c.hostBusy || c.conserve || elapsed > 2*base || p.samples == 0 || c.RTT-c.MinRTT > 2*delay || c.Window < 512 || m.width < 256 || m.missing*100 >= m.width*52 {
		return bad()
	}
	delivered := float64(p.delivered) / elapsed.Seconds()
	observed := float64(m.width) / elapsed.Seconds()
	loss := float64(m.missing) / float64(m.width)
	if h.pace == 0 {
		h.pace = min(delivered/max(.74, 1-loss), observed)
	}
	if loss > .35 {
		h.slow++
	} else {
		h.slow = 0
	}
	switch {
	case h.slow >= 3 || delivered < h.pace*.36:
		return bad()
	case loss > .425 || h.slow >= 2:
		h.pace *= .79
		h.gap = now + 3*base
	case loss > .36:
		h.pace *= .97
	case now >= h.gap && loss < .31 && delivered > h.pace*.50:
		h.pace = min(h.pace*1.14, max(h.pace, observed*1.24))
	}
	h.pace = min(h.pace, envelopeMbps(now)*1e6/(Payload*8), .82*float64(c.opt.flight())/base.Seconds())
	if h.pace*base.Seconds() < 420 {
		return bad()
	}
	c.clock.pace = h.pace
	old := c.Window
	c.Window = min(float64(c.opt.flight()), min(old*1.28, max(old*.71, h.pace*base.Seconds()*1.20)))
	if c.Window > old+1 {
		c.Probes++
	} else if c.Window < old-1 {
		c.Cuts++
	}
	return true
}

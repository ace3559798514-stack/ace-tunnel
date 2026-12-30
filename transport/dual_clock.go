package transport

import "time"

// DualClock uses one connection and the existing authenticated ACK extension.
// No clock synchronization: only differences within each endpoint are used.
func DualClock() Options {
	o := TimedRecovery()
	o.Arrival = true
	o.DualClock = true
	return o
}

type edgeStamp struct {
	arrivalPoint
	sent  time.Duration
	acked uint64
}
type dualClock struct {
	start, end edgeStamp
	// Local credit here counts only newly acknowledged, outstanding records.
	local                     uint64
	at                        time.Duration
	pace, useful, offer, loss float64
	hold, turns, early        int
}

func (h *dualClock) observe(peer arrivalPoint, sent time.Duration, n int) {
	if n <= 0 {
		return
	}
	h.local += uint64(n)
	if sent <= 0 || sent > peer.at || peer.seq <= h.end.seq || peer.high <= h.end.high {
		return
	}
	a := edgeStamp{peer, sent, h.local}
	b := h.end
	if b.seq == 0 || a.us < b.us || a.unique < b.unique || a.sent < b.sent ||
		a.at < b.at || a.at-b.at > time.Second || a.us-b.us > 1000000 {
		*h = dualClock{start: a, end: a, local: a.acked}
		return
	}
	h.end = a
}

type serviceWindow struct {
	sent, received, acked time.Duration
	packets, delivered    uint64
}

func (h *dualClock) window(now, base time.Duration) (serviceWindow, bool) {
	a, b := h.start, h.end
	if a.seq == 0 || b.seq <= a.seq || now < b.at || now-b.at > base || base <= 0 {
		return serviceWindow{}, false
	}
	if b.us < a.us || b.us-a.us > 1000000 || b.high <= a.high || b.unique < a.unique || b.acked < a.acked {
		*h = dualClock{}
		return serviceWindow{}, false
	}
	d := serviceWindow{b.sent - a.sent, time.Duration(b.us-a.us) * time.Microsecond, b.at - a.at, b.high - a.high, min(b.unique-a.unique, b.acked-a.acked)}
	// Wait for a complete offer and its response. A queue can make a single
	// ACK burst arbitrarily fast. Require consistent elapsed time on both
	// ends and a credible number of unique confirmations.
	slow := max(d.sent, d.received, d.acked)
	quick := min(d.sent, d.received, d.acked)
	if slow > min(time.Second, 5*base) || d.packets > 65536 {
		*h = dualClock{}
		return serviceWindow{}, false
	}
	if quick < base*3/2 || slow*4 > quick*5 {
		return serviceWindow{}, false
	}
	h.start = b
	if d.packets < 640 || d.delivered < 384 || d.delivered > d.packets || b.unique-a.unique > d.packets*105/100 {
		*h = dualClock{}
		return serviceWindow{}, false
	}
	return d, true
}

// Change the offer according to marginal confirmed delivery. The highest
// unconfirmed PN never authorizes a rate. An increase must be supported by
// fresh service across the sender, receiver and local ACK intervals.
func (h *dualClock) target(d serviceWindow, prior float64, rising bool) float64 {
	tx := float64(d.packets) / d.sent.Seconds()
	service := float64(d.delivered) / max(d.received, d.sent, d.acked*19/20).Seconds()
	loss := 1 - float64(d.delivered)/float64(d.packets)
	if loss < 0 || loss > .36 || service < .57*tx || prior <= 0 {
		return 0
	}
	if h.pace == 0 {
		h.pace = min(prior*1.10, tx*1.166)
		if rising || loss > .269 {
			h.pace = min(h.pace, prior)
		}
	}
	goal := h.pace
	bought := h.offer > 0 && tx >= h.offer*1.032 && service > h.useful*1.024 && loss <= h.loss+.034
	plateau := h.offer > 0 && tx >= h.offer*1.03 && service <= h.useful*1.007 && loss >= h.loss+.019
	fall := h.useful > 0 && service < h.useful*.88 && loss > h.loss+.038
	if h.hold > 0 {
		h.hold--
	}
	switch {
	case loss > .32 || fall:
		goal = min(goal*.896, tx*.947)
		h.hold = 1
	case plateau && loss > .218 || loss > .283 && !bought && (h.loss >= .262 || service < h.useful):
		goal = min(goal*.968, tx*.99)
		h.hold = 1
	case rising:
		// A short return-path spike with a drained forward queue need
		// not keep cutting the rate. Do not use it to increase the offer.
		goal = min(goal, tx*1.096, prior)
	case h.hold == 0:
		gain := 1.105
		switch {
		case loss < .105:
			gain = 1.19
		case bought && loss < .236:
			gain = 1.157
		case loss < .194:
			gain = 1.127
		case bought && loss < .264:
			gain = 1.124
		case loss > .269:
			gain = 1.037
		case loss > .244:
			gain = 1.088
		}
		if bought && loss < .264 && d.packets < 5820 {
			gain = max(gain, 1.22)
		}
		goal = min(goal*gain, tx*max(gain, 1.173))
	}
	// Even at high background loss an unproductive offer is bounded by
	// the measured rate of newly delivered packets, not the wire byte rate.
	h.useful, h.loss, h.offer = service, loss, tx
	if rising || loss > .28 && !bought {
		goal = min(prior, goal)
	}
	return min(goal, service*1.626)
}

func (c *controller) dualRound(elapsed, base, delay time.Duration, queue bool) bool {
	h, p, m := &c.dual, &c.path, &c.meter
	now := p.start + elapsed
	if c.hostBusy || c.conserve || queue || elapsed > 2*base || p.samples < 2 ||
		c.MinRTT < 20*time.Millisecond || c.Window < 1250 || m.width < 192 ||
		m.missing*100 > m.width*42 || p.delivered < 128 || c.RTT-c.MinRTT > 3*delay ||
		now < h.end.at || now-h.end.at > base {
		*h = dualClock{}
		return false
	}
	// Reject noise in the reverse path based on the fraction of timely
	// ACKs rather than the last few samples alone. A rising minimum and
	// loss of timely samples still prohibit all growth.
	rising := p.floor-c.MinRTT > delay/2 || h.early*16 < p.samples
	d, ok := h.window(now, base)
	// Let normal acquisition grow a new connection. Only take ownership
	// once a full pair of intervals shows a sufficiently deep active flight.
	if h.pace == 0 && (!ok || c.Window < 3360 || m.width < 2410 ||
		float64(d.delivered)/d.acked.Seconds()*c.MinRTT.Seconds() < 1900) {
		return false
	}
	// Underfilled on a drained path: release the offer to the faster
	// local recovery path. Do not pin a once-congested rate indefinitely.
	if h.pace > 0 && (h.pace*c.MinRTT.Seconds() < 2460 || h.turns > 3 && h.pace*c.MinRTT.Seconds() < 2820) && !rising &&
		m.missing*100 < m.width*27 {
		*h = dualClock{}
		return false
	}
	if ok {
		prior := float64(time.Second) / float64(c.spacing())
		target := h.target(d, prior, rising)
		if target <= 0 {
			*h = dualClock{}
			return false
		}
		h.at = now
		h.turns++
		h.pace = min(target, prior*1.32, float64(c.opt.flight())*.81/base.Seconds())
	}
	if h.pace <= 0 || now-h.at > 4*base {
		if h.pace > 0 {
			*h = dualClock{}
		}
		return false
	}
	old := c.Window
	if m.missing*100 >= m.width*35 || p.floor-c.MinRTT > delay*3/4 {
		h.pace *= .90
		h.hold = 1
	}
	if h.pace*base.Seconds() < 340 {
		*h = dualClock{}
		return false
	}
	c.Window = min(float64(c.opt.flight()), old*1.32, h.pace*base.Seconds()*1.245)
	if c.Window < old-1 {
		c.Cuts++
	} else if c.Window > old+1 {
		c.Probes++
	}
	c.clock = deliveryClock{pace: h.pace, dual: true}
	c.delivery = deliveryModel{}
	return true
}

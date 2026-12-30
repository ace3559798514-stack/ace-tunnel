package transport

import (
	"math"
	"time"
)

// All rates below are *delivered* records per second. Under a rate-limited
// path, the queue can stay flat while losses rise. Estimate service rate over
// a few complete feedback rounds, not from a single compressed ACK burst.
// Allow limited inflight headroom without also multiplying the pacing rate.
type rateSample struct {
	elapsed time.Duration
	packets int
}

type deliveryClock struct {
	dual                      bool
	trial                     pathTrial
	even                      evenClock
	anchor                    serviceAnchor
	trend                     serviceProbe
	samples                   [4]rateSample
	slot                      int
	rate, pace, noise         float64
	seen, idle, round, stress int
	hold                      time.Duration
}

// Average over completed rounds in wall time. This keeps an underfilled
// interval and its corresponding compressed ACK burst in the same sample.
// Ignore partial flights while learning a service rate, not during drain.
func (h *deliveryClock) service(elapsed time.Duration, n int) float64 {
	h.samples[h.slot] = rateSample{elapsed, n}
	h.slot = (h.slot + 1) % len(h.samples)
	var span time.Duration
	var delivered int
	for _, s := range h.samples {
		span += s.elapsed
		delivered += s.packets
	}
	if span <= 0 {
		return 0
	}
	return float64(delivered) / span.Seconds()
}

func (c *controller) useClock(elapsed, base, delay time.Duration, ratio float64, queue bool) bool {
	h := &c.clock
	p := &c.path
	now := p.start + elapsed
	if c.opt.TrackLoss {
		active := h.trial.requested > 0
		if c.tryPath(elapsed, base, delay, queue) {
			return true
		}
		if active {
			*h = deliveryClock{}
		}
	}
	// A short ACK burst on a recovering stream does not measure capacity.
	// In particular, a sample of < 128 packets can pin the delivery clock
	// to the rate of a single delayed ACK over many rounds.
	if c.Window < 512 || p.delivered < 128 || (c.opt.Cohorts && c.meter.width < 512) {
		*h = deliveryClock{trial: h.trial}
		return false
	}
	if queue || elapsed > 3*base || c.RTT-c.MinRTT > 2*delay || p.samples == 0 {
		h.anchor = serviceAnchor{}
		h.even = evenClock{}
		h.pace = 0
		if elapsed > 3*base || queue {
			*h = deliveryClock{hold: now + base}
		}
		return false
	}
	if now < h.hold {
		return false
	}
	if c.meter.width >= 512 {
		ratio = float64(c.meter.missing) / float64(c.meter.width)
	}
	if h.noise == 0 {
		h.noise = min(.16, ratio)
	}
	if ratio < .19 {
		h.noise = .82*h.noise + .18*ratio
	}
	h.noise = min(.17, h.noise)
	cur := h.service(elapsed, p.delivered)
	if h.seen < 2 && (float64(p.delivered) < .40*c.Window || float64(c.meter.width) < .45*c.Window && c.opt.Cohorts) {
		h.pace = 0
		return false
	}
	loaded := ratio > max(.215, h.noise+.075)
	if loaded {
		h.idle = 0
		if h.seen == 0 {
			h.rate = cur
		} else {
			if h.seen == 1 {
				h.rate = cur
			} else {
				h.rate = .62*h.rate + .38*min(cur, 1.32*h.rate)
			}
		}
		h.seen++
	} else if h.seen > 0 {
		h.idle++
		if cur > h.rate*1.03 && ratio < .20 {
			h.rate += .20 * (min(cur, h.rate*1.25) - h.rate)
		}
	}
	if ratio > .38 {
		h.stress++
	} else {
		h.stress = 0
	}
	if h.stress >= 2 || ratio > .56 || h.idle >= 20 {
		*h = deliveryClock{hold: now + base}
		return false
	}
	if h.seen < 2 || h.rate <= 0 {
		return false
	}
	h.round++
	factor := 1.04
	switch {
	case ratio > .35:
		factor = .905
	case ratio > .265:
		factor = .985
	case c.hostBusy:
		factor = 1
	case h.idle >= 3 && h.round%7 <= 1:
		factor = 1.15
	case h.idle > 5 && ratio < .18:
		factor = 1.115
	}
	pace := h.rate * factor / (1 - h.noise)
	if c.opt.ProbeService && !c.hostBusy {
		pace = h.trend.target(h, cur, pace, ratio)
	}
	if c.opt.Sustain {
		if c.hostBusy || c.conserve || c.Window < 1024 || c.meter.width < 512 || elapsed > base*2 || c.RTT-c.MinRTT > delay || p.floor-c.MinRTT > delay || p.samples == 0 {
			h.anchor = serviceAnchor{}
		} else {
			pace = h.anchor.target(now, base, cur, ratio, h.noise, pace)
		}
	}
	if c.opt.EvenFeedback && !c.hostBusy && elapsed <= 2*base && c.RTT-c.MinRTT <= delay && p.floor-c.MinRTT <= delay && !c.conserve && c.meter.width >= 512 {
		pace = h.even.limit(pace, h.pace, cur, ratio, h.noise)
	} else {
		h.even = evenClock{}
	}
	if h.pace > 0 {
		pace = min(pace, h.pace*1.12)
	}
	hard := float64(c.opt.flight())
	maxRate := min(hard*.85, 6656) / c.MinRTT.Seconds()
	h.pace = min(pace, maxRate)
	wnd := max(10, h.pace*c.RTT.Seconds()*1.18)
	// Firm, sustained pressure falls through to tuneDelivery above.
	// A single underfilled round must not erase most of a usable flight.
	next := min(hard, min(max(wnd, c.Window*.75), c.Window*1.32))
	if next < c.Window-1 {
		c.Cuts++
	} else if next > c.Window+1 {
		c.Probes++
	}
	c.Window = math.Max(2, next)
	return true
}

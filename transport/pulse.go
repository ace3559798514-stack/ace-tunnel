package transport

import "time"

// Suppress a second multiplicative reduction on already-in-flight packets
// from an isolated loss episode. Persistent loss and queuing still drain.
func (c *controller) pulseRound(elapsed time.Duration, loss, ref, delivered float64, delay time.Duration, queue, high, blackout bool) {
	p := &c.path
	h := &c.delivery
	w := c.Window
	cut := func(f float64) { c.Window = max(2, w*f); c.Cuts++; h.quiet = 0 }
	if high || blackout || loss >= .64 {
		cut(.60)
		clear(h.rates[:])
		h.drain = 2
		h.poor = 0
		return
	}
	if queue || (p.delivered+p.drops > 256 && loss > .32) {
		h.quiet = 0
		h.poor++
		if queue || h.poor >= 3 {
			cut(.77)
			h.drain = 1
			h.settle = 0
			if h.poor >= 3 {
				clear(h.rates[:])
			}
			return
		}
		if h.settle > 0 {
			h.settle--
			return
		}
		if loss > .48 {
			cut(.85)
		} else {
			cut(.91)
		}
		h.settle = 1
		return
	}
	h.poor = 0
	if p.samples == 0 || p.delivered < 12 || float64(p.delivered+p.drops) < .35*w {
		return
	}
	if h.drain > 0 {
		h.drain--
		return
	}
	h.quiet++
	h.settle = 0
	if c.RTT-c.MinRTT >= 2*delay || loss > .25 || c.Loss > .31 {
		return
	}
	if c.Loss > .26 && loss > .20 {
		cut(.95)
		return
	}
	maxW := min(6656., float64(c.opt.flight()))
	target := min(maxW, max(1.38*ref, 1.20*delivered))
	gain := 1.065
	if w < 2100 && loss < .20 && h.quiet >= 2 {
		target = max(target, min(3200., w*1.68))
		gain = 1.68
	} else if w < 4600 && loss < .22 {
		gain = 1.24
		if h.quiet >= 2 {
			target = max(target, min(4700., w*gain))
		}
	} else if loss < .20 && h.quiet >= 2 && c.Loss < .23 {
		gain = 1.1
		target = max(target, min(maxW, w*gain))
	}
	if w < target {
		c.Window = min(target, w*gain)
		c.Probes++
	}
}

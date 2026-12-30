package transport

import "time"

// Authenticated delivery, not an expired timer, clocks recovery. Remember
// only that the stream recently carried a real flight, never its old rate.
// The original controller can still cut all the way to two records on a
// blackout. A tiny flight is not large enough for one congested ACK to be a
// reliable baseline. Collect evidence across rounds before probing again.
type sparseProbe struct {
	until                          time.Duration
	good, delivered, dropped, seen int
	recent                         [5][2]int
}

func (c *controller) probeSparse(now, elapsed, base, delay time.Duration, old float64) {
	h, p := &c.sparseProbe, &c.path
	if !c.opt.ProbeSparse || !c.opt.RetryClock || c.conserve || c.hostBusy || c.MinRTT < 20*time.Millisecond {
		*h = sparseProbe{}
		return
	}
	if old >= 512 && p.delivered >= 256 && p.samples >= 4 && p.floor > 0 && p.floor-c.MinRTT < delay && p.delivered >= 2*p.drops && elapsed <= base*2 {
		h.until = now + 12*time.Second
	}
	// After the former rate is forgotten we may only spend fresh
	// acknowledgements on a tiny, bounded bootstrap, never restore it.
	bootstrap := now >= h.until
	if (bootstrap && old >= 12) || old >= 256 || p.samples < 1 || p.floor <= 0 ||
		p.floor-c.MinRTT > min(27*time.Millisecond, 4*delay) || c.RTT-c.MinRTT > min(42*time.Millisecond, 6*delay) ||
		elapsed > base*2 || p.delivered < 1 {
		*h = sparseProbe{until: h.until}
		return
	}
	h.remember(p.delivered, p.drops)
	if (bootstrap && (h.seen < 4 || h.delivered < 6 || h.delivered < 2*h.dropped || p.floor-c.MinRTT > 2*delay)) || h.delivered < 3 || h.delivered < h.dropped || p.drops > 3*p.delivered || float64(p.delivered) < .2*old ||
		(c.meter.width >= 64 && c.meter.missing*5 > c.meter.width*2) {
		h.good = 0
		return
	}
	h.good++
	if h.seen < 2 {
		return
	}
	// Below 32 records, even a single lost feedback packet can stall the
	// entire clock. Buy at most one extra slot per acknowledged record and
	// cap the experiment near 4 Mbit/s at 80 ms. No old-rate jump.
	if old < 32 && p.drops <= p.delivered*2 {
		goal := min(32., old+min(old*.40, .48*float64(p.delivered)))
		if bootstrap {
			goal = min(goal, 12.)
		}
		if p.drops > p.delivered || h.delivered < 2*h.dropped || p.floor-c.MinRTT > 3*delay {
			goal = min(12., old)
		}
		if c.Window < goal {
			c.Window = goal
			c.Probes++
		}
		return
	}
	if h.good < 2 || p.floor-c.MinRTT > delay || c.RTT-c.MinRTT > 3*delay ||
		p.delivered < 2*p.drops || float64(p.delivered) < old*.42 {
		return
	}
	target := min(256., old+min(.4*float64(p.delivered), .42*old))
	if target > c.Window {
		c.Window = target
		c.Probes++
	}
}

// Every sample expires in exactly five rounds. Opposite integer rounding
// of the two counters used to preserve one-to-three old losses indefinitely.
func (h *sparseProbe) remember(delivered, dropped int) {
	x := &h.recent[h.seen%len(h.recent)]
	h.delivered += delivered - x[0]
	h.dropped += dropped - x[1]
	*x = [2]int{delivered, dropped}
	h.seen++
}

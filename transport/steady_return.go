package transport

import "time"

// A short burst of delayed ACKs can lower the requested rate several times.
// After a cut, waiting for a faster offer to retire the ceiling can keep a
// now under-filled path slow. Remember a service level, not a send rate.
// We need two consecutive non-overlapping, well-formed measurements to
// establish it and new measurements at the lower rate before using it.
type verifiedService struct {
	start, end, until  time.Duration
	prev, proven       float64
	span               time.Duration
	data               int
	width, holes       uint64
	recoveries, rounds int
}

func (c *controller) resumeMeasured(now, elapsed, base, delay time.Duration, old float64, queued bool) {
	h, m, p := &c.verifiedService, &c.meter, &c.path
	if !c.opt.FreshReturn || !c.opt.TrackLoss || !c.opt.RetryClock || !c.opt.ProbeSparse ||
		c.hostBusy || c.conserve || !p.noisy || queued || c.MinRTT < 25*time.Millisecond ||
		base < c.MinRTT || c.RTT < c.MinRTT || c.RTT-c.MinRTT > 2*delay ||
		elapsed < base || elapsed > base+base/2 || old < 1152 || c.Window < 1024 ||
		m.width < 512 || m.missing*100 > m.width*29 || p.samples < 5 || p.delivered < 384 ||
		p.floor < c.MinRTT || p.floor-c.MinRTT > delay ||
		now < c.clock.hold || now < c.lastCut+2*base {
		*h = verifiedService{}
		return
	}
	if h.end > 0 && (now-h.end != elapsed || now < h.end) || (h.until > 0 && now >= h.until) {
		*h = verifiedService{}
	}
	h.end = now
	if p.nearSamples < 3 || p.floor-c.MinRTT > delay*3/4 || p.drops*3 > p.delivered {
		h.clearSample()
		h.prev = 0
		return
	}
	h.span += elapsed
	h.rounds++
	h.data += p.delivered
	h.width += m.width
	h.holes += m.missing
	if h.rounds < 2 {
		return
	}
	width, hole, elapsedTotal := h.width, h.holes, h.span
	// Bound delayed or clustered ACKs by both completed packet cohorts
	// and the count of newly retired frames. Never count retries twice.
	useful := min(float64(width-hole), float64(h.data)) / elapsedTotal.Seconds()
	offer := float64(width) / elapsedTotal.Seconds()
	last := h.prev
	h.prev = useful
	h.clearSample()
	if last == 0 || useful < last*.8 || useful > last*1.25 {
		return
	}
	proven := min(useful, last)
	if proven >= h.proven && hole*100 <= width*22 {
		h.proven = proven
		h.until = now + min(24*base, 2100*time.Millisecond)
		h.recoveries = 0
		return
	}
	// A recent high is never itself a reason to increase the offer.
	// Require that a lower, productive probe delivered most of its
	// packets at the normal delay floor. Repeated high loss vetoes it.
	a := &c.clock.trial
	if h.proven == 0 || now >= h.until || h.recoveries >= 3 ||
		c.clock.pace <= 0 || a.requested != c.clock.pace || a.extended ||
		c.RTT-c.MinRTT > delay || p.floor-c.MinRTT > delay/2 ||
		p.nearSamples*4 < p.samples || c.Loss >= .22 || hole*1000 > width*165 ||
		m.missing*100 > m.width*18 || c.clock.pace >= 1.08*h.proven ||
		useful < .79*offer || useful < .59*h.proven || offer > 1.12*h.proven ||
		offer < c.clock.pace*.84 || offer > c.clock.pace*1.11 {
		return
	}
	// At most three small steps per proof. Debit, flight limits, lifetime
	// and retry budget remain unchanged. A hold is not shortened.
	if a.hold > 0 || now < h.start+2*base {
		return
	}
	target := min(c.clock.pace*1.127, offer*1.14, useful*1.37, h.proven*1.125,
		.82*float64(c.opt.flight())/base.Seconds(), 1.08*old/base.Seconds())
	if target < c.clock.pace*1.035 {
		return
	}
	c.clock.pace = target
	a.requested = target
	a.span, a.widths, a.miss, a.delivered, a.rounds = 0, 0, 0, 0, 0
	a.skip = 1
	c.Window = max(c.Window, min(float64(c.opt.flight()), target*base.Seconds()*1.18, old*1.18))
	c.Probes++
	h.recoveries++
	h.start = now
}
func (h *verifiedService) clearSample() {
	h.span, h.rounds, h.data, h.width, h.holes = 0, 0, 0, 0, 0
}

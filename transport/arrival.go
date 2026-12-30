package transport

import "time"

// Negotiated lab extension. The bitmap alone acknowledges bytes. This
// counter/time pair is advisory; absolute peer and local clocks never mix.
// Reject non-monotonic or implausible rate samples. All flow credit and
// loss handling still depend on actual new, authenticated ACKs.
const ackBitsBytes = 8 * maskWords
const arrivalBytes = 16

func (o Options) arrivalEnabled() bool { return o.sparse() && o.Arrival }

type arrivalPoint struct {
	seq, us, unique, high uint64
	at                    time.Duration
}
type arrivalControl struct {
	point                      arrivalPoint
	samples                    [4]rateSample
	head, good, bad            int
	ready                      time.Duration
	pace, rate, ratio, offered float64
}

func (h *arrivalControl) observe(a arrivalPoint, base time.Duration) {
	b := h.point
	if a.seq <= b.seq {
		return
	}
	if b.seq == 0 {
		h.point = a
		return
	}
	if a.us < b.us || a.unique < b.unique || a.high < b.high || a.at < b.at {
		*h = arrivalControl{point: a}
		return
	}
	micros := a.us - b.us
	span := a.at - b.at
	// Use only completed windows. Never let a compressed burst of feedback
	// or an arbitrary timestamp imply a large amount of capacity.
	if micros > 1000000 || span > time.Second {
		*h = arrivalControl{point: a}
		return
	}
	dt := time.Duration(micros) * time.Microsecond
	if dt < min(250*time.Millisecond, max(80*time.Millisecond, 2*base)) {
		return
	}
	h.point = a
	packets, high := a.unique-b.unique, a.high-b.high
	if dt > 3*span/2 || span > 3*dt/2 || high < 384 || high > 65536 || packets < 192 || packets > high {
		*h = arrivalControl{point: a}
		return
	}
	h.samples[h.head] = rateSample{dt, int(packets)}
	h.head = (h.head + 1) % len(h.samples)
	var n int
	var total time.Duration
	for _, s := range h.samples {
		total += s.elapsed
		n += s.packets
	}
	smooth := float64(n) / total.Seconds()
	loss := 1 - float64(packets)/float64(high)
	offered := float64(high) / dt.Seconds()
	rate := float64(packets) / dt.Seconds()
	if h.pace == 0 {
		h.pace = offered
	}
	if loss >= .25 || rate < .87*smooth {
		h.bad++
		h.good = 0
	} else {
		h.bad = 0
		h.good++
	}
	growth := rate > h.rate*1.022
	switch {
	case loss > .38 || rate < .67*smooth:
		h.pace *= .77
	case loss > .30 || h.bad >= 2:
		h.pace *= .89
	case loss > .245 && !growth:
		h.pace *= .97
	case loss < .16 && rate > .92*smooth:
		h.pace *= 1.20
	case loss < .212 && (growth || h.good%4 == 0):
		h.pace *= 1.11
	case loss < .24 && rate > 1.05*smooth:
		h.pace *= 1.06
	}
	h.pace = min(h.pace, offered*1.27, max(rate, smooth)*1.44)
	// Promptly re-evaluate a recently underfilled clean sender.
	if loss < .205 && h.bad == 0 {
		h.pace = max(h.pace, min(1.20*smooth, offered*1.065))
	}
	h.ready = a.at
	h.rate = rate
	h.ratio = loss
	h.offered = offered
}
func (c *controller) paceArrival(elapsed, base, delay time.Duration, queued bool) bool {
	h, p := &c.arrival, &c.path
	now := p.start + elapsed
	if queued || c.hostBusy || c.conserve || elapsed > 2*base || p.samples == 0 || c.RTT-c.MinRTT > 2*delay || c.Window < 1024 || c.meter.width < 256 || c.meter.missing*100 > c.meter.width*45 {
		c.clock.pace = 0
		*h = arrivalControl{}
		return false
	}
	if h.ready <= 0 || now-h.ready > 4*base || h.pace*base.Seconds() < 800 {
		c.clock.pace = 0
		return false
	}
	local := float64(p.delivered) / elapsed.Seconds()
	// Bound the peer suggestion by local evidence, irrespective of clocks.
	limit := min(local*1.72, float64(c.opt.flight())*.84/base.Seconds())
	pace := min(limit, h.pace)
	if pace*base.Seconds() < 700 {
		c.clock.pace = 0
		return false
	}
	old := c.Window
	c.clock.pace = pace
	c.Window = min(float64(c.opt.flight()), min(old*1.33, max(old*.72, pace*base.Seconds()*1.18)))
	if c.Window > old+1 {
		c.Probes++
	} else if c.Window < old-1 {
		c.Cuts++
	}
	return true
}

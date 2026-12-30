package transport

import "time"

// SparseRescues reports ACK-earned one-slot recovery grants. Does not
// include any normal slow start or retransmission.
func (s *Sender) SparseRescues() uint64 { return s.control.rescues }

// A tiny window can leave smoothed RTT hundreds of milliseconds behind
// the path after a queue drains. A single low minimum is not evidence.
// Require two consecutive rounds ending in fresh, unambiguous, fast ACKs
// before using one slot, with a hard ceiling at the initial ten records.
// No timer can issue credit and no pre-stall rate is stored.
type smallAckEvidence struct {
	current            time.Duration
	last               time.Duration
	delivered, dropped int
}

func (c *controller) useSmallAck(now, elapsed, base, delay time.Duration, old float64) {
	e, p := &c.smallAck, &c.path
	sample := e.current
	e.current = 0
	if !c.opt.ProbeSparse || !c.opt.RetryClock || c.hostBusy || c.conserve ||
		old < 2 || old >= 10 || c.clock.pace != 0 || c.MinRTT < 20*time.Millisecond ||
		c.MinRTT > 400*time.Millisecond || c.RTT > 3*c.MinRTT ||
		sample < c.MinRTT || sample > c.MinRTT+delay || p.samples < 1 ||
		p.floor < c.MinRTT || p.floor > c.MinRTT+delay ||
		elapsed < base || elapsed > min(3*base, 450*time.Millisecond) ||
		p.delivered < 1 || p.drops > p.delivered ||
		c.meter.width >= 64 && c.meter.missing*5 > c.meter.width*2 {
		*e = smallAckEvidence{}
		return
	}
	previous, good, bad := e.last, e.delivered, e.dropped
	e.last, e.delivered, e.dropped = now, p.delivered, p.drops
	if previous <= 0 || now <= previous || now-previous != elapsed ||
		good+p.delivered < 4 || good+p.delivered < 2*(bad+p.drops) ||
		p.delivered < 2 || p.drops*2 > p.delivered {
		return
	}
	// The ordinary controller is free to grow on its own evidence. Do
	// not stack an extra increase on top, or bypass flow control.
	goal := min(10., float64(int(old)+1))
	if c.Window < goal {
		c.Window = goal
		c.Probes++
		c.rescues++
	}
}

// A stable minimum alone does not distinguish delayed ACKs from a
// persistent queue. The wider band below buys only a short freeze, never
// growth. Missing confirmations and reported delivery are independent gates.
func (c *controller) neutralSupported(elapsed, delay time.Duration) bool {
	p, m, a := &c.path, &c.meter, &c.clock.trial
	width := float64(m.width)
	expected := a.requested * elapsed.Seconds()
	if p.samples < 4 || p.floor < c.MinRTT || m.width < 256 ||
		m.missing*100 > 25*m.width || float64(m.missing) > (a.baseLoss+.058)*width ||
		float64(p.delivered) < .66*width || width < .65*expected {
		return false
	}
	if p.floor-c.MinRTT <= delay/3 {
		return true
	}
	return c.opt.ProbeSparse && p.floor-c.MinRTT < delay*3/4 &&
		p.samples >= 8 && p.nearSamples >= max(3, (p.samples+9)/10) &&
		width >= .75*expected && float64(p.delivered) >= max(.72*width, .67*expected)
}

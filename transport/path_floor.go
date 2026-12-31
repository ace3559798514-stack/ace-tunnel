package transport

import "time"

// A lifelong propagation minimum can turn a small persistent increase in
// RTT into a permanent congestion signal. At the minimum flight size we can
// observe the new lower envelope without sending probes. Nothing here
// issues credit or changes a retransmitted packet's timing sample.
type floorTrack struct {
	first, last, low, high, firstLow, secondLow, blockedUntil time.Duration
	count                                                     uint8
	lateAt, retryFloor, retryUntil                            time.Duration
}

func (c *controller) resetFloorEvidence() {
	c.floorTrack = floorTrack{blockedUntil: c.floorTrack.blockedUntil}
}

func (c *controller) smallLane() bool {
	return c.opt.IndependentPath && c.opt.Fusion && c.opt.RetryClock &&
		!c.hostBusy && !c.conserve && c.Window <= 10 && c.MinRTT >= 10*time.Millisecond &&
		c.MinRTT <= 400*time.Millisecond && c.clock.pace == 0
}

// An original ACK that arrives just after a timeout cannot measure the
// latency of the retry. Two distinct late originals can, however, justify
// waiting a little longer on subsequent first sends to obtain a clean ACK.
func (c *controller) lateOriginal(now, age time.Duration) {
	f := &c.floorTrack
	if !c.smallLane() || age <= c.MinRTT || age > min(4*c.MinRTT, 500*time.Millisecond) {
		return
	}
	if f.lateAt > 0 && now > f.lateAt && now-f.lateAt <= 3*time.Second {
		f.retryFloor = min(600*time.Millisecond, age+max(20*time.Millisecond, age/4))
		f.retryUntil = now + 3*time.Second
	}
	f.lateAt = now
}

func (c *controller) observeFloor(now, sample time.Duration) {
	f := &c.floorTrack
	base := c.MinRTT
	if !c.smallLane() || now < f.blockedUntil || c.Loss > .15 ||
		sample <= base+max(2*time.Millisecond, base/14) || sample > min(4*base, 550*time.Millisecond) {
		f.count = 0
		return
	}
	if f.count > 0 && now <= f.last {
		f.count = 0
		return
	}
	if f.count > 0 && now-f.last < base/2 {
		return
	}
	spread := max(8*time.Millisecond, min(20*time.Millisecond, base/4))
	if f.count == 0 || now-f.last > max(400*time.Millisecond, 3*sample) ||
		max(f.high, sample)-min(f.low, sample) > spread {
		f.count, f.first, f.last, f.low, f.high = 1, now, now, sample, sample
		return
	}
	f.count++
	f.last = now
	f.low = min(f.low, sample)
	f.high = max(f.high, sample)
	if f.count == 4 {
		f.firstLow = f.low
	}
	if f.count == 5 || f.count > 5 && sample < f.secondLow {
		f.secondLow = sample
	}
	if f.count < 8 || now-f.first < 4*base {
		return
	}
	f.count = 0
	// Compare the two lower envelopes rather than trusting the last
	// packet. A steadily filling queue must not become a new baseline.
	if f.secondLow > f.firstLow+spread/4 || c.RTT > f.high+spread || c.RTT < f.low-spread {
		return
	}
	c.MinRTT = f.low
	f.blockedUntil = now + 30*time.Second
	f.lateAt, f.retryFloor, f.retryUntil = 0, 0, 0
}

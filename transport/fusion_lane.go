package transport

import "time"

// FusedLane is for separate congestion domains, including separate streams
// carried by one association. No rate, RTT, flight or loss state is global.
func FusedLane() Options {
	o := Fused()
	o.IndependentPath = true
	return o
}

// A delayed reverse path makes few individual ACKs look "near" even when
// fresh useful data is arriving steadily. Check each flight's actual delay
// floor and delivered fraction. Never explain away a growing queue, missing
// feedback, wasted transmissions or a service drop not explained by pacing.
func (c *controller) lanePressure(margin time.Duration, loss, raw, use, offer, best float64) (pressure, hold bool) {
	p, h := &c.path, &c.hy2
	floor := p.floor - c.MinRTT
	smoothed := c.RTT - c.MinRTT
	rising := h.lastFloor > 0 && floor > h.lastFloor+margin/3
	h.lastFloor = floor
	if margin <= 0 || floor < 0 || floor >= margin || smoothed > 2*margin || offer <= 0 || best <= 0 ||
		raw >= .295 || loss > .255 || p.samples < 4 || use < offer*.70 {
		h.soft = 0
		return true, false
	}
	// The three-round mean caps positive samples to delivered data. A low
	// rate immediately after our own drain isn't fresh evidence of congestion
	// if nearly all the current transmission has been delivered.
	pacingBound := use >= offer*(1-loss)*.94 && loss < .205 && raw < .24 &&
		p.samples >= 8 && floor < margin*3/4 && !rising
	if use < .815*best && !pacingBound {
		return true, false
	}
	warning := floor >= margin*3/4 || rising && floor > margin/2 ||
		p.nearSamples*5 < p.samples && (!pacingBound && (smoothed > margin || raw > .20))
	if warning {
		h.soft = min(h.soft+1, 4)
		if rising || h.soft >= 2 || loss > .205 {
			return true, false
		}
		return false, true
	}
	h.soft = 0
	if p.nearSamples*5 < p.samples || use < .815*best {
		c.hy2Stats.Coasts++
	}
	return false, false
}
func (c *controller) laneBatch(now time.Duration) bool {
	h := &c.hy2
	return c.opt.IndependentPath && c.opt.Fusion && c.opt.EfficientTrain && h.active && h.batch &&
		!c.hostBusy && !c.conserve && c.Window >= 640 && c.Loss < .26 && c.MinRTT >= 35*time.Millisecond &&
		now >= h.end && now-h.end <= c.RTT+c.RTT/4 && now >= c.path.lastAck && now-c.path.lastAck < c.MinRTT/4 &&
		now >= c.lastCut+c.MinRTT && c.RTT >= c.MinRTT && c.RTT-c.MinRTT <= c.MinRTT/5
}

// Keep the clock and late-wake allowance of every sender independent.
// Only recently useful, uncongested flights may amortize one wake over
// a slightly longer train. Do not wait for more work to arrive.
func (c *controller) laneLead(now time.Duration) time.Duration {
	if !c.laneBatch(now) {
		return 0
	}
	lead := min(c.MinRTT/70, time.Millisecond)
	if c.Loss <= .215 && c.RTT-c.MinRTT <= c.MinRTT/8 &&
		now-c.path.lastAck <= c.MinRTT/7 && !c.hy2.boosted {
		lead = min(c.MinRTT/58, 1250*time.Microsecond)
	}
	return lead
}

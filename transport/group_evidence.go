package transport

import "time"

// A compact GSO train has a fixed scheduling cost on both peers. Earn a
// wider emission horizon after several completed, low-delay flights. This
// changes neither packet spacing nor the smaller late-wake credit in debit.
// Keep no history past the next two flights, including across idle periods.
type groupEvidence struct {
	serviceUntil time.Duration
	until        time.Duration
	streak       uint8
}

func (c *controller) noteGroup(now, elapsed, base, delay time.Duration, queued bool, loss float64) {
	g, p, m := &c.grouping, &c.path, &c.meter
	// A single well-filled flight may reduce scheduling work for the
	// following round, but may not lend pacing credit to a later wake.
	// Use both the cohort and unique deliveries, not smoothed RTT alone.
	if c.opt.EfficientTrain {
		g.serviceUntil = 0
		if !queued && !c.hostBusy && !c.conserve && c.opt.TrackLoss && c.opt.RetryClock &&
			c.Window >= 2048 && c.MinRTT >= 40*time.Millisecond && elapsed <= base+base/4 &&
			c.RTT >= c.MinRTT && c.RTT-c.MinRTT <= 2*delay &&
			p.floor >= c.MinRTT && p.floor-c.MinRTT <= delay && p.samples >= 8 &&
			m.width >= 1024 && m.missing*100 <= m.width*27 && loss <= .28 &&
			p.delivered >= 1024 && uint64(p.delivered)*100 >= m.width*64 {
			g.serviceUntil = now + min(160*time.Millisecond, base+base/4)
		}
	}
	if c.hostBusy || c.conserve || queued || !c.opt.TrackLoss || !c.opt.RetryClock ||
		c.Window < 2048 || c.MinRTT < 40*time.Millisecond || elapsed > base+base/3 ||
		c.RTT < c.MinRTT || c.RTT-c.MinRTT > delay || p.floor < c.MinRTT ||
		p.floor-c.MinRTT > delay/2 || p.samples < 8 || p.delivered < 1024 ||
		m.width < 1024 || m.missing*100 > m.width*26 || loss > .27 {
		*g = groupEvidence{serviceUntil: g.serviceUntil}
		return
	}
	if g.until < now {
		g.streak = 0
	}
	g.streak = min(uint8(5), g.streak+1)
	g.until = now + min(2*base, 300*time.Millisecond)
}

func (c *controller) trainAt(now, dt time.Duration) int {
	small := c.train(dt)
	if lead := c.laneLead(now); lead > 0 && dt > 0 {
		// Charge normal pacing debt per packet, allowing each connection
		// to use segmentation on its own smaller, lower-rate flight.
		n := min(43, int(lead/dt))
		if n > small {
			c.hy2Stats.PackedBursts++
			return n
		}
	}
	short := c.opt.Fusion && c.hy2.active && c.hy2.small > 0
	if short && !c.hy2.moderate {
		return small
	}
	g := &c.grouping
	if c.opt.EfficientTrain && small > 0 && c.opt.ProbeSparse &&
		g.serviceUntil > now && c.Window >= 2048 && c.Loss < .28 &&
		now >= c.path.lastAck && now-c.path.lastAck < c.MinRTT/5 &&
		now >= c.lastCut+c.MinRTT && c.RTT >= c.MinRTT && c.RTT-c.MinRTT <= c.MinRTT/5 {
		// Poll clips the horizon to its normal time cap and 46 packets,
		// even if the OS missed a wake-up. Never wait to fill a train.
		if short {
			if c.hostBusy || c.conserve || c.RTT-c.MinRTT > c.MinRTT/10 {
				return small
			}
			// Keep the shorter horizon on pressure. With confirmed steady
			// delivery, amortize the send cost without borrowing future time.
			size := min(32, int(min(c.MinRTT/108, 645*time.Microsecond)/dt))
			if size > small {
				c.hy2Stats.SharedBatches++
			}
			return max(small, size)
		}
		return max(small, min(43, int(min(c.MinRTT/80, 900*time.Microsecond)/dt)))
	}
	if short || small == 0 || !c.opt.ProbeSparse || g.streak < 3 || now >= g.until ||
		c.hostBusy || c.conserve || c.Window < 2048 || c.Loss >= .27 ||
		c.RTT-c.MinRTT > c.MinRTT/10 || now < c.path.lastAck ||
		now-c.path.lastAck > c.MinRTT/4 || now < c.lastCut+c.MinRTT {
		return small
	}
	// 33 packets nominally and <=44 even on a late wake. No waiting
	// to fill a train. The existing packet-count and flight caps still apply.
	lead := min(c.MinRTT/96, time.Duration(450+60*int(g.streak))*time.Microsecond)
	return max(small, min(33, int(lead/dt)))
}

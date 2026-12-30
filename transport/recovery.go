package transport

import "time"

// Decisions are per feedback round, not per lost packet. Slow start leaves
// immediately on a loss or a standing queue. On noisy paths, use the lowest
// RTT in the round to distinguish sustained delay from individual ACK spikes.
type recovery struct {
	history                                 pathHistory
	start, lastAck, floor                   time.Duration
	delivered, drops, samples               int
	nearSamples                             int
	noisy                                   bool
	priorLoss, previousRate, previousWindow float64
	flatRounds                              int
}

func (p *recovery) observe(r time.Duration) {
	if p.floor == 0 || r < p.floor {
		p.floor = r
	}
	p.samples++
}
func (c *controller) advancePath(now time.Duration) { c.advancePathCount(now, 1) }
func (c *controller) advancePathCount(now time.Duration, count int) {
	p := &c.path
	p.lastAck = now
	p.delivered += count
	if p.start == 0 {
		p.start = now
	}
	base := max(time.Millisecond, c.RTT)
	delay := max(4*time.Millisecond, c.MinRTT/10)
	if !p.noisy && p.drops == 0 && (c.MinRTT == 0 || c.RTT-c.MinRTT <= delay) {
		growth := float64(count)
		if c.opt.Fusion {
			growth += c.freshCredit(now, count, delay)
		}
		c.Window = min(float64(c.opt.flight()), c.Window+growth)
	}
	if now-p.start < base || c.MinRTT == 0 {
		return
	}
	elapsed := now - p.start
	ratio := float64(p.drops) / float64(p.drops+p.delivered)
	queued := p.samples > 0 && p.floor-c.MinRTT > delay
	if p.drops > 0 || queued {
		p.noisy = true
	}
	old := c.Window
	oldPace := c.clock.pace
	if c.opt.Cohorts && c.meter.width >= 512 {
		missing := float64(c.meter.missing) / float64(c.meter.width)
		ratio = .8*missing + .2*ratio
	}
	useDual := c.opt.DualClock && c.opt.ClockPacing && c.opt.arrivalEnabled()
	dual := false
	if p.noisy && useDual {
		dual = c.dualRound(elapsed, base, delay, queued)
	}
	if !dual && c.clock.dual {
		c.clock = deliveryClock{}
	}
	fused := !dual && c.opt.Fusion && c.fusedRound(now, elapsed, base, delay, old, queued)
	if fused {
		c.threshold = 2
	} else if dual {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.Cruise && c.opt.Cohorts && c.opt.MaskACK && c.cruiseRound(now, elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.Calibrate && c.opt.Cohorts && c.opt.MaskACK && c.calibrate(now, elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.arrivalEnabled() && !useDual && !c.hostBusy && c.paceArrival(elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.MaskACK && c.opt.ResponseCurve && !c.hostBusy && c.responseRound(elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.MaskACK && c.opt.Stride && !c.hostBusy && c.strideRound(elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.MaskACK && !c.hostBusy && c.opt.Envelope && c.envelopeRound(elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.MaskACK && !c.hostBusy && !c.opt.ResponseCurve && c.opt.RateSweep && c.step(elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.MaskACK && !c.opt.RateSweep && !c.hostBusy && c.opt.CapacityPacing && c.capacityRound(elapsed, base, delay, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.ClockPacing && c.opt.MaskACK && (c.hostBusy || (!c.opt.Cruise && !c.opt.Calibrate && (useDual || !c.opt.arrivalEnabled()) && !c.opt.Stride && !c.opt.RateSweep && !c.opt.CapacityPacing && !c.opt.Envelope)) && c.useClock(elapsed, base, delay, ratio, queued) {
		c.threshold = 2
	} else if p.noisy && c.opt.TrackDelivery && c.opt.MaskACK {
		c.threshold = 2
		c.tuneDelivery(elapsed, base, delay, ratio, queued)
	} else if p.noisy && c.opt.RateHistory && c.opt.MaskACK {
		c.threshold = 2
		c.tuneRound(elapsed, base, delay, ratio, queued)
	} else if p.noisy {
		c.threshold = 2
		// A packet-count ceiling of 1536 limits 1 KiB frames to about
		// 166 Mbps at 75 ms RTT even on a capable link. Estimate delivered
		// BDP from this feedback round; grow only after multiple flat rounds
		// and keep the probe below half the bounded transport credit.
		rate := float64(p.delivered) / elapsed.Seconds()
		capW := float64(c.opt.flight())
		if c.Loss > .05 || ratio > .08 {
			capW = 256
			if p.flatRounds >= 3 && ratio < .23 && c.Loss < .21 && !queued {
				bdp := rate * c.MinRTT.Seconds()
				probe := max(c.Window*1.25, 1.35*bdp/max(.7, 1-ratio))
				ceiling := c.opt.flight() / 2
				if c.opt.DeepBuffer {
					ceiling = c.opt.flight() * 3 / 4
				}
				capW = min(float64(ceiling), max(1536, probe))
			} else if c.Window > 256 && !queued && ratio < .27 {
				// A transient noisy round need not collapse a demonstrated
				// window to 256; still back off on queue or severe loss below.
				capW = min(1536, c.Window)
			}
		}
		stalled := p.previousWindow >= 128 && c.Window > 1.15*p.previousWindow && rate < p.previousRate*1.04
		if queued || ratio > .25 || elapsed > 3*base {
			p.flatRounds = 0
		} else if p.samples >= 2 && p.delivered >= 6 {
			p.flatRounds++
		}
		p.previousRate = rate
		p.previousWindow = c.Window
		if queued || (ratio > .27 && p.delivered+p.drops >= 8) || (ratio > p.priorLoss+.12 && p.delivered >= 25) || elapsed > 3*base {
			c.Window = max(2, c.Window*.72)
			c.Cuts++
		} else if !stalled && c.Window < capW && p.samples >= 1 && p.delivered >= 2 && ratio <= .26 && float64(p.delivered+p.drops) >= .45*c.Window && c.RTT-c.MinRTT < 2*delay {
			c.Window = min(capW, c.Window+max(1, .46*c.Window))
			c.Probes++
		} else if p.samples > 0 && c.Window < 8 && !queued {
			c.Window++
		}
		if c.Window > capW {
			c.Window = max(capW, c.Window*.85)
		}
	}
	if !fused && !dual && c.opt.Acquire && c.opt.ClockPacing && p.noisy && c.opt.Cohorts && c.opt.MaskACK {
		c.acquireRound(elapsed, base, delay, old, queued)
	}
	if !fused && !dual && c.opt.Rebound && c.opt.ClockPacing && c.opt.Cohorts && c.opt.MaskACK {
		c.returnToService(now, elapsed, base, delay, old, queued)
	}
	if c.opt.ProbeSparse {
		c.probeSparse(now, elapsed, base, delay, old)
		c.useSmallAck(now, elapsed, base, delay, old)
	}
	c.retirePace(oldPace, base)
	if c.opt.FreshReturn && !dual && !fused {
		c.resumeMeasured(now, elapsed, base, delay, old, queued)
	}
	if c.opt.ProbeSparse && c.opt.EvenPacing {
		c.noteGroup(now, elapsed, base, delay, queued, ratio)
	}
	c.reportRound(now, elapsed, old, queued)
	c.dual.early = 0
	p.priorLoss = ratio
	p.start = now
	p.delivered = 0
	p.samples = 0
	p.nearSamples = 0
	p.drops = 0
	p.floor = 0
}

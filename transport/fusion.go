package transport

import "time"

// Fused uses the v43s per-connection feedback model with Core's reliable
// byte stream. All lanes share one clock. There is no inner QUIC connection.
func Fused() Options {
	o := TimedRecovery()
	o.ProbeSparse, o.EfficientTrain, o.FreshReturn, o.Fusion = true, true, true, true
	return o
}

type FusionStats struct {
	LaneSamples, Coasts, PairedDrains, PackedBursts  uint64
	Rounds, Up, Drain, Backoff, Resets, SmallerBurst uint64
	Clean, Resumed, Hold, Queue, Sparse, Gap         uint64
	StartupFits, EarlyCredits, SharedBatches         uint64
}

func (s *Sender) FusionStats() FusionStats { return s.control.hy2Stats }

type deliverySpan struct {
	d                      time.Duration
	sent, missing, retired uint64
}
type fusionClock struct {
	boosted, batch bool
	peak           v43Peak
	shape          v43Shape
	spread         v43Burst
	spans          [3]deliverySpan
	history        [10]float64
	n, cycle       int
	active         bool
	end            time.Duration
	floor, offer   float64
	small          int
	soft           int
	moderate       bool
	lastFloor      time.Duration
	saved          lastService
}

func (c *controller) clearFusion() {
	if c.hy2.active {
		c.hy2Stats.Resets++
		c.clock = deliveryClock{}
	}
	c.hy2 = fusionClock{}
}

// Use a trailing window of ten rounds as in v43s. The measured quantity is
// *useful* Core payload rather than one QUIC ACK: take the smaller of newly
// retired packets and the positive bits in completed ACK cohorts. Three
// rounds share elapsed time, avoiding a burst of ACKs after a scheduler gap.
func (h *fusionClock) sample(m deliverySpan) (best, delivered, offered, loss float64) {
	h.spans[h.n%len(h.spans)] = m
	h.n++
	var acc deliverySpan
	for _, v := range h.spans {
		acc.d += v.d
		acc.sent += v.sent
		acc.missing += v.missing
		acc.retired += v.retired
	}
	if acc.d <= 0 || acc.sent == 0 || acc.missing >= acc.sent {
		return
	}
	delivered = float64(min(acc.retired, acc.sent-acc.missing)) / acc.d.Seconds()
	offered = float64(acc.sent) / acc.d.Seconds()
	loss = float64(acc.missing) / float64(acc.sent)
	if h.n >= len(h.spans) {
		h.history[(h.n-1)%len(h.history)] = delivered
		for _, rate := range h.history {
			best = max(best, rate)
		}
	}
	return
}

// The probe cycle is applied to an ACK-evidenced service rate, never to a
// previous *requested* rate. There is no absolute link-speed target.
// Stop on queue growth, unverified progress, feedback gaps or host pressure.
// The caller then resumes normal Core recovery, including small flights.
func (c *controller) fusedRound(now, elapsed, base, margin time.Duration, old float64, queued bool) bool {
	p, m, h := &c.path, &c.meter, &c.hy2
	// Keep queue and loss separate. A single elevated RTT floor yields
	// immediately to normal recovery, but does not prove a slower path.
	timely := base > 0 && elapsed >= base && elapsed <= base+base/2 &&
		(h.n == 0 || now >= h.end && now-h.end == elapsed)
	minFlight, minDelivery, minCohort, minTarget := 1200., 512, uint64(768), 960.
	if c.opt.IndependentPath {
		// An association sees its own ACKs only. Keep three complete
		// samples and require at least four full 64-packet cohorts per RTT.
		minFlight, minDelivery, minCohort, minTarget = 400, 192, 256, 320
	}
	if !c.opt.Fusion || !c.opt.RetryClock || !c.opt.TrackLoss || !c.opt.ProbeSparse ||
		!c.opt.ClockPacing || !c.opt.MaskACK || !c.opt.Cohorts || !p.noisy || c.hostBusy || c.conserve ||
		c.MinRTT < 20*time.Millisecond || base < c.MinRTT || base > 350*time.Millisecond || c.RTT < c.MinRTT ||
		c.RTT-c.MinRTT >= max(c.MinRTT/3, 3*margin) || !timely ||
		p.samples < 4 || p.floor < c.MinRTT ||
		old < minFlight || p.delivered < minDelivery || m.width < minCohort || m.missing*100 >= m.width*35 ||
		p.drops*100 > (p.drops+p.delivered)*39 || now < c.clock.hold || now < c.lastCut+2*base {
		if !timely {
			c.hy2Stats.Gap++
		} else {
			c.hy2Stats.Sparse++
		}
		c.clearFusion()
		return false
	}
	if queued || p.floor-c.MinRTT > margin {
		c.hy2Stats.Queue++
		var keep lastService
		if h.active && p.floor-c.MinRTT <= margin+margin/2 && c.RTT-c.MinRTT < 2*margin &&
			m.missing*100 < m.width*20 && p.delivered >= 1024 {
			keep = h.saved
		}
		c.clearFusion()
		h.saved = keep
		return false
	}
	h.end = now
	best, use, offer, loss := h.sample(deliverySpan{elapsed, m.width, m.missing, uint64(p.delivered)})
	resumed := h.n < 4 && h.saved.canResume(now, base, c.MinRTT, margin, p, loss, use, offer)
	if h.n < 4 && !resumed {
		return false
	}
	if resumed {
		best = max(use, min(use*1.025, h.saved.rate))
	}
	if best <= 0 || use < best*.69 || use < offer*.61 || loss > .308 ||
		(h.active && offer < h.offer*.65) {
		c.clearFusion()
		return false
	}
	// Learn a conservative allowance from observed loss only when prompt
	// ACKs show that packets are arriving at the previous service rate.
	if h.floor == 0 {
		h.floor = min(loss, .145)
	}
	rawLoss := float64(m.missing) / float64(m.width)
	var pressure, hold bool
	if c.opt.IndependentPath {
		pressure, hold = c.lanePressure(margin, loss, rawLoss, use, offer, best)
		c.hy2Stats.LaneSamples++
	} else {
		pressure, hold = h.delayPressure(p, c.RTT-c.MinRTT, margin, c.MinRTT, loss, use, best)
	}
	if loss < h.floor {
		h.floor += .25 * (loss - h.floor)
	} else if !pressure && !hold && use >= best*.91 && loss <= .235 {
		h.floor += .135 * (min(loss, .182) - h.floor)
	}
	// The original v43s probes consider pressure above the observed floor.
	// Absolute loss still gates recovery and the queue-pressure calculation.
	good := int64(m.width-m.missing) * Payload
	lost := int64(m.missing) * Payload
	excess := max(int64(0), lost-int64(h.floor*float64(good+lost)))
	h.peak.update(good, lost, true, c.MinRTT, c.RTT)
	h.spread.add(good, excess)
	burst := h.spread.next(true, c.MinRTT, c.RTT)
	h.shape.observe(true, good, excess, c.MinRTT, c.RTT)
	pressure = pressure || h.peak.pressure > 0
	congested := loss > .255 || rawLoss >= .295 || pressure
	if !h.active {
		insufficient := p.nearSamples < 3
		if c.opt.IndependentPath && p.samples >= 8 && p.floor-c.MinRTT < margin*3/4 && c.RTT-c.MinRTT < 2*margin && use >= offer*.76 {
			insufficient = false
		}
		if congested || loss > .24 || use < best*.85 || insufficient && (hold || loss > .08) {
			return false
		}
		h.active = true
		h.cycle = 2
		c.verifiedService = verifiedService{}
	}
	phase := h.cycle
	h.cycle = (phase + 1) % len(v43Cycle)
	gain := h.shape.gain(phase, congested || burst > 0)
	if c.opt.IndependentPath && gain < 1 {
		if !h.boosted {
			gain = 1
		} else {
			gain = max(gain, .92)
			c.hy2Stats.PairedDrains++
		}
	}
	h.boosted = false
	if gain > 1 {
		if congested || hold || resumed || loss > .235 || use < .865*best {
			gain = 1
		} else {
			// Smaller launch than a full QUIC 25% step on a noisy path.
			gain = min(1.14, gain)
			c.hy2Stats.Up++
		}
	} else if gain < 1 {
		gain = max(.885, gain)
		c.hy2Stats.Drain++
	}
	service := min(best, use*1.09)
	nominal := service * 1.107 / (1 - h.floor)
	target := nominal * gain
	if burst > 0 {
		h.small = min(3, h.small+1)
		h.moderate = !congested && !hold && !resumed && loss < .23 && rawLoss < .255 &&
			c.RTT-c.MinRTT <= margin && p.floor-c.MinRTT < margin/2 &&
			p.nearSamples >= 5 && use >= best*.9
		target = min(target, nominal*1.02)
		c.hy2Stats.SmallerBurst++
	} else {
		h.small = 0
	}
	if congested {
		target = min(target, offer*.928, use*1.165)
		c.hy2Stats.Backoff++
	} else if hold {
		target = min(target, offer, use*1.15)
		c.hy2Stats.Hold++
	} else if resumed {
		target = min(target, offer*1.06, h.saved.rate*1.07)
		c.hy2Stats.Resumed++
	} else if loss > .215 && use < best*.945 {
		target = min(target, offer*.98)
	}
	target = h.peak.rate(target, use)
	prev := h.offer
	if prev <= 0 {
		prev = offer
	}
	target = min(target, prev*1.145, offer*1.205, use*1.429, 1.12*old/base.Seconds(),
		float64(c.opt.flight())*.82/base.Seconds())
	if target*base.Seconds() < minTarget {
		c.clearFusion()
		return false
	}
	h.offer = target
	if c.opt.IndependentPath {
		h.boosted = gain > 1 && target > nominal && target > offer*1.015
		h.batch = !congested && rawLoss < .25 && loss < .23 && p.samples >= 8 && p.floor-c.MinRTT <= margin*3/4 && c.RTT-c.MinRTT <= 2*margin && use >= offer*.73
	}
	if !congested && !hold && !resumed && p.nearSamples >= 3 && loss < .20 && use >= best*.9 {
		h.saved = lastService{now, c.MinRTT, use}
	}
	if loss < .035 {
		c.hy2Stats.Clean++
	}
	c.clock = deliveryClock{pace: target}
	c.Window = min(float64(c.opt.flight()), target*base.Seconds()*1.24, old*1.295)
	if c.Window > old+1 {
		c.Probes++
	} else if c.Window < old-1 {
		c.Cuts++
	}
	c.hy2Stats.Rounds++
	return true
}

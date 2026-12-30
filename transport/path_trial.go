package transport

import "time"

// A lossy path cannot be paced just by multiplying recent delivery by a
// fixed allowance. When that allowance is smaller than the ambient loss,
// the rate collapses after each otherwise identical round. Instead compare
// whole, non-overlapping offers and the unique deliveries they produced.
// A single measurement may only authorize a short, bounded trial. Fresh
// feedback is required both for the trial and for keeping any increase.
type pathTrial struct {
	extended                                             bool
	span                                                 time.Duration
	widths, miss                                         uint64
	delivered, rounds, skip, hold, plateau, jitter       int
	offered, service, loss, requested, baseLoss, ceiling float64
	earned                                               bool
	neutralUntil                                         time.Duration
}

func (a *pathTrial) reset() { *a = pathTrial{} }

func (a *pathTrial) sample(dt time.Duration, width, missing uint64, delivered int, flat bool) (float64, bool) {
	return a.sampleObserved(dt, width, missing, delivered, flat, false)
}

func (a *pathTrial) sampleObserved(dt time.Duration, width, missing uint64, delivered int, flat, allowOneMore bool) (float64, bool) {
	if dt <= 0 || width < 192 || missing >= width || delivered < 96 || 100*missing > width*34 {
		a.reset()
		return 0, false
	}
	if a.skip > 0 && flat && missing*100 < 30*width {
		a.skip--
		return a.requested, a.requested > 0
	}
	// Never average a congestion signal with a preceding healthy
	// partial interval. React to the new sample on its own.
	if !flat || missing*100 >= 30*width {
		a.extended = false
		a.span, a.widths, a.miss, a.delivered, a.rounds = 0, 0, 0, 0, 0
	}
	a.rounds++
	a.span += dt
	a.widths += width
	a.miss += missing
	a.delivered += delivered
	if flat && missing*100 < 30*width && (a.rounds < 2 || a.widths < 1050 && a.rounds < 4) {
		return a.requested, a.requested > 0
	}
	offered := float64(a.widths) / a.span.Seconds()
	loss := float64(a.miss) / float64(a.widths)
	useful := min(float64(a.delivered), float64(a.widths-a.miss)*1.025) / a.span.Seconds()
	// ACK words mature in groups. If only the second observation was
	// short, wait at most one additional round for the matching train.
	// Keep its bytes AND elapsed time. The third round must be priced
	// against all three, not mistaken for an isolated delivery surge.
	if allowOneMore && flat && a.rounds == 2 && a.span <= 225*time.Millisecond &&
		a.requested > 0 && a.widths >= 1050 && width >= 256 &&
		offered >= .60*a.requested && offered < .835*a.requested &&
		float64(width) < .70*a.requested*dt.Seconds() &&
		float64(a.widths-width) >= .82*a.requested*(a.span-dt).Seconds() &&
		loss <= .245 && missing*100 <= 25*width && useful >= .71*offered &&
		float64(delivered) >= .68*float64(width) {
		a.extended = true
		return a.requested, true
	}
	a.span, a.widths, a.miss, a.delivered, a.rounds = 0, 0, 0, 0, 0
	if loss < .105 || useful < .55*offered || loss > .324 || (a.requested > 0 && offered < .56*a.requested) {
		a.reset()
		return 0, false
	}
	if a.requested == 0 {
		// Retain the normal clean-link controller. A blind probe on a congested
		// queue must never be mistaken for a noisy but open path.
		if !flat || loss < .168 || loss > .278 || useful < .68*offered {
			a.reset()
			return 0, false
		}
		a.baseLoss = min(.174, loss)
		a.requested = offered
	}
	if a.hold > 0 {
		a.hold--
	}
	sameLoss := loss <= a.loss+.026
	grown := a.offered > 0 && offered >= 1.043*a.offered
	extended := a.extended
	a.extended = false
	productive := !extended && grown && sameLoss && useful >= 1.035*a.service && flat
	if productive {
		// Observed extra unique ACKs without a standing queue. Learn
		// at most the smaller loss observed at the two distinct offered rates.
		a.earned = true
		a.baseLoss = min(.262, max(a.baseLoss, min(a.loss, loss)))
	} else if loss < a.baseLoss {
		a.baseLoss = .68*a.baseLoss + .32*loss
	}
	// The ceiling is a short guard against repeating an unproductive offer.
	// Only retire it after the hold AND fresh independent proof at a higher
	// rate. A fixed-rate sender or a backed-up queue cannot earn a release.
	if a.ceiling > 0 && a.hold == 0 && productive && loss < .255 &&
		loss <= a.baseLoss+.032 && useful >= .70*offered {
		a.ceiling = 0
	}
	goal := a.requested
	inFlight := offered * dt.Seconds()
	plateau := grown && useful <= 1.009*a.service && loss > a.loss+.018
	if plateau {
		a.plateau++
	} else if productive {
		a.plateau = 0
	}
	switch {
	case !flat || loss > .282 || (a.service > 0 && useful < .83*a.service && loss > a.baseLoss+.048):
		goal = min(goal*.884, offered*.914)
		a.hold = 2
		a.ceiling = goal * 1.10
		a.earned = false
	case plateau || loss > a.baseLoss+.086 && a.earned:
		goal = min(goal*.95, offered*.96)
		a.hold = 2
		a.ceiling = goal * 1.03
	case a.hold == 0 && useful >= .66*offered:
		gain := 1.043
		switch {
		case productive && loss < a.baseLoss+.023:
			gain = 1.162
		case productive:
			gain = 1.092
		case a.offered == 0:
			gain = 1.104
		case a.plateau > 0 && loss > a.baseLoss+.035:
			gain = 1.006
		case !a.earned && loss <= .255 && sameLoss:
			gain = 1.068
		case loss > a.baseLoss+.058:
			gain = 1.009
		}
		// If two non-overlapping samples show that unique delivery
		// grows with the offer, use that fresh proof to exit a low
		// rate. Never re-enter startup on an unbroken delivery plateau.
		if a.earned && a.ceiling == 0 && a.plateau == 0 && loss < .265 && sameLoss &&
			inFlight < 2280 && useful >= a.service*.982 {
			gain = max(gain, 1.185)
			if productive {
				gain = 1.30
			}
		}
		if a.ceiling > 0 {
			if sameLoss && loss <= .239 && useful >= .705*offered && a.plateau == 0 {
				a.ceiling *= 1.055
			} else {
				a.ceiling *= 1.016
			}
			gain = min(gain, max(1.004, a.ceiling/goal))
		}
		goal = min(goal*gain, offered*max(1.176, gain))
	}
	// Never keep spending at a rate unsupported by the last measurements.
	// Fast growth requires an increase in useful delivery at two distinct offers.
	if goal > 1.185*offered && productive && a.ceiling == 0 && inFlight < 2280 {
		goal = min(goal, 1.795*useful, offered*1.30)
	} else {
		goal = min(goal, 1.61*useful, offered*1.185)
	}
	// An ACK catch-up can justify the previous offer, never an increase.
	if extended {
		goal = min(goal, a.requested)
	}
	a.service, a.loss, a.offered = useful, loss, offered
	a.requested = goal
	a.skip = 1
	return goal, true
}

func (c *controller) tryPath(elapsed, base, delay time.Duration, queued bool) bool {
	a, p, m := &c.clock.trial, &c.path, &c.meter
	if !c.opt.TrackLoss || c.hostBusy || c.conserve || c.MinRTT < 15*time.Millisecond || queued || c.RTT-c.MinRTT > 2*delay || elapsed > 2*base || p.samples < 1 || c.Window < 240 {
		a.reset()
		return false
	}
	// Use the normal ACK-based ramp while a seeded flight is still growing.
	// A later rate probe cannot erase a pressure/blackout hold.
	if p.start+elapsed < c.clock.hold {
		a.reset()
		return false
	}
	normal := m.missing*100 < m.width*20 && (c.Window > 1680 || !c.acquire.done)
	underfilled := float64(m.width) < .52*c.Window || m.width < 256 ||
		(c.Window > 1.35*float64(m.width) && m.missing*100 < m.width*19)
	if a.requested == 0 && (normal || underfilled) {
		a.reset()
		return false
	}
	flat := p.floor-c.MinRTT < delay*3/4 && c.RTT-c.MinRTT <= delay
	// A delayed ACK train raises the smoothed RTT long after a queue drains.
	// A flat minimum by itself is NOT permission to grow. Bound this neutral
	// interval to eight rounds following a cut, requiring fresh delivery and
	// nearly unchanged loss each time. In the wider band require several
	// independent close-to-baseline samples AND fresh delivery at this pace.
	// One outlier can never support the extension.
	now := p.start + elapsed
	if !flat && a.requested > 0 && a.jitter > 0 && a.jitter <= 8 &&
		(!c.opt.ProbeSparse || now < a.neutralUntil) &&
		c.neutralSupported(elapsed, delay) {
		// A stale partial interval cannot be combined with later observations.
		a.span, a.widths, a.miss, a.delivered, a.rounds = 0, 0, 0, 0, 0
		a.extended = false
		a.jitter++
		c.clock.pace = a.requested
		return true
	}
	guard, until, prior := a.jitter, a.neutralUntil, a.requested
	proposed, ok := a.sampleObserved(elapsed, m.width, m.missing, p.delivered, flat, c.opt.ProbeSparse && p.samples >= 8 && p.floor >= c.MinRTT)
	a.jitter = 0
	a.neutralUntil = 0
	if ok && !flat {
		a.jitter = 1
		a.neutralUntil = now + min(850*time.Millisecond, 10*c.MinRTT)
	} else if ok && c.opt.ProbeSparse && guard > 0 && now < until &&
		a.hold > 0 && proposed == prior && c.neutralSupported(elapsed, delay) {
		// Consuming the skipped round after a cut does not prove that the
		// jitter episode is over. Preserve (never renew) the original end.
		a.jitter, a.neutralUntil = guard, until
	}
	if !ok {
		return false
	}
	capRate := .82 * float64(c.opt.flight()) / base.Seconds()
	proposed = min(proposed, capRate, 1.17*c.Window/base.Seconds())
	if proposed*base.Seconds() < 240 {
		a.reset()
		return false
	}
	a.requested = proposed
	wnd := min(float64(c.opt.flight()), proposed*base.Seconds()*1.245, c.Window*1.3)
	if wnd < c.Window-1 {
		c.Cuts++
	} else if wnd > c.Window+1 {
		c.Probes++
	}
	c.Window = wnd
	// Only one estimator owns the clock. Old observations must not revive
	// after the trial if fresh data disappear or the queue starts growing.
	trial := *a
	c.clock = deliveryClock{trial: trial, pace: proposed}
	return true
}

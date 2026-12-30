package transport

import "time"

// Even uses one existing authenticated stream. The transport and the scheduler
// agree on small emission groups; the window is still earned via selective ACKs.
func Even() Options {
	o := Sustained()
	o.EvenPacing, o.EvenFeedback = true, true
	return o
}

// Only change a pacing estimate with two recent, consistent observations.
// A compressed ACK burst cannot grow a rate. A single loss spike should not
// erase it either. A queue, outage or pressure always wins.
type evenClock struct {
	previous, gaps, service float64
	valid                   bool
}

func (e *evenClock) limit(rate, prior, delivered, loss, floor float64) float64 {
	if prior <= 0 || delivered <= 0 || loss >= .30 {
		*e = evenClock{}
		return rate
	}
	priorLoss, prev, ok := e.gaps, e.service, e.valid
	e.service, e.gaps, e.valid = delivered, loss, true
	old := e.previous
	e.previous = prior
	if !ok || prev <= 0 || old <= 0 {
		return rate
	}
	// Keep the existing fallback on severe loss. Prevent several probes
	// hitting the queue back-to-back after delivery has stopped growing.
	over := max(.194, floor+.048)
	if min(loss, priorLoss) > over && delivered <= prev*1.014 {
		return min(rate, prior*.982)
	}
	if prior > old*1.025 && delivered <= prev*.994 && loss > floor+.025 {
		return min(rate, prior)
	}
	// When a lower loss floor persists, use delivered packets, not the
	// advertised interface bandwidth. Limit any individual positive step.
	if max(loss, priorLoss) < floor+.032 && delivered > prev*.995 && loss < .202 {
		return min(prior*1.075, max(rate, min(prior*1.041, min(prev, delivered)*1.11/(1-floor))))
	}
	return rate
}

// Reserve time between large batches. A late wake may recover some work,
// but never by spending more than one small train in one poll.
func (c *controller) train(dt time.Duration) int {
	if dt <= 0 || c.MinRTT < 15*time.Millisecond || c.Window < 512 || c.conserve || c.hostBusy {
		return 0
	}
	// On quiet paths leave CPU-efficient large groups intact. Transient
	// losses shrink the group before the feedback loop has to cut the rate.
	if c.Loss < .035 && !c.clock.even.valid && c.clock.seen == 0 {
		return 0
	}
	// About half a millisecond per train on the lossy profile.
	// Even after a scheduler delay Poll may release at most 30 records.
	if c.opt.TrackLoss {
		return min(23, max(10, int(475*time.Microsecond/dt)))
	}
	return min(26, max(8, int(390*time.Microsecond/dt)))
}

// Tracked keeps the Even profile and measures the marginal return of
// changing the offer on persistently noisy paths.
func Tracked() Options {
	o := Even()
	o.TrackLoss = true
	return o
}

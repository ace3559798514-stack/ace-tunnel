package transport

import "time"

// A loss-aware delivery envelope: keep a recent demonstrated rate while
// probing the slope of delivery versus offered load. Compare four-round
// intervals; do not make a rate decision on a delayed individual ACK.
type envelope struct {
	elapsed                           time.Duration
	delivered, sent, missing          uint64
	pace, lastRate, high, lastOffered float64
	rounds, cool, stagnant, stressed  int
}

func (e *envelope) update(service, offered, loss float64) {
	if e.high == 0 {
		e.high = service
	}
	e.high = max(.965*e.high, min(service, e.high*1.27))
	if e.lastRate > 0 && offered > e.lastOffered*.97 && service <= e.lastRate*1.02 {
		e.stagnant++
	} else {
		e.stagnant = 0
	}
	if e.pace == 0 {
		e.pace = offered
	}
	switch {
	case loss > .31 || service < e.high*.72:
		e.pace *= .76
		e.cool = 2
	case loss > .266 || (loss > .212 && e.stagnant >= 2):
		e.pace *= .93
		e.cool = 1
	case e.cool > 0:
		e.cool--
	case loss < .19:
		e.pace *= 1.19
	case loss < .235 && e.stagnant < 2:
		e.pace *= 1.105
	case loss <= .25 && service > e.lastRate*1.02:
		e.pace *= 1.04
	}
	e.pace = min(e.pace, offered*1.25, e.high*1.53)
	e.lastOffered = offered
	e.lastRate = service
}

func (c *controller) envelopeRound(elapsed, base, delay time.Duration, queued bool) bool {
	e := &c.envelope
	a, m := c.path, c.meter
	if c.conserve || queued || a.samples == 0 || elapsed > 2*base || c.Window < 1024 || c.RTT-c.MinRTT > 2*delay || m.width < 512 || m.missing*100 > m.width*43 {
		c.clock.pace = 0
		*e = envelope{}
		return false
	}
	if m.missing*100 > m.width*31 {
		e.stressed++
	} else {
		e.stressed = 0
	}
	if e.stressed >= 2 || float64(a.delivered) < c.Window*.25 {
		c.clock.pace = 0
		*e = envelope{}
		return false
	}
	e.rounds++
	e.delivered += uint64(a.delivered)
	e.sent += m.width
	e.missing += m.missing
	e.elapsed += elapsed
	if e.rounds >= 4 {
		e.update(float64(e.delivered)/e.elapsed.Seconds(), float64(e.sent)/e.elapsed.Seconds(), float64(e.missing)/float64(e.sent))
		e.rounds = 0
		e.delivered = 0
		e.sent = 0
		e.missing = 0
		e.elapsed = 0
	}
	if e.pace <= 0 {
		return false
	}
	e.pace = min(e.pace, float64(c.opt.flight())*.82/c.MinRTT.Seconds())
	if e.pace*base.Seconds() < 700 {
		c.clock.pace = 0
		*e = envelope{}
		return false
	}
	c.clock.pace = e.pace
	old := c.Window
	c.Window = min(float64(c.opt.flight()), min(old*1.3, max(old*.75, e.pace*c.MinRTT.Seconds()*1.22)))
	if c.Window < old-1 {
		c.Cuts++
	} else if c.Window > old+1 {
		c.Probes++
	}
	return true
}

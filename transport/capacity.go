package transport

import (
	"math"
	"time"
)

// Maintain a short, time-weighted service estimate. Distinguish a
// decrease caused by our own drain from a decrease in available service.
// Any standing queue, missing timing or unbounded gap yields immediately
// to the stock recovery path. Never synthesize an ACK or bypass flight.
type capacityProbe struct {
	elapsed                  time.Duration
	confirmed, missing, sent uint64
	flights                  int
	pace, rate               float64
	cool, plateau            int
}

func (p *capacityProbe) reset() { *p = capacityProbe{} }
func (p *capacityProbe) adjust(observed, delivered, missing float64) {
	if p.pace == 0 {
		p.pace = min(observed, delivered/max(.78, 1-missing))
	}
	old := p.rate
	p.rate = delivered
	if old > 0 && delivered < old*1.02 {
		p.plateau++
	} else {
		p.plateau = 0
	}
	switch {
	case missing > .302:
		p.pace *= .76
		p.cool = 2
	case missing > .26 || missing > .222 && (p.plateau > 1 || old > 0 && delivered < .93*old):
		p.pace *= .91
		p.cool = 1
	case p.cool > 0:
		p.cool--
	case missing < .165:
		p.pace *= 1.235
	case missing < .209:
		p.pace *= 1.16
	case missing < .238 && old > 0 && delivered > .99*old:
		p.pace *= 1.08
	case p.plateau > 2:
		p.pace *= .97
		p.plateau = 0
	}
	// Never get more than one short probe ahead of demonstrated delivery.
	p.pace = min(p.pace, observed*1.26, delivered*1.54)
}
func (p *capacityProbe) update(c *controller, d, base, delay time.Duration, queued bool) (float64, bool) {
	a := c.path
	m := c.meter
	if queued || a.samples == 0 || d > 2*base || c.conserve || c.Window < 1024 || c.RTT-c.MinRTT >= 2*delay || m.width < 512 || m.missing*100 > m.width*42 {
		p.reset()
		return 0, false
	}
	if float64(a.delivered) < c.Window*.25 {
		p.reset()
		return 0, false
	}
	p.confirmed += uint64(a.delivered)
	p.sent += m.width
	p.missing += m.missing
	p.elapsed += d
	p.flights++
	if p.flights >= 3 {
		delivered := float64(p.confirmed) / p.elapsed.Seconds()
		observed := float64(p.sent) / p.elapsed.Seconds()
		missing := float64(p.missing) / float64(p.sent)
		p.flights = 0
		p.elapsed = 0
		p.confirmed = 0
		p.sent = 0
		p.missing = 0
		p.adjust(observed, delivered, missing)
		p.pace = min(p.pace, float64(c.opt.flight())*.83/base.Seconds())
	}
	if p.pace == 0 {
		return 0, false
	}
	if m.missing*100 > m.width*30 {
		p.pace *= .97
	}
	if p.pace*base.Seconds() < 512 {
		p.reset()
		return 0, false
	}
	return p.pace, true
}
func (c *controller) capacityRound(elapsed, base, delay time.Duration, queued bool) bool {
	pace, ok := c.probe.update(c, elapsed, base, delay, queued)
	if !ok {
		c.clock.pace = 0
		return false
	}
	c.clock = deliveryClock{pace: pace}
	old := c.Window
	c.Window = math.Min(float64(c.opt.flight()), min(old*1.34, max(old*.78, pace*base.Seconds()*1.11)))
	if c.Window < old-1 {
		c.Cuts++
	} else if c.Window > old+1 {
		c.Probes++
	}
	return true
}

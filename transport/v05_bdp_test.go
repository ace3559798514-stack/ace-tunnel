package transport

import (
	"testing"
	"time"
)

func TestV05BoundedBDPProbe(t *testing.T) {
	c := newControl(Resilient())
	c.MinRTT = 75 * time.Millisecond
	c.RTT = c.MinRTT
	c.Loss = .15
	c.Window = 1536
	c.path = recovery{start: time.Millisecond, lastAck: time.Millisecond, floor: c.MinRTT, delivered: 1400, drops: 240, samples: 15, noisy: true, flatRounds: 4, priorLoss: .15}
	c.advancePath(76 * time.Millisecond)
	if c.Window <= 1536 || c.Window > float64(c.opt.flight()/2) {
		t.Fatalf("bad BDP probe: %.2f", c.Window)
	}
	hi := c.Window
	c.path.floor = 110 * time.Millisecond
	c.path.samples = 15
	c.path.delivered = 1500
	c.path.drops = 260
	c.advancePath(151 * time.Millisecond)
	if c.Window >= hi {
		t.Fatalf("did not back off on queue: %.2f -> %.2f", hi, c.Window)
	}
}

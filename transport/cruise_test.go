package transport

import (
	"testing"
	"time"
)

func TestCruiseUsesBoundedDelivery(t *testing.T) {
	c := newControl(Clocked())
	c.Window = 3000
	c.MinRTT = 72 * time.Millisecond
	c.RTT = c.MinRTT
	c.path.samples = 16
	c.path.delivered = 2500
	c.meter.width = 2944
	c.meter.missing = 441
	now := time.Duration(0)
	test := func(q bool) bool { now += c.RTT; return c.cruiseRound(now, c.RTT, c.RTT, 7*time.Millisecond, q) }
	if test(false) || !test(false) {
		t.Fatal("wait for evidence")
	}
	for i := 0; i < 15; i++ {
		if !test(false) || c.clock.pace > float64(c.opt.flight())/c.RTT.Seconds() || c.Window > float64(c.opt.flight()) {
			t.Fatal("limit")
		}
	}
	before := c.clock.pace
	c.meter.missing = 1216
	c.path.delivered = 1600
	test(false)
	if c.clock.pace >= before {
		t.Fatal("no response")
	}
	if test(true) || c.clock.pace != 0 || c.cruise.ref != 0 {
		t.Fatal("queue")
	}
	c.hostBusy = true
	if test(false) {
		t.Fatal("host")
	}
}

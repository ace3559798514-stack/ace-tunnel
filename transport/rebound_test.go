package transport

import (
	"testing"
	"time"
)

func TestReboundNeedsRepeatedCleanProgress(t *testing.T) {
	c := newControl(Clocked())
	c.MinRTT = 72 * time.Millisecond
	c.RTT = c.MinRTT
	step := func(i int, queue bool) {
		c.path.samples = 20
		c.path.floor = c.MinRTT
		c.returnToService(time.Duration(i)*c.RTT, c.RTT, c.RTT, 7*time.Millisecond, c.Window, queue)
	}
	c.Window = 3500
	c.path.delivered = 2900
	c.meter.width = 3456
	c.meter.missing = 500
	step(1, false)
	c.Window = 160
	c.path.delivered = 120
	c.meter.width = 128
	c.meter.missing = 23
	step(2, false)
	if c.Window != 160 {
		t.Fatal("one ACK period")
	}
	step(3, true)
	if c.Window != 160 {
		t.Fatal("ignored delay")
	}
	step(4, false)
	step(5, false)
	if c.Window <= 160 || c.Window > 244 {
		t.Fatal(c.Window)
	}
	prior := c.Window
	c.hostBusy = true
	step(6, false)
	c.hostBusy = false
	step(7, false)
	step(8, false)
	if c.Window != prior {
		t.Fatal("carried reference across pressure")
	}
}

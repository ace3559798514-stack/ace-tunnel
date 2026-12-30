package transport

import (
	"testing"
	"time"
)

func TestResponseGuards(t *testing.T) {
	opt := Clocked()
	for i := 0; i < 5; i++ {
		c := newControl(opt)
		c.Window = 5500
		c.MinRTT = 70 * time.Millisecond
		c.RTT = 73 * time.Millisecond
		c.path.samples = 4
		c.path.delivered = 3300
		c.meter.width = 4100
		c.meter.missing = 800
		c.path.start = 8 * time.Second
		switch i {
		case 1:
			c.hostBusy = true
		case 2:
			c.path.samples = 0
		case 3:
			c.meter.missing = 2400
		}
		ok := c.responseRound(c.RTT, c.RTT, 7*time.Millisecond, i == 4)
		if ok != (i == 0) || c.clock.pace > 620e6/(Payload*8.0) {
			t.Fatal(i, ok, c.clock.pace)
		}
	}
}

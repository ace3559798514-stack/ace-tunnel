package transport

import (
	"testing"
	"time"
)

func TestCalibrateSeparatesFloorAndCongestion(t *testing.T) {
	c := controller{opt: Clocked()}
	c.Window = 3024
	c.MinRTT = 72 * time.Millisecond
	c.RTT = c.MinRTT
	c.path.samples = 128
	c.path.floor = c.RTT
	c.path.delivered = 2340
	c.meter.width = 2688
	c.meter.missing = 403
	if c.calibrate(c.RTT, c.RTT, c.RTT, 8*time.Millisecond, false) {
		t.Fatal("single sample")
	}
	if !c.calibrate(2*c.RTT, c.RTT, c.RTT, 8*time.Millisecond, false) || c.cal.baseLoss < .14 || c.cal.baseLoss > .16 {
		t.Fatal("floor", c.cal)
	}
	rate := c.clock.pace
	c.meter.missing = 835
	if !c.calibrate(3*c.RTT, c.RTT, c.RTT, 8*time.Millisecond, false) || c.clock.pace >= rate || c.cal.baseLoss > .16 {
		t.Fatal("loss not backed off")
	}
	if c.calibrate(4*c.RTT, c.RTT, c.RTT, 8*time.Millisecond, true) || c.cal.seen != 0 || c.clock.pace != 0 {
		t.Fatal("queue")
	}
	c.hostBusy = true
	if c.calibrate(5*c.RTT, c.RTT, c.RTT, 8*time.Millisecond, false) || c.clock.pace != 0 {
		t.Fatal("busy")
	}
}

package transport

import (
	"testing"
	"time"
)

func TestPathFloorGuards(t *testing.T) {
	const ms = time.Millisecond
	fresh := func() controller {
		c := newControl(FusedLane())
		c.MinRTT, c.RTT, c.Window = 70*ms, 90*ms, 2
		return c
	}
	for _, tc := range []struct {
		name   string
		adjust func(*controller)
	}{
		{"host pressure", func(c *controller) { c.hostBusy = true }},
		{"conserve", func(c *controller) { c.conserve = true }},
		{"loss", func(c *controller) { c.Loss = .16 }},
		{"large flight", func(c *controller) { c.Window = 11 }},
		{"paced", func(c *controller) { c.clock.pace = 1 }},
		{"legacy", func(c *controller) { c.opt.IndependentPath = false }},
		{"retry timing off", func(c *controller) { c.opt.RetryClock = false }},
		{"cold path", func(c *controller) { c.RTT = 160 * ms }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fresh()
			tc.adjust(&c)
			for i := 1; i <= 10; i++ {
				c.observeFloor(time.Duration(i)*100*ms, 90*ms)
			}
			if c.MinRTT != 70*ms {
				t.Fatalf("updated without evidence: %s", c.MinRTT)
			}
		})
	}
	for _, tc := range []struct {
		name string
		gap  time.Duration
		step time.Duration
	}{
		{"compressed ACKs", ms, 0},
		{"rising queue", 100 * ms, 2 * ms},
		{"isolated pings", 2 * time.Second, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fresh()
			for i := 1; i <= 8; i++ {
				c.observeFloor(time.Duration(i)*tc.gap, 83*ms+time.Duration(i)*tc.step)
			}
			if c.MinRTT != 70*ms {
				t.Fatal(c.MinRTT)
			}
		})
	}
	c := fresh()
	for i := 1; i < 8; i++ {
		c.observeFloor(time.Duration(i)*100*ms, 90*ms)
	}
	if c.MinRTT != 70*ms {
		t.Fatal("early update")
	}
	c.observeFloor(800*ms, 99*ms)
	if c.MinRTT != 90*ms || c.Window != 2 || c.RTT != 90*ms {
		t.Fatalf("bad estimate or new credit: %+v", c.Model)
	}
	c.RTT = 110 * ms
	for i := 1; i <= 10; i++ {
		c.observeFloor(time.Second+time.Duration(i)*120*ms, 110*ms)
	}
	if c.MinRTT != 90*ms {
		t.Fatal("cooldown ignored")
	}
	c.sample(65 * ms)
	if c.MinRTT != 65*ms {
		t.Fatal("ignored shorter observation")
	}
}

func TestLateACKCanOnlyExtendFirstWait(t *testing.T) {
	const ms = time.Millisecond
	s := NewSender(FusedLane(), time.Minute)
	c := &s.control
	c.MinRTT, c.RTT, c.Window = 70*ms, 71*ms, 2
	c.lateOriginal(time.Second, 120*ms)
	c.lateOriginal(time.Second, 120*ms)
	if c.floorTrack.retryUntil != 0 {
		t.Fatal("single ACK granted extension")
	}
	c.lateOriginal(time.Second*2, 120*ms)
	if c.MinRTT != 70*ms || c.RTT != 71*ms || c.Window != 2 || c.floorTrack.retryFloor != 150*ms || c.floorTrack.retryUntil != 5*time.Second {
		t.Fatalf("unexpected delay state %+v", c.floorTrack)
	}
	s.SetHostBusy(true)
	s.SetHostBusy(false)
	if c.floorTrack.retryUntil != 0 || c.floorTrack.lateAt != 0 {
		t.Fatal("stale late ACK survived host pressure")
	}
	c.lateOriginal(4*time.Second, 500*ms)
	c.lateOriginal(5*time.Second, 500*ms)
	if c.floorTrack.retryUntil != 0 {
		t.Fatal("excessive delay granted extension")
	}
}

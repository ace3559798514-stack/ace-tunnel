package transport

import (
	"testing"
	"time"
)

func TestMeasuredRounds(t *testing.T) {
	c := newControl(Measured())
	c.Window = 4096
	c.MinRTT = 72 * time.Millisecond
	c.RTT = c.MinRTT
	c.Loss = .15
	c.path.noisy = true
	sample := func(floor time.Duration, n, drops int, duration time.Duration) float64 {
		c.path.start = time.Second
		c.path.floor = floor
		c.path.delivered = n
		c.path.drops = drops
		c.path.samples = 10
		old := c.Window
		c.advancePathCount(time.Second+duration, 1)
		if c.Window > float64(c.opt.flight()) || c.Window < 2 {
			t.Fatal(c.Window)
		}
		return c.Window / old
	}
	r := sample(c.MinRTT, 3280, 600, c.RTT)
	if r <= 1 {
		t.Fatal("flat", r)
	}
	r = sample(c.MinRTT, 3000, 1450, c.RTT)
	if r >= 1 || r < .8 {
		t.Fatal("one cut", r)
	}
	r = sample(c.MinRTT+12*time.Millisecond, 2960, 600, c.RTT)
	if r > .7 {
		t.Fatal("persistent queue", r)
	}
	r = sample(c.MinRTT, 2255, 450, 4*c.RTT)
	if r > .51 {
		t.Fatal("feedback outage", r)
	}
}

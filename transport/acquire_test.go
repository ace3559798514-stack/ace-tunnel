package transport

import (
	"testing"
	"time"
)

func TestAcquireUsesProof(t *testing.T) {
	c := newControl(Clocked())
	c.MinRTT = 72 * time.Millisecond
	c.RTT = c.MinRTT
	c.path.floor = c.MinRTT
	test := func(q bool) { c.acquireRound(c.RTT, c.RTT, c.RTT/10, c.Window, q) }
	test(false)
	if c.Window != 10 {
		t.Fatal(c.Window)
	}
	c.path.delivered = 10
	c.path.samples = 2
	test(false)
	if c.Window <= 10 || c.Window > 22.5 {
		t.Fatal(c.Window)
	}
	w := c.Window
	test(true)
	c.path.delivered = 20
	test(false)
	if c.Window != w || !c.acquire.done {
		t.Fatal("queue did not end startup")
	}
}

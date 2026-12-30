package transport

import (
	"testing"
	"time"
)

func TestStrideRespondsToLoss(t *testing.T) {
	var z stride
	z.advance(40000, 35400, .115)
	if z.pace <= 40000 || z.pace > 1.24*40000 {
		t.Fatal(z)
	}
	prev := z.pace
	z.advance(47000, 30900, .34)
	if z.pace >= prev {
		t.Fatal("ignored loss")
	}
	c := newControl(Clocked())
	c.Window = 4200
	c.stride = z
	c.clock.pace = z.pace
	if c.strideRound(time.Second, time.Second, time.Millisecond, true) || c.clock.pace != 0 || c.stride != (stride{}) {
		t.Fatal("ignored queue")
	}
}

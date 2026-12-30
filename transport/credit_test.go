package transport

import (
	"testing"
	"time"
)

func TestTimerCreditBound(t *testing.T) {
	const now = time.Second
	for _, x := range []struct {
		late        time.Duration
		busy, extra bool
	}{{900 * time.Microsecond, false, true}, {10 * time.Millisecond, false, false}, {950 * time.Microsecond, true, false}} {
		o := Clocked()
		o.TimerCredit = true
		o.SegmentGroup = 24
		c := newControl(o)
		c.next = now - x.late
		c.Window = 5000
		c.hostBusy = x.busy
		c.MinRTT = 72 * time.Millisecond
		c.RTT = 74 * time.Millisecond
		c.path.lastAck = now - time.Millisecond
		dt := c.spacing()
		c.debit(now, Header+Payload)
		credit := now + dt - c.next
		if credit > min(c.MinRTT/64, dt*48, 1250*time.Microsecond) || (credit > 12*dt) != x.extra {
			t.Fatal(x, dt, credit)
		}
	}
}

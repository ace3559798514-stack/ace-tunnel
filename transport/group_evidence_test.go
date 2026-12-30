package transport

import (
	"testing"
	"time"
)

func TestEarnTrainWithFreshFlightsOnly(t *testing.T) {
	s := timingFixture()
	c := &s.control
	c.opt.ProbeSparse = true
	c.MinRTT, c.RTT = 72*ms, 74*ms
	c.Window = 3800
	c.Loss = .21
	c.meter.width, c.meter.missing = 3328, 702
	c.path.delivered, c.path.samples, c.path.floor = 2500, 63, 73*ms
	const dt = 20 * time.Microsecond
	at := time.Second
	for i := 1; i <= 5; i++ {
		at += 74 * ms
		c.path.lastAck = at
		c.noteGroup(at, 74*ms, 74*ms, 7*ms, false, .21)
		size := c.trainAt(at, dt)
		if size > 33 || (i < 3 && size != 23) || (i >= 3 && size <= 23) {
			t.Fatal(i, size)
		}
	}
	if c.trainAt(at+20*ms, dt) != 23 {
		t.Fatal("no fresh ACK")
	}
	for _, period := range []time.Duration{0, 1, dt, 100 * time.Microsecond} {
		if n := c.trainAt(at, period); n > 33 || n < c.train(period) {
			t.Fatal(n)
		}
	}
	c.hostBusy = true
	if c.trainAt(at, dt) != 0 {
		t.Fatal("pressure")
	}
	c.hostBusy = false
	c.noteGroup(at+74*ms, 74*ms, 74*ms, 7*ms, true, .21)
	if c.grouping.streak != 0 {
		t.Fatal("queue")
	}
	c.meter.missing = 1200
	c.noteGroup(at+148*ms, 74*ms, 74*ms, 7*ms, false, .22)
	if c.grouping.streak != 0 {
		t.Fatal("missing")
	}
}
func TestWiderHorizonKeepsSameDebit(t *testing.T) {
	c := timingFixture().control
	c.opt.ProbeSparse = true
	c.RTT, c.MinRTT = 74*ms, 72*ms
	c.Window, c.Loss = 3800, .22
	c.clock.pace = 50000
	now := time.Second
	c.path.lastAck = now
	other := c
	c.grouping = groupEvidence{streak: 5, until: now + 100*ms}
	if c.trainAt(now, c.spacing()) == other.trainAt(now, c.spacing()) {
		t.Fatal("horizon unchanged")
	}
	for range 35 {
		c.debit(now, Header+Payload)
		other.debit(now, Header+Payload)
		if c.next != other.next {
			t.Fatal("credit changed")
		}
	}
}

func TestBulkTrainRequiresMeasuredProgress(t *testing.T) {
	c := timingFixture().control
	c.opt.ProbeSparse, c.opt.EfficientTrain = true, true
	c.MinRTT, c.RTT = 72*ms, 74*ms
	c.Window, c.Loss = 3800, .21
	c.meter.width, c.meter.missing = 3328, 702
	c.path.delivered, c.path.samples, c.path.floor = 2500, 63, 73*ms
	now := time.Second
	c.path.lastAck = now
	dt := 20 * time.Microsecond
	c.noteGroup(now, 74*ms, 74*ms, 7*ms, false, .21)
	if got := c.trainAt(now, dt); got != 43 {
		t.Fatal("earned", got)
	}
	other := c
	other.opt.EfficientTrain = false
	if other.trainAt(now, dt) != 23 {
		t.Fatal("default")
	}
	for range 43 {
		c.debit(now, Header+Payload)
		other.debit(now, Header+Payload)
		if c.next != other.next {
			t.Fatal("extra credit")
		}
	}
	if c.trainAt(now+15*ms, dt) != 23 {
		t.Fatal("stale ACK")
	}
	if c.trainAt(now, 0) != 0 {
		t.Fatal("zero spacing")
	}
	for _, check := range []string{"busy", "queue", "expired", "loss", "delivered", "rtt", "cut"} {
		x := c
		switch check {
		case "busy":
			x.hostBusy = true
		case "expired":
			x.grouping.serviceUntil = now
		case "cut":
			x.lastCut = now - ms
		default:
			if check == "loss" {
				x.meter.missing = 1111
			}
			if check == "delivered" {
				x.path.delivered = 1200
			}
			if check == "rtt" {
				x.RTT = 91 * ms
			}
			x.noteGroup(now, 74*ms, 74*ms, 7*ms, check == "queue", .21)
		}
		if x.trainAt(now, dt) != x.train(dt) {
			t.Fatal(check)
		}
	}
}

package transport

import (
	"bytes"
	"testing"
	"time"
)

func TestSteadyUsesRepeatedProof(t *testing.T) {
	var a serviceAnchor
	base := 73 * ms
	step := func(at int, measured, missing, proposed float64) float64 {
		return a.target(time.Duration(at)*base, base, measured, missing, .15, proposed)
	}
	if step(1, 36000, .15, 33000) != 33000 || a.rate != 0 {
		t.Fatal("premature estimate", a)
	}
	if v := step(2, 36000, .15, 33000); v < 43500 || v > 47500 {
		t.Fatal("low clock", v, a)
	}
	if v := step(3, 76000, .16, 90000); v > 47500 {
		t.Fatal("compressed feedback", v, a)
	}
	if v := step(4, 34000, .18, 31000); v < 40000 || v > 47500 {
		t.Fatal("short dip", v, a)
	}
	if v := step(5, 34000, .25, 29600); v != 29600 {
		t.Fatal("override during pressure", v)
	}
	if v := step(6, 30000, .31, 24500); v != 24500 || a.rate != 0 {
		t.Fatal("carry across loss", v, a)
	}
	step(7, 36000, .12, 35000)
	step(8, 36000, .12, 35000)
	if step(13, 33000, .13, 31000) != 31000 || a.rate != 0 {
		t.Fatal("stale history", a)
	}
	step(14, 33000, .13, 31000)
	if step(15, 13000, .12, 12800) != 12800 || a.rate != 0 {
		t.Fatal("capacity loss", a)
	}
}

func TestSteadyDropsEstimateOnPressure(t *testing.T) {
	for _, reason := range []string{"host", "delay", "ack blackout", "thin"} {
		s := NewSender(Sustained(), time.Minute)
		c := &s.control
		c.MinRTT, c.RTT = 70*ms, 72*ms
		c.Window = 3900
		c.path.start = time.Second
		c.clock = deliveryClock{rate: 35000, pace: 43000, seen: 3, noise: .14, anchor: serviceAnchor{rate: 35000, previous: 35000, until: 2 * time.Second, calm: 4}}
		switch reason {
		case "host":
			s.SetHostBusy(true)
		case "delay":
			clockSample(c, c.RTT, 2400, 500, 3008, 420, true)
		case "ack blackout":
			clockSample(c, 4*c.RTT, 2400, 200, 3008, 420, false)
		case "thin":
			clockSample(c, c.RTT, 12, 3, 64, 9, false)
		}
		if c.clock.anchor != (serviceAnchor{}) {
			t.Fatal(reason, c.clock.anchor)
		}
	}
}

func TestSteadyBoundedEarlyStart(t *testing.T) {
	c := newControl(Sustained())
	c.MinRTT, c.RTT = 72*ms, 73*ms
	c.Window = 100
	c.path.floor = c.MinRTT
	c.acquireRound(c.RTT, c.RTT, 7*ms, 100, false)
	if c.Window != 100 {
		t.Fatal("silent path")
	}
	c.path.delivered, c.path.samples = 54, 2
	c.acquireRound(c.RTT, c.RTT, 7*ms, 100, false)
	if c.Window < 210 || c.Window > 225 {
		t.Fatal(c.Window)
	}
	was := c.Window
	c.acquireRound(c.RTT, c.RTT, 7*ms, was, true)
	c.path.delivered = 200
	c.acquireRound(c.RTT, c.RTT, 7*ms, was, false)
	if c.Window != was {
		t.Fatal("growth after queue")
	}
}

func TestSteadySetupAndDeadline(t *testing.T) {
	s := NewSender(Sustained(), time.Second)
	if _, err := s.Enqueue([]byte("pending"), false, false); err != nil {
		t.Fatal(err)
	}
	var initial []byte
	for _, at := range []time.Duration{0, 16, 48, 112, 412} {
		now := at * ms
		if s.NextWake() != now {
			t.Fatal("deadline", now, s.NextWake())
		}
		n, e := s.WriteDue(now, func(b [][]byte) error {
			if len(b) != 1 || len(b[0]) != Header+4 || b[0][1] != Settings {
				t.Fatal("application data before ACK")
			}
			if initial == nil {
				initial = bytes.Clone(b[0])
			}
			if !bytes.Equal(initial, b[0]) {
				t.Fatal("setup changed")
			}
			return nil
		})
		if e != nil || n != 1 || s.active || s.countActive() != 1 {
			t.Fatal(n, e, s.active)
		}
	}
	if s.Stats.Lost != 1 || s.NextWake() != time.Second {
		t.Fatal("backoff", s.Stats, s.NextWake())
	}
	if _, e := s.WriteDue(time.Second, func([][]byte) error { t.Fatal("post-expiry send"); return nil }); e != ErrExpired {
		t.Fatal(e)
	}
}

func TestSteadySelectiveEdge(t *testing.T) {
	s := NewSender(Sustained(), time.Minute)
	c := &s.control
	c.Window = 3600
	c.MinRTT, c.RTT, c.Jitter = 72*ms, 74*ms, 2*ms
	c.Loss = .19
	j := job{ring: true, capacity: 16000 * Payload, pos: 6000 * Payload, end: 10000 * Payload}
	o := outstanding{frame: Frame{Kind: Stream, PN: 1500, Offset: 12 * Payload}, owner: &j, retries: 1, sent: time.Second}
	if !s.worthRepair(&o) {
		t.Fatal("head")
	}
	o.frame.Offset = 3000 * Payload
	if s.worthRepair(&o) {
		t.Fatal("unrelated")
	}
	o.frame.Offset = 8800 * Payload
	j.pos = j.end
	j.final = true
	if !s.worthRepair(&o) {
		t.Fatal("late gap")
	}
	o.retries = 0
	if s.worthRepair(&o) {
		t.Fatal("unbounded protection")
	}
	o.frame.Offset = 9999 * Payload
	if !s.worthRepair(&o) {
		t.Fatal("last bytes")
	}
	s.highs[2] = o.frame.PN + 600
	c.path.lastAck = o.sent + 60*ms
	if s.lossDue(&o) <= o.sent+c.RTT {
		t.Fatal("unproven gap")
	}
	c.meter.next = o.frame.PN/64 + 1
	if s.lossDue(&o) != o.sent+c.RTT {
		t.Fatal("aged gap", s.lossDue(&o))
	}
	s.SetHostBusy(true)
	if s.lossDue(&o) <= o.sent+c.RTT || s.repairOK(c.path.lastAck) {
		t.Fatal("pressure")
	}
}

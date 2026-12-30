package transport

import (
	"testing"
	"time"
)

func TestEvenNoCreditAfterSilence(t *testing.T) {
	s := NewSender(Even(), time.Minute)
	c := &s.control
	c.MinRTT, c.RTT = 70*ms, 72*ms
	c.Window, c.Loss = 4200, .145
	c.clock.pace = 47500
	c.path.lastAck = time.Second
	dt := c.spacing()
	n := c.train(dt)
	if n < 8 || n > 26 {
		t.Fatal(n)
	}
	c.next = time.Second - 10*ms
	c.debit(time.Second, Payload+Header)
	if time.Second-c.next > dt*time.Duration(n/2) {
		t.Fatal("unbounded catch up", c.next)
	}
	c.clock.even = evenClock{valid: true, previous: 49000, service: 38100, gaps: .13}
	s.SetHostBusy(true)
	if c.train(dt) != 0 || c.clock.even.valid {
		t.Fatal("pressure did not cancel fine timers")
	}
	s.SetHostBusy(false)
	c.clock.even = evenClock{valid: true, previous: 49000, service: 38100, gaps: .13}
	c.path.start = time.Second
	clockSample(c, 4*c.RTT, 80, 125, 64, 30, false)
	if c.clock.even.valid || c.clock.pace > 0 {
		t.Fatal("used stale delivery", c.clock)
	}
}
func TestEvenPaceFollowsGoodput(t *testing.T) {
	var e evenClock
	first := e.limit(48000, 46500, 38500, .21, .14)
	if first != 48000 {
		t.Fatal("not enough evidence", first)
	}
	if x := e.limit(52500, 48000, 37800, .215, .14); x >= 48000 {
		t.Fatal("rate grew under pressure", x)
	}
	if x := e.limit(34000, 46000, 30000, .36, .15); x != 34000 || e.valid {
		t.Fatal("backoff was lost", x)
	}
	if e.limit(47000, 46000, 38000, .14, .14) != 47000 {
		t.Fatal("initial observation")
	}
	if x := e.limit(46500, 47000, 39400, .148, .14); x <= 47000 || x > 47000*1.075 {
		t.Fatal("newly confirmed service", x)
	}
}
func TestEvenClockSafeFallback(t *testing.T) {
	c := newControl(Even())
	c.Window = 4100
	c.RTT, c.MinRTT = 70*ms, 68*ms
	if c.train(21*time.Microsecond) != 0 {
		t.Fatal("healthy packet grouping")
	}
	c.Loss = .17
	for _, dt := range []time.Duration{time.Microsecond, 22 * time.Microsecond, 60 * time.Microsecond} {
		if v := c.train(dt); v < 8 || v > 26 || v+v/3 > MaxWideBatch {
			t.Fatal(dt, v)
		}
	}
	c.conserve = true
	if c.train(21*time.Microsecond) != 0 {
		t.Fatal("conserve")
	}
}
func TestEvenStartupNeedsProof(t *testing.T) {
	c := newControl(Even())
	c.RTT, c.MinRTT = 70*ms, 70*ms
	c.Window = 100
	c.path.floor = c.MinRTT
	c.path.samples = 2
	c.path.delivered = 40
	c.acquireRound(c.RTT, c.RTT, 7*ms, 100, false)
	if c.Window != 100 {
		t.Fatal("weak evidence", c.Window)
	}
	c.path.delivered = 51
	c.acquireRound(c.RTT, c.RTT, 7*ms, 100, false)
	if c.Window <= 200 || c.Window > 242 {
		t.Fatal("growth", c.Window)
	}
	c.Window = 100
	c.acquireRound(c.RTT, c.RTT, 7*ms, 100, true)
	c.acquireRound(c.RTT, c.RTT, 7*ms, 100, false)
	if c.Window != 100 {
		t.Fatal("stale burst")
	}
}

func TestEvenShortRepair(t *testing.T) {
	s := NewSender(Even(), time.Minute)
	s.control.Window = 2400
	s.control.Loss = .14
	s.control.MinRTT = 70 * ms
	s.control.RTT = 72 * ms
	s.control.path.lastAck = time.Second
	s.sequence = 4096
	s.active = true
	s.hello = true
	s.Stats.Sent = 4096
	j := &job{interactive: true}
	f := Frame{Kind: Stream, Flow: 2, Flags: 1, Data: []byte("short")}
	o := s.fresh(f, time.Second, j)
	pkt := s.send(o, time.Second)
	pkt.Release()
	s.scheduleRepair(time.Second, o)
	if s.nextRepair(time.Second+ms) != nil {
		t.Fatal("immediate copy")
	}
	if cp := s.nextRepair(time.Second + 4*ms); cp == nil {
		t.Fatal("delayed interactive repair")
	} else {
		cp.Release()
	}
	if s.nextRepair(time.Second+5*ms) != nil {
		t.Fatal("duplicate repair")
	}
	o.frame.Kind = Datagram
	if s.shortMessage(o) {
		t.Fatal("datagram")
	}
	o.frame = f
	o.owner.interactive = false
	if s.shortMessage(o) {
		t.Fatal("bulk")
	}
	o.owner.interactive = true
	o.retries = 1
	if s.shortMessage(o) {
		t.Fatal("repeated unsolicited repair")
	}
}

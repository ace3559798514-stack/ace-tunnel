package transport

import (
	"slices"
	"testing"
	"time"
)

func idleFixture() *Sender {
	s := NewSender(FusedLane(), time.Minute)
	s.hello, s.active, s.sequence = true, true, 1
	c := &s.control
	c.Window, c.threshold = 8, 2
	c.MinRTT, c.RTT = 71*ms, 71*ms
	c.path.start, c.path.lastAck, c.path.noisy = time.Second, time.Second, true
	return s
}

func idleACK(t *testing.T, s *Sender, now time.Duration, pn uint64) {
	t.Helper()
	a := exactACK(true, pn, pn)
	defer a.Release()
	if err := s.Feedback(now, a.Bytes()); err != nil {
		t.Fatal(err)
	}
}

func TestIdleRestartNeedsFreshEmptyFlight(t *testing.T) {
	s := idleFixture()
	for i, want := range []float64{8, 9, 10, 10} {
		at := time.Duration(3+2*i) * time.Second
		old := s.Model().Window
		o := queueRetry(s, at, 0)
		if s.Model().Window != old {
			t.Fatal("send itself added credit", old, s.Model())
		}
		idleACK(t, s, at+71*ms, o.frame.PN)
		if s.Model().Window != want {
			t.Fatal(i, s.Model())
		}
	}
	if s.SparseRescues() != 2 || s.Stats.Retransmits != 0 || s.Stats.RepairCopies != 0 {
		t.Fatal("unbounded recovery", s.SparseRescues(), s.Stats)
	}
	for _, reason := range []string{"pending", "slow pending", "stale", "busy", "toggle", "conserve", "queue", "loss", "missing", "copy", "legacy", "pacing", "large"} {
		s := idleFixture()
		c := &s.control
		at := 3 * time.Second
		switch reason {
		case "pending":
			queueRetry(s, time.Second+ms, 0)
		case "slow pending":
			queueRetry(s, time.Second+ms, 8)
		case "legacy":
			c.opt.Fusion = false
		case "pacing":
			c.next = at - ms
		case "large":
			c.Window = 20
		}
		o := queueRetry(s, at, 0)
		elapsed := 71 * ms
		switch reason {
		case "stale":
			elapsed = 500 * ms
		case "busy":
			s.SetHostBusy(true)
		case "toggle":
			s.SetHostBusy(true)
			s.SetHostBusy(false)
		case "conserve":
			c.conserve = true
		case "queue":
			c.RTT = 120 * ms
		case "loss":
			c.Loss = .30
		case "missing":
			c.meter.width, c.meter.missing = 64, 32
		case "copy":
			o.redundant = true
		}
		idleACK(t, s, at+elapsed, o.frame.PN)
		if s.SparseRescues() != 0 || c.delivery.idleConfirmed != 0 || (!c.conserve && c.Window > 4 && reason != "large") {
			t.Fatal(reason, c.Window, c.delivery)
		}
	}
}

func TestIdleLossCutPaidOnceOnlyOnPromptRetry(t *testing.T) {
	for _, why := range []string{"exact", "alias", "late", "second", "busy", "other flight"} {
		s := idleFixture()
		at := 3 * time.Second
		o := queueRetry(s, at, 0)
		original := o.frame.PN
		if why == "other flight" {
			queueRetry(s, at+ms, 0)
		}
		attempts := 1
		if why == "second" {
			attempts++
		}
		for range attempts {
			at = s.NextWake()
			p, err := s.produce(at)
			if err != nil || p == nil {
				t.Fatal(why, err)
			}
			p.Release()
		}
		paid := s.Model().Window
		if paid >= 8 || paid <= 2 {
			t.Fatal("missing loss cut", why, paid)
		}
		pn, rtt := o.frame.PN, 71*ms
		switch why {
		case "alias":
			pn = original
		case "late":
			rtt = 145 * ms
		case "busy":
			s.SetHostBusy(true)
		}
		idleACK(t, s, at+rtt, pn)
		if got := s.Model().Window; (got == paid) != (why == "exact") || got > paid ||
			s.SparseRescues() != 0 || s.control.delivery.idleConfirmed != 0 {
			t.Fatal(why, got, paid)
		}
	}
}

func TestIdleBlackoutRetainsAllDeadlines(t *testing.T) {
	for _, impaired := range []bool{false, true} {
		var old []time.Duration
		for _, disable := range []bool{true, false} {
			s := idleFixture()
			s.control.opt.ImpairedPath = impaired
			at := 3 * time.Second
			queueRetry(s, at, 0)
			var times []time.Duration
			for range 16 {
				if disable {
					s.control.delivery.idleSent = 0
				}
				next := s.NextWake()
				times = append(times, next-at)
				var batch [1]*Packet
				n, err := s.Poll(next, batch[:])
				if err == ErrTimeout {
					break
				}
				if err != nil || n != 1 {
					t.Fatal(next, err, n)
				}
				batch[0].Release()
			}
			if s.terminal != ErrTimeout || s.Model().Window != 2 || s.SparseRescues() != 0 ||
				times[len(times)-1] > 15*time.Second || s.Stats.Retransmits > 12 {
				t.Fatal(impaired, s.terminal, times, s.Stats)
			}
			if disable {
				old = times
			} else if !slices.Equal(old, times) {
				t.Fatal("blackout deadlines changed", old, times)
			}
		}
	}
}

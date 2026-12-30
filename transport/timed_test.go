package transport

import (
	"testing"
	"time"
)

func timingFixture() *Sender {
	s := NewSender(TimedRecovery(), time.Minute)
	s.hello, s.active, s.sequence = true, true, 1
	s.control.Window = 2100
	s.control.RTT, s.control.MinRTT = 153*ms, 68*ms
	return s
}
func exactACK(mask bool, seq, pn uint64) *Packet {
	if mask {
		b := make([]byte, ackBitsBytes)
		be.PutUint64(b, 1<<(pn&63))
		return packet(Frame{Kind: AckMask, PN: seq, Offset: pn, Data: b})
	}
	b := make([]byte, 17)
	b[0] = 1
	be.PutUint64(b[1:], pn)
	be.PutUint64(b[9:], pn)
	return packet(Frame{Kind: Ack, PN: seq, Data: b})
}
func TestClockExactRetryOnly(t *testing.T) {
	for _, mask := range []bool{false, true} {
		for _, what := range []string{"first", "latest", "duplicate", "earlier", "control"} {
			s := timingFixture()
			at := time.Second
			o := queueRetry(s, at, 0)
			orig := o.frame.PN
			if what != "first" {
				at = s.NextWake()
				pkt, e := s.produce(at)
				if e != nil || pkt == nil || o.retries != 1 || o.frame.PN == orig {
					t.Fatal("retry setup", e)
				}
				pkt.Release()
			}
			pn := o.frame.PN
			switch what {
			case "earlier":
				pn = orig
			case "duplicate":
				o.redundant = true
			case "control":
				s.control.opt = Tracked()
			}
			b := exactACK(mask, 1, pn)
			old := s.control.RTT
			if e := s.Feedback(at+70*ms, b.Bytes()); e != nil {
				t.Fatal(what, e)
			}
			now := s.control.RTT
			want := what == "first" || what == "latest"
			if (now < old) != want || (!want && now != old) || !s.Done() || len(s.aliases) > 0 {
				t.Fatal("timing", what, mask, old, now)
			}
			if e := s.Feedback(at+74*ms, b.Bytes()); e != nil || s.control.RTT != now {
				t.Fatal("duplicate ack", e)
			}
			b.Release()
		}
	}
	s := timingFixture()
	for _, kind := range []byte{Settings, Parity, Datagram} {
		o := outstanding{frame: Frame{Kind: kind, PN: 1}, retries: 1}
		if s.canTime(&o, 1) {
			t.Fatal("non-stream retry", kind)
		}
	}
}
func TestClockRecoveryDuringRetryOnly(t *testing.T) {
	for _, mod := range []bool{false, true} {
		s := timingFixture()
		s.control.opt.RetryClock = mod
		for i := 0; i < 48; i++ {
			at := time.Second + time.Duration(i)*ms
			o := queueRetry(s, at, 1)
			a := exactACK(true, uint64(i+1), o.frame.PN)
			if e := s.Feedback(at+71*ms, a.Bytes()); e != nil {
				t.Fatal(e)
			}
			a.Release()
		}
		if mod && (s.control.RTT > 72*ms || s.control.path.samples != 48) {
			t.Fatal("stale", s.control.RTT, s.control.path.samples)
		}
		if !mod && (s.control.RTT != 153*ms || s.control.path.samples != 0) {
			t.Fatal("control")
		}
	}
}
func TestClockHeadroomRetired(t *testing.T) {
	c := newControl(TimedRecovery())
	c.Window = 6200
	c.MinRTT, c.RTT, c.threshold = 70*ms, 78*ms, 2
	c.ForecastBps, c.Bandwidth = 2, 1
	c.retirePace(42500, c.RTT)
	if c.spacing() < time.Second/42500 || c.Window < 3000 {
		t.Fatal(c.spacing(), c.Window)
	}
	c.Window = 750
	c.retirePace(42500, c.RTT)
	if c.Window != 750 {
		t.Fatal("increased")
	}
	c.clock.pace = 30000
	c.Window = 4100
	c.retirePace(42500, c.RTT)
	if c.Window != 4100 {
		t.Fatal("active clock")
	}
}

func TestRareRepairBudget(t *testing.T) {
	for _, what := range []string{"rare", "ordinary", "late", "pressure", "real queue", "maximum", "cancel", "unproved", "control", "budget"} {
		s := timingFixture()
		c := &s.control
		c.Loss = .31
		c.RTT, c.MinRTT = 72*ms, 71*ms
		c.path.lastAck = time.Second
		s.Stats.Sent = 400
		attempt := 5
		if what == "ordinary" {
			attempt = 2
		}
		if what == "control" {
			c.opt = Tracked()
		}
		if what == "budget" {
			s.Stats.Sent = 5
		}
		if what == "maximum" {
			s.Stats.RepairCopies = 16
			s.Stats.Sent += 16
		}
		o := queueRetry(s, time.Second, attempt)
		at := time.Second + 5*ms
		s.scheduleRepair(time.Second, o)
		switch what {
		case "late":
			at = time.Second + 50*ms
		case "pressure":
			s.SetHostBusy(true)
		case "cancel":
			s.pop(o)
			s.finish(o)
		case "real queue":
			c.RTT = 110 * ms
		case "unproved":
			c.path.lastAck = 0
		}
		p := s.nextRepair(at)
		if (p != nil) != (what == "rare") {
			t.Fatal(what)
		}
		if p != nil {
			if s.Stats.RepairCopies != 1 || !o.redundant || s.canTime(o, o.frame.PN) || s.nextRepair(at+ms) != nil {
				t.Fatal("spacing and credit")
			}
			p.Release()
		}
	}
}

func TestRecoveryDoesNotExtendDeadline(t *testing.T) {
	for _, age := range []bool{false, true} {
		s := timingFixture()
		o := queueRetry(s, 14900*ms, 12)
		if age {
			o.first = 0
		}
		p, err := s.produce(s.NextWake())
		if p != nil || err != ErrTimeout || (s.Stats.TimeoutAge == 1) != age || (s.Stats.TimeoutRetries == 1) == age {
			t.Fatal("budget", age, err)
		}
	}
}

func TestRetrySurvivesRepeatedMissingPrimary(t *testing.T) {
	s := timingFixture()
	c := &s.control
	c.RTT, c.MinRTT = 72*ms, 71*ms
	c.Loss = .31
	s.Stats.Sent = 1200
	o := queueRetry(s, time.Second, 0)
	for i := 1; i <= 4; i++ {
		at := s.NextWake()
		// Other frames on the same association are still being ACKed.
		c.path.lastAck = at
		last := o.frame.PN
		p, e := s.produce(at)
		if p == nil || e != nil || o.frame.PN == last || o.retries != i {
			t.Fatal("primary retry", i, e)
		}
		p.Release() // the primary never makes it through
		if i < 4 {
			if s.nextRepair(at+5*ms) != nil {
				t.Fatal("reserve spent early")
			}
			continue
		}
		q := s.nextRepair(at + 5*ms)
		if q == nil {
			t.Fatal("gap has no protection")
		}
		f, e := Decode(q.Bytes())
		if e != nil || f.Kind != Stream || string(f.Data) != "a" || f.PN != o.frame.PN {
			t.Fatal("payload", e)
		}
		ack := exactACK(true, 1, f.PN)
		q.Release()
		if e = s.Feedback(at+77*ms, ack.Bytes()); e != nil {
			t.Fatal(e)
		}
		ack.Release()
		if !s.Done() || s.Stats.RepairCopies != 1 || s.held != 0 || len(s.aliases) != 0 || s.control.path.samples != 0 {
			t.Fatal("copy completion", s.Stats.RepairCopies)
		}
	}
}

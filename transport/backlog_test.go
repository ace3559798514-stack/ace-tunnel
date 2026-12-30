package transport

import (
	"testing"
	"time"
)

func pressureHead() *Sender {
	s := timingFixture()
	c := &s.control
	c.opt.ProbeSparse = true
	c.MinRTT, c.RTT = 77*ms, 98*ms
	c.Loss = .218
	c.Window = 2
	s.Stats.Sent = 300
	o := queueRetry(s, time.Second, 10)
	o.owner = &job{ring: true, capacity: 8 * Payload, end: 8 * Payload, pos: 8 * Payload}
	o.first = 10 * ms
	s.headPN = o.frame.PN
	s.highs[0] = o.frame.PN + 6
	c.path.lastAck = time.Second + 160*ms
	return s
}
func TestTailRepairAfterProof(t *testing.T) {
	s := pressureHead()
	at := s.NextWake()
	if at != s.control.path.lastAck {
		t.Fatal("unexpected wake", at)
	}
	o := s.activeAt(s.headPN)
	before, ending := s.Stats.WireBytes, s.lossDue(o)
	if s.headRepair(at-ms) != nil {
		t.Fatal("early")
	}
	p, e := s.produce(at + 18*ms)
	if p == nil || e != nil {
		t.Fatal(e)
	}
	p.Release()
	if s.headPN != 0 || o.retries != 10 || s.canTime(o, o.frame.PN) || s.lossDue(o) != ending ||
		s.Stats.WireBytes != before+Header+1 || s.HeadCopies() != 1 || s.Stats.RepairCopies != 1 ||
		s.NextWake() != ending || s.headRepair(at+30*ms) != nil {
		t.Fatal("copy budget or timer")
	}
}
func TestNoHeadRepairWithoutProof(t *testing.T) {
	for name, reject := range map[string]func(*Sender){
		"off":      func(s *Sender) { s.control.opt.ProbeSparse = false },
		"host":     func(s *Sender) { s.SetHostBusy(true) },
		"queue":    func(s *Sender) { s.control.RTT = 104 * ms },
		"lateACK":  func(s *Sender) { s.control.path.lastAck = time.Second },
		"oldPN":    func(s *Sender) { s.highs[0] = s.headPN },
		"spent":    func(s *Sender) { s.Stats.RepairCopies = 13 },
		"consumed": func(s *Sender) { s.pop(s.activeAt(s.headPN)) },
		"lease":    func(s *Sender) { s.expiry = time.Second + 110*ms },
		"old":      func(s *Sender) { s.activeAt(s.headPN).first = -14 * time.Second },
		"late":     func(s *Sender) { s.control.next = s.control.path.lastAck + 60*ms },
		"covered":  func(s *Sender) { s.activeAt(s.headPN).redundant = true },
	} {
		t.Run(name, func(t *testing.T) {
			s := pressureHead()
			reject(s)
			if _, ok := s.headWake(); ok || s.headRepair(time.Second+178*ms) != nil {
				t.Fatal(name)
			}
		})
	}
	s := pressureHead()
	if s.headRepair(time.Second+300*ms) != nil || s.headPN != 0 {
		t.Fatal("stale wake")
	}
}
func TestPartialOutageNeedsFreshRetryACKs(t *testing.T) {
	s := timingFixture()
	c := &s.control
	c.opt.ProbeSparse = true
	c.MinRTT, c.RTT = 77*ms, 98*ms
	c.Window = 2
	for i := 0; i < 35; i++ {
		queueRetry(s, ms, 1)
	}
	at := time.Second
	c.path.lastAck = at - 18*ms
	s.rejoinACK(at, 1, 1, 80*ms)
	if !s.rejoin.debt || s.rejoin.proven {
		t.Fatal("no epoch")
	}
	for i := range 2 {
		now := at + time.Duration(50+85*i)*ms
		c.path.lastAck = now - 18*ms
		s.rejoinACK(now, 4, 3, 82*ms)
		s.restoreCredit()
		if i == 0 && c.Window != 2 {
			t.Fatal("instant boost")
		}
	}
	if c.Window != 3 || s.BacklogGrants() != 1 {
		t.Fatal(c.Window, s.BacklogGrants())
	}
	c.Window = 2
	s.rejoinACK(at+180*ms, 2, 0, 0)
	s.restoreCredit()
	if c.Window != 2 {
		t.Fatal("alias")
	}
	c.path.lastAck = at + 183*ms
	s.rejoinACK(at+210*ms, 5, 4, 100*ms)
	s.restoreCredit()
	if c.Window != 2 {
		t.Fatal("queue")
	}
	c.hostBusy = true
	s.rejoinACK(at+240*ms, 2, 2, 80*ms)
	if s.rejoin.proven || s.rejoin.debt {
		t.Fatal("pressure")
	}
}
func TestSparseArrivalKeepsBoundedDelayAfterOpening(t *testing.T) {
	for _, enable := range []bool{false, true} {
		opt := TimedRecovery()
		opt.ProbeSparse = enable
		r := NewReceiver(opt, time.Minute)
		r.active = true
		r.Stats.Received = 2000
		r.window.accept(2000)
		r.arrival = time.Second
		p := packet(Frame{Kind: Stream, Flow: 1, PN: 2001, Flags: 0, Data: make([]byte, Payload)})
		now := time.Second + 12*ms
		if err := r.Input(now, p.Bytes(), func(uint32, []byte, bool, bool) error { return nil }); err != nil {
			t.Fatal(err)
		}
		p.Release()
		if r.AckDue(now) != nil {
			t.Fatal("post-startup spacing must not force an immediate ACK", enable)
		}
		a := r.AckDue(now + 2*ms)
		if a == nil {
			t.Fatal("missing ACK", enable)
		}
		a.Release()
	}
}

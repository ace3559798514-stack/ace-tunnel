package transport

import (
	"testing"
	"time"
)

func scarceFixture() (*Sender, *outstanding) {
	s := timingFixture()
	c := &s.control
	c.opt.ProbeSparse = true
	c.Window, c.Loss = 20, .24
	c.RTT, c.MinRTT = 75*ms, 70*ms
	c.path.lastAck = time.Second
	s.Stats.Sent = 500
	o := queueRetry(s, time.Second, 5)
	o.first = ms
	o.owner = &job{ring: true, capacity: 512 * Payload, end: 128 * Payload, pos: 128 * Payload}
	return s, o
}
func TestScarceGapEvidence(t *testing.T) {
	disable := map[string]func(*Sender, *outstanding){
		"off":       func(s *Sender, o *outstanding) { s.control.opt.ProbeSparse = false },
		"host":      func(s *Sender, o *outstanding) { s.SetHostBusy(true) },
		"save":      func(s *Sender, o *outstanding) { s.control.conserve = true },
		"past":      func(s *Sender, o *outstanding) { s.control.path.lastAck -= 40 * ms },
		"empty":     func(s *Sender, o *outstanding) { s.control.path.lastAck = 0 },
		"future":    func(s *Sender, o *outstanding) { s.control.path.lastAck += 20 * ms },
		"queue":     func(s *Sender, o *outstanding) { s.control.RTT += 10 * ms },
		"loss":      func(s *Sender, o *outstanding) { s.control.Loss = .35 },
		"paid":      func(s *Sender, o *outstanding) { s.Stats.RepairCopies = 20; s.Stats.Sent = 520 },
		"rate":      func(s *Sender, o *outstanding) { s.lastScarceRepair = time.Second },
		"head":      func(s *Sender, o *outstanding) { o.frame.Offset = Payload },
		"small":     func(s *Sender, o *outstanding) { s.control.Window = 7 },
		"user":      func(s *Sender, o *outstanding) { o.owner.interactive = true },
		"retry":     func(s *Sender, o *outstanding) { o.retries = 3 },
		"session":   func(s *Sender, o *outstanding) { s.expiry = time.Second + 4*ms },
		"age":       func(s *Sender, o *outstanding) { o.first = time.Second - 15*time.Second },
		"different": func(s *Sender, o *outstanding) { o.frame.Kind = Datagram },
		"canceled":  func(s *Sender, o *outstanding) { s.pop(o) },
	}
	for name, change := range disable {
		t.Run(name, func(t *testing.T) {
			s, o := scarceFixture()
			s.scheduleRepair(time.Second, o)
			if s.repairs == nil {
				t.Fatal("missing queue")
			}
			change(s, o)
			if p := s.nextRepair(time.Second + 5*ms); p != nil || s.Stats.ScarceCopies != 0 {
				t.Fatal("released without evidence")
			}
		})
	}
}
func TestScarceGapPacesAndCancels(t *testing.T) {
	s, o := scarceFixture()
	at := time.Second
	s.scheduleRepair(at, o)
	if s.nextRepair(at+ms) != nil {
		t.Fatal("early")
	}
	sent, wire, next := s.Stats.Sent, s.Stats.WireBytes, s.control.next
	p := s.nextRepair(at + 5*ms)
	if p == nil {
		t.Fatal("missing")
	}
	p.Release()
	if s.Stats.Sent != sent+1 || s.Stats.WireBytes != wire+Header+1 || s.Stats.ScarceCopies != 1 || s.Stats.RepairCopies != 1 || s.control.next <= next || s.canTime(o, o.frame.PN) || o.retries != 5 {
		t.Fatal("debit or timing")
	}
	_, other := scarceFixture()
	if s.allowScarceRepair(at+50*ms, other) {
		t.Fatal("second same round")
	}
	s.control.path.lastAck = at + 80*ms
	if !s.allowScarceRepair(at+80*ms, other) {
		t.Fatal("new round")
	}
}
func TestGapFailureBudget(t *testing.T) {
	s, o := scarceFixture()
	o.retries = len(o.priorPN)
	end := s.lossDue(o)
	if p, e := s.produce(end); e != ErrTimeout || p != nil || s.Stats.TimeoutRetries != 1 {
		t.Fatal("retry budget", e)
	}
	f := s.LastDeliveryFailure()
	if f.Attempts != 13 || f.Head != 1 || f.SinceSend != end-o.sent || f.Age != end-o.first {
		t.Fatal(f)
	}
	s, o = scarceFixture()
	if p, e := s.produce(o.first + 15*time.Second); e != ErrTimeout || p != nil || s.Stats.TimeoutAge != 1 || s.LastDeliveryFailure().Age != 15*time.Second {
		t.Fatal("age budget", e)
	}
}

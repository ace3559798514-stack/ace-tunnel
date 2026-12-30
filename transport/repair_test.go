package transport

import (
	"bytes"
	"testing"
	"time"
)

func repairSeed() (*Sender, *outstanding) {
	p := Selective()
	p.GapRepair = true
	s := NewSender(p, time.Minute)
	s.control.Window = 3000
	s.control.MinRTT = 80 * time.Millisecond
	s.control.RTT = 82 * time.Millisecond
	s.control.Loss = .14
	s.active = true
	s.hello = true
	s.control.path.lastAck = time.Second
	s.sequence = 1024
	s.Stats.Sent = 1024
	o := s.fresh(Frame{Kind: Stream, Flow: 1, Data: []byte("reliable"), Flags: 1}, time.Second, nil)
	o.retries = 2
	pkt := s.send(o, time.Second)
	pkt.Release()
	s.scheduleRepair(time.Second, o)
	return s, o
}
func TestBoundedSpacedRepair(t *testing.T) {
	s, o := repairSeed()
	if s.nextRepair(time.Second) != nil || s.NextWake() != time.Second+4*time.Millisecond {
		t.Fatal("spacing")
	}
	before := s.control.next
	p := s.nextRepair(time.Second + 4*time.Millisecond)
	if p == nil {
		t.Fatal("no repair")
	}
	defer p.Release()
	f, e := Decode(p.Bytes())
	if e != nil || f.PN != o.frame.PN || !bytes.Equal(o.frame.Data, f.Data) || s.Stats.RepairCopies != 1 || len(s.index) != 1 || s.control.next <= before {
		t.Fatal("credit")
	}
	if s.nextRepair(time.Second+5*time.Millisecond) != nil {
		t.Fatal("repeated repair")
	}
}
func TestRepairCancel(t *testing.T) {
	for _, cancel := range []func(*Sender, *outstanding){
		func(s *Sender, o *outstanding) { s.pop(o); s.finish(o) },
		func(s *Sender, o *outstanding) { s.control.conserve = true },
		func(s *Sender, o *outstanding) { s.control.RTT = 150 * time.Millisecond },
		func(s *Sender, o *outstanding) { s.control.Loss = .30 },
		func(s *Sender, o *outstanding) { s.Stats.Sent = 4 },
	} {
		s, o := repairSeed()
		cancel(s, o)
		if s.nextRepair(time.Second+5*time.Millisecond) != nil {
			t.Fatal("repair despite cancellation")
		}
	}
}

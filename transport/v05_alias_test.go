package transport

import (
	"testing"
	"time"
)

func TestV05LateOriginalACKReleasesRetransmit(t *testing.T) {
	s := NewSender(Resilient(), time.Minute)
	s.hello = true
	s.active = true
	s.sequence = 1
	if _, e := s.Enqueue(make([]byte, Payload), false, false); e != nil {
		t.Fatal(e)
	}
	p, e := s.produce(0)
	if e != nil || p == nil {
		t.Fatal(e)
	}
	old := s.first.frame.PN
	p.Release()
	now := s.lossDue(s.first) + time.Millisecond
	p, e = s.produce(now)
	if e != nil || p == nil || s.first.frame.PN == old {
		t.Fatalf("retry missing %v", e)
	}
	p.Release()
	data := make([]byte, 17)
	data[0] = 1
	be.PutUint64(data[1:], old)
	be.PutUint64(data[9:], old)
	a := packet(Frame{Kind: Ack, PN: 1, Data: data})
	defer a.Release()
	if e = s.Feedback(now+time.Millisecond, a.Bytes()); e != nil {
		t.Fatal(e)
	}
	if !s.Done() || len(s.aliases) != 0 || s.Stats.LateACKs != 1 {
		t.Fatalf("late ACK did not release record: done=%v aliases=%d stats=%+v", s.Done(), len(s.aliases), s.Stats)
	}
	// Duplicate acknowledgement of the earlier transmission is harmless.
	if e = s.Feedback(now+2*time.Millisecond, a.Bytes()); e != nil || s.Stats.LateACKs != 1 {
		t.Fatal(e, s.Stats.LateACKs)
	}
}

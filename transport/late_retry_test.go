package transport

import (
	"testing"
	"time"
)

func newRetryFixture() *Sender {
	s := NewSender(Sustained(), time.Minute)
	s.hello, s.active, s.sequence = true, true, 1
	s.control.RTT, s.control.MinRTT = 75*ms, 73*ms
	s.control.Window = 40
	return s
}
func queueRetry(s *Sender, at time.Duration, retries int) *outstanding {
	o := s.fresh(Frame{Kind: Stream, Flow: 1, Flags: 1, Data: []byte("a")}, at, nil)
	o.retries = retries
	p := s.send(o, at)
	p.Release()
	return o
}
func TestSeparateRetryClocks(t *testing.T) {
	s := newRetryFixture()
	a := queueRetry(s, 0, 10)
	b := queueRetry(s, ms, 8)
	c := queueRetry(s, 2*ms, 6)
	d := queueRetry(s, 3*ms, 0)
	e := queueRetry(s, 4*ms, 6)
	s.control.path.lastAck = 69 * ms
	s.control.next = 8 * ms
	s.highs[2] = s.sequence + 5
	if s.oldestFlight() != a || s.held != 4 || s.first != d || s.countActive() != 5 {
		t.Fatal("track", s.held)
	}
	for _, o := range []*outstanding{d, c, e, b, a} {
		first, due := s.dueFlight()
		if first != o || s.NextWake() != due || due != s.lossDue(o) {
			t.Fatal("blocked", o.slow, first.slow, due)
		}
		if o.slow > 0 && due < o.sent+(75*ms<<o.slow) {
			t.Fatal("early retry")
		}
		s.pop(o)
		s.finish(o)
	}
	if !s.Done() || s.held != 0 || s.first != nil || s.last != nil || s.oldestFlight() != nil {
		t.Fatal("held after release")
	}
	if p := queueRetry(s, time.Second, 0); p.slow != 0 || s.held != 0 {
		t.Fatal("slot reuse")
	}
}

func TestLateAckWithOnlyParkedFrames(t *testing.T) {
	s := newRetryFixture()
	o := queueRetry(s, 0, 6)
	original := o.frame.PN
	now := s.NextWake()
	p, e := s.produce(now)
	if p == nil || e != nil {
		t.Fatal(e)
	}
	p.Release()
	if s.first != nil || s.held != 1 || s.activeAt(original) != nil || s.aliases[original] != o {
		t.Fatal("alias")
	}
	b := make([]byte, 17)
	b[0] = 1
	be.PutUint64(b[1:], original)
	be.PutUint64(b[9:], original)
	ack := packet(Frame{Kind: Ack, PN: 1, Data: b})
	defer ack.Release()
	if err := s.Feedback(now+ms, ack.Bytes()); err != nil {
		t.Fatal(err)
	}
	if s.held != 0 || len(s.aliases) != 0 || s.Stats.LateACKs != 1 || !s.Done() {
		t.Fatal("not retired")
	}
}
func TestParkedFramesKeepBudgets(t *testing.T) {
	for _, age := range []bool{false, true} {
		s := newRetryFixture()
		o := queueRetry(s, 14*time.Second+900*ms, 12)
		if age {
			o.first = 0
		}
		at := s.NextWake()
		if age && at != 15*time.Second {
			t.Fatal("age budget", at)
		}
		p, e := s.produce(at)
		if p != nil || e != ErrTimeout || (s.Stats.TimeoutAge == 1) != age || (s.Stats.TimeoutRetries == 1) == age {
			t.Fatal(age, at, p, e, s.Stats)
		}
	}
}

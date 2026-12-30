package transport

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestCreditAfterLostPrefix(t *testing.T) {
	testPrefix(t, Wide(), 8)
}
func TestSparsePrefix(t *testing.T) {
	testPrefix(t, Sparse(), 133)
}
func testPrefix(t *testing.T, opt Options, slots int) {
	// Lose a leading frame after reusing its slot and also drop one ACK.
	s := NewSender(opt, time.Minute)
	r := NewReceiver(opt, time.Minute)
	id, e := s.Begin(0, slots*Payload, false)
	if e != nil {
		t.Fatal(e)
	}
	src := make([]byte, (1<<20)+13)
	for i := range src {
		src[i] = byte(i/313 + i/1024)
	}
	var sent, received int
	dropped, missed, fin := false, false, false
	var now time.Duration
	sink := func(flow uint32, b []byte, last, datagram bool) error {
		end := received + len(b)
		if fin || flow != id || datagram || end > len(src) || !bytes.Equal(src[received:end], b) || last != (end == len(src)) {
			return ErrFrame
		}
		received = end
		fin = last
		return nil
	}
	write := func(batch [][]byte) error {
		for _, b := range batch {
			f, e := Decode(b)
			if e != nil {
				return e
			}
			if !dropped && f.Kind == Stream && f.Offset == uint64(slots*Payload) {
				dropped = true
				continue
			}
			if e = r.Input(now, b, sink); e != nil {
				return e
			}
		}
		return nil
	}
	for ; now < 30*time.Second && !s.Done(); now += 100 * time.Microsecond {
		if sent < len(src) {
			n := min(s.Credit(id), len(src)-sent)
			if n > 0 {
				if e = s.Append(now, id, src[sent:sent+n], sent+n == len(src)); e != nil {
					t.Fatal(e)
				}
				sent += n
			}
		}
		if _, e = s.WriteDue(now, write); e != nil {
			t.Fatal(e)
		}
		if a := r.AckDue(now); a != nil {
			if !missed && received >= 100*Payload {
				missed = true
			} else {
				e = s.Feedback(now, a.Bytes())
			}
			a.Release()
			if e != nil {
				t.Fatal(e)
			}
		}
	}
	if !s.Done() || !fin || received != len(src) || !missed || !dropped || s.Stats.Retransmits == 0 || s.queued != 0 || s.physical != 0 || s.jobs[0].records != nil || s.jobs[0].sparse != nil {
		t.Fatal(sent, received, now, s.Stats)
	}
}
func TestBatchFailureIsTerminal(t *testing.T) {
	s := NewSender(Wide(), time.Minute)
	failure := errors.New("cannot send")
	_, e := s.WriteDue(0, func([][]byte) error { return failure })
	if e != failure || s.Done() {
		t.Fatal("send failure")
	}
	if _, e = s.Begin(0, Payload, false); e != failure {
		t.Fatal(e)
	}
}

func TestSessionWriteFailure(t *testing.T) {
	b := new(Budget)
	s, e := NewWideSession(b, grant(), 0, Client)
	if e != nil {
		t.Fatal(e)
	}
	id, e := s.Begin(0, Payload, false)
	if e != nil {
		t.Fatal(e)
	}
	if s.Credit(id) != Payload || s.Append(0, id, []byte{9}, true) != nil {
		t.Fatal("fill")
	}
	failure := errors.New("stopped")
	_, e = s.WriteDue(0, func([][]byte) error { return failure })
	if e != failure || b.InUse() != 0 || s.Credit(id) != 0 || s.Drained() {
		t.Fatal(e)
	}
}

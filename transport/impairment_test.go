package transport

import (
	"errors"
	"testing"
	"time"
)

func TestRecoveryLimits(t *testing.T) {
	s := NewSender(FusedLane(), time.Minute)
	o := &outstanding{frame: Frame{Kind: Stream}, sent: time.Second, retries: 4}
	ordinary := s.lossDue(o)
	s.control.opt.ImpairedPath = true
	if got := s.lossDue(o); got >= ordinary || got < o.sent+100*time.Millisecond {
		t.Fatal("sparse deadline", got, ordinary)
	}
	if s.rescueCount(time.Second, o) != 0 {
		t.Fatal("copy without feedback")
	}
	s.control.path.lastAck = 900 * time.Millisecond
	for _, r := range []struct {
		retry int
		extra uint8
	}{{0, 0}, {1, 0}, {2, 1}, {3, 1}, {4, 2}, {6, 3}, {11, 3}} {
		o.retries = r.retry
		if got := s.rescueCount(time.Second, o); got != r.extra {
			t.Fatal(r, got)
		}
	}
	if s.rescueCount(time.Second*4, o) != 0 {
		t.Fatal("stale feedback")
	}
	s.control.hostBusy = true
	if s.rescueCount(time.Second, o) != 0 {
		t.Fatal("busy")
	}
	s.control.hostBusy = false
	s.control.MinRTT = 40 * time.Millisecond
	s.control.RTT = 120 * time.Millisecond
	if s.rescueCount(time.Second, o) != 0 {
		t.Fatal("queueing")
	}
}

func TestRecoveryChargesAndFailure(t *testing.T) {
	s := NewSender(FusedLane(), time.Minute)
	s.Stats.Sent = 150 // earned six+ optional copies
	batch := []*Packet{{}, {rescue: 1}, {rescue: 2}, {rescue: 3}}
	data := [][]byte{{0}, {1, 1}, {2, 2, 2}, {3, 3, 3, 3}}
	calls := 0
	write := func(rows [][]byte) error {
		calls++
		if len(rows) != 4-calls {
			t.Fatal("width", len(rows))
		}
		for _, row := range rows {
			if int(row[0]) < calls {
				t.Fatal("unwanted copy")
			}
		}
		return nil
	}
	if e := s.sendRescue(time.Second, batch, data, write); e != nil {
		t.Fatal(e)
	}
	if calls != 3 || s.Stats.WireBytes != 20 || s.Stats.RepairCopies != 6 || s.Stats.RetryBytes != 20 || s.ConfirmedBytes() != 0 || s.control.next <= 0 {
		t.Fatal(s.Stats)
	}
	fail := errors.New("unavailable")
	if e := s.sendRescue(time.Second, batch, data, func([][]byte) error { return fail }); e != fail || s.Stats.WireBytes != 20 {
		t.Fatal("failure not returned", e)
	}
}

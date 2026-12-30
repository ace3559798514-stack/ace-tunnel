package transport

import (
	"testing"
	"time"
)

func TestRecoveryCreditsCannotAccumulateAcrossQuietOrBusyPeriods(t *testing.T) {
	s, _ := repairSeed()
	s.Stats.Sent = 25_000_000
	if s.rescueBudget() != maxCopyBurst {
		t.Fatal("unlimited bank")
	}
	p := s.nextRepair(time.Second + 4*time.Millisecond)
	if p == nil {
		t.Fatal("ordinary repair not scheduled")
	}
	p.Release()
	rows := make([]*Packet, 16)
	data := make([][]byte, len(rows))
	for i := range rows {
		rows[i] = &Packet{rescue: 3}
		data[i] = []byte{1}
	}
	count := 0
	send := func(batch [][]byte) error { count += len(batch); return nil }
	for range 3 {
		if err := s.sendRescue(2*time.Second, rows, data, send); err != nil {
			t.Fatal(err)
		}
	}
	if count != maxCopyBurst-1 || s.rescueBudget() != 0 {
		t.Fatalf("inline and paced grants diverged: %d", count)
	}
	s.Stats.Sent += 24
	if s.rescueBudget() != 0 {
		t.Fatal("refilled early")
	}
	s.Stats.Sent++
	if s.rescueBudget() != 1 {
		t.Fatal("did not refill")
	}
	s.SetHostBusy(true)
	s.Stats.Sent += 25000
	if s.rescueBudget() != 0 {
		t.Fatal("busy budget")
	}
	s.SetHostBusy(false)
	if s.rescueBudget() != 1 {
		t.Fatal("only one earned credit may survive a busy interval")
	}
	if err := s.sendRescue(3*time.Second, rows, data, send); err != nil {
		t.Fatal(err)
	}
	s.SetHostBusy(true)
	s.SetHostBusy(false)
	if s.rescueBudget() != 0 {
		t.Fatal("pressure toggle made a free copy")
	}
	s.Stats.Sent += 25
	if s.rescueBudget() != 1 {
		t.Fatal("did not recover")
	}
}

func TestSameBatchDoesNotReserveTwice(t *testing.T) {
	s := NewSender(FusedLane(), time.Minute)
	s.packDirect = true
	s.control.opt.ImpairedPath = true
	s.control.path.lastAck = time.Second
	for i := 0; i < 2; i++ {
		o := s.fresh(Frame{Kind: Stream, Flow: 1, Flags: 1, Data: []byte("x")}, time.Second, nil)
		o.retries = 4
		p := s.send(o, time.Second)
		if (i == 0) != o.redundant || int(p.rescue) != 1-i {
			t.Fatalf("packet %d promised %d", i, p.rescue)
		}
		p.Release()
	}
}

func TestSparseRescueBudgetAndCPUProtection(t *testing.T) {
	s := NewSender(FusedLane(), time.Minute)
	s.Stats.Sent = 25
	s.control.path.lastAck = time.Second
	o := &outstanding{frame: Frame{Kind: Stream}, retries: 3}
	s.control.conserve = true
	if s.rescueCount(time.Second, o) != 0 {
		t.Fatal("conserve must forbid extra copies")
	}
	s.control.conserve = false
	batch := []*Packet{{rescue: 3}, {rescue: 3}, {rescue: 3}}
	data := [][]byte{{1}, {2}, {3}}
	sent := 0
	if err := s.sendRescue(time.Second, batch, data, func(rows [][]byte) error { sent += len(rows); return nil }); err != nil {
		t.Fatal(err)
	}
	if sent != 2 || s.Stats.RepairCopies != 2 || s.rescueBudget() != 0 {
		t.Fatalf("unbounded copies: %d/%d", sent, s.Stats.RepairCopies)
	}
	if err := s.sendRescue(time.Second, batch, data, func(rows [][]byte) error { t.Fatal("extra copy after cap"); return nil }); err != nil {
		t.Fatal(err)
	}
}

func TestImpairedTailKeepsMeasuredFloorAndFasterDeadline(t *testing.T) {
	for _, rtt := range []time.Duration{65 * time.Millisecond, 108 * time.Millisecond, 153 * time.Millisecond} {
		s := NewSender(FusedLane(), time.Minute)
		s.control.RTT = rtt
		s.control.MinRTT = rtt
		o := &outstanding{frame: Frame{Kind: Stream}, sent: time.Second, retries: 4}
		ordinary := s.lossDue(o)
		s.control.opt.ImpairedPath = true
		s.control.path.lastAck = o.sent - rtt
		repaired := s.lossDue(o)
		if repaired >= ordinary || repaired < o.sent+rtt {
			t.Fatalf("unsafe retry %s: %s vs %s", rtt, repaired, ordinary)
		}
		s.control.conserve = true
		if s.lossDue(o) != ordinary {
			t.Fatal("conserve changed recovery timer")
		}
		s.control.conserve = false
		s.control.hostBusy = true
		if s.lossDue(o) != ordinary {
			t.Fatal("busy host changed recovery timer")
		}
		t.Logf("RTT=%s retry from %s to %s", rtt, ordinary-o.sent, repaired-o.sent)
	}
}

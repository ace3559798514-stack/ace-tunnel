package transport

import (
	"bytes"
	"math"
	"math/rand"
	"testing"
	"time"
)

func grant() Lease { return Lease{Binding{7, 9}, 1, 100 * ms, false} }
func freshSession(t *testing.T, b *Budget) *Session {
	s, e := NewSession(b, grant(), 0, Client)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(s.Close)
	return s
}
func TestBudgetAndCutoff(t *testing.T) {
	b := new(Budget)
	var all []*Session
	count := PayloadBudget / reserve
	for i := 0; i < count; i++ {
		all = append(all, freshSession(t, b))
	}
	if _, e := NewSession(b, grant(), 0, Client); e != ErrFull {
		t.Fatal(e)
	}
	if e := all[0].SetPressure(ms, Classify(98, Normal)); e != ErrCutoff {
		t.Fatal(e)
	}
	if e := all[0].SetPressure(2*ms, Normal); e != ErrCutoff {
		t.Fatal("revived")
	}
	if _, open := all[0].NextWake(); open {
		t.Fatal("wake on cutoff")
	}
	if b.InUse() != int64((count-1)*reserve) {
		t.Fatal(b.InUse())
	}
	for _, s := range all {
		s.Close()
		s.Close()
	}
	if b.InUse() != 0 {
		t.Fatal("reservation leak")
	}
}
func TestPressureKeepsLease(t *testing.T) {
	b := new(Budget)
	s := freshSession(t, b)
	if Classify(89.99, Normal) != Normal || Classify(90, Normal) != Conserve || Classify(97.99, Normal) != Conserve || Classify(math.NaN(), Conserve) != Conserve {
		t.Fatal("wrong thresholds")
	}
	for i := 1; i < 99; i++ {
		if e := s.SetPressure(time.Duration(i)*ms, Conserve); e != nil {
			t.Fatal(e)
		}
	}
	if s.Stats().LeaseUntil != 100*ms {
		t.Fatal("invented lease")
	}
	l := grant()
	l.Revision++
	l.Until = time.Second
	wrong := l
	wrong.Generation++
	if s.Renew(98*ms, wrong) != ErrState || s.Renew(98*ms, l) != nil || s.Renew(99*ms, l) != ErrState {
		t.Fatal("renewal")
	}
	if e := s.SetPressure(101*ms, Normal); e != nil {
		t.Fatal(e)
	}
	l.Revision++
	l.Revoked = true
	if s.Renew(102*ms, l) != ErrRevoked {
		t.Fatal("ignored revocation")
	}
	s = freshSession(t, b)
	if s.SetPressure(ms, Conserve) != nil || s.Renew(100*ms, l) != ErrExpired {
		t.Fatal("expired grant")
	}
}
func TestBitmapWrapAndGaps(t *testing.T) {
	var w replayWindow
	m := map[uint64]bool{}
	var top uint64
	rng := rand.New(rand.NewSource(5))
	for i := 0; i < 50000; i++ {
		p := top + 1
		if i%7 == 0 {
			p += uint64(rng.Intn(10000))
		} else if i%3 == 0 && top > 10000 {
			p -= uint64(rng.Intn(10000))
		}
		want := !m[p] && (p > top || top-p < history)
		if w.accept(p) != want || w.accept(p) {
			t.Fatal(i, p, top)
		}
		top = max(top, p)
		m[p] = true
	}
}
func TestAdaptiveLaneBudget(t *testing.T) {
	var a Advisor
	w := Window{Backlog: true, NewFlows: true, Authorized: true, Fresh: true, Comparable: true, HostCPU: 42, Goodput: 100, P95ms: 25, CPUPerGiB: 1}
	step := func(n int, why string) {
		t.Helper()
		w.At += 5 * time.Second
		d := a.Observe(w)
		if d.Lanes != n || d.Reason != why {
			t.Fatal(d, w)
		}
	}
	step(1, "single-first")
	w.SinglePassed = true
	step(1, "observe")
	step(1, "observe")
	step(2, "probe")
	w.Goodput = 115
	step(2, "probe")
	step(2, "keep")
	w.HostCPU = 91
	step(1, "pressure")
	w.HostCPU = 40
	step(1, "cooldown")
	w.NetworkChanged = true
	step(1, "reset")
	w.NetworkChanged = false
	w.Fresh = false
	step(1, "pressure")
	w.Fresh = true
	w.Emergency = true
	step(0, "stop")
}
func TestDuplexAndConserve(t *testing.T) {
	b := new(Budget)
	a := freshSession(t, b)
	c, err := NewSession(b, grant(), 0, Server)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	src := bytes.Repeat([]byte("ACE"), 25000)
	var got bytes.Buffer
	var dgr bool
	if _, e := a.OpenStream(0, src, false); e != nil {
		t.Fatal(e)
	}
	if id, e := c.SendDatagram(0, []byte("test")); e != nil || id != 2 {
		t.Fatal(e)
	}
	sink := func(_ uint32, d []byte, _ bool, dg bool) error {
		if dg {
			if dgr || string(d) != "test" {
				t.Fatal("datagram")
			}
			dgr = true
		} else {
			got.Write(d)
		}
		return nil
	}
	var batch [MaxBatch]*Packet
	for now := time.Duration(0); now < 100*ms; now += 100 * time.Microsecond {
		for _, pair := range [][2]*Session{{a, c}, {c, a}} {
			s, r := pair[0], pair[1]
			if e := s.SetPressure(now, Conserve); e != nil {
				t.Fatal(e)
			}
			n, e := s.Poll(now, batch[:])
			if e != nil {
				t.Fatal(e)
			}
			for _, p := range batch[:n] {
				e = r.Input(now, p.Bytes(), sink)
				p.Release()
				if e != nil {
					t.Fatal(e)
				}
			}
		}
		if a.Drained() && c.Drained() {
			break
		}
	}
	if !a.Drained() || !c.Drained() || !dgr || !bytes.Equal(got.Bytes(), src) || a.Stats().Model.ActiveFlows != 1 {
		t.Fatal("incomplete")
	}
}

func TestBatchInputAndRejection(t *testing.T) {
	s := freshSession(t, new(Budget))
	if _, e := s.InputBatch(0, make([][]byte, MaxBatch), nil); e != ErrFull {
		t.Fatal(e)
	}
	peer := freshSession(t, new(Budget))
	var batch [MaxBatch]*Packet
	n, e := peer.Poll(0, batch[:])
	if e != nil || n != 1 {
		t.Fatal(e)
	}
	defer batch[0].Release()
	sink := func(_ uint32, _ []byte, _ bool, _ bool) error { return nil }
	records := [][]byte{batch[0].Bytes(), batch[0].Bytes()}
	if n, e = s.InputBatch(ms, records, sink); e != nil || n != 2 || s.Stats().Received.Duplicates != 1 {
		t.Fatal(n, e)
	}
	if n, e = s.InputBatch(ms, [][]byte{{}}, sink); e != ErrFrame || n != 0 {
		t.Fatal(n, e)
	}
}

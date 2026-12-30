package transport

import (
	"math/rand"
	"testing"
	"time"
)

// Reference keeps the original index arithmetic independent of the hot path.
func (s *Sender) scanJobV92() *job {
	n := len(s.jobs)
	if n == 0 {
		return nil
	}
	if n == 1 {
		if s.jobs[0].pos < s.jobs[0].end {
			return s.jobs[0]
		}
		return nil
	}
	urgent := s.turn%4 != 3
	for pass := 0; pass < 2; pass++ {
		origin, span, cursor := 0, n, &s.cursor
		if urgent {
			cursor = &s.urgent
		} else if s.control.opt.DynamicFlows {
			origin = int(s.now/max(s.control.RTT, time.Millisecond)) % n
			span = min(n, s.control.ActiveFlows)
		}
		for i := 0; i < n; i++ {
			idx := (origin + (*cursor+i)%span) % n
			if i >= span {
				idx = (origin + i) % n
			}
			j := s.jobs[idx]
			if j.interactive == urgent && j.pos < j.end {
				*cursor = (idx - origin + n + 1) % span
				s.turn++
				return j
			}
		}
		urgent = !urgent
	}
	return nil
}

func TestPickerMatchesReference(t *testing.T) {
	for _, dynamic := range []bool{false, true} {
		for _, mix := range []int{0, 1, 3, 8} {
			rng := rand.New(rand.NewSource(39 + int64(mix)))
			o := FusedLane()
			o.DynamicFlows = dynamic
			a, b := NewSender(o, time.Hour), NewSender(o, time.Hour)
			for step := 0; step < 18000; step++ {
				if step%280 == 0 && len(a.jobs) < MaxFlows {
					j := &job{interactive: rng.Intn(8) < mix, end: rng.Intn(29)}
					a.jobs = append(a.jobs, j)
					b.jobs = append(b.jobs, j)
				}
				if step%11 == 0 {
					j := a.jobs[rng.Intn(len(a.jobs))]
					j.end += rng.Intn(14) + 1
					if j.interactive {
						a.picker.maybeUrgent = true
					}
				}
				if step%31 == 0 {
					a.now += time.Duration(1+rng.Intn(105)) * time.Millisecond
					b.now = a.now
				}
				if step%43 == 0 {
					a.control.RTT = time.Duration(1+rng.Intn(250)) * time.Millisecond
					b.control.RTT = a.control.RTT
				}
				if step%17 == 0 {
					a.control.ActiveFlows = 1 + rng.Intn(8)
					b.control.ActiveFlows = a.control.ActiveFlows
				}
				got, want := a.selectJob(), b.scanJobV92()
				if got != want || a.turn != b.turn || a.cursor != b.cursor || a.urgent != b.urgent {
					t.Fatal("selection changed", step, dynamic, mix)
				}
				if got != nil {
					got.pos++
				}
			}
		}
	}
}
func TestAppendAwakensUrgentQueue(t *testing.T) {
	s := NewSender(FusedLane(), time.Minute)
	_, e := s.Begin(0, Payload*5, false)
	if e != nil {
		t.Fatal(e)
	}
	id, e := s.Begin(0, Payload*5, true)
	if e != nil {
		t.Fatal(e)
	}
	if s.selectJob() != nil || s.picker.maybeUrgent {
		t.Fatal("expected idle")
	}
	if e := s.Append(0, id, []byte("urgent"), true); e != nil {
		t.Fatal(e)
	}
	if j := s.selectJob(); j == nil || j.id != id {
		t.Fatal("urgent job skipped")
	}
}
func BenchmarkDownloadPicker(b *testing.B) {
	for _, k := range []int{2, 4, 8} {
		for _, current := range []bool{false, true} {
			label := "old"
			if current {
				label = "new"
			}
			b.Run(label+string(rune('0'+k)), func(b *testing.B) {
				o := FusedLane()
				s := NewSender(o, time.Minute)
				for i := 0; i < k; i++ {
					s.jobs = append(s.jobs, &job{end: 1})
				}
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if i%28 == 0 {
						s.now += time.Millisecond
					}
					if current {
						_ = s.selectJob()
					} else {
						_ = s.scanJobV92()
					}
				}
			})
		}
	}
}

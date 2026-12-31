package transport

import (
	"bytes"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

type sparseHistory struct {
	preWindow       int
	burst           time.Duration
	retries, copies uint64
}

type sparseTraffic struct {
	requests, drop, dropACK int
	gap                     time.Duration
	jitter                  bool
	delayStep               time.Duration
}

// One long-lived, ring-fed stream. A short request every two seconds for
// two minutes, followed by a burst on that same connection. Only application
// enqueue times are external. Polling, retransmits and ACKs use real wakes.
func runSparseHistory(t *testing.T, seed, drop, burst int, impaired, disableIdle bool) sparseHistory {
	return (sparseTraffic{requests: 60, gap: 2 * time.Second, drop: drop, dropACK: drop}).run(t, seed, burst, impaired, disableIdle)
}

func (tr sparseTraffic) run(t *testing.T, seed, burst int, impaired, disableIdle bool) sparseHistory {
	t.Helper()
	opt := FusedLane()
	opt.ImpairedPath = impaired
	rcv := Sustained()
	rcv.ProbeSparse, rcv.RelaxACK = true, true
	s, r := NewSender(opt, 5*time.Minute), NewReceiver(rcv, 5*time.Minute)
	id, err := s.Begin(0, max(288, 2*burst)*Payload, false)
	if err != nil {
		t.Fatal(err)
	}
	tx := rand.New(rand.NewPCG(11351, uint64(seed)))
	rx := rand.New(rand.NewPCG(21493, uint64(seed)))
	singles, gap := tr.requests, tr.gap
	start := time.Duration(singles) * gap
	timing := rand.New(rand.NewPCG(67128, uint64(seed)))
	arrive := func(q []arriving, at time.Duration, b []byte) []arriving {
		if tr.jitter {
			at += time.Duration(timing.IntN(6)) * time.Millisecond
			if len(q) > 0 {
				at = max(at, q[len(q)-1].at)
			}
		}
		return append(q, arriving{at, bytes.Clone(b)})
	}
	var result sparseHistory
	var forward, reverse []arriving
	var now time.Duration
	var scratch [MaxWire]byte
	var written, received int
	var lostOne bool
	receive := func(flow uint32, b []byte, last, datagram bool) error {
		if flow != id || last || datagram || len(b) != Payload || int(be.Uint64(b)) != received || b[OrderedHeader] != byte(received) {
			t.Fatal("unordered or duplicate delivery", received)
		}
		received++
		return nil
	}
	sendACK := func() {
		if a := r.AckDue(now); a != nil {
			if rx.IntN(100) >= tr.dropACK {
				reverse = arrive(reverse, now+35*time.Millisecond, a.Bytes())
			}
			a.Release()
		}
	}
	for turns := 0; now < 4*time.Minute && turns < 10000; turns++ {
		for len(reverse) > 0 && reverse[0].at <= now {
			if disableIdle {
				// Restore the original blackout policy with the same PRNG seeds.
				s.control.delivery.idleSent = 0
			}
			if err := s.Feedback(now, reverse[0].raw); err != nil {
				t.Fatal(err)
			}
			reverse = reverse[1:]
		}
		if s.ConfirmedBytes() == uint64((singles+burst)*Payload) {
			if received != singles+burst {
				t.Fatal("incomplete delivery")
			}
			result.burst = now - start
			result.retries, result.copies = s.Stats.Retransmits, s.Stats.RepairCopies
			return result
		}
		for len(forward) > 0 && forward[0].at <= now {
			if err := r.Input(now, forward[0].raw, receive); err != nil {
				t.Fatal(err)
			}
			forward = forward[1:]
			sendACK()
		}
		sendACK()
		// The simulated event loop can wake up to one tick late.
		if written <= singles && now >= time.Duration(written)*gap {
			n := 1
			if written == singles {
				result.preWindow = int(s.Model().Window)
				n = burst
			}
			for range n {
				if err := s.AppendNumbered(now, id, uint64(written), []byte{byte(written)}); err != nil {
					t.Fatal(err)
				}
				written++
			}
		}
		_, err := s.WritePackedDue(now, func(rows [][]byte) error {
			for _, row := range rows {
				if tr.drop == -1 && written == 3 && !lostOne {
					lostOne = true
					continue
				}
				if tx.IntN(100) < tr.drop {
					continue
				}
				clear(scratch[:PackedHeadroom])
				x := scratch[PackedHeadroom : PackedHeadroom+len(row)]
				copy(x, row)
				b, err := ExpandPackedRecord(scratch[:], x)
				if err != nil {
					t.Fatal(err)
				}
				delay := 36 * time.Millisecond
				if now >= start-6*gap {
					delay += tr.delayStep
				}
				forward = arrive(forward, now+delay, b)
			}
			return nil
		})
		if err != nil {
			t.Fatal(seed, tr, burst, now, err)
		}
		next := min(s.NextWake(), r.NextWake())
		if written <= singles {
			next = min(next, time.Duration(written)*gap)
		}
		if len(forward) > 0 {
			next = min(next, forward[0].at)
		}
		if len(reverse) > 0 {
			next = min(next, reverse[0].at)
		}
		now = max(now+100*time.Microsecond, next)
	}
	t.Fatal("stalled", seed, tr, written, received, now)
	return result
}

// A path change late in a sparse session used to pin the sender to two
// records. The larger step also tests late original ACKs following a retry.
func TestSparsePathStep(t *testing.T) {
	for _, d := range []time.Duration{15 * time.Millisecond, 50 * time.Millisecond, 95 * time.Millisecond} {
		tr := sparseTraffic{requests: 40, gap: 2 * time.Second, delayStep: d}
		for seed := 0; seed < 4; seed++ {
			r := tr.run(t, seed, 220, true, false)
			if r.burst > 6*time.Second {
				t.Fatalf("step=%s seed=%d outstanding window=%d burst=%s retries=%d", d, seed, r.preWindow, r.burst, r.retries)
			}
		}
	}
}

func TestSparseAsymmetric(t *testing.T) {
	// Use different data/ACK losses in each direction and add up to 5ms
	// jitter per leg. Continuous application traffic must not look idle.
	for _, impaired := range []bool{false, true} {
		for _, loss := range [][2]int{{6, 12}, {12, 6}} {
			tr := sparseTraffic{drop: loss[0], dropACK: loss[1], jitter: true}
			for _, continuous := range []bool{false, true} {
				tr.requests, tr.gap = 60, 2*time.Second
				if continuous {
					tr.requests, tr.gap = 264, time.Second/24
				}
				var old, current []time.Duration
				var oldRetry, newRetry uint64
				for seed := range 64 {
					a := tr.run(t, seed, 32, impaired, true)
					b := tr.run(t, seed, 32, impaired, false)
					if continuous && a != b {
						t.Fatal("continuous stream changed", seed, tr, a, b)
					}
					old, current = append(old, a.burst), append(current, b.burst)
					oldRetry, newRetry = oldRetry+a.retries, newRetry+b.retries
				}
				slices.Sort(old)
				slices.Sort(current)
				t.Logf("impaired=%v data/ACK loss=%v continuous=%v p50=%v->%v p95=%v->%v retries=%d->%d",
					impaired, loss, continuous, old[32], current[32], old[60], current[60], oldRetry, newRetry)
				if !continuous && current[32] >= old[32] {
					t.Fatal("asymmetric loss prevented restart", tr)
				}
			}
		}
	}
}

func TestSparseHistory(t *testing.T) {
	for _, impaired := range []bool{false, true} {
		for _, burst := range []int{8, 32, 128} {
			clean := runSparseHistory(t, 0, 0, burst, impaired, false)
			if old := runSparseHistory(t, 0, 0, burst, impaired, true); clean != old {
				t.Fatal("stable connection changed", clean, old)
			}
			// -1 drops exactly the third request once. All subsequent packets arrive.
			old := runSparseHistory(t, 0, -1, burst, impaired, true)
			v := runSparseHistory(t, 0, -1, burst, impaired, false)
			if old.preWindow != 2 || v.preWindow != 10 || v.burst >= old.burst ||
				v.retries != old.retries || v.copies != old.copies {
				t.Fatal("sparse restart", impaired, burst, old, v)
			}
			t.Logf("impaired=%v burst=%d clean=%v isolated loss old=%v new=%v", impaired, burst, clean.burst, old.burst, v.burst)
		}
	}
}

func TestSparseIdleComparison(t *testing.T) {
	const count = 256
	for _, impaired := range []bool{false, true} {
		for _, drop := range []int{6, 9, 12} {
			var oldMedian, oldP95 time.Duration
			var oldRetries int
			for _, disable := range []bool{true, false} {
				var d []time.Duration
				var retries, copies, minWin, above1s, above2s int
				for seed := range count {
					v := runSparseHistory(t, seed, drop, 32, impaired, disable)
					d = append(d, v.burst)
					if v.preWindow == 2 {
						minWin++
					}
					if v.burst > time.Second {
						above1s++
					}
					if v.burst > 2*time.Second {
						above2s++
					}
					retries += int(v.retries)
					copies += int(v.copies)
				}
				slices.Sort(d)
				if disable {
					oldMedian, oldP95, oldRetries = d[count/2], d[count*95/100], retries
				} else if d[count/2] >= oldMedian || d[count*95/100] > oldP95 || retries > oldRetries {
					t.Errorf("no recovery or excessive retransmission at %d%%, impaired=%v", drop, impaired)
				}
				t.Logf("impaired=%v loss=%d old=%v collapsed=%d/%d p50=%v p95=%v p99=%v max=%v retries=%d copies=%d >1s=%d >2s=%d",
					impaired, drop, disable, minWin, count, d[count/2], d[count*95/100], d[count*99/100], d[count-1], retries, copies, above1s, above2s)
			}
		}
	}
}

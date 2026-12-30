//go:build compactpayload && nativecover

package transport

import (
	"bytes"
	"math/rand/v2"
	"testing"
	"time"
)

type traceResult struct {
	elapsed                   time.Duration
	sent, retry, copies, wire uint64
	progress                  int
	failure                   DeliveryFailure
}
type arriving struct {
	at  time.Duration
	raw []byte
}

func returnTrace(t *testing.T, seed int, drop, dropACK int, impaired bool, n int) (traceResult, error) {
	t.Helper()
	sopt := FusedLane()
	sopt.ImpairedPath = impaired
	recv := Sustained()
	recv.ProbeSparse, recv.RelaxACK = true, true
	s, r := NewSender(sopt, 2*time.Minute), NewReceiver(recv, 2*time.Minute)
	id, e := s.Begin(0, 288*Payload, false)
	if e != nil {
		t.Fatal(e)
	}
	original := make([]byte, n*OrderedData)
	for i := range original {
		original[i] = byte((i*3917 + i/127) % 251)
	}
	if e = s.AppendNumbered(0, id, 0, original); e != nil {
		t.Fatal(e)
	}
	forward := rand.New(rand.NewPCG(987654321, uint64(seed)))
	reverse := rand.New(rand.NewPCG(123456789, uint64(seed)))
	var q []arriving
	var delivered int
	receive := func(stream uint32, b []byte, last, datagram bool) error {
		if len(b) != Payload || !bytes.Equal(b[OrderedHeader:], original[delivered:delivered+OrderedData]) {
			t.Fatal("invalid delivered bytes")
		}
		delivered += OrderedData
		return nil
	}
	var now time.Duration
	result := func(e error) (traceResult, error) {
		return traceResult{now, s.Stats.Sent, s.Stats.Retransmits, s.Stats.RepairCopies, s.Stats.WireBytes, delivered, s.LastDeliveryFailure()}, e
	}
	var scratch [MaxWire]byte
	for turns := 0; now < 90*time.Second && turns < 100000; turns++ {
		for len(q) > 0 && q[0].at <= now {
			a := q[0]
			q = q[1:]
			if e := s.Feedback(now, a.raw); e != nil {
				t.Fatal(e)
			}
		}
		if s.ConfirmedBytes() == uint64(n*Payload) {
			if delivered != len(original) {
				t.Fatal("receipt without delivery")
			}
			return result(nil)
		}
		ack := func() {
			if a := r.AckDue(now); a != nil {
				if reverse.IntN(100) >= dropACK {
					q = append(q, arriving{now + 40*time.Millisecond, bytes.Clone(a.Bytes())})
				}
				a.Release()
			}
		}
		ack()
		_, e = s.WritePackedDue(now, func(rows [][]byte) error {
			for _, b := range rows {
				if forward.IntN(100) < drop {
					continue
				}
				clear(scratch[:PackedHeadroom])
				x := scratch[PackedHeadroom : PackedHeadroom+len(b)]
				copy(x, b)
				raw, e := ExpandPackedRecord(scratch[:], x)
				if e != nil {
					t.Fatal(e)
				}
				if e = r.Input(now, raw, receive); e != nil {
					t.Fatal(e)
				}
				ack()
			}
			return nil
		})
		if e != nil {
			return result(e)
		}
		wake := min(s.NextWake(), r.NextWake())
		if len(q) > 0 {
			wake = min(q[0].at, wake)
		}
		now = max(now+100*time.Microsecond, wake)
	}
	return result(ErrTimeout)
}
func TestReturnTrace(t *testing.T) {
	for _, loss := range [][2]int{{0, 0}, {20, 0}, {55, 0}, {80, 0}, {0, 80}, {80, 2}, {100, 0}} {
		for _, mode := range []bool{false, true} {
			var passed int
			var ms, wire, failed int64
			for seed := range 16 {
				r, e := returnTrace(t, seed, loss[0], loss[1], mode, 100)
				if e == nil {
					passed++
					ms += r.elapsed.Milliseconds()
					wire += int64(r.wire)
				} else {
					if e != ErrTimeout {
						t.Fatal(loss, mode, seed, e)
					}
					failed += int64(r.progress)
					if seed == 0 {
						t.Logf("loss=%v mode=%v example failure %+v", loss, mode, r)
					}
				}
			}
			t.Logf("loss=%v mode=%v completed=%d/16 mean=%dms wirePct=%d failed-progress=%d", loss, mode, passed, ms/int64(max(1, passed)), wire/int64(max(1, passed)*OrderedData), failed/int64(max(1, 16-passed)))
			if loss[0] == 100 && passed != 0 || loss[0] == 0 && loss[1] == 0 && passed != 16 {
				t.Fatal("trace invariant")
			}
		}
	}
}

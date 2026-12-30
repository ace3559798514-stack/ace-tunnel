//go:build nativecover && compactpayload

package transport

import (
	"sort"
	"testing"
	"time"
)

// Exercise the sender, loss timer, ACKs and ordered receiver with return
// traffic losses and different message sizes. This is a deterministic
// simulation, not a throughput estimate or an end-to-end connection.
func TestUDPReturnLatency(t *testing.T) {
	for _, loss := range []int{0, 14, 23, 37} {
		for _, size := range []int{5, 100} {
			var d []int
			var retries, wire int64
			const count = 72
			for i := 0; i < count; i++ {
				v, e := returnTrace(t, i, loss, 0, true, size)
				if e != nil && (e != ErrTimeout || loss < 30) {
					t.Fatal(loss, size, i, e)
				}
				if e != nil {
					d = append(d, 15000)
					continue
				}
				d = append(d, int(v.elapsed/time.Millisecond))
				wire += int64(v.wire)
				retries += int64(v.retry)
			}
			sort.Ints(d)
			t.Logf("loss=%d frames=%d median=%d p95=%d max=%d retry=%d bytes=%d", loss, size, d[count/2], d[count*95/100], d[count-1], retries, wire)
		}
	}
}

func TestSparseTimingDoesNotOverridePressureOrSilence(t *testing.T) {
	s := NewSender(FusedLane(), time.Minute)
	c := &s.control
	c.opt.ImpairedPath = true
	c.RTT, c.MinRTT, c.Jitter = 78*time.Millisecond, 75*time.Millisecond, 60*time.Millisecond
	o := &outstanding{frame: Frame{Kind: Stream}, sent: time.Second}
	silent := s.lossDue(o)
	c.path.lastAck = 980 * time.Millisecond
	if due := s.lossDue(o) - o.sent; due < c.RTT || due > 110*time.Millisecond {
		t.Fatal("no sparse recovery", due)
	}
	c.hostBusy = true
	if s.lossDue(o) != silent {
		t.Fatal("bypassed pressure")
	}
	c.hostBusy = false
	c.path.lastAck = time.Millisecond
	if s.lossDue(o) != silent {
		t.Fatal("stale feedback")
	}
	c.path.lastAck = time.Second
	c.RTT = 180 * time.Millisecond
	if s.lossDue(o)-o.sent != c.rto() {
		t.Fatal("growing queue")
	}
}

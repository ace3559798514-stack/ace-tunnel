//go:build compactpayload && nativecover

package transport

import "testing"

func TestEveningDownlinkTrace(t *testing.T) {
	for _, loss := range []int{0, 8, 12, 18, 29} {
		var baseline, candidate int
		for _, mode := range []bool{false, true} {
			var passed, totalMS, retry, wire int64
			for seed := range 12 {
				got, e := returnTrace(t, seed, loss, 0, mode, 100)
				if e == nil {
					passed++
					totalMS += got.elapsed.Milliseconds()
					retry += int64(got.retry)
					wire += int64(got.wire)
				} else if e != ErrTimeout {
					t.Fatal(e)
				}
			}
			t.Logf("downlinkLoss=%d%% recovery=%v complete=%d/12 meanMs=%d retries=%d wireBytes=%d", loss, mode, passed, totalMS/max(1, passed), retry/max(1, passed), wire/max(1, passed))
			if mode {
				candidate = int(passed)
			} else {
				baseline = int(passed)
			}
		}
		if candidate < baseline || (loss == 0 && candidate != 12) {
			t.Fatalf("completion regressed at %d%%: %d -> %d", loss, baseline, candidate)
		}
	}
}

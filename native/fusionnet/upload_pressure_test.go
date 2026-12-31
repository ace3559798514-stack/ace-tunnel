package fusionnet

import (
	"testing"
	"time"
)

type lanePressure struct {
	inbound, outbound bool
}

func (q *lanePressure) ReceiveBlocked(time.Time) bool { return q.inbound }
func (q *lanePressure) UploadBacklogged() bool        { return q.outbound }

func TestClientUploadPressure(t *testing.T) {
	var a laneLoad
	hot, cool, spare := &lanePressure{outbound: true}, &lanePressure{}, &lanePressure{}
	a.quality = []receiveQuality{hot, cool, spare}
	a.active[0], a.active[1] = 1, 2
	check := func(want int, control bool) {
		t.Helper()
		got, release := a.acquire(3, control)
		release()
		release()
		if got != want {
			t.Fatalf("control=%v lane=%d want=%d", control, got, want)
		}
		if a.active[0] != 1 || a.active[1] != 2 || a.active[2] != 0 || a.packets[0]+a.packets[1]+a.packets[2] != 0 {
			t.Fatal("live lease changed")
		}
	}
	check(1, false)
	check(2, true)
	cool.inbound = true
	check(2, true)
	check(2, false)
	spare.outbound = true
	// No new route or replay when all paths lag. Preserve existing balancing.
	check(0, false)
	check(2, true)
	hot.outbound = false
	check(0, false)
	check(0, true)
}

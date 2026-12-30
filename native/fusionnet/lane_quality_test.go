package fusionnet

import (
	"testing"
	"time"
)

type syntheticDelay bool

func (f syntheticDelay) ReceiveBlocked(time.Time) bool { return bool(f) }

func TestTCPPassiveOpenAndDNSDistribution(t *testing.T) {
	// TLS streams have no datagram gap estimator.
	var a laneLoad
	one, first := a.acquire(2, true)
	two, second := a.acquire(2, true)
	if one != 0 || two != 1 || a.peak != 0 {
		t.Fatal("DNS concentrated on one lane", one, two, a.peak)
	}
	first()
	first()
	second()
	if a.packets[0] != 0 || a.packets[1] != 0 {
		t.Fatal("leaked DNS association")
	}
	now := time.Now()
	a.opening(0, now.Add(-time.Second))
	for _, control := range []bool{true, false} {
		i, free := a.acquire(2, control)
		free()
		if i != 1 {
			t.Fatal("queued behind an unconfirmed stream", control, i)
		}
	}
	a.opened(0, now.Add(-time.Second), false)
	if a.choose(2, 2, time.Now()) != 1 || a.choose(2, 2, time.Now().Add(3*time.Second)) != 0 {
		t.Fatal("temporary hold lost")
	}
	a.opening(1, now.Add(-time.Second))
	if a.choose(2, 2, time.Now()) != 0 {
		t.Fatal("no balanced fallback")
	}
	a.opened(1, now.Add(-time.Second), false)
	a.opening(0, time.Now())
	a.opened(0, time.Now(), true)
	if a.choose(2, 2, time.Now()) != 0 || a.pending[0] != 0 || a.pending[1] != 0 {
		t.Fatal("recovery")
	}
}

func TestUDPPassiveLaneHealth(t *testing.T) {
	ok, bad := syntheticDelay(false), syntheticDelay(true)
	a := laneLoad{quality: []receiveQuality{bad, ok, bad}}
	for _, control := range []bool{true, false} {
		i, done := a.acquire(3, control)
		if i != 1 {
			t.Fatal("new flow behind gap", i)
		}
		done()
	}
	a.quality = []receiveQuality{bad, bad, ok}
	i, done := a.acquire(3, false)
	if i != 2 {
		t.Fatal("verified third lane unusable", i)
	}
	done()
	a.quality = []receiveQuality{bad, bad, bad}
	i, done = a.acquire(3, false)
	if i != 0 {
		t.Fatal("all impaired should balance", i)
	}
	done()
	a.quality = []receiveQuality{ok, ok, ok}
	start := time.Now().Add(-time.Second)
	a.opening(0, start)
	if a.choose(2, 3, time.Now()) != 1 {
		t.Fatal("stalled open reused")
	}
	a.opened(0, start, false)
	if a.choose(2, 3, time.Now()) != 1 || a.choose(2, 3, time.Now().Add(3*time.Second)) != 0 {
		t.Fatal("timeout hold")
	}
	a.opening(0, time.Now())
	a.opened(0, time.Now(), true)
	if a.choose(2, 3, time.Now()) != 0 || a.pending[0] != 0 || a.active[0] != 0 {
		t.Fatal("recovery")
	}
}

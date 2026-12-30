package transport

import (
	"testing"
	"time"
)

func TestFusedCarriesUsefulCleanRate(t *testing.T) {
	for _, loss := range []int{0, 1, 3} {
		c := fusedFixture()
		c.path.delivered = 3600 - loss*36
		c.path.drops = loss * 36
		c.meter.missing = uint64(loss * 36)
		for i := range 16 {
			if runFusion(&c, i) != (i >= 3) {
				t.Fatal(loss, i, c.hy2Stats)
			}
			if i >= 3 && (c.clock.pace < 35000 || c.clock.pace > 62000) {
				t.Fatal(loss, i, c.clock.pace)
			}
		}
		if c.hy2Stats.Clean != 13 || c.hy2Stats.Resets > 0 {
			t.Fatal(loss, c.hy2Stats)
		}
	}
}
func TestFusedAfterSingleQueue(t *testing.T) {
	c := fusedFixture()
	c.path.drops = 432
	c.path.delivered = 3168
	c.meter.missing = 432
	for i := range 12 {
		runFusion(&c, i)
	}
	if c.hy2.saved.rate != 39600 {
		t.Fatal(c.hy2.saved)
	}
	c.path.floor = 85 * ms
	if runFusion(&c, 12) || c.clock.pace != 0 || c.hy2.active || c.hy2Stats.Queue != 1 {
		t.Fatal("queue escaped", c.hy2Stats)
	}
	c.path.floor = 77 * ms
	for _, which := range []string{"good", "stale", "loss", "quiet", "second", "busy", "delay", "shift", "slow"} {
		v := c
		turn := 13
		switch which {
		case "stale":
			turn = 18
		case "loss":
			v.meter.missing = 987
		case "quiet":
			v.path.nearSamples = 0
		case "second":
			v.path.floor = 85 * ms
			runFusion(&v, 13)
			v.path.floor = 77 * ms
			turn++
		case "busy":
			v.hostBusy = true
		case "delay":
			v.path.floor = 81 * ms
		case "shift":
			v.MinRTT = 70 * ms
		case "slow":
			v.path.delivered = 1977
		}
		if runFusion(&v, turn) != (which == "good") {
			t.Fatal(which, v.hy2Stats, v.hy2.saved)
		}
		if which == "good" && (v.clock.pace > 39600*1.07 || v.hy2Stats.Resumed != 1) {
			t.Fatal(v.clock.pace, v.hy2Stats)
		}
	}
}
func TestFusionPausesBeforeDraining(t *testing.T) {
	x := fusedFixture()
	for i := range 12 {
		runFusion(&x, i)
	}
	x.path.nearSamples = 1
	if !runFusion(&x, 12) || x.hy2Stats.Hold != 1 || x.hy2Stats.Backoff != 0 || x.clock.pace > 45000 {
		t.Fatal("hold", x.hy2Stats)
	}
	if !runFusion(&x, 13) || x.hy2Stats.Backoff != 1 || x.clock.pace >= 45000 {
		t.Fatal("drain", x.hy2Stats)
	}
	x.path.nearSamples = 42
	if !runFusion(&x, 14) || x.hy2.soft != 0 {
		t.Fatal("clear", x.hy2)
	}
	x.RTT += 20 * time.Millisecond
	if !runFusion(&x, 15) || x.hy2Stats.Backoff != 2 || x.clock.pace >= 45000 {
		t.Fatal("moderate RTT must drain", x.hy2Stats)
	}
	x.RTT += 6 * time.Millisecond
	if runFusion(&x, 16) {
		t.Fatal("large RTT")
	}
}

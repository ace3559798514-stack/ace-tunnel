package transport

import (
	"testing"
	"time"
)

func TestFusionClocksTimeDataOnly(t *testing.T) {
	c := newControl(Fused())
	if c.Window != 10 {
		t.Fatal(c.Window)
	}
	s := Sender{control: c}
	first := outstanding{frame: Frame{PN: 1, Kind: Settings}}
	if s.canTime(&first, 1) {
		t.Fatal("setup must not seed the path clock")
	}
	s.control.opt.Fusion = false
	if !s.canTime(&first, 1) {
		t.Fatal("ordinary clock changed")
	}
	s.control.opt.Fusion = true
	first.frame.Kind = Stream
	if !s.canTime(&first, 1) || s.canTime(&first, 2) {
		t.Fatal("timing ownership")
	}
	c.sample(175 * ms)
	c.sample(70 * ms)
	if c.hy2Stats.StartupFits > 0 || c.RTT < 140*ms {
		t.Fatal("single sample")
	}
	c.sample(72 * ms)
	if c.hy2Stats.StartupFits != 1 || c.RTT > 73*ms || c.RTT < 70*ms || c.rto() < 100*ms {
		t.Fatal(c.RTT, c.hy2Stats)
	}
	c.sample(33 * ms)
	c.sample(34 * ms)
	if c.hy2Stats.StartupFits != 1 || c.RTT <= 35*ms {
		t.Fatal("refitted")
	}
}
func TestFusionFirstFlightLimits(t *testing.T) {
	for _, which := range []string{"ok", "busy", "queue", "small", "late", "untrusted", "gap", "ack", "loss", "bulk", "delayed", "mixed"} {
		c := newControl(Fused())
		c.Window = 35
		c.path.start = 100 * ms
		c.RTT = 75 * ms
		c.MinRTT = 70 * ms
		c.path.samples = 6
		c.path.nearSamples = 5
		c.path.floor = 71 * ms
		n := 4
		switch which {
		case "busy":
			c.hostBusy = true
		case "queue":
			c.path.floor = 75 * ms
		case "small":
			c.MinRTT = 4 * ms
		case "late":
			c.path.start = 1
		case "untrusted":
			c.path.samples = 1
		case "gap":
			c.meter.missing = 1
		case "ack":
			n = 65
		case "loss":
			c.path.noisy = true
		case "bulk":
			c.Window = 1024
		case "delayed":
			c.RTT = 83 * ms
		case "mixed":
			c.path.nearSamples = 1
		}
		b := c.freshCredit(155*ms, n, 7*ms)
		if (b > 0) != (which == "ok") || b > 2.60 || c.Window < 10 {
			t.Fatal(which, b)
		}
	}
	for _, which := range []string{"busy", "loss", "window", "past", "high"} {
		c := newControl(Fused())
		c.sample(175 * ms)
		switch which {
		case "busy":
			c.hostBusy = true
		case "loss":
			c.path.drops = 1
		case "window":
			c.Window = 64
		case "past":
			c.startup.count = 14
		case "high":
			c.sample(70 * ms)
			c.sample(180 * ms)
		}
		c.sample(71 * ms)
		if which != "high" {
			c.sample(72 * ms)
		}
		if c.hy2Stats.StartupFits != 0 {
			t.Fatal(which)
		}
	}
}
func TestFusionModerateGroupRequiresRecentService(t *testing.T) {
	c := fusedFixture()
	c.hy2.active = true
	c.hy2.small = 2
	c.hy2.moderate = true
	c.grouping.serviceUntil = time.Second + 40*ms
	c.path.lastAck = time.Second - ms
	dt := 20 * time.Microsecond
	base := c.train(dt)
	got := c.trainAt(time.Second, dt)
	if got < base || got > 32 {
		t.Fatal(got)
	}
	if c.trainAt(time.Second+41*ms, dt) != base {
		t.Fatal("old service")
	}
	c.hy2.moderate = false
	if c.trainAt(time.Second, dt) != base {
		t.Fatal("pressure")
	}
}

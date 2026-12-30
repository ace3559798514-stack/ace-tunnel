package transport

import "time"

// The first datagram can sit behind the handshake. Only a pair of timely,
// tightly grouped low samples can replace that seed. This does not change
// the loss timer floor, pacing debt or the ten-packet initial window.
type firstFlights struct {
	low   time.Duration
	count int
	done  bool
}

func (c *controller) fitFirstRTT(r time.Duration) {
	h := &c.startup
	h.count++
	if c.hostBusy || c.conserve || c.path.noisy || c.path.drops > 0 || c.Window >= 64 ||
		h.count > 14 || c.MinRTT < 25*time.Millisecond || c.MinRTT > 220*time.Millisecond {
		h.done = true
		return
	}
	if c.RTT*4 <= r*5 || r-c.MinRTT > c.MinRTT/10 {
		h.low = 0
		return
	}
	if h.low == 0 || (r-h.low).Abs() > c.MinRTT/12 {
		h.low = r
		return
	}
	c.RTT = max(r, h.low)
	// Keep jitter and hence the conservative retransmission margin.
	h.done = true
	c.hy2Stats.StartupFits++
}

// Earn growth only from delivered data in an unbroken, initially empty path.
// No bonus to a compressed ACK burst or after the first loss or queue.
func (c *controller) freshCredit(now time.Duration, count int, margin time.Duration) float64 {
	p := &c.path
	if !c.opt.TrackLoss || !c.opt.RetryClock || !c.opt.ProbeSparse || c.hostBusy || c.conserve ||
		c.MinRTT < 25*time.Millisecond || c.MinRTT > 220*time.Millisecond ||
		p.noisy || p.drops != 0 || p.priorLoss != 0 || c.Loss > .01 || count < 1 || count > 64 ||
		c.Window < 10 || c.Window >= 1024 || c.RTT < c.MinRTT || c.RTT-c.MinRTT > margin*3/4 ||
		p.floor < c.MinRTT || p.floor-c.MinRTT > margin/2 || p.samples < 2 ||
		p.nearSamples*2 < p.samples || p.start <= 0 || now < p.start || now-p.start > 2*c.RTT ||
		c.meter.missing != 0 || c.clock.pace > 0 || c.lastCut > 0 {
		return 0
	}
	bonus := min(1024-c.Window, .65*float64(count), c.Window/8)
	if bonus > 0 {
		c.hy2Stats.EarlyCredits++
	}
	return bonus
}

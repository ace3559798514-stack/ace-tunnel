package transport

import "time"

// Increase only on fresh delivery with a flat delay floor. Leave startup
// irreversibly on any queue, repeated high loss, host pressure or idle gap.
// Initial window is unchanged. Prior to ~2000 records, a round of new
// deliveries can earn a bounded increase, capped at 2.25x per flight (2.42x in Even with two low-delay samples).
type acquire struct {
	done   bool
	rounds int
}

func (c *controller) acquireRound(elapsed, base, margin time.Duration, prior float64, queue bool) {
	a, p := &c.acquire, &c.path
	if a.done {
		return
	}
	a.rounds++
	// Coarse early loss counts can leave this round short of the
	// previous offer. Freeze growth once rather than spending credit
	// or treating a single mild dip on a small flight as a hard stop.
	if c.opt.RetryClock && !c.hostBusy && !c.conserve && a.rounds <= 9 && c.MinRTT >= 25*time.Millisecond &&
		!queue && p.samples >= 2 && p.delivered >= 6 && prior < 850 && elapsed <= base*2 &&
		c.Window < prior && c.Window >= .90*prior && p.drops*2 < p.delivered &&
		p.floor-c.MinRTT <= margin/3 && c.RTT-c.MinRTT < margin && p.priorLoss < .23 {
		return
	}
	if c.hostBusy || c.conserve || queue || elapsed > base*2 || c.Window < prior || a.rounds > 14 || prior >= 2048 || c.MinRTT < 25*time.Millisecond || p.floor-c.MinRTT > margin || c.RTT-c.MinRTT >= margin {
		a.done = true
		return
	}
	if p.samples == 0 || p.delivered < 6 || p.delivered*3 < p.drops*10 || float64(p.delivered) < prior*c.minStartCredit() || c.meter.missing*100 > c.meter.width*21 {
		return
	}
	if c.clock.pace > 0 {
		a.done = true
		return
	}
	earned := 1.6
	if c.opt.Sustain && p.delivered >= 6 && p.drops*4 <= p.delivered && p.floor-c.MinRTT <= margin/2 {
		earned = 2.1
	}
	maxGrowth := 2.25
	if c.opt.EvenPacing && c.opt.EvenFeedback && prior < 1536 && p.samples >= 2 && p.floor-c.MinRTT <= margin/3 && c.RTT-c.MinRTT <= margin/2 && p.drops*3 <= p.delivered {
		maxGrowth = 2.42
		earned = 2.38
	}
	if c.opt.RetryClock && prior < 1300 && p.samples >= 3 &&
		p.floor-c.MinRTT < margin/2 && c.RTT-c.MinRTT <= margin/2 && p.priorLoss < .23 {
		earned = max(earned, 2.65)
	}
	// On small flights the preceding RTT can be half the current flight.
	// Use verified deliveries only. Exit well before a full window and
	// never use the larger gain on a falling window or a pressure signal.
	if c.opt.FreshReturn && c.opt.ProbeSparse && c.opt.RetryClock &&
		prior >= 16 && prior < 1000 && c.Window >= prior && p.samples >= 3 &&
		p.nearSamples*2 >= p.samples && p.delivered >= 9 && p.drops*4 <= p.delivered &&
		p.floor >= c.MinRTT && p.floor-c.MinRTT <= margin/3 &&
		c.RTT-c.MinRTT < margin*3/4 && p.priorLoss < .20 && elapsed < base+base/4 &&
		float64(p.delivered) >= .43*prior && a.rounds <= 8 {
		maxGrowth, earned = 2.92, 3.5
	}
	rise := min(3072, prior*maxGrowth, prior+float64(p.delivered)*earned)
	if rise > c.Window {
		c.Window = rise
		c.Probes++
	}
}

func (c *controller) minStartCredit() float64 {
	if c.opt.EvenPacing && c.opt.EvenFeedback {
		return .41
	}
	return .515
}

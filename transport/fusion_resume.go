package transport

import "time"

// lastService never supplies acknowledgments. After one mild queue sample it
// can shorten re-acquisition only if the next flight corroborates that rate.
// The normal fallback still owns the whole elevated-delay round.
type lastService struct {
	at, floor time.Duration
	rate      float64
}

func (s lastService) canResume(now, base, minRTT, margin time.Duration, p *recovery, loss, use, offer float64) bool {
	return s.at > 0 && now > s.at && now-s.at <= min(4*base, 420*time.Millisecond) &&
		(minRTT-s.floor).Abs() <= margin/2 && s.rate > 0 && p.nearSamples >= 3 &&
		p.samples >= 10 && p.floor >= minRTT && p.floor-minRTT <= margin/2 &&
		loss <= .18 && use >= .88*s.rate && use <= 1.3*s.rate && offer > 0 && use >= offer*.8
}

// A noisy minimum delay on a crowded receiver can move by a few milliseconds.
// Pause gain for one unconfirmed warning. Persistent, rising or substantial
// pressure always drains, including when losses happen to be near zero.
func (h *fusionClock) delayPressure(p *recovery, extra, margin, minRTT time.Duration, loss, use, best float64) (pressure, hold bool) {
	delta := p.floor - minRTT
	rising := h.lastFloor > 0 && delta > h.lastFloor+margin/3
	h.lastFloor = delta
	warning := p.nearSamples*5 < p.samples || delta >= margin*3/4
	if warning {
		h.soft = min(h.soft+1, 4)
	} else {
		h.soft = 0
	}
	if extra > 2*margin || use < best*.815 || warning && (rising || h.soft >= 2 || loss > .205) {
		return true, false
	}
	return false, warning
}

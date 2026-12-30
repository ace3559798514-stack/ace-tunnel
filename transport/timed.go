package transport

import "time"

// TimedRecovery keeps the same packet format, connection, byte credit,
// maximum flight, retry limit and lifetime as Tracked. A retransmission of
// a Stream carries a new packet number. An ACK naming that very transmission
// supplies a timing sample even during a run containing only repairs.
func TimedRecovery() Options {
	opt := Tracked()
	opt.RetryClock = true
	return opt
}

// Aliases acknowledge a previous transmission and may retire the frame, but
// its saved timestamp belongs to the latest send. Same-PN paced copies are
// ambiguous too. Settings always reuses its PN. None of these can time a retry.
func (s *Sender) canTime(o *outstanding, pn uint64) bool {
	// Setup can include DTLS completion and scheduling at the peer. Its ACK
	// still activates the connection but never seeds the bulk RTT filter.
	if s.control.opt.Fusion && o.frame.Kind == Settings {
		return false
	}
	if o.redundant || pn != o.frame.PN {
		return false
	}
	if o.retries == 0 {
		return true
	}
	return s.control.opt.RetryClock && s.control.opt.Recovery &&
		!s.control.opt.AdaptiveFEC && o.frame.Kind == Stream
}

// The delivery clock intentionally allows packets in flight above its pacing
// rate. Do not convert this headroom into an instant rate increase on the very
// sample that invalidated the estimate. This bound cannot add credit or grow a
// window and needs no timer or stored historical rate.
func (c *controller) retirePace(prev float64, base time.Duration) {
	if !c.opt.RetryClock || prev <= 0 || c.clock.pace > 0 || base <= 0 || c.Window < 240 {
		return
	}
	// TrackDelivery permits at most 1.065x when the startup threshold is 2.
	maximum := max(2., prev*base.Seconds()/1.065)
	if maximum < c.Window {
		c.Window = maximum
		c.Cuts++
	}
}

// Reserve the last fraction of the existing paced-copy budget for a gap
// which has already survived several independent attempts. Release a copy
// ONLY while fresh, low-delay ACKs from this session are still arriving.
// Host pressure, a real blackout, expiry and the 1-in-25 cap always win.
func (s *Sender) repairAllowed(now time.Duration, o *outstanding) bool {
	if o.redundant {
		return false
	}
	if s.repairOK(now) {
		return true
	}
	c := &s.control
	if c.opt.ProbeSparse && c.Window < 128 {
		return s.allowScarceRepair(now, o)
	}
	return c.opt.RetryClock && c.opt.GapRepair && c.opt.MaskACK && !c.opt.AdaptiveFEC &&
		c.opt.Recovery && !c.conserve && !c.hostBusy && s.active && now < s.expiry &&
		o.frame.Kind == Stream && o.retries >= 4 && now-o.first < 15*time.Second &&
		c.MinRTT >= 20*time.Millisecond && c.RTT-c.MinRTT <= c.MinRTT/6 &&
		c.Window >= 128 && c.Loss < .35 && c.path.lastAck > 0 &&
		c.path.lastAck <= now && now-c.path.lastAck <= c.RTT/2
}

package transport

import "time"

// Called only on an empty flight list. A long interval between ACKs can
// include time in which the application had nothing in flight. Record the
// start of a new flight, never a rate or a window, and grant nothing here.
func (c *controller) noteIdleFlight(o *outstanding, now time.Duration) {
	p, h := &c.path, &c.delivery
	// A lone first retry already paid its loss cut. Keep the original
	// idle marker, never replace it with the time of a retransmission.
	if o.retries == 1 && o.first == h.idleSent && p.drops == 1 && c.lastCut == now {
		return
	}
	h.idleSent = 0
	if !c.opt.ProbeSparse || !c.opt.RetryClock || !c.opt.MaskACK || !c.opt.Recovery ||
		c.hostBusy || c.conserve || !p.noisy || c.Window >= 20 || c.clock.pace > 0 ||
		o.frame.Kind != Stream || o.retries != 0 || p.lastAck <= 0 || p.lastAck != p.start ||
		p.delivered != 0 || p.drops != 0 || now-max(p.lastAck, c.next) < max(2*c.RTT, 160*time.Millisecond) {
		return
	}
	h.idleSent = now
}

// The blackout branch would otherwise halve a previously noisy window on
// every application pause, even after a clean one-record delivery. Require
// a prompt, unambiguous ACK after a short flight since idle.
// Preserve at most the initial ten slots and earn one back only after two
// consecutive clean rounds. Timeouts and pressure still own their cuts.
func (c *controller) idleDelivery(elapsed, delay time.Duration) bool {
	p, h := &c.path, &c.delivery
	now := p.start + elapsed
	if h.idleSent <= p.start || !c.opt.Fusion || c.conserve || c.hostBusy ||
		c.MinRTT < 20*time.Millisecond || c.MinRTT > 400*time.Millisecond ||
		c.RTT < c.MinRTT || c.RTT-c.MinRTT > delay || c.clock.pace > 0 ||
		p.samples < 1 || p.delivered < 1 || c.Loss >= .25 ||
		c.smallAck.current < c.MinRTT || c.smallAck.current > c.MinRTT+delay ||
		c.meter.width >= 64 && c.meter.missing*4 > c.meter.width {
		return false
	}
	if p.drops != 0 {
		// Only a single, newly acknowledged retry of the one packet that
		// triggered the cut qualifies. Do not grant growth or carry proof.
		if c.Window > 10 || p.drops != 1 || p.delivered != 1 || c.lastCut <= h.idleSent ||
			now-c.lastCut != c.smallAck.current || now-h.idleSent > 3*c.MinRTT {
			return false
		}
		clear(h.rates[:])
		h.idleConfirmed = 0
		h.drain = 2
		return true
	}
	if now-h.idleSent < c.MinRTT || now-h.idleSent > c.MinRTT+delay {
		return false
	}
	clear(h.rates[:])
	h.bad, h.quiet = 0, 0
	h.drain = max(0, h.drain-1)
	if c.Window > 10 {
		c.Window = 10
		c.Cuts++
	} else if c.Window < 10 && h.idleConfirmed == p.start && elapsed <= 10*time.Second {
		c.Window = float64(int(c.Window) + 1)
		c.Probes++
		c.rescues++
	}
	h.idleConfirmed = now
	return true
}

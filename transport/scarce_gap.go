package transport

import "time"

// DeliveryFailure is a diagnostic snapshot on terminal timeout only. No frame,
// identity, addresses or flow bytes are retained. Newer is the PN span past the
// last attempt, not a count of ACKs. SinceACK=-1ms means no observation.
type DeliveryFailure struct {
	Age, SinceSend, SinceACK           time.Duration
	Attempts, Head, HostBusy, Pressure int
	Newer                              uint64
}

func (s *Sender) LastDeliveryFailure() DeliveryFailure { return s.failure }

func (s *Sender) markFailure(o *outstanding, now time.Duration) {
	c := &s.control
	f := DeliveryFailure{
		Attempts: o.retries + 1, Age: now - o.first, SinceSend: now - o.sent, SinceACK: -time.Millisecond,
	}
	if c.path.lastAck > 0 {
		f.SinceACK = now - c.path.lastAck
	}
	if c.hostBusy {
		f.HostBusy = 1
	}
	if c.conserve || c.MinRTT > 0 && c.RTT-c.MinRTT > c.MinRTT/6 {
		f.Pressure = 1
	}
	if s.highs[0] > o.frame.PN {
		f.Newer = s.highs[0] - o.frame.PN
	}
	if o.owner != nil && o.frame.Kind == Stream && o.frame.Offset == uint64(o.owner.base) {
		f.Head = 1
	}
	s.failure = f
}

// An early hole can withhold the entire producer credit while later records
// still get through. Dedicate at most one already budgeted paced copy per
// measured round to the first missing record. Do not create probes in an
// outage, duplicate the last timing sample, or use credit before it is earned.
// Both enqueuing and release validate the evidence; the normal 1/25 limit,
// cancellation on ACK, deadline, backoff, and debit are shared with nextRepair.
func (s *Sender) allowScarceRepair(now time.Duration, o *outstanding) bool {
	c := &s.control
	if !c.opt.ProbeSparse || !c.opt.RetryClock || !c.opt.GapRepair || !c.opt.MaskACK || c.opt.AdaptiveFEC ||
		!c.opt.Recovery || c.hostBusy || c.conserve || !s.active || now >= s.expiry ||
		o.redundant || o.frame.Kind != Stream || o.retries < 4 || o.first > now ||
		now-o.first >= 15*time.Second || o.owner == nil || !o.owner.ring || o.owner.interactive ||
		o.frame.Offset != uint64(o.owner.base) || c.Window < 8 || c.Window >= 128 ||
		c.MinRTT < 20*time.Millisecond || c.RTT < c.MinRTT || c.RTT-c.MinRTT > c.MinRTT/6 ||
		c.Loss >= .35 || c.path.lastAck <= 0 || now < c.path.lastAck || now-c.path.lastAck > c.RTT/2 {
		return false
	}
	return s.lastScarceRepair == 0 || now-s.lastScarceRepair >= c.RTT
}

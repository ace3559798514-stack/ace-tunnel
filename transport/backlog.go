package transport

import "time"

func (s *Sender) BacklogGrants() uint64 { return s.backlogGrants }
func (s *Sender) HeadCopies() uint64    { return s.headCopies }
func (s *Sender) PendingRecords() int   { return s.countActive() }

// A partial fade can leave hundreds of expired records on a two-record
// clock. Retrying that debt also records old losses in the current round.
// A clock based on those losses alone can stay stalled even as retries are
// being delivered. Fence old PNs once. Only exact, timely retransmission
// ACKs strictly above that fence may earn a bounded restart.
func (s *Sender) backlogged(now time.Duration) bool {
	c := &s.control
	if !c.opt.ProbeSparse || !c.opt.RetryClock || !c.opt.MaskACK || !c.opt.Recovery ||
		c.hostBusy || c.conserve || c.MinRTT < 20*time.Millisecond || c.MinRTT > 400*time.Millisecond ||
		c.Window >= 128 || c.Window < 2 || s.countActive() < max(12, int(2*c.Window)) {
		return false
	}
	first := s.oldestFlight()
	return first != nil && first.frame.Kind == Stream && now-first.first >= 2*c.MinRTT
}

func (s *Sender) timelyBacklog(rtt time.Duration) bool {
	d := s.control.MinRTT
	return d > 0 && rtt >= d && rtt-d <= min(14*time.Millisecond, d/6)
}

func (s *Sender) creditBacklog(now time.Duration, newly int, sample time.Duration) {
	c, z := &s.control, &s.rejoin
	if c.hostBusy || c.conserve || c.RTT > 2*c.MinRTT || c.Window >= 128 || s.countActive() < 8 {
		*z = rejoin{}
		return
	}
	if newly <= 0 || !s.timelyBacklog(sample) {
		return
	}
	// Never spend an entire compressed ACK train in one wake. A second,
	// time-separated observation is needed even for a single extra slot.
	if z.warm == 0 || now-z.warm > 2*c.MinRTT {
		z.warm = now
		z.grant = min(10, c.Window)
		z.eligible = uint64(min(4, newly))
		return
	}
	z.eligible += uint64(min(8, newly))
	if now-z.warm < c.MinRTT*3/4 || z.eligible < 2 {
		return
	}
	maxStep := max(1., z.grant/2)
	target := min(96., float64(s.countActive())/2, z.grant+min(maxStep, float64(z.eligible)/2))
	z.grant = target
	z.eligible = 0
	z.warm = now
	z.proven = target > c.Window
	if z.proven {
		s.backlogGrants++
	}
}

// The ordinary repair queue deliberately rejects small, delayed windows.
// A stream head that has survived six attempts gets one later opportunity
// paid for by a NEW confirmation on this session. It consumes the existing
// 1:25 packet budget, never authorizes an extra retry or extends a lifetime.
func (s *Sender) headWake() (time.Duration, bool) {
	if s.headPN == 0 {
		return 0, false
	}
	o := s.activeAt(s.headPN)
	c := &s.control
	if o == nil || o.redundant || o.frame.PN != s.headPN || o.retries < 6 ||
		o.frame.Kind != Stream || o.owner == nil || !o.owner.ring || o.owner.interactive ||
		o.frame.Offset != uint64(o.owner.base) || !s.active || !c.opt.ProbeSparse ||
		!c.opt.GapRepair || !c.opt.Recovery || !c.opt.RetryClock || !c.opt.MaskACK ||
		c.opt.AdaptiveFEC || c.hostBusy || c.conserve || c.Window < 2 || c.Window >= 128 ||
		c.MinRTT < 20*time.Millisecond || c.RTT < c.MinRTT || c.RTT-c.MinRTT > c.MinRTT/3 ||
		c.Loss >= .35 || c.path.lastAck <= o.sent || s.highs[0] <= o.frame.PN ||
		s.Stats.RepairCopies >= (s.Stats.Sent-s.Stats.RepairCopies)/25 || s.rescueBudget() == 0 {
		return 0, false
	}
	at := max(c.next, c.path.lastAck, o.sent+c.MinRTT/2, s.lastScarceRepair+c.RTT)
	return at, at < min(s.expiry, o.first+15*time.Second, s.lossDue(o)) && at-c.path.lastAck <= c.RTT/2
}
func (s *Sender) headRepair(now time.Duration) *Packet {
	at, ok := s.headWake()
	if !ok || now < at {
		return nil
	}
	o := s.activeAt(s.headPN)
	if now >= s.expiry || now-o.first >= 15*time.Second || now >= s.lossDue(o) || now-s.control.path.lastAck > s.control.RTT/2 {
		// Prevent an expired auxiliary wake from spinning while waiting for the
		// regular loss clock. An ordinary retransmission may nominate a new PN.
		s.headPN = 0
		return nil
	}
	s.headCopies++
	return s.copyRepair(o, now)
}

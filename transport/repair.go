package transport

import "time"

// A small paced copy protects a *repeated* gap without another RTT of
// head-of-line blocking. Slots never retain payload or extend its lifetime.
// PN belongs to the reliable stream. Each copy goes through a fresh, ordinary
// DTLS write and gets its own DTLS record sequence; no ciphertext is replayed.
type repairSlot struct {
	pn uint64
	at time.Duration
}
type repairQueue struct {
	slots       [512]repairSlot
	read, write uint64
}

func (s *Sender) repairOK(now time.Duration) bool {
	c := &s.control
	return !c.hostBusy && c.opt.GapRepair && c.opt.MaskACK && !c.conserve && !c.opt.AdaptiveFEC &&
		c.Window >= 512 && c.MinRTT >= 20*time.Millisecond && c.Loss >= .035 && (c.Loss < .215 || (c.opt.Sustain && c.Loss < .255 && c.path.lastAck > 0) || (c.opt.Pulse && c.Loss < .27)) &&
		c.RTT-c.MinRTT <= c.MinRTT/6 && now-c.path.lastAck <= c.RTT/2
}

// Spend optional space on gaps which actually hold back the delivery edge.
// A retry far ahead of this edge can be covered by normal selective ACKs.
// Keep tight limits near the end of a finite stream where no later packets
// will be able to provide fresh loss evidence.
func (s *Sender) worthRepair(o *outstanding) bool {
	if s.shortMessage(o) {
		return true
	}
	if !s.control.opt.TargetRepair || o.owner == nil || !o.owner.ring {
		return o.retries >= 2
	}
	j := o.owner
	at := int(o.frame.Offset)
	if s.control.opt.Sustain && !j.interactive && at >= j.base && at < j.end {
		// Few later packets remain to prove losses at the end. Protect
		// the last 32 once and cover the final half flight on a retry.
		if j.final && j.end-at <= 32*Payload {
			return true
		}
		if j.final && j.end-at <= min(2048, max(512, int(s.control.Window)/2))*Payload {
			return o.retries >= 1
		}
		if at-j.base < 32*Payload && j.pos-j.base > 512*Payload {
			return o.retries >= 1
		}
		// Limit speculative help to a repeated hole within one flight
		// of the delivery edge, after two flights have piled up. Paid
		// from the existing copy budget and cancelled on ACK.
		if s.control.opt.FreshReturn && s.control.opt.RetryClock && o.retries >= 2 &&
			s.control.Window >= 1024 && at-j.base < int(s.control.Window)*Payload &&
			j.pos-j.base > 2*int(s.control.Window)*Payload {
			return true
		}
	}
	if j.final && j.end-at <= 512*Payload {
		return o.retries >= 1
	}
	if at-j.base <= 256*Payload || j.pos-j.base >= j.capacity*2/3 {
		return o.retries >= 2
	}
	return o.retries >= 3
}

func (s *Sender) scheduleRepair(now time.Duration, o *outstanding) {
	if o.frame.Kind != Stream || !s.worthRepair(o) || !s.repairAllowed(now, o) {
		return
	}
	if s.repairs == nil {
		s.repairs = new(repairQueue)
	}
	q := s.repairs
	if q.write-q.read >= uint64(len(q.slots)) {
		return
	}
	q.slots[q.write%uint64(len(q.slots))] = repairSlot{o.frame.PN, now + min(4*time.Millisecond, s.control.MinRTT/10)}
	q.write++
}

func (s *Sender) nextRepair(now time.Duration) *Packet {
	q := s.repairs
	for q != nil && q.read < q.write {
		e := q.slots[q.read%uint64(len(q.slots))]
		if e.at > now {
			break
		}
		q.read++
		// One extra copy per 25 ordinary sends at most. An ACK or further
		// retransmission removes this PN from index and cancels the copy.
		if s.Stats.RepairCopies >= (s.Stats.Sent-s.Stats.RepairCopies)/25 || s.rescueBudget() == 0 {
			continue
		}
		o := s.activeAt(e.pn)
		if o == nil || o.frame.PN != e.pn || o.frame.Kind != Stream || !s.worthRepair(o) || !s.repairAllowed(now, o) {
			continue
		}
		if s.control.opt.RetryClock && o.retries < 4 && s.Stats.RepairCopies >= (s.Stats.Sent-s.Stats.RepairCopies)/30 {
			continue
		}
		return s.copyRepair(o, now)
	}
	return nil
}

func (s *Sender) copyRepair(o *outstanding, now time.Duration) *Packet {
	o.redundant = true
	if s.headPN == o.frame.PN {
		s.headPN = 0
	}
	if s.control.opt.ProbeSparse && s.control.Window < 128 {
		s.lastScarceRepair = now
		s.Stats.ScarceCopies++
	}
	p := packet(o.frame)
	s.Stats.Sent++
	s.Stats.RepairCopies++
	s.Stats.WireBytes += uint64(p.n)
	s.Stats.Retransmits++
	s.Stats.RetryBytes += uint64(p.n)
	s.control.debit(now, p.n)
	return p
}

// Small latency-sensitive requests can cost a full extra round trip when
// only one record is missing. Share the existing delayed repair budget.
// Datagrams are intentionally not promoted to reliable traffic.
func (s *Sender) shortMessage(o *outstanding) bool {
	return s.control.opt.EvenPacing && o.owner != nil && o.owner.interactive && o.frame.Kind == Stream &&
		o.frame.Offset == 0 && o.frame.Flags&1 != 0 && len(o.frame.Data) <= 512 && o.retries == 0
}

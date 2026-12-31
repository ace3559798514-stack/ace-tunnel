package transport

// SetHostBusy is an advisory on the same event loop as Poll/Feedback.
// It never changes admission, the wire format, the lease, required repairs,
// or the pacing of data that the path has already demonstrated it can carry.
// Keep the normal batch and ACK fast paths: disabling either wastes CPU.
func (s *Sender) SetHostBusy(busy bool) {
	c := &s.control
	if busy == c.hostBusy {
		return
	}
	c.hostBusy = busy
	// No catch-up after a sustained busy interval. Required retries and
	// stream credit never use the optional-copy bucket.
	// Retain at most one earned credit so the first sparse request after
	// recovery does not need 25 more sends. A toggle never creates credit.
	if !busy {
		earned := s.earnedCopies()
		used := s.Stats.RepairCopies + s.expiredCopies
		if earned > used+1 {
			s.expiredCopies += earned - used - 1
		}
	}
	if busy {
		c.resetFloorEvidence()
		c.delivery.idleSent, c.delivery.idleConfirmed = 0, 0
		c.grouping = groupEvidence{}
		c.verifiedService = verifiedService{}
		c.clearFusion()
		c.smallAck = smallAckEvidence{}
		c.sparseProbe = sparseProbe{}
		c.clock.even = evenClock{}
		c.clock.trial.reset()
		c.clock.trend = serviceProbe{}
		c.clock.anchor = serviceAnchor{}
		c.probe.reset()
		c.envelope = envelope{}
		c.sweep = sweep{}
		c.arrival = arrivalControl{}
		c.dual = dualClock{}
		if c.clock.dual {
			c.clock = deliveryClock{}
		}
		c.cal = calibration{}
		c.cruise = cruise{}
		c.stride = stride{}
		c.Group = 0
		// Each item just names a redundant copy. Required retries use the
		// outstanding list, which remains intact.
		if s.repairs != nil {
			s.repairs.read = s.repairs.write
		}
	}
}

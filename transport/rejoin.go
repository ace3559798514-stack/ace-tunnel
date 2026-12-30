package transport

import "time"

// A link outage can leave thousands of old records waiting behind a
// two-packet congestion window. A retransmitted record has its own unique
// PN, so fresh mask ACKs can clock a bounded restart without counting
// confirmation of an old transmission as evidence of current capacity.
type rejoin struct {
	debt     bool
	warm     time.Duration
	eligible uint64
	proven   bool
	fence    uint64
	until    time.Duration
	grant    float64
}

func (s *Sender) rejoinACK(now time.Duration, count, newly int, rtt time.Duration) {
	c, z := &s.control, &s.rejoin
	z.proven = false
	if !c.opt.Rejoin || !s.active || c.conserve || c.MinRTT <= 0 || count == 0 {
		return
	}
	if c.path.lastAck > 0 && now-c.path.lastAck >= max(c.RTT*2, 160*time.Millisecond) && s.countActive() >= 128 {
		s.Stats.Rejoins++
		*z = rejoin{}
		z.fence = s.sequence
		z.until = now + max(3*time.Second, 16*c.RTT)
		z.grant = min(10, c.Window)
		newly = 0
	} else if z.fence == 0 && s.backlogged(now) {
		*z = rejoin{debt: true, fence: s.sequence, until: now + min(4*time.Second, 40*c.MinRTT), grant: min(10, c.Window)}
		return
	}
	if z.fence == 0 {
		return
	}
	if first := s.oldestFlight(); now > z.until || first == nil || first.frame.PN > z.fence {
		*z = rejoin{}
		return
	}
	if z.debt {
		s.creditBacklog(now, newly, rtt)
		return
	}
	if newly > 0 && rtt > 0 && rtt <= c.MinRTT+max(c.MinRTT/6, 5*time.Millisecond) && !c.hostBusy {
		z.proven = true
		z.grant = min(512, min(c.Window, z.grant)+float64(newly))
	} else if newly > 0 && rtt > c.MinRTT+c.MinRTT/3 {
		z.grant = max(2, min(c.Window, z.grant*.70))
	}
}
func (s *Sender) restoreCredit() {
	z, c := &s.rejoin, &s.control
	if !z.proven || z.fence == 0 || c.hostBusy || c.conserve {
		return
	}
	c.Window = max(c.Window, z.grant)
}

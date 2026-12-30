package transport

import "time"

// A retry can rescue a sparse stream even when the normal tail loss timer
// would take seconds to expire. Never replicate a fresh stream frame.
// No extra data on a growing queue, a busy host, or sustained silence.
func (s *Sender) rescueCount(now time.Duration, o *outstanding) uint8 {
	c := &s.control
	if c.hostBusy || c.conserve || o.retries < 2 {
		return 0
	}
	if o.frame.Kind == Settings {
		return 1
	}
	if o.frame.Kind != Stream || c.path.lastAck == 0 || now < c.path.lastAck || now-c.path.lastAck > max(3*c.rto(), 1200*time.Millisecond) {
		return 0
	}
	if c.MinRTT > 0 && c.RTT-c.MinRTT > max(25*time.Millisecond, c.MinRTT/2) {
		return 0
	}
	if o.retries < 4 {
		return 1
	}
	if o.retries < 6 {
		return 2
	}
	return 3
}

// Allow one bootstrap copy and earn one more every 25 ordinary sends.
// A healthy period cannot bank an unbounded burst for a later outage.
// Charge paced copies, tail repairs and inline copies to this same bucket.
const maxCopyBurst = 8

func (s *Sender) earnedCopies() uint64 {
	ordinary := s.Stats.Sent - min(s.Stats.Sent, s.Stats.RepairCopies)
	return ordinary/25 + 1
}

func (s *Sender) rescueBudget() uint64 {
	if s.control.hostBusy || s.control.conserve {
		return 0
	}
	earned := s.earnedCopies()
	used := s.Stats.RepairCopies + s.expiredCopies
	if used >= earned {
		return 0
	}
	left := earned - used
	if left > maxCopyBurst {
		s.expiredCopies += left - maxCopyBurst
		left = maxCopyBurst
	}
	return left - min(left, s.reservedCopies)
}

// Only the bounded list of actually missing records is passed again to the
// authenticated writer. The receiver already suppresses repeated transport
// sequence numbers. DTLS allocates fresh record numbers on every invocation.
// Copies debit pacing and wire accounting but never application credit.
func (s *Sender) sendRescue(now time.Duration, batch []*Packet, data [][]byte, write func([][]byte) error) error {
	var extra [MaxWideBatch][]byte
	for pass := uint8(0); pass < 3; pass++ {
		remaining := s.rescueBudget()
		if remaining == 0 {
			break
		}
		n := 0
		for i, p := range batch {
			if uint64(n) >= remaining {
				break
			}
			if p.rescue <= pass {
				continue
			}
			extra[n] = data[i]
			n++
		}
		if n == 0 {
			break
		}
		if err := write(extra[:n:n]); err != nil {
			return err
		}
		for _, b := range extra[:n] {
			s.control.debit(now, len(b))
			s.Stats.Sent++
			s.Stats.Retransmits++
			s.Stats.RepairCopies++
			s.Stats.RetryBytes += uint64(len(b))
			s.Stats.WireBytes += uint64(len(b))
		}
	}
	return nil
}

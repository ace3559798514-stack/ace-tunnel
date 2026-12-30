package transport

import "time"

// The three ACE pacing behaviors used by the Singapore v43s HY2 profile.
// Ported from sg37/peak.go, smooth/burst_control.go and steady/probe_shape.go.
// Byte counters use int64 and rates use records/second. The data plane still
// uses the transport's existing authenticated records and one shared budget.
var v43Cycle = [...]float64{1.25, .75, 1, 1, 1, 1, 1, 1}

// Per-connection feedback, scoped to sustained application traffic.
// Don't carry a fixed bandwidth ceiling between paths or users.
type v43Peak struct {
	acked, lost int64
	rounds      int
	pressure    int
}

func (p *v43Peak) update(acked, lost int64, round bool, base, smooth time.Duration) {
	p.acked += acked
	p.lost += lost
	if !round {
		return
	}
	a, l := p.acked, p.lost
	p.acked, p.lost = 0, 0
	if a+l < 128<<10 || base <= 0 || smooth < base {
		p.pressure = 0
		p.rounds = 0
		return
	}
	delay := smooth - base
	queue := delay >= max(12*time.Millisecond, base/5)
	loss := 100*l >= 3*(a+l)
	if queue {
		p.rounds = min(p.rounds+1, 4)
	} else {
		p.rounds = 0
	}
	switch {
	case loss && queue:
		p.pressure = min(3, p.pressure+2)
	case p.rounds >= 2:
		p.pressure = min(3, p.pressure+1)
	case !queue:
		p.pressure = max(0, p.pressure-1)
	}
}
func (p *v43Peak) rate(request, estimate float64) float64 {
	if p.pressure == 0 || estimate == 0 {
		return request
	}
	// Drain queues only when indicated. Never increase a lower upstream rate.
	return min(request, (estimate/100)*float64(108-5*p.pressure))
}

// Per-session pacing credit in ProbeBW. No global rate or window overrides.
type v43Burst struct {
	acked, lost     int64
	pressure, clean int
}

func (s *v43Burst) add(ack, lost int64) {
	s.acked += ack
	s.lost += lost
}

func (s *v43Burst) next(probe bool, base, smooth time.Duration) time.Duration {
	total, lost := s.acked+s.lost, s.lost
	s.acked, s.lost = 0, 0
	if !probe || total < 128<<10 || base <= 0 || smooth < base {
		s.pressure, s.clean = 0, 0
		return 0
	}
	delay := smooth - base
	switch {
	case 100*lost >= 5*total || (delay >= base/5 && 100*lost >= 2*total):
		s.pressure = min(5, s.pressure+1)
		s.clean = 0
	case 100*lost < 3*total && delay < base/5:
		// Do not restore the full burst allowance on one clean RTT.
		s.clean = min(2, s.clean+1)
		if s.clean >= 2 || s.pressure == 1 {
			s.pressure = max(0, s.pressure-1)
		}
	default:
		// Keep the current allowance when near the threshold, then release it
		// slowly if the path stays in the middle band for several rounds.
		s.clean++
		if s.clean >= 4 {
			s.pressure = max(0, s.pressure-1)
			s.clean = 0
		}
	}
	if s.pressure <= 1 {
		return 0
	}
	return 4*time.Millisecond - time.Duration(s.pressure-1)*400*time.Microsecond
}

// Shape only an up/down pair on an established bulk transfer. An unpaired
// drain, startup, sparse traffic and queue pressure keep v42's behavior.
type v43Shape struct {
	steady int
	paired bool
}

func (p *v43Shape) observe(probing bool, ack, loss int64, base, smooth time.Duration) {
	if !probing || base <= 0 || smooth < base || smooth-base >= base/5 ||
		ack < 512<<10 || loss*100 >= 4*(ack+loss) {
		*p = v43Shape{}
		return
	}
	p.steady = min(3, p.steady+1)
}

func (p *v43Shape) gain(phase int, pressure bool) float64 {
	paired := p.paired
	p.paired = false
	if p.steady == 3 && !pressure {
		switch phase {
		case 0:
			p.paired = true
			return 1.125
		case 1:
			if paired {
				return 0.875
			}
		}
	}
	return v43Cycle[phase]
}

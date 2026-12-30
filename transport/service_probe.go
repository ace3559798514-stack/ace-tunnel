package transport

// A four-round delivery estimate is less sensitive to ACK compression than
// one RTT. Only repeat probes that deliver additional application bytes.
// Delays, credit stalls and loss backoff are handled by the parent clock.
type serviceProbe struct {
	before, plateau float64
	count, cool, at int
}

func (s *serviceProbe) target(h *deliveryClock, cur, nominal, missing float64) float64 {
	if missing >= .265 || cur < .65*h.rate {
		s.at = 0
		s.count = 0
		s.cool = 5
		s.plateau = 0
		return min(nominal, h.rate/(1-h.noise))
	}
	if s.cool > 0 {
		s.cool--
		return nominal
	}
	if s.at == 0 {
		if missing > .195 {
			return nominal
		}
		s.before = cur
	}
	s.at++
	if s.at >= 5 {
		s.at = 0
		if cur < s.before*1.035 || missing > .215 {
			s.cool = 6
			s.count = 0
			s.plateau = 0
			return nominal
		}
		s.count++
		s.plateau = min(cur, s.before*1.2)
	}
	// Bound any rise to the measured delivery envelope and let a long
	// unbroken trial end even on an improving path.
	if s.count >= 3 {
		s.at = 0
		s.cool = 4
		s.count = 0
		s.plateau = 0
		return nominal
	}
	b := max(h.rate, min(s.plateau, cur))
	return max(nominal, b*1.17/(1-h.noise))
}

package transport

import "time"

// Keep ordinary sends independent of frames that have repeatedly failed.
// Each flight list is in transmit order. Feedback still retires a frame
// immediately by its current PN or any of its bounded aliases.
type flightList struct{ first, last *outstanding }

func (l *flightList) push(o *outstanding) {
	o.prev, o.next = l.last, nil
	if l.last != nil {
		l.last.next = o
	} else {
		l.first = o
	}
	l.last = o
}
func (l *flightList) unlink(o *outstanding) {
	if o.prev != nil {
		o.prev.next = o.next
	} else {
		l.first = o.next
	}
	if o.next != nil {
		o.next.prev = o.prev
	} else {
		l.last = o.prev
	}
	o.next, o.prev = nil, nil
}

func (s *Sender) trackSend(o *outstanding) {
	// Do not add any per-frame allocation or timer. Keep the first six
	// transmissions on the ordinary schedule even during a disruption.
	c := &s.control
	if o.retries >= 6 && c.opt.Sustain && o.frame.Kind == Stream &&
		(o.slow > 0 || o.retries >= 9 || c.Window < 1024 || c.Loss >= .255 || c.hostBusy || c.conserve) {
		o.slow = uint8(min(3, 1+(o.retries-6)/2))
		s.slowFlights[o.slow-1].push(o)
		s.held++
		return
	}
	o.slow = 0
	s.flightList.push(o)
}

func (s *Sender) oldestFlight() *outstanding {
	p := s.first
	if s.held != 0 {
		for i := range s.slowFlights {
			q := s.slowFlights[i].first
			if q != nil && (p == nil || q.frame.PN < p.frame.PN) {
				p = q
			}
		}
	}
	return p
}

// Compare only the four heads. The original age budget is a separate
// deadline: a delayed packet never borrows time from a later packet.
func (s *Sender) dueFlight() (p *outstanding, due time.Duration) {
	due = s.expiry
	if s.first != nil {
		p = s.first
		due = min(p.first+15*time.Second, s.lossDue(p))
	}
	if s.held != 0 {
		for i := range s.slowFlights {
			q := s.slowFlights[i].first
			if q == nil {
				continue
			}
			at := min(q.first+15*time.Second, s.lossDue(q))
			if p == nil || at < due || (at == due && q.frame.PN < p.frame.PN) {
				p, due = q, at
			}
		}
	}
	return
}

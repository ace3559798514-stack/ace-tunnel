package transport

// A tagged circular index avoids random hashing on the common ACK path.
// A frame whose slot is still live is indexed in the original spill map.
// Only currently outstanding packets use slots; previous PNs keep the
// original alias rules. Credit counts occupied slots plus spilled entries.
func (s *Sender) putActive(o *outstanding) {
	n := o.frame.PN
	if s.fast != nil {
		at := n & uint64(len(s.fast)-1)
		if s.fast[at] == nil {
			s.fast[at] = o
			s.slots++
			return
		}
	}
	s.index[n] = o
}
func (s *Sender) activeAt(pn uint64) *outstanding {
	if s.fast != nil {
		if o := s.fast[pn&uint64(len(s.fast)-1)]; o != nil && o.frame.PN == pn {
			return o
		}
		if len(s.index) == 0 {
			return nil
		}
	}
	return s.index[pn]
}
func (s *Sender) removeActive(o *outstanding) {
	n := o.frame.PN
	if s.fast != nil {
		at := n & uint64(len(s.fast)-1)
		if s.fast[at] == o {
			s.fast[at] = nil
			s.slots--
			return
		}
	}
	delete(s.index, n)
}
func (s *Sender) countActive() int { return s.slots + len(s.index) }

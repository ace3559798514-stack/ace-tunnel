package transport

import (
	"math"
	"time"
)

// Begin reserves a bounded ring, not a buffer the size of the transfer.
// Credit is returned only for a contiguous acknowledged prefix. Pending
// retransmissions continue borrowing the original bytes across wraparound.
func (s *Sender) Begin(now time.Duration, capacity int, interactive bool) (uint32, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	if capacity <= 0 || capacity%Payload != 0 {
		return 0, ErrFrame
	}
	if capacity > s.control.opt.capacity()-s.queued || len(s.jobs) >= MaxFlows {
		return 0, ErrFull
	}
	id := uint32(2*len(s.jobs) + 1)
	if s.even {
		id++
	}
	n := capacity / Payload
	if s.control.opt.sparse() && n >= 128 {
		n = (n + 1) / 2
	}
	if n*Payload > s.control.opt.sendCapacity()-s.physical {
		return 0, ErrFull
	}
	j := &job{id: id, ring: true, capacity: capacity, interactive: interactive, backing: n * Payload, records: make([]Packet, n)}
	s.physical += j.backing
	if n != capacity/Payload {
		j.prepareSparse(capacity / Payload)
	}
	if s.control.opt.DeepBuffer {
		j.doneBits = make([]uint64, (capacity/Payload+63)/64)
	}
	s.jobs = append(s.jobs, j)
	s.queued += capacity
	s.Stats.MaxQueue = max(s.Stats.MaxQueue, uint64(s.queued))
	return id, nil
}
func (s *Sender) feed(id uint32) *job {
	if id == 0 || id > uint32(len(s.jobs)*2) {
		return nil
	}
	j := s.jobs[(id-1)/2]
	if j.id != id || !j.ring || j.final {
		return nil
	}
	return j
}
func (s *Sender) Credit(id uint32) int {
	if j := s.feed(id); j != nil {
		credit := j.capacity - (j.end - j.base)
		if j.sparse != nil {
			credit = min(credit, len(j.sparse.free)*Payload)
		}
		return credit
	}
	return 0
}

// Append copies all bytes or none. Nonfinal writes consist of full frames.
// Keep the last nonempty part for final=true. Never call from Delivery.
func (s *Sender) Append(now time.Duration, id uint32, b []byte, final bool) error {
	if e := s.check(now); e != nil {
		return e
	}
	j := s.feed(id)
	if j == nil {
		return ErrState
	}
	if len(b) == 0 || (!final && len(b)%Payload != 0) || len(b) > math.MaxInt-Payload-j.end {
		return ErrFrame
	}
	if len(b) > s.Credit(id) {
		return ErrFull
	}
	for len(b) > 0 {
		n := copy(j.reserveSlot(j.end).raw[Header:Header+Payload], b)
		b = b[n:]
		j.end += n
	}
	j.final = final
	if j.interactive {
		s.picker.maybeUrgent = true
	}
	return nil
}
func (s *Session) Begin(now time.Duration, capacity int, interactive bool) (uint32, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	return s.tx.Begin(now, capacity, interactive)
}
func (s *Session) Credit(id uint32) int { return s.tx.Credit(id) }
func (s *Session) Append(now time.Duration, id uint32, b []byte, final bool) error {
	if e := s.check(now); e != nil {
		return e
	}
	return s.tx.Append(now, id, b, final)
}

// WriteDue lends a batch of frame slices to one synchronous writer. The
// writer must not mutate, retain, or reenter the sender. Poll stays safe
// for transports that queue datagrams asynchronously.
func (s *Sender) WriteDue(now time.Duration, write func([][]byte) error) (int, error) {
	return s.writeDue(now, write, false)
}
func (s *Sender) writeDue(now time.Duration, write func([][]byte) error, packed bool) (int, error) {
	if write == nil || s.direct {
		return 0, ErrState
	}
	var batch [MaxWideBatch]*Packet
	s.direct = true
	s.packDirect = packed
	retries := s.Stats.Retransmits
	n, e := s.Poll(now, batch[:])
	hasRescue := s.reservedCopies != 0
	s.reservedCopies = 0 // only successful writes below consume the reservation
	if n > 0 && e == nil {
		data := s.writeViews[:n:n]
		for i, p := range batch[:n] {
			raw := p.Bytes()
			data[i] = raw
			if packed {
				if len(raw) < Header {
					e = ErrFrame
					break
				}
				if p.pinned && p.compact {
					data[i] = raw[PackedHeadroom:]
				} else {
					data[i], e = packRecord(raw[PackedHeadroom:], raw)
					if e != nil {
						break
					}
				}
				s.Stats.WireBytes -= uint64(len(raw) - len(data[i]))
			}
		}
		if e == nil {
			// Prior to the settings ACK only the normal, full settings
			// record is legal. Afterwards the packed mode is stream-only.
			if packed && s.active {
				s.Stats.RetryBytes -= (s.Stats.Retransmits - retries) * PackedHeadroom
			}
			e = write(data)
			if e == nil && hasRescue && packed && s.control.opt.ImpairedPath {
				e = s.sendRescue(now, batch[:n], data, write)
			}
		}
		clear(data)
		if e != nil {
			s.terminal = e
		}
	}
	s.direct = false
	s.packDirect = false
	for _, p := range batch[:n] {
		if !p.pinned {
			p.Release()
		}
	}
	return n, e
}

// WriteDue drains due control feedback before handing out borrowed data.
// The callback has the same synchronous contract as Sender.WriteDue and
// may be called twice. A failed write terminates both directions.
func (s *Session) WriteDue(now time.Duration, write func([][]byte) error) (int, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	if write == nil {
		return 0, ErrState
	}
	n := 0
	if a := s.rx.AckDue(now); a != nil {
		e := write([][]byte{a.Bytes()})
		a.Release()
		if e != nil {
			return 0, s.stop(e)
		}
		n++
	}
	m, e := s.tx.WriteDue(now, write)
	if e != nil {
		return n, s.stop(e)
	}
	return n + m, nil
}

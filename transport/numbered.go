package transport

import (
	"encoding/binary"
	"math"
	"time"
)

// OrderedHeader precedes each fragment in a reliable merged byte stream.
// The record number is independent of the authenticated transport sequence.
const OrderedHeader = 10
const OrderedData = Payload - OrderedHeader

// AppendNumbered copies a contiguous piece of application data straight to
// retransmission storage. Validate the entire write before reserving a
// single slot; there is no externally writable alias to any live packet.
func (s *Sender) AppendNumbered(now time.Duration, id uint32, first uint64, data []byte) error {
	if err := s.check(now); err != nil {
		return err
	}
	j := s.feed(id)
	if j == nil {
		return ErrState
	}
	if len(data) == 0 {
		return ErrFrame
	}
	count := 1 + (len(data)-1)/OrderedData
	if count > (math.MaxInt-Payload-j.end)/Payload || uint64(count) > math.MaxUint64-first {
		return ErrFrame
	}
	if count > s.Credit(id)/Payload {
		return ErrFull
	}
	for i := 0; i < count; i++ {
		body := j.reserveSlot(j.end).raw[Header : Header+Payload]
		binary.BigEndian.PutUint64(body, first+uint64(i))
		n := copy(body[OrderedHeader:], data)
		binary.BigEndian.PutUint16(body[8:], uint16(n))
		clear(body[OrderedHeader+n:])
		data = data[n:]
		j.end += Payload
	}
	if j.interactive {
		s.picker.maybeUrgent = true
	}
	return nil
}

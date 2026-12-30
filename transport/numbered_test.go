package transport

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
	"time"
)

func TestNumberedAtomicRing(tb *testing.T) {
	s := NewSender(FusedLane(), time.Hour)
	id, err := s.Begin(0, 4*Payload, false)
	if err != nil {
		tb.Fatal(err)
	}
	check := func() {
		if s.Credit(id) != 4*Payload || s.feed(id).end != 0 {
			tb.Fatal("partial reserve")
		}
	}
	if err = s.AppendNumbered(0, id, 0, make([]byte, 4*OrderedData+1)); err != ErrFull {
		tb.Fatal(err)
	}
	check()
	if err = s.AppendNumbered(0, id, math.MaxUint64, []byte{1}); err != ErrFrame {
		tb.Fatal(err)
	}
	check()
	if err = s.AppendNumbered(0, id, 0, nil); err != ErrFrame {
		tb.Fatal(err)
	}
	check()
	src := bytes.Repeat([]byte{87}, OrderedData*2+13)
	if err = s.AppendNumbered(0, id, 97, src); err != nil {
		tb.Fatal(err)
	}
	clear(src)
	if s.Credit(id) != Payload {
		tb.Fatal("credit")
	}
	for j, n := range []int{OrderedData, OrderedData, 13} {
		slot := s.feed(id).slot(j * Payload).raw[Header : Header+Payload]
		if binary.BigEndian.Uint64(slot) != uint64(97+j) || int(binary.BigEndian.Uint16(slot[8:])) != n ||
			!bytes.Equal(slot[OrderedHeader:OrderedHeader+n], bytes.Repeat([]byte{87}, n)) ||
			!bytes.Equal(slot[OrderedHeader+n:], make([]byte, OrderedData-n)) {
			tb.Fatal("incorrect frame", j)
		}
	}
}

package transport

import (
	"errors"
	"testing"
	"time"
)

func TestBorrowedBatchReset(t *testing.T) {
	s := NewSender(Clocked(), time.Minute)
	id, err := s.Begin(0, Payload*4, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Append(0, id, []byte("sample"), true); err != nil {
		t.Fatal(err)
	}
	closed := errors.New("sink error")
	n, err := s.WriteDue(0, func(d [][]byte) error {
		if len(d) != cap(d) || len(d) == 0 {
			t.Fatal("unbounded batch")
		}
		return closed
	})
	if n < 1 || err != closed || s.terminal != closed {
		t.Fatal(n, err)
	}
	for _, d := range s.writeViews {
		if d != nil {
			t.Fatal("retained payload")
		}
	}
}

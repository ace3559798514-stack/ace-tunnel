package transport

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestPackedLoanAndDelayedRetry(t *testing.T) {
	if Payload != 1366 && Payload != 1334 {
		t.Skip("matched compact image only")
	}
	opt := Sustained()
	s := NewSender(opt, 4*time.Second)
	r := NewReceiver(opt, 4*time.Second)
	want := make([]byte, 3*Payload+9)
	for i := range want {
		want[i] = byte((i/17 + i) % 251)
	}
	id, e := s.Begin(0, 4*Payload, false)
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Append(0, id, want, true); e != nil {
		t.Fatal(e)
	}
	var got []byte
	var wire, retries uint64
	var done, dropped bool
	var priorPN uint64
	var scratch [MaxWire]byte
	for now := time.Duration(0); now < 4*time.Second && !s.Done(); now += ms {
		_, e = s.WritePackedDue(now, func(b [][]byte) error {
			for _, data := range b {
				wire += uint64(len(data))
				body := scratch[PackedHeadroom : PackedHeadroom+len(data)]
				copy(body, data)
				clear(scratch[:PackedHeadroom])
				raw, e := ExpandPackedRecord(scratch[:], body)
				if e != nil {
					t.Fatal(e)
				}
				f, e := Decode(raw)
				if e != nil {
					t.Fatal(e)
				}
				if f.Kind == Stream {
					if len(data) != packedHeader+len(f.Data) || !bytes.Equal(f.Data, want[int(f.Offset):int(f.Offset)+len(f.Data)]) {
						t.Fatal("packed corruption")
					}
					if f.Offset == Payload {
						if !dropped {
							dropped = true
							priorPN = f.PN
							continue
						}
						if f.PN <= priorPN {
							t.Fatal("stale header on retry")
						}
						retries += uint64(len(data))
					}
				}
				err := r.Input(now, raw, func(flow uint32, b []byte, last, datagram bool) error {
					if flow != id || done || datagram {
						t.Fatal("wrong flow or duplicate delivery")
					}
					got = append(got, b...)
					done = last
					return nil
				})
				if err != nil {
					return err
				}
			}
			return nil
		})
		if e != nil {
			t.Fatal(e)
		}
		if ack := r.AckDue(now); ack != nil {
			err := s.Feedback(now, ack.Bytes())
			ack.Release()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if !dropped || !done || !s.Done() || !bytes.Equal(want, got) || retries == 0 || wire != s.Stats.WireBytes || retries != s.Stats.RetryBytes {
		t.Fatal("invalid completion", len(got), wire, retries, s.Stats)
	}
}
func TestPackedFailsClosed(t *testing.T) {
	var dst [MaxWire]byte
	for _, body := range [][]byte{nil, {}, make([]byte, 10), make([]byte, packedHeader+Payload+1), append([]byte{Version, Settings}, make([]byte, Header+2)...), {packedTag | 1, 1, 0, 0, 0, 1, 0, 0, 0, 1, 4}} {
		if _, e := ExpandPackedRecord(dst[:], body); !errors.Is(e, ErrFrame) {
			t.Fatalf("invalid packed length %d", len(body))
		}
	}
	for _, opt := range []Options{Efficient(), Adaptive(), Selective()} {
		s := NewSender(opt, time.Minute)
		if _, e := s.WritePackedDue(0, func([][]byte) error { t.Fatal("incompatible send"); return nil }); e != ErrState {
			t.Fatal(e)
		}
	}
	if Payload == 1366 || Payload == 1334 {
		s := NewSender(Sustained(), time.Minute)
		failure := errors.New("writer unavailable")
		if _, err := s.WritePackedDue(0, func([][]byte) error { return failure }); err != failure {
			t.Fatal(err)
		}
		if _, err := s.WritePackedDue(20*ms, func([][]byte) error { t.Fatal("reused failed writer"); return nil }); err != failure {
			t.Fatal(err)
		}
	}
}

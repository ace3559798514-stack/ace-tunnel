package transport

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"testing"
	"time"
)

const ms = time.Millisecond

func TestWire(t *testing.T) {
	for _, s := range []string{"02020100000000000000000100000001000000000000000061", "0204000000000000000000020000000000000000000000000100000000000000010000000000000001"} {
		b, _ := hex.DecodeString(s)
		f, e := Decode(b)
		if e != nil {
			t.Fatal(e)
		}
		p := packet(f)
		if !bytes.Equal(b, p.Bytes()) {
			t.Fatal("roundtrip")
		}
		p.Release()
		old := bytes.Clone(b)
		old[0] = 1
		if _, e := Decode(old); e == nil {
			t.Fatal("accepted prior wire version")
		}
		for _, i := range []int{0, 1, 3} {
			c := bytes.Clone(b)
			c[i] = 255
			if _, e := Decode(c); e == nil {
				t.Fatal(i)
			}
		}
		if _, e := Decode(b[:23]); e == nil {
			t.Fatal("short")
		}
	}
}
func FuzzDecode(t *testing.F) {
	t.Add([]byte{})
	p := packet(Frame{Stream, 1, 2, 1, 0, []byte("ok")})
	t.Add(bytes.Clone(p.Bytes()))
	p.Release()
	t.Fuzz(func(t *testing.T, b []byte) {
		f, e := Decode(b)
		if e == nil {
			out := packet(f)
			defer out.Release()
			if !bytes.Equal(b, out.Bytes()) {
				t.Fatal("roundtrip")
			}
		}
	})
}
func discard(uint32, []byte, bool, bool) error { return nil }
func TestBoundsAndExpiry(t *testing.T) {
	s := NewSender(Adaptive(), 50*ms)
	if _, e := s.Enqueue(make([]byte, MaxQueued+1), false, false); e != ErrFull {
		t.Fatal(e)
	}
	for i := 0; i < MaxFlows; i++ {
		if _, e := s.Enqueue([]byte{1}, false, false); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := s.Enqueue([]byte{1}, false, false); e != ErrFull {
		t.Fatal(e)
	}
	if s.Renew(10*ms, 40*ms) != nil || s.Renew(40*ms, time.Hour) != ErrExpired {
		t.Fatal("late permit")
	}
	if _, e := s.Poll(41*ms, nil); e != ErrExpired {
		t.Fatal(e)
	}
	r := NewReceiver(Adaptive(), 50*ms)
	if r.Renew(50*ms, time.Hour) != ErrExpired || r.Input(51*ms, nil, nil) != ErrExpired {
		t.Fatal("revival")
	}
	if valid(Frame{Stream, 1, 2, 3, math.MaxUint64 - 1023, nil}) {
		t.Fatal("overflow")
	}
}
func TestTimeout(t *testing.T) {
	s := NewSender(Adaptive(), time.Minute)
	var batch [MaxBatch]*Packet
	for now := time.Duration(0); now < 16*time.Second; now += 10 * ms {
		n, e := s.Poll(now, batch[:])
		for _, p := range batch[:n] {
			p.Release()
		}
		if e != nil {
			if !errors.Is(e, ErrTimeout) || s.Stats.Retransmits > 5 {
				t.Fatal(e)
			}
			return
		}
	}
	t.Fatal("unbounded retries")
}
func TestRepair(t *testing.T) {
	for missing := 0; missing < 8; missing++ {
		s := NewSender(Adaptive(), time.Minute)
		r := NewReceiver(Adaptive(), time.Minute)
		s.active = true
		s.hello = true
		s.sequence = 1
		s.control.Group = 8
		s.control.Window = 100
		r.active = true
		r.window.accept(1)
		data := make([]byte, Payload*8)
		for i := range data {
			data[i] = byte(i/Payload + 1)
		}
		_, _ = s.Enqueue(data, false, false)
		var out bytes.Buffer
		sink := func(_ uint32, b []byte, _ bool, _ bool) error { _, e := out.Write(b); return e }
		for i := 0; i < 9; i++ {
			p, e := s.produce(time.Duration(i) * ms)
			if e != nil || p == nil {
				t.Fatal(i, e)
			}
			if i != missing {
				if e = r.Input(time.Duration(i)*ms, p.Bytes(), sink); e != nil {
					t.Fatal(e)
				}
			}
			p.Release()
		}
		if !bytes.Equal(data, out.Bytes()) || r.Stats.Recovered != 1 {
			t.Fatal(missing)
		}
		ack := r.AckDue(10 * ms)
		if ack == nil {
			t.Fatal("ack")
		}
		if s.Feedback(10*ms, ack.Bytes()) != nil || !s.Done() || s.Stats.Recovered != 1 {
			t.Fatal("repair ack")
		}
		ack.Release()
	}
}
func TestDuplicateAndGap(t *testing.T) {
	r := NewReceiver(Adaptive(), time.Minute)
	r.active = true
	r.window.accept(1)
	count := 0
	sink := func(_ uint32, b []byte, _ bool, _ bool) error { count += len(b); return nil }
	for _, pn := range []uint64{3, 3, 2, 4} {
		f := Frame{Stream, 0, pn, 1, 0, make([]byte, Payload)}
		if pn == 3 {
			f.Flags = 1
			f.Offset = Payload
		}
		p := packet(f)
		e := r.Input(0, p.Bytes(), sink)
		p.Release()
		if e != nil {
			t.Fatal(e)
		}
	}
	if count != 2*Payload || r.Stats.Duplicates != 1 || r.bytes != 0 {
		t.Fatal(count)
	}
	p := packet(Frame{Stream, 1, 5, 3, MaxReorder, []byte{1}})
	defer p.Release()
	if r.Input(0, p.Bytes(), sink) != ErrFull {
		t.Fatal("window")
	}
}
func TestLostDatagramNotRetried(t *testing.T) {
	s := NewSender(Adaptive(), time.Minute)
	s.active = true
	s.hello = true
	s.sequence = 1
	_, _ = s.Enqueue([]byte{1}, true, true)
	p, _ := s.produce(0)
	p.Release()
	if p, e := s.produce(time.Second); p != nil || e != nil || !s.Done() || s.Stats.Retransmits != 0 {
		t.Fatal("datagram")
	}
}
func TestMalformedAck(t *testing.T) {
	s := NewSender(Adaptive(), time.Minute)
	var a [17]byte
	a[0] = 1
	be.PutUint64(a[1:], 1)
	be.PutUint64(a[9:], 2)
	p := packet(Frame{Ack, 0, 1, 0, 0, a[:]})
	defer p.Release()
	if s.Feedback(0, p.Bytes()) != ErrFrame {
		t.Fatal("ack unsent")
	}
}
func BenchmarkPair(b *testing.B) {
	// Same pacing and equal delivered bytes for all before/after runs.
	for _, mode := range []struct {
		name string
		o    Options
	}{{"fixed", Options{}}, {"feedback", Adaptive()}} {
		b.Run(mode.name, func(b *testing.B) {
			data := make([]byte, 1<<20)
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			var packets [MaxBatch]*Packet
			for i := 0; i < b.N; i++ {
				s := NewSender(mode.o, time.Minute)
				r := NewReceiver(mode.o, time.Minute)
				_, _ = s.Enqueue(data, false, false)
				for now := time.Duration(0); !s.Done(); now += 20 * time.Microsecond {
					n, e := s.Poll(now, packets[:])
					if e != nil {
						b.Fatal(e)
					}
					for _, p := range packets[:n] {
						if e := r.Input(now, p.Bytes(), discard); e != nil {
							b.Fatal(e)
						}
						p.Release()
						if ack := r.AckDue(now); ack != nil {
							if e := s.Feedback(now, ack.Bytes()); e != nil {
								b.Fatal(e)
							}
							ack.Release()
						}
					}
					if ack := r.AckDue(now); ack != nil {
						if e := s.Feedback(now, ack.Bytes()); e != nil {
							b.Fatal(e)
						}
						ack.Release()
					}
				}
				if r.Stats.Delivered != uint64(len(data)) {
					b.Fatal("bytes")
				}
			}
		})
	}
}

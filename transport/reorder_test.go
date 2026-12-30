package transport

import (
	"bytes"
	"testing"
	"time"
)

func TestReorderArena(t *testing.T) {
	r := NewReceiver(Clocked(), time.Minute)
	payload := make([]byte, Payload)
	var want [3]int
	put := func(id uint32, k int, final bool) error {
		n := Payload
		var flag byte
		if final {
			flag = 1
			n = 23
		}
		payload[0] = byte(k)
		return r.deliver(Frame{Flow: id, Kind: Stream, Offset: uint64(k * Payload), Flags: flag, Data: payload[:n]}, func(fid uint32, b []byte, fin, d bool) error {
			i := fid / 2
			if d || b[0] != byte(want[i]) || fin != (len(b) == 23) {
				t.Fatalf("order %d %d", i, want[i])
			}
			want[i]++
			return nil
		})
	}
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	const size = SparseBytes / Payload
	for i := size - 1; i > 0; i-- {
		must(put(1, i, false))
	}
	if r.owner != r.flow[1] || r.created != size {
		t.Fatal("promotion", r.created)
	}
	if e := put(1, size, false); e != ErrFull {
		t.Fatal("window", e)
	}
	must(put(1, size-1, false))
	old, ok := r.flow[1].lookup(Payload)
	if !ok || old.data[0] != 1 || bytes.Equal(old.data, payload) {
		t.Fatal("borrow survived")
	}
	if e := put(1, 1, true); e != ErrFrame {
		t.Fatal("short FIN", e)
	}
	must(put(1, 0, false))
	if r.bytes != 0 || len(r.freeFragments) != size || want[0] != size {
		t.Fatal("drain", r.bytes, len(r.freeFragments), want)
	}
	for i := 200; i > 0; i-- {
		must(put(1, i+size, i == 200))
		must(put(3, i, i == 200))
	}
	if r.flow[3].ring != nil {
		t.Fatal("second promoted")
	}
	must(put(3, 0, false))
	must(put(1, size, false))
	if r.owner != nil || r.bytes != 0 || r.created != size {
		t.Fatal("not recycled")
	}
	for i := 200; i > 0; i-- {
		must(put(5, i, i == 200))
	}
	if r.owner != r.flow[5] {
		t.Fatal("new owner")
	}
	must(put(5, 0, false))
	if r.owner != nil || r.bytes != 0 || len(r.freeFragments) != size || want != [3]int{size + 201, 201, 201} {
		t.Fatal("end", r.bytes, len(r.freeFragments), want)
	}
}

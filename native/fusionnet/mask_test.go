package fusionnet

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
)

// Capture the bytes at the datagram boundary. No sockets, user traffic,
// accounts, or persisted cryptographic material are involved.
type wireSample struct {
	net.PacketConn
	packets [][]byte
	fail    bool
}

func (w *wireSample) WriteTo(p []byte, _ net.Addr) (int, error) {
	w.packets = append(w.packets, bytes.Clone(p))
	if w.fail {
		return 0, io.ErrShortWrite
	}
	return len(p), nil
}
func (w *wireSample) WriteBatchTo(ps [][]byte, a net.Addr) error {
	for _, p := range ps {
		if _, e := w.WriteTo(p, a); e != nil {
			return e
		}
	}
	return nil
}
func testSide(t *testing.T, server bool, lane int) (*maskedPackets, *wireSample) {
	t.Helper()
	w := new(wireSample)
	key := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{71}, 32))
	pc, e := MaskPackets(w, key, lane, server)
	if e != nil {
		t.Fatal(e)
	}
	return pc.(*maskedPackets), w
}
func TestCoverSendOrderingAndFailures(t *testing.T) {
	send, w := testSide(t, false, 0)
	recv, _ := testSide(t, true, 0)
	w.fail = true
	if _, e := send.WriteTo([]byte("test"), nil); !errors.Is(e, io.ErrShortWrite) {
		t.Fatal(e)
	}
	w.fail = false
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b := bytes.Repeat([]byte{byte(i)}, 381)
			for range 10 {
				if _, e := send.WriteTo(b, nil); e != nil {
					t.Error(e)
				}
				if e := send.WriteBatchTo([][]byte{b, b, b}, nil); e != nil {
					t.Error(e)
				}
			}
		}()
	}
	wg.Wait()
	if len(w.packets) != 961 {
		t.Fatal("unexpected packet count")
	}
	for i, wire := range w.packets {
		var h [16]byte
		recv.rx.header.Decrypt(h[:], wire[:16])
		if uint64(be.Uint32(h[12:])) != uint64(i) {
			t.Fatal("sequence reused or skipped", i)
		}
		if _, e := recv.rx.open(wire); e != nil {
			t.Fatal(e)
		}
	}
	if send.tx.next != 961 {
		t.Fatal("send reservation")
	}
}
func TestCoverRejectsInvalidAndReplayed(t *testing.T) {
	sender, w := testSide(t, true, 0)
	r, _ := testSide(t, false, 0)
	wrongDir, _ := testSide(t, true, 0)
	b := bytes.Repeat([]byte{10}, maxPacket-envelopeSize)
	if _, e := sender.WriteTo(b, nil); e != nil {
		t.Fatal(e)
	}
	wire := w.packets[0]
	if len(wire) != maxPacket {
		t.Fatal("wrong MTU")
	}
	invalid := func(recv *maskedPackets, record []byte) {
		t.Helper()
		if p, e := recv.rx.open(bytes.Clone(record)); e != nil || len(p) != 0 {
			t.Fatal("accepted malformed data", e)
		}
	}
	invalid(wrongDir, wire)
	if PathCount > 1 {
		wrongLane, _ := testSide(t, false, 1)
		invalid(wrongLane, wire)
	}
	for _, i := range []int{0, 12, 15, 17, 256, len(wire) - 1} {
		bad := bytes.Clone(wire)
		bad[i] ^= 32
		invalid(r, bad)
	}
	for _, n := range []int{0, 2, 16, 32, 52, len(wire) - 1} {
		invalid(r, wire[:n])
	}
	if r.rx.current.gcm != nil {
		t.Fatal("advanced state before authenticating")
	}
	good, e := r.rx.open(bytes.Clone(wire))
	if e != nil || !bytes.Equal(good, b) {
		t.Fatal("valid packet rejected")
	}
	invalid(r, wire)
	if _, e = sender.WriteTo(append(b, 1), nil); !errors.Is(e, io.ErrShortBuffer) {
		t.Fatal(e)
	}
	if e = sender.WriteBatchTo([][]byte{b, nil}, nil); e == nil || sender.tx.next != 1 {
		t.Fatal("invalid batch")
	}
}
func TestCoverEpochTransitionAndTerminalLimit(t *testing.T) {
	s, w := testSide(t, true, 0)
	r, _ := testSide(t, false, 0)
	s.tx.next = rotateAfter - 2
	b := []byte("data")
	if e := s.WriteBatchTo([][]byte{b, b, b, b}, nil); e != nil {
		t.Fatal(e)
	}
	for _, n := range []int{0, 2, 1, 3} {
		p, e := r.rx.open(bytes.Clone(w.packets[n]))
		if e != nil || !bytes.Equal(p, b) {
			t.Fatalf("packet %d %v", n, e)
		}
	}
	if r.rx.previous.gcm == nil || r.rx.current.epoch != 1 || r.rx.previous.epoch != 0 {
		t.Fatal("wrong epochs")
	}
	if p, e := r.rx.open(bytes.Clone(w.packets[1])); e != nil || p != nil {
		t.Fatal("old frame was replayed")
	}
	s.tx.next = maxPackets - 1
	if e := s.WriteBatchTo([][]byte{b, b}, nil); !errors.Is(e, expiredMask) {
		t.Fatal("batch crossed limit")
	}
	if _, e := s.WriteTo(b, nil); e != nil {
		t.Fatal(e)
	}
	if _, e := s.WriteTo(b, nil); !errors.Is(e, expiredMask) {
		t.Fatal("exceeded cap")
	}
}
func TestCoverReopenAndInvalidGrant(t *testing.T) {
	s, w := testSide(t, false, 0)
	next, _ := testSide(t, false, 0)
	if s.tx.session == next.tx.session {
		t.Fatal("session reused")
	}
	if _, e := s.WriteTo([]byte("data"), nil); e != nil {
		t.Fatal(e)
	}
	if _, e := next.WriteTo([]byte("data"), nil); e != nil {
		t.Fatal(e)
	}
	if s.tx.nonce != next.tx.nonce {
		t.Fatal("test expected both initial sequence numbers")
	}
	// The epoch keys must differ for separate writers, even for sequence zero.
	old := w.packets[0]
	if _, e := next.tx.current.gcm.Open(nil, next.tx.nonce[:], old[16:], old[:16]); e == nil {
		t.Fatal("key survived a new writer")
	}
	key := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{93}, 32))
	for _, v := range []string{"", key, key[:42], "*" + key[1:]} {
		if _, e := WithPacketMask(func(*net.UDPAddr) (net.PacketConn, error) { panic("opened invalid configuration") }, key, v); e == nil {
			t.Fatal("bad mask accepted")
		}
	}
}

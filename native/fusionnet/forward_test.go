package fusionnet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
)

type forwardWriter func([]byte) (int, error)

func (f forwardWriter) Write(p []byte) (int, error) { return f(p) }

func TestPaidUploadBoundaries(t *testing.T) {
	// A peer can send a larger mux frame than our usual transmit size.
	data := bytes.Repeat([]byte{1, 2, 3}, 16000)
	for _, tc := range []struct {
		name    string
		want    int
		err     error
		charges []int
	}{
		{"ok", len(data), nil, []int{32768, len(data) - 32768}},
		{"denied", 32768, errPolicy, []int{32768, len(data) - 32768}},
		{"canceled", 32768, context.Canceled, []int{32768}},
		{"short", 32767, io.ErrShortWrite, []int{32768}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			var output bytes.Buffer
			var calls []int
			w := paidUpload{ctx: ctx, pay: func(up bool, n int) bool {
				if !up {
					t.Fatal("wrong direction")
				}
				calls = append(calls, n)
				return tc.name != "denied" || len(calls) == 1
			}, to: forwardWriter(func(p []byte) (int, error) {
				if cap(p) != len(p) || len(calls) == 0 {
					t.Fatal("unchecked write")
				}
				switch tc.name {
				case "canceled":
					stop()
				case "short":
					p = p[:len(p)-1]
				}
				return output.Write(p)
			})}
			n, e := w.Write(data)
			if n != tc.want || !errors.Is(e, tc.err) || !bytes.Equal(output.Bytes(), data[:tc.want]) || !slices.Equal(calls, tc.charges) {
				t.Fatal(n, e, calls, output.Len())
			}
		})
	}
}

type packetMemory struct {
	net.Conn
	data   bytes.Buffer
	closed bool
}

func (m *packetMemory) Close() error                { m.closed = true; return nil }
func (m *packetMemory) Read(p []byte) (int, error)  { return m.data.Read(p[:min(2, len(p))]) }
func (m *packetMemory) Write(p []byte) (int, error) { return m.data.Write(p) }

func TestDatagramStorage(t *testing.T) {
	m := new(packetMemory)
	u := &Packets{c: m}
	const addr = "1.1.1.1:53"
	full := bytes.Repeat([]byte{3}, maxDatagram)
	if u.Send(full, addr) != nil || u.Send([]byte{7}, addr) != nil {
		t.Fatal("write failed")
	}
	if m.data.Len() != 16+maxDatagram+1 {
		t.Fatal("frame size")
	}
	head := []byte{1, 1, 1, 1, 0, 53, 8, 0}
	if !bytes.Equal(m.data.Bytes()[:8], head) {
		t.Fatal("wire encoding")
	}
	first, a, e := u.Receive()
	if e != nil || a != addr {
		t.Fatal(e, a)
	}
	second, a, e := u.Receive()
	if e != nil || a != addr || !bytes.Equal(second, []byte{7}) {
		t.Fatal(e, a, second)
	}
	second[0] = 0
	if !bytes.Equal(first, full) {
		t.Fatal("reused an externally owned receive slice")
	}
	for _, bad := range []string{"127.0.0.1:53", "10.1.2.3:80", "[::1]:53", "1.1.1.1:0"} {
		if !errors.Is(u.Send([]byte{1}, bad), errFlow) {
			t.Fatal("allowed", bad)
		}
	}
	if !errors.Is(u.Send(nil, addr), errFlow) || !errors.Is(u.Send(make([]byte, maxDatagram+1), addr), errFlow) || m.data.Len() != 0 {
		t.Fatal("invalid packet sent")
	}
}

type onePacket struct {
	address string
	sent    bool
	body    []byte
}

func (*onePacket) Close() error                          { return nil }
func (p *onePacket) Send(b []byte, address string) error { p.sent = true; return nil }
func (p *onePacket) Receive() ([]byte, string, error) {
	if p.body == nil {
		return nil, "", io.EOF
	}
	body := p.body
	p.body = nil
	return body, p.address, nil
}

func TestDatagramRelayChecksBeforeForwarding(t *testing.T) {
	for _, up := range []bool{true, false} {
		for _, invalid := range []bool{true, false} {
			m := new(packetMemory)
			app := &Packets{c: m}
			peer := &onePacket{address: "1.1.1.1:53", body: []byte{42}}
			header := []byte{1, 1, 1, 1, 0, 53, 0, 1, 42}
			if invalid {
				peer.address = "10.1.1.1:53"
				header[0] = 10
			}
			var from, to DatagramExit = peer, app
			if up {
				m.data.Write(header)
				from, to = to, from
			}
			calls := 0
			copyDatagrams(context.Background(), to, from, up, func(dir bool, n int) bool {
				if dir != up || n != 1 {
					t.Fatal(dir, n)
				}
				calls++
				return false
			})
			if invalid && calls != 0 || !invalid && calls != 1 || peer.sent || !up && m.data.Len() != 0 || invalid && up && !m.closed {
				t.Fatal("policy or payment bypass", up, invalid, calls, peer.sent, m.data.Len(), m.closed)
			}
		}
	}
}

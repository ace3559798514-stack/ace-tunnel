package fusionnet

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/smux"
)

// Exercise the actual flow dispatcher on an in-memory mux. No name leaves
// the test resolver and none of the illustrated IPs is dialed.
func destinationMux(t *testing.T, exit Exit) *Client {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	left, right := net.Pipe()
	c, err := newGroupClient([]*quietPipe{{Conn: left, done: make(chan struct{})}})
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = servePart(ctx, right, exit, make(chan struct{}, maxFlows), 1)
	}()
	t.Cleanup(func() {
		cancel()
		_ = c.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("flow dispatcher did not stop")
		}
	})
	return c
}

type destinationPacket struct {
	b []byte
	a netip.AddrPort
}

type destinationEcho struct {
	inbox chan destinationPacket
	done  chan struct{}
	close sync.Once
	sent  *atomic.Int32
}

func (e *destinationEcho) Close() error {
	e.close.Do(func() { close(e.done) })
	return nil
}

func (e *destinationEcho) Send(b []byte, name string) error {
	a, err := netip.ParseAddrPort(name)
	if err != nil {
		return err
	}
	return e.send(b, a)
}

func (e *destinationEcho) send(b []byte, a netip.AddrPort) error {
	e.sent.Add(1)
	select {
	case e.inbox <- destinationPacket{bytes.Clone(b), a}:
		return nil
	case <-e.done:
		return io.EOF
	}
}

func (e *destinationEcho) Receive() ([]byte, string, error) {
	b, a, err := e.receive()
	return b, a.String(), err
}

func (e *destinationEcho) receive() ([]byte, netip.AddrPort, error) {
	select {
	case got := <-e.inbox:
		return got.b, got.a, nil
	case <-e.done:
		return nil, netip.AddrPort{}, io.EOF
	}
}

type destinationFastEcho struct{ *destinationEcho }

func (e destinationFastEcho) SendAddrPort(b []byte, a netip.AddrPort) error {
	if cap(b) != len(b) {
		return errFlow
	}
	return e.send(b, a)
}
func (e destinationFastEcho) ReceiveAddrPort() ([]byte, netip.AddrPort, error) {
	return e.receive()
}
func (e destinationFastEcho) Send([]byte, string) error        { return errFlow }
func (e destinationFastEcho) Receive() ([]byte, string, error) { return nil, "", errFlow }

type destinationFixture struct {
	up, down, lookups, sent, opened atomic.Int32
	deny                            atomic.Bool
}

func (f *destinationFixture) exit(fast bool, policy *DestinationPolicy) Exit {
	return Exit{
		Destinations: policy,
		TCP: func(ctx context.Context, addr netip.AddrPort) (net.Conn, error) {
			f.opened.Add(1)
			if ctx.Err() != nil || addr.String() != "1.1.1.1:443" && addr.String() != "[2606:4700:4700::1111]:443" {
				return nil, errFlow
			}
			client, echo := net.Pipe()
			go func() {
				defer echo.Close()
				_, _ = io.Copy(echo, echo)
			}()
			return client, nil
		},
		UDP: func(context.Context) (DatagramExit, error) {
			f.opened.Add(1)
			e := &destinationEcho{inbox: make(chan destinationPacket, 1), done: make(chan struct{}), sent: &f.sent}
			if fast {
				return destinationFastEcho{e}, nil
			}
			return e, nil
		},
		Pay: func(upload bool, n int) bool {
			if f.deny.Load() {
				return false
			}
			if upload {
				f.up.Add(int32(n))
			} else {
				f.down.Add(int32(n))
			}
			return true
		},
	}
}

func (f *destinationFixture) LookupNetIP(ctx context.Context, network, name string) ([]netip.Addr, error) {
	f.lookups.Add(1)
	if network != "ip" || ctx.Err() != nil {
		return nil, errFlow
	}
	switch name {
	case "example.org.":
		return []netip.Addr{netip.MustParseAddr("2606:4700:4700::1111")}, nil
	case "mixed.example.org.":
		return []netip.Addr{netip.MustParseAddr("1.1.1.1"), netip.MustParseAddr("169.254.169.254")}, nil
	default:
		return nil, errFlow
	}
}

func TestDestinationMux(t *testing.T) {
	for _, fast := range []bool{false, true} {
		name := "DatagramExit"
		if fast {
			name = "AddrPortExit"
		}
		t.Run(name, func(t *testing.T) {
			f := new(destinationFixture)
			c := destinationMux(t, f.exit(fast, &DestinationPolicy{IPv6: true, Resolver: f}))
			if _, err := c.TCP("example.org:443"); err == nil {
				t.Fatal("baseline TCP accepted host")
			}
			if _, err := c.TCPExtended("mixed.example.org:443"); err == nil || f.opened.Load() != 0 {
				t.Fatal("mixed DNS reached TCP exit")
			}
			var paid int32
			for _, target := range []string{"1.1.1.1:443", "[2606:4700:4700::1111]:443", "EXample.org.:443"} {
				s, err := c.TCPExtended(target)
				if err != nil {
					t.Fatal(target, err)
				}
				if err = s.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
					t.Fatal(err)
				}
				payload := []byte("extended TCP")
				if err = writeFull(s, payload); err != nil {
					t.Fatal(err)
				}
				got := make([]byte, len(payload))
				if _, err = io.ReadFull(s, got); err != nil || !bytes.Equal(got, payload) {
					t.Fatal("TCP relay", err)
				}
				_ = s.Close()
				paid += int32(len(payload))
			}
			u, err := c.PacketsExtended()
			if err != nil {
				t.Fatal(err)
			}
			defer u.Close()
			limit := time.Now().Add(3 * time.Second)
			if u.LocalAddr() == nil || u.SetDeadline(limit) != nil || u.SetReadDeadline(limit) != nil || u.SetWriteDeadline(limit) != nil {
				t.Fatal("address or deadline delegation")
			}
			if u.Send(nil, "example.org:53") == nil || u.Send([]byte{1}, "[::1]:53") == nil || u.Send(make([]byte, maxDatagram+1), "example.org:53") == nil {
				t.Fatal("accepted bad local input")
			}
			for _, tc := range []struct {
				dst, source string
				n           int
			}{
				{"1.1.1.1:53", "1.1.1.1:53", 1},
				{"[2606:4700:4700::1111]:53", "[2606:4700:4700::1111]:53", maxDatagram},
				{"example.org:443", "[2606:4700:4700::1111]:443", 11},
				{"Example.ORG.:53", "[2606:4700:4700::1111]:53", 12},
			} {
				payload := bytes.Repeat([]byte{23}, tc.n)
				if err = u.Send(payload, tc.dst); err != nil {
					t.Fatal(err)
				}
				got, src, err := u.Receive()
				if err != nil || !bytes.Equal(got, payload) || src != tc.source {
					t.Fatal("UDP relay", src, err)
				}
				paid += int32(len(payload))
			}
			if f.up.Load() != paid || f.down.Load() != paid || f.lookups.Load() != 3 || f.sent.Load() != 4 {
				t.Fatal("wrong meter or pin", paid, f.up.Load(), f.down.Load(), f.lookups.Load(), f.sent.Load())
			}
			if err = u.Send([]byte{1}, "mixed.example.org:53"); err != nil {
				t.Fatal(err)
			}
			if _, _, err = u.Receive(); err == nil || f.sent.Load() != 4 || f.up.Load() != paid || f.down.Load() != paid {
				t.Fatal("mixed DNS reached UDP exit")
			}
			denied, err := c.PacketsExtended()
			if err != nil {
				t.Fatal(err)
			}
			defer denied.Close()
			f.deny.Store(true)
			_ = denied.SetDeadline(time.Now().Add(3 * time.Second))
			if err = denied.Send([]byte{1}, "example.org:53"); err != nil {
				t.Fatal(err)
			}
			if _, _, err = denied.Receive(); err == nil || f.sent.Load() != 4 || f.up.Load() != paid || f.down.Load() != paid {
				t.Fatal("unpaid upload reached exit")
			}
		})
	}
}

func TestDestinationNoImplicitDowngrade(t *testing.T) {
	f := new(destinationFixture)
	c := destinationMux(t, f.exit(false, nil))
	if _, err := c.TCPExtended("1.1.1.1:443"); err == nil {
		t.Fatal("unsupported TCP operation silently retried")
	}
	if _, err := c.PacketsExtended(); err == nil || f.opened.Load() != 0 {
		t.Fatal("unsupported UDP operation silently retried")
	}
	s, err := c.TCP("1.1.1.1:443")
	if err != nil {
		t.Fatal("baseline broken", err)
	}
	_ = s.Close()
	u, err := c.Packets()
	if err != nil {
		t.Fatal("baseline broken", err)
	}
	defer u.Close()
	if u.Send([]byte{1}, "example.org:53") == nil || u.Send([]byte{1}, "[2606:4700:4700::1111]:53") == nil {
		t.Fatal("baseline UDP accepted extended destination")
	}
	if f.opened.Load() != 2 || f.lookups.Load() != 0 {
		t.Fatal("unexpected exit attempts")
	}
}

func TestDestinationOptIn(t *testing.T) {
	f := new(destinationFixture)
	c := destinationMux(t, f.exit(false, &DestinationPolicy{}))
	for _, addr := range []string{"example.org:443", "[2606:4700:4700::1111]:443"} {
		if _, err := c.TCPExtended(addr); err == nil {
			t.Fatal("disabled destination accepted", addr)
		}
		u, err := c.PacketsExtended()
		if err != nil {
			t.Fatal(err)
		}
		_ = u.SetDeadline(time.Now().Add(3 * time.Second))
		if err = u.Send([]byte{1}, addr); err != nil {
			t.Fatal(err)
		}
		if _, _, err = u.Receive(); err == nil {
			t.Fatal("disabled UDP destination accepted")
		}
		_ = u.Close()
	}
	if f.opened.Load() != 2 || f.up.Load() != 0 || f.sent.Load() != 0 {
		t.Fatal("disabled destination reached exit")
	}
}

func TestDestinationOpenRequiresAck(t *testing.T) {
	for _, tc := range []struct {
		name  string
		want  []byte
		reply []byte
	}{
		{"TCP invalid ACK", []byte{3, 1, 4, 1, 1, 1, 1, 1, 187}, []byte{2}},
		{"UDP rejection", []byte{4, 0, 0, 0, 0, 0, 0}, []byte{0}},
		{"UDP no ACK", []byte{4, 0, 0, 0, 0, 0, 0}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			left, right := net.Pipe()
			c, err := newGroupClient([]*quietPipe{{Conn: left, done: make(chan struct{})}})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			server, err := smux.Server(right, config())
			if err != nil {
				t.Fatal(err)
			}
			defer server.Close()
			done := make(chan error, 1)
			go func() {
				s, err := server.AcceptStream()
				if err != nil {
					done <- err
					return
				}
				defer s.Close()
				buf := make([]byte, len(tc.want))
				if _, err = io.ReadFull(s, buf); err == nil && !bytes.Equal(buf, tc.want) {
					err = errFlow
				}
				if err == nil && tc.reply != nil {
					err = writeFull(s, tc.reply)
				}
				done <- err
			}()
			if tc.want[0] == codecTCPExtended {
				_, err = c.TCPExtended("1.1.1.1:443")
			} else {
				_, err = c.PacketsExtended()
			}
			if serverErr := <-done; serverErr != nil || err == nil {
				t.Fatal("opener or ACK", serverErr, err)
			}
		})
	}
}

func TestDestinationDatagramWire(t *testing.T) {
	m := new(packetMemory)
	client := &Packets{c: m, extended: true}
	if err := client.Send([]byte{7, 8}, "Example.org.:53"); err != nil {
		t.Fatal(err)
	}
	want := append(append([]byte{3, 11}, "example.org"...), 0, 53, 0, 2, 7, 8)
	if !bytes.Equal(m.data.Bytes(), want) {
		t.Fatalf("bad datagram %x", m.data.Bytes())
	}
	// Server replies cannot supply a name for the client to resolve.
	if _, _, err := client.Receive(); err == nil || !m.closed {
		t.Fatal("accepted named source")
	}
	f := new(destinationFixture)
	for _, tail := range [][]byte{nil, {0}, {0, 0}, {8, 1}, {0, 2, 7}} {
		m := new(packetMemory)
		m.data.Write(want[:len(want)-4])
		m.data.Write(tail)
		wire := &Packets{c: m, extended: true, node: &destinationSession{ctx: t.Context(), policy: DestinationPolicy{Resolver: f, IPv6: true}}}
		if _, _, err := wire.Receive(); err == nil || !m.closed || f.lookups.Load() != 0 {
			t.Fatalf("bad datagram reached resolver: %x", tail)
		}
	}
	for _, badSource := range []string{"example.org:53", "[::1]:53", "[2001:db8::1]:53", "169.254.169.254:80", "[2606:4700:4700::1111]:53"} {
		m := new(packetMemory)
		wire := &Packets{c: m, extended: true, node: &destinationSession{ctx: t.Context()}}
		src := &onePacket{address: badSource, body: []byte{7}}
		copyDatagrams(t.Context(), wire, src, false, func(bool, int) bool {
			t.Fatal("charged invalid or disabled source", badSource)
			return true
		})
		if m.data.Len() != 0 {
			t.Fatal("forwarded invalid or disabled source", badSource)
		}
	}
}

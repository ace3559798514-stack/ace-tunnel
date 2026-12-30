package fusionnet

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
)

func loopOffer(p *localPeer, network string, count *atomic.Int32) Candidate {
	ip := net.IPv4(127, 0, 0, 1).To4()
	if strings.HasSuffix(network, "6") {
		ip = net.IPv6loopback
	}
	a := Candidate{Address: netip.AddrPortFrom(netip.MustParseAddr(ip.String()), FirstPort), Network: network}
	if network[:3] == "tcp" {
		a.OpenTCP = func(ctx context.Context, family string, addr netip.AddrPort) (net.Conn, error) {
			count.Add(1)
			if family != network || addr != a.Address {
				return nil, errPolicy
			}
			ln, e := net.ListenTCP(family, &net.TCPAddr{IP: ip})
			if e != nil {
				return nil, e
			}
			_ = ln.SetDeadline(time.Now().Add(2 * time.Second))
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				defer ln.Close()
				raw, e := ln.AcceptTCP()
				if e != nil {
					return
				}
				c := tls.Server(raw, TCPServerConfig(p.cert))
				sub, end := context.WithTimeout(p.ctx, 3*time.Second)
				defer end()
				if e = c.HandshakeContext(sub); e != nil {
					_ = c.Close()
					return
				}
				_ = p.a.AcceptTCP(c)
			}()
			d := net.Dialer{}
			return d.DialContext(ctx, family, ln.Addr().String())
		}
	} else {
		a.OpenUDP = func(addr *net.UDPAddr) (net.PacketConn, error) {
			count.Add(1)
			if !addr.IP.Equal(ip) || addr.Port < FirstPort || addr.Port >= FirstPort+3 {
				return nil, errPolicy
			}
			client, e := net.ListenUDP(network, &net.UDPAddr{IP: ip})
			if e != nil {
				return nil, e
			}
			listener, e := net.ListenUDP(network, &net.UDPAddr{IP: ip})
			if e != nil {
				_ = client.Close()
				return nil, e
			}
			c, e := dtls.Server(listener, client.LocalAddr(), ServerConfig(p.cert))
			if e != nil {
				_ = listener.Close()
				_ = client.Close()
				return nil, e
			}
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				sub, end := context.WithTimeout(p.ctx, 4*time.Second)
				defer end()
				if e := c.HandshakeContext(sub); e != nil {
					_ = c.Close()
					return
				}
				// A lost server flight can leave the peer waiting for admission
				// after the client has moved on. Close only this loopback fixture
				// when its owner exits, without waiting out the live-node timeout.
				wake := context.AfterFunc(p.ctx, func() { _ = c.SetDeadline(time.Now()) })
				defer wake()
				_ = p.a.Accept(c, addr.Port-FirstPort)
			}()
			return &localUDP{client, listener.LocalAddr(), addr}, nil
		}
	}
	return a
}

func exerciseAutomatic(t *testing.T, p *localPeer, c *Client) {
	t.Helper()
	u, e := c.Packets()
	if e != nil {
		t.Fatal("frame", e)
	}
	defer u.Close()
	if e = u.Send([]byte("bound"), "1.1.1.1:53"); e != nil {
		t.Fatal(e)
	}
	if b, a, e := u.Receive(); e != nil || a != "1.1.1.1:53" || string(b) != "bound" {
		t.Fatal("packet", e, a)
	}
	var flows []net.Conn
	for i := 0; i < 6; i++ {
		f, e := c.TCP("1.1.1.1:443")
		if e != nil {
			t.Fatal("open", e)
		}
		flows = append(flows, f)
		defer f.Close()
	}
	c.load.mu.Lock()
	flowsByLane := c.load.active
	c.load.mu.Unlock()
	for j, x := range flowsByLane[:len(c.links)] {
		if x != 6/len(c.links) {
			t.Fatal("lane starved", j, x)
		}
	}
	for i, f := range flows {
		_ = f.SetDeadline(time.Now().Add(4 * time.Second))
		b := bytes.Repeat([]byte{byte(i), 0, 1, 2, 3}, 2197)
		if _, e = f.Write(b); e != nil {
			t.Fatal("write", e)
		}
		got := make([]byte, len(b))
		if _, e = io.ReadFull(f, got); e != nil || !bytes.Equal(got, b) {
			t.Fatal("read", e)
		}
	}
	if p.claims.Load() != 1 || p.up.Load() != 6*2197*5+5 || p.down.Load() != p.up.Load() {
		t.Fatal("lease/accounting", p.claims.Load(), p.up.Load(), p.down.Load())
	}
	if _, e := c.TCP("127.0.0.1:1234"); !errors.Is(e, errFlow) {
		t.Fatal("ACL")
	}
}

func TestUDPFirstDatagram(t *testing.T) {
	for _, network := range []string{"udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			p := newLocalPeer(t)
			var calls atomic.Int32
			var selector Selector
			c, chosen, e := selector.dial(p.ctx, []Candidate{loopOffer(p, network, &calls)}, network, strings.Repeat("T", 43), 2, p.cache)
			if e != nil || chosen.Network != network || chosen.Paths != 2 {
				t.Fatal(e, chosen)
			}
			defer c.Close()
			for _, addr := range []string{"127.0.0.1:53", "1.1.1.1:443", "[::1]:53"} {
				if u, err := c.OpenDNS([]byte("no"), netip.MustParseAddrPort(addr)); err == nil || u != nil {
					t.Fatal("invalid destination")
				}
			}
			const resolver = "1.1.1.1:53"
			msg := []byte("single synthetic question")
			u, err := c.OpenDNS(msg, netip.MustParseAddrPort(resolver))
			if err != nil {
				t.Fatal(err)
			}
			defer u.Close()
			for i := 1; i <= 2; i++ {
				if i > 1 {
					if err = u.Send(msg, resolver); err != nil {
						t.Fatal(err)
					}
				}
				if b, a, err := u.Receive(); err != nil || a != resolver || !bytes.Equal(b, msg) {
					t.Fatal("bad return", err)
				}
				if p.up.Load() != int64(i*len(msg)) || p.down.Load() != p.up.Load() || p.claims.Load() != 1 {
					t.Fatal("incorrect accounting")
				}
			}
		})
	}
}

func TestAutomaticFamilies(t *testing.T) {
	for _, network := range []string{"tcp4", "tcp6", "udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			p := newLocalPeer(t)
			var calls, others atomic.Int32
			a := loopOffer(p, network, &calls)
			alt := "udp4"
			if network == "udp4" || network == "udp6" {
				alt = "tcp4"
			}
			b := loopOffer(p, alt, &others)
			s := &Selector{}
			c, chosen, e := s.dial(p.ctx, []Candidate{b, a}, network, strings.Repeat("T", 43), 7, p.cache)
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			if chosen.Network != network || chosen.Attempted != 1 || chosen.Paths != 3 || calls.Load() != 3 || others.Load() != 0 {
				t.Fatal(chosen, calls.Load(), others.Load())
			}
			exerciseAutomatic(t, p, c)
			_, demand, _ := s.preferred(time.Now())
			if demand != 6 {
				t.Fatal("load", demand)
			}
			s.Reset()
			hint, _, _ := s.preferred(time.Now())
			if hint.Network != "" {
				t.Fatal("stale hint")
			}
			p.stop()
			select {
			case <-c.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("lease cancellation")
			}
		})
	}
}

func TestAutomaticFallbackAndFastCache(t *testing.T) {
	p := newLocalPeer(t)
	var silent, good, unused atomic.Int32
	lost := loopOffer(p, "udp6", &silent)
	lost.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
		silent.Add(1)
		// Keep all data local. No echo is sent from this endpoint.
		c, e := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
		if e != nil {
			return nil, e
		}
		return &blackhole{c}, nil
	}
	b := loopOffer(p, "tcp4", &good)
	s := &Selector{}
	list := []Candidate{loopOffer(p, "tcp6", &unused), b, lost}
	c, chosen, e := s.dial(p.ctx, list, "auto", strings.Repeat("T", 43), 1, p.cache)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	// One candidate family now probes all three one-use slots before
	// handing off to TCP. No ticket is submitted to a silent socket.
	if chosen.Network != "tcp4" || chosen.Paths != 1 || chosen.Attempted != 2 || silent.Load() != 3 || good.Load() != 1 || unused.Load() != 0 {
		t.Fatal(chosen, silent.Load(), good.Load(), unused.Load())
	}
	exerciseAutomatic(t, p, c)
	hint, _, _ := s.preferred(time.Now())
	if hint.Network != "tcp4" {
		t.Fatal("hint")
	}
	q := newLocalPeer(t)
	// Even with a hint the earlier UDP family gets another chance.
	c2, next, e := s.dial(q.ctx, []Candidate{lost, loopOffer(q, "tcp4", &good)}, "auto", strings.Repeat("T", 43), 1, q.cache)
	if e != nil {
		t.Fatal(e)
	}
	defer c2.Close()
	if next.Attempted != 2 || next.Network != "tcp4" || silent.Load() != 6 || good.Load() != 2 || q.claims.Load() != 1 {
		t.Fatal("hint overrode priority", next)
	}
	if h, _, _ := s.preferred(time.Now().Add(6 * time.Minute)); h.Network != "" {
		t.Fatal("expired")
	}
}

func TestHongKongAutomaticWebsiteFallback(t *testing.T) {
	p := newLocalPeer(t)
	backend, err := p.a.WebsiteHandler(p.cert)
	if err != nil {
		t.Fatal(err)
	}
	site := loopWebsite(t, p, WebsiteHost, backend)
	var prompts [2][3]atomic.Bool
	silent := func(network string, family int) Candidate {
		candidate := loopOffer(p, network, new(atomic.Int32))
		candidate.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
			i := dst.Port - FirstPort
			if i < 0 || i >= 3 || !prompts[family][i].CompareAndSwap(false, true) {
				t.Error("reused port", network, i)
				return nil, errPolicy
			}
			conn, e := net.ListenUDP(network, &net.UDPAddr{IP: dst.IP})
			if e != nil {
				return nil, e
			}
			return &blackhole{conn}, nil
		}
		return candidate
	}
	var sel Selector
	c, info, err := sel.dial(p.ctx, []Candidate{site, silent("udp6", 1), silent("udp4", 0)}, "auto", strings.Repeat("T", 43), 2, p.cache)
	if c != nil {
		defer c.Close()
	}
	if err != nil || c == nil || info.Network != "tcp4" || info.Address.Port() != 443 || info.Attempted != 3 ||
		info.Failures[0] != "dtls" || info.Failures[1] != "dtls" || p.claims.Load() != 1 {
		t.Fatal("website admission", info, err, p.claims.Load())
	}
	for i := range prompts {
		for j := range prompts[i] {
			if !prompts[i][j].Load() {
				t.Fatal("skipped granted UDP slot", i, j)
			}
		}
	}
	exerciseAutomatic(t, p, c)
}

type blackhole struct{ *net.UDPConn }

func (c *blackhole) WriteTo(p []byte, _ net.Addr) (int, error) { return len(p), nil }

func TestTCPNoDowngrade(t *testing.T) {
	p := newLocalPeer(t)
	var calls, other atomic.Int32
	a := loopOffer(p, "tcp4", &calls)
	b := loopOffer(p, "udp4", &other)
	s := &Selector{}
	for _, tc := range []struct {
		which  string
		routes []Candidate
		ticket string
	}{
		{"udp6", []Candidate{a}, "T"},
		{"tcp4", []Candidate{a, a}, "T"},
		{"auto", []Candidate{a, b}, "x"},
		{"tcp4", []Candidate{{Network: "tcp4", Address: a.Address, OpenUDP: b.OpenUDP}}, "T"},
	} {
		token := strings.Repeat(tc.ticket, 43)
		if tc.ticket == "x" {
			token = "bad"
		}
		if c, _, e := s.dial(p.ctx, tc.routes, tc.which, token, 1, p.cache); e == nil || c != nil {
			t.Fatal(tc.which)
		}
	}
	if calls.Load() != 0 || other.Load() != 0 {
		t.Fatal("socket opened for invalid offer")
	}
	if c, _, e := s.dial(p.ctx, []Candidate{a, loopOffer(p, "tcp6", &other)}, "auto", strings.Repeat("T", 43), 1, x509.NewCertPool()); c != nil || !errors.Is(e, errPeer) {
		t.Fatal(e)
	}
	if p.claims.Load() != 0 || other.Load() != 0 {
		t.Fatal("untrusted downgrade")
	}
}

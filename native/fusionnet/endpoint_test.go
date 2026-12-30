package fusionnet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
)

func TestEndpointValidation(t *testing.T) {
	base := EndpointConfig{ServerName: "node.example.test", FirstPort: 65536 - PathCount}
	reject := func(cfg EndpointConfig) {
		t.Helper()
		if s, err := NewSelector(cfg); s != nil || !errors.Is(err, ErrEndpoint) {
			t.Fatalf("accepted invalid endpoint %+v", cfg)
		}
	}
	for _, bad := range []string{"", "a", "example.", "node..test", ".node.test", "127.0.0.1", "[::1]",
		"node.123", "*.test", "n@a.test", "https://node.test", "node.test:443", "no de.test",
		"node.test\r\n", "node.测试", "-a.test", "a-.test", "n_o.test", strings.Repeat("x", 64) + ".test",
		strings.Repeat("aaa.", 63) + "test"} {
		cfg := base
		cfg.ServerName = bad
		reject(cfg)
		cfg = base
		cfg.WebsiteHost, cfg.WebsitePath = bad, "/site"
		reject(cfg)
	}
	for _, bad := range []int{-1, 0, 65537 - PathCount, 65536, 1 << 24} {
		cfg := base
		cfg.FirstPort = bad
		reject(cfg)
	}
	for _, bad := range []string{"", "/", "//other", "/a//b", "/a/", ".", "/..", "/./b", "/a/../b",
		"/a\\b", "/%2f", "/x?q", "/x#f", "/a\n", "wss://a.test", "/" + strings.Repeat("x", 256)} {
		cfg := base
		cfg.WebsiteHost, cfg.WebsitePath = "edge.example.test", bad
		reject(cfg)
	}
	for _, bad := range []int{-1, 65536} {
		cfg := base
		cfg.WebsiteHost, cfg.WebsitePath, cfg.WebsitePort = "edge.example.test", "/site", bad
		reject(cfg)
	}
	cfg := base
	cfg.WebsiteRootCAs = x509.NewCertPool()
	reject(cfg)
	cfg = base
	cfg.WebsitePort = 443
	reject(cfg)
	s, err := NewSelector(base)
	if err != nil {
		t.Fatal(err)
	}
	var called atomic.Bool
	open := func(context.Context, string, netip.AddrPort) (net.Conn, error) {
		called.Store(true)
		return nil, errPeer
	}
	if _, err := s.WebsiteTCP4(netip.MustParseAddr("1.1.1.1"), open); err == nil {
		t.Fatal("website enabled without configuration")
	}
	for _, address := range []string{"127.0.0.1:11807", "127.0.0.1:0", "0.0.0.0:65533",
		"224.0.0.1:65533", "[::ffff:127.0.0.1]:65533", "[fe80::1%eth0]:65533", "[::1]:65533"} {
		o := Candidate{Address: netip.MustParseAddrPort(address), Network: "tcp4", OpenTCP: open}
		if _, _, e := s.Dial(t.Context(), []Candidate{o}, "auto", strings.Repeat("T", 43), 1); !errors.Is(e, errPolicy) {
			t.Fatal(address, e)
		}
	}
	if called.Load() {
		t.Fatal("opened a rejected candidate")
	}
}

func endpointPeer(t *testing.T, cfg EndpointConfig) *localPeer {
	t.Helper()
	p := newLocalPeer(t)
	p.cert, p.cache = identityForTest(t, strings.ToLower(cfg.ServerName))
	a, err := NewAcceptorForEndpoint(p.ctx, p.a.authorize, fusion.Hooks{}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	p.a.Close()
	p.a = a
	return p
}

func endpointTCP(p *localPeer, cfg *tls.Config, addr netip.AddrPort) Candidate {
	o := Candidate{Address: addr, Network: "tcp4"}
	o.OpenTCP = func(_ context.Context, family string, dst netip.AddrPort) (net.Conn, error) {
		if family != "tcp4" || dst != addr {
			return nil, errPolicy
		}
		client, server := net.Pipe()
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			c := tls.Server(server, cfg)
			ctx, stop := context.WithTimeout(p.ctx, 3*time.Second)
			defer stop()
			if err := c.HandshakeContext(ctx); err != nil {
				_ = server.Close()
				return
			}
			_ = p.a.AcceptTCP(c)
		}()
		return client, nil
	}
	return o
}

// All physical sockets use ephemeral loopback ports. The opener checks
// the configured logical port and maps it to one distinct admission slot.
func endpointUDP(p *localPeer, cfg *dtls.Config, addr netip.AddrPort, seen *atomic.Uint32) Candidate {
	o := Candidate{Address: addr, Network: "udp4"}
	o.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
		idx := dst.Port - int(addr.Port())
		if !dst.IP.IsLoopback() || idx < 0 || idx >= PathCount || seen.Or(1<<idx)&(1<<idx) != 0 {
			return nil, errPolicy
		}
		local := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
		client, err := net.ListenUDP("udp4", local)
		if err != nil {
			return nil, err
		}
		server, err := net.ListenUDP("udp4", local)
		if err != nil {
			_ = client.Close()
			return nil, err
		}
		c, err := dtls.Server(server, client.LocalAddr(), cfg)
		if err != nil {
			_ = client.Close()
			_ = server.Close()
			return nil, err
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			ctx, stop := context.WithTimeout(p.ctx, 3*time.Second)
			defer stop()
			if err := c.HandshakeContext(ctx); err != nil {
				_ = c.Close()
				return
			}
			_ = p.a.Accept(c, idx)
		}()
		return &localUDP{client, server.LocalAddr(), dst}, nil
	}
	return o
}

func TestEndpointDirect(t *testing.T) {
	for _, network := range []string{"udp4", "tcp4"} {
		t.Run(network, func(t *testing.T) {
			cfg := EndpointConfig{ServerName: "NODE.example.test", FirstPort: 65533}
			p := endpointPeer(t, cfg)
			cfg.RootCAs = p.cache
			s, err := NewSelector(cfg)
			if err != nil {
				t.Fatal(err)
			}
			s.Reset()
			addr := netip.MustParseAddrPort("127.0.0.1:65533")
			var o Candidate
			var seen atomic.Uint32
			if network == "udp4" {
				c, e := p.a.ServerConfig(p.cert)
				if e != nil {
					t.Fatal(e)
				}
				o = endpointUDP(p, c, addr, &seen)
			} else {
				c, e := p.a.TCPServerConfig(p.cert)
				if e != nil {
					t.Fatal(e)
				}
				o = endpointTCP(p, c, addr)
			}
			c, choice, err := s.Dial(p.ctx, []Candidate{o}, network, strings.Repeat("T", 43), 5)
			if err != nil {
				t.Fatal(choice, err)
			}
			defer c.Close()
			if choice.Address != addr || choice.Network != network || choice.Paths < 1 ||
				network == "udp4" && seen.Load()&1 == 0 {
				t.Fatal(choice, seen.Load())
			}
			exerciseAutomatic(t, p, c)
		})
	}
}

func TestEndpointRejectsWrongIdentityBeforeAdmission(t *testing.T) {
	for _, network := range []string{"tcp4", "udp4"} {
		for _, reason := range []string{"name", "untrusted"} {
			t.Run(network+"/"+reason, func(t *testing.T) {
				cfg := EndpointConfig{ServerName: "node.example.test", FirstPort: 24430}
				p := endpointPeer(t, cfg)
				cfg.RootCAs = p.cache
				if reason == "name" {
					cfg.ServerName = "different.example.test"
				} else {
					cfg.RootCAs = x509.NewCertPool()
				}
				s, err := NewSelector(cfg)
				if err != nil {
					t.Fatal(err)
				}
				// Adding a CA later must not change this selector's trust.
				cfg.RootCAs.AddCert(p.cert.Leaf)
				addr := netip.MustParseAddrPort("127.0.0.1:24430")
				// The peer deliberately serves its certificate for any SNI.
				o := endpointTCP(p, TCPServerConfig(p.cert), addr)
				if network == "udp4" {
					o = endpointUDP(p, ServerConfig(p.cert), addr, new(atomic.Uint32))
				}
				var extra atomic.Int32
				other := Candidate{Address: netip.MustParseAddrPort("[::1]:24430"), Network: "tcp6",
					OpenTCP: func(context.Context, string, netip.AddrPort) (net.Conn, error) {
						extra.Add(1)
						return nil, errPolicy
					}}
				c, choice, err := s.Dial(p.ctx, []Candidate{other, o}, "auto", strings.Repeat("T", 43), 1)
				if c != nil || !errors.Is(err, errPeer) || choice.Failures[priority(network)] != "identity" ||
					extra.Load() != 0 || p.claims.Load() != 0 || choice.Network != "" {
					t.Fatal(choice, err, extra.Load(), p.claims.Load())
				}
			})
		}
	}
}

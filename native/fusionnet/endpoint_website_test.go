package fusionnet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
)

func TestEndpointWebsite(t *testing.T) {
	for _, mode := range []string{"ok", "backup", "wrong-site-name", "wrong-site-root", "wrong-node-root", "denied", "redirect"} {
		t.Run(mode, func(t *testing.T) {
			cfg := EndpointConfig{ServerName: "vpn.example.test", FirstPort: 24430,
				WebsiteHost: "edge.example.test", WebsitePort: 9443, WebsitePath: "/public/v1/transport"}
			p := endpointPeer(t, cfg)
			handler, err := p.a.WebsiteHandler(p.cert)
			if err != nil {
				t.Fatal(err)
			}
			var requests, fallback atomic.Int32
			site := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.TLS == nil || r.TLS.ServerName != "edge.example.test" || r.Host != "edge.example.test:9443" ||
					r.RequestURI != "/public/v1/transport" || r.Header.Get("X-Ace-Channel") != "core-v106" ||
					r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" {
					t.Error("unexpected outer request")
					http.NotFound(w, r)
					return
				}
				switch mode {
				case "denied":
					http.Error(w, "denied", http.StatusForbidden)
				case "redirect":
					http.Redirect(w, r, "/other", http.StatusFound)
				default:
					handler.ServeHTTP(w, r)
				}
			}))
			name := cfg.WebsiteHost
			if mode == "wrong-site-name" {
				name = "wrong.example.test"
			}
			cert, roots := identityForTest(t, name)
			site.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
			site.StartTLS()
			defer site.Close()
			cfg.WebsiteRootCAs, cfg.RootCAs = roots, p.cache
			switch mode {
			case "wrong-node-root":
				cfg.RootCAs = x509.NewCertPool()
			case "wrong-site-root":
				cfg.WebsiteRootCAs = x509.NewCertPool()
			}
			s, err := NewSelector(cfg)
			if err != nil {
				t.Fatal(err)
			}
			cfg.WebsiteRootCAs.AddCert(cert.Leaf) // Must have no effect after construction.
			// Only the callback below opens a socket. Its destination is
			// always the local httptest listener, never the logical address.
			logical := netip.MustParseAddrPort("1.1.1.1:9443")
			open := func(ctx context.Context, family string, dst netip.AddrPort) (net.Conn, error) {
				if dst != logical || family != "tcp4" {
					return nil, errPolicy
				}
				var d net.Dialer
				return d.DialContext(ctx, family, site.Listener.Addr().String())
			}
			other := func(context.Context, string, netip.AddrPort) (net.Conn, error) {
				fallback.Add(1)
				return nil, context.DeadlineExceeded
			}
			firstIP, nextIP := logical.Addr(), netip.MustParseAddr("1.0.0.1")
			firstOpen, nextOpen := open, other
			wantFallback := int32(0)
			if mode == "backup" {
				firstIP, nextIP = nextIP, firstIP
				firstOpen, nextOpen = nextOpen, firstOpen
				wantFallback = 1
			}
			o, err := s.WebsiteTCP4(firstIP, firstOpen)
			if err != nil {
				t.Fatal(err)
			}
			o, err = s.WithWebsiteBackup(o, nextIP, nextOpen)
			if err != nil {
				t.Fatal(err)
			}
			direct := Candidate{Network: "tcp6", Address: netip.MustParseAddrPort("[::1]:24430"), OpenTCP: other}
			c, info, err := s.Dial(p.ctx, []Candidate{direct, o}, "auto", strings.Repeat("T", 43), 1)
			if c != nil {
				defer c.Close()
			}
			if fallback.Load() != wantFallback || requests.Load() > 1 {
				t.Fatal("unexpected fallback or duplicate request", info, err, fallback.Load(), requests.Load())
			}
			if mode == "ok" || mode == "backup" {
				if err != nil || c == nil || info.Address != logical || info.Network != "tcp4" || requests.Load() != 1 {
					t.Fatal(info, err)
				}
				exerciseAutomatic(t, p, c)
				return
			}
			if c != nil || err == nil || info.Network != "" || p.claims.Load() != 0 {
				t.Fatal(info, err, p.claims.Load())
			}
			if strings.HasPrefix(mode, "wrong-") && (!errors.Is(err, errPeer) || info.Failures[2] != "identity") {
				t.Fatal("lost certificate rejection", info, err)
			}
		})
	}
}

func TestEndpointWebsiteIsolation(t *testing.T) {
	cfg := EndpointConfig{ServerName: "vpn.example.test", FirstPort: 24430,
		WebsiteHost: "edge.example.test", WebsitePath: "/v1/transport"}
	first, err := NewSelector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewSelector(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	open := func(context.Context, string, netip.AddrPort) (net.Conn, error) {
		calls.Add(1)
		return nil, errPeer
	}
	ip := netip.MustParseAddr("1.1.1.1")
	site, err := first.WebsiteTCP4(ip, open)
	if err != nil || site.Address.Port() != 443 {
		t.Fatal(site, err)
	}
	if _, err := first.WithWebsiteBackup(site, ip, open); err == nil {
		t.Fatal("duplicated primary")
	}
	if _, err := second.WithWebsiteBackup(site, netip.MustParseAddr("1.0.0.1"), open); err == nil {
		t.Fatal("mixed selector policies")
	}
	if _, err := WithWebsiteBackup(site, netip.MustParseAddr("1.0.0.1"), open, WebsitePath); err == nil {
		t.Fatal("mixed legacy backup")
	}
	for _, other := range []*Selector{second, {}} {
		if _, _, err := other.Dial(t.Context(), []Candidate{site}, "auto", strings.Repeat("T", 43), 1); !errors.Is(err, errPolicy) {
			t.Fatal("accepted foreign website", err)
		}
	}
	site.Address = netip.AddrPortFrom(ip, 8443)
	if _, _, err := first.Dial(t.Context(), []Candidate{site}, "auto", strings.Repeat("T", 43), 1); !errors.Is(err, errPolicy) {
		t.Fatal("accepted changed port", err)
	}
	if calls.Load() != 0 {
		t.Fatal("unexpected socket")
	}
	p := endpointPeer(t, cfg)
	wrong, _ := identityForTest(t, cfg.WebsiteHost)
	if _, err = p.a.TCPServerConfig(wrong); !errors.Is(err, ErrEndpoint) {
		t.Fatal("accepted website certificate on node", err)
	}
	if _, err = p.a.ServerConfig(wrong); !errors.Is(err, ErrEndpoint) {
		t.Fatal("accepted website certificate on UDP node", err)
	}
	if _, err = p.a.WebsiteHandler(wrong); !errors.Is(err, ErrEndpoint) {
		t.Fatal("accepted website certificate for inner TLS", err)
	}
}

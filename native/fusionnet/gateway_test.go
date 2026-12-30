//go:build adaptivepaths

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
	"time"
)

func loopWebsite(t *testing.T, p *localPeer, name string, handle http.Handler) Candidate {
	t.Helper()
	cert, pool := identityForTest(t, name)
	edge := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != "/example-route" || r.Header.Get("X-Ace-Channel") != "core-v106" {
			http.NotFound(w, r)
			return
		}
		r.URL.Path, r.RequestURI = WebsitePath, WebsitePath
		handle.ServeHTTP(w, r)
	}))
	edge.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	edge.StartTLS()
	t.Cleanup(edge.Close)
	ip := netip.MustParseAddr("1.1.1.1")
	offer, err := website(ip, func(ctx context.Context, n string, dst netip.AddrPort) (net.Conn, error) {
		if n != "tcp4" || dst != netip.AddrPortFrom(ip, 443) {
			return nil, errPolicy
		}
		d := net.Dialer{}
		return d.DialContext(ctx, n, edge.Listener.Addr().String())
	}, "/example-route/example-peer", pool)
	if err != nil {
		t.Fatal(err)
	}
	return offer
}
func TestWebsiteTunnel(t *testing.T) {
	p := newLocalPeer(t)
	backend, e := p.a.WebsiteHandler(p.cert)
	if e != nil {
		t.Fatal(e)
	}
	var upgrades atomic.Int32
	site := loopWebsite(t, p, WebsiteHost, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.TLS.ServerName != WebsiteHost || r.Host != WebsiteHost ||
			r.RequestURI != WebsitePath ||
			r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || r.URL.RawQuery != "" {
			t.Error("unexpected outer request")
			http.NotFound(w, r)
			return
		}
		upgrades.Add(1)
		backend.ServeHTTP(w, r)
	}))
	var s Selector
	var other atomic.Int32
	c, v, e := s.dial(p.ctx, []Candidate{loopOffer(p, "tcp6", &other), site}, "auto", strings.Repeat("T", 43), 2, p.cache)
	if e != nil {
		t.Fatalf("site %v %v", v, e)
	}
	defer c.Close()
	if v.Network != "tcp4" || v.Address.Port() != 443 || v.Paths != 2 || p.claims.Load() != 1 || upgrades.Load() != 2 || other.Load() != 0 {
		t.Fatal(v)
	}
	// Verify streams still work after the outer setup context is gone.
	exerciseAutomatic(t, p, c)
}
func TestWebsiteIdentityBoundaries(t *testing.T) {
	for _, where := range []string{"outer", "inner", "redirect"} {
		t.Run(where, func(t *testing.T) {
			p := newLocalPeer(t)
			h, e := p.a.WebsiteHandler(p.cert)
			if e != nil {
				t.Fatal(e)
			}
			name := WebsiteHost
			pool := p.cache
			if where == "outer" {
				name = "incorrect.invalid"
			}
			if where == "inner" {
				pool = x509.NewCertPool()
			}
			if where == "redirect" {
				h = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "https://other.invalid/", 302) })
			}
			site := loopWebsite(t, p, name, h)
			var other atomic.Int32
			var s Selector
			c, v, e := s.dial(p.ctx, []Candidate{site, loopOffer(p, "tcp6", &other)}, "auto", strings.Repeat("T", 43), 1, pool)
			if c != nil || !errors.Is(e, errPeer) || v.Network != "" || other.Load() != 0 || p.claims.Load() != 0 {
				t.Fatal(where, v, e)
			}
		})
	}
}
func TestWebsiteProbeTimeout(t *testing.T) {
	p := newLocalPeer(t)
	hold := make(chan struct{})
	site := loopWebsite(t, p, WebsiteHost, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-hold:
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer close(hold)
	ctx, cancel := context.WithTimeout(p.ctx, 300*time.Millisecond)
	defer cancel()
	var s Selector
	c, v, e := s.dial(ctx, []Candidate{site}, "auto", strings.Repeat("T", 43), 1, p.cache)
	if c != nil || e == nil || v.Network != "" || p.claims.Load() != 0 || v.Failures[2] != "websocket" {
		t.Fatal(v, e)
	}
}
func TestWebsiteInput(t *testing.T) {
	site := Candidate{Network: "tcp4", site: true}
	for _, row := range []struct{ demand, ms, expected int }{{1, 260, 1}, {2, 240, 2}, {6, 460, 3}, {6, 1100, 1}} {
		path := attempt{offer: site, rtt: time.Duration(row.ms) * time.Millisecond, setup: 2200 * time.Millisecond}
		if path.budget(row.demand) != row.expected {
			t.Fatal(row)
		}
	}
	for _, count := range []int{1, 2, 4} {
		if d := offerTimeout(site, count, Choice{Network: "tcp6", Setup: time.Millisecond}); d < 6*time.Second || d > 7*time.Second {
			t.Fatal(d)
		}
	}
	p := newLocalPeer(t)
	h, e := p.a.WebsiteHandler(p.cert)
	if e != nil {
		t.Fatal(e)
	}
	for _, key := range []string{"Origin", "Cookie", "Authorization", "Host", "URI", "body"} {
		r := httptest.NewRequest("GET", WebsitePath, nil)
		r.Host = WebsiteHost
		switch key {
		case "Host":
			r.Host = "other.invalid"
		case "URI":
			r.RequestURI += "?test=invalid"
		case "body":
			r.ContentLength = 1
		default:
			r.Header.Set(key, "unknown")
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != 404 {
			t.Fatal(key, rec.Code)
		}
	}
	if p.claims.Load() != 0 {
		t.Fatal("lease consumed")
	}
	for _, ip := range []string{"127.0.0.1", "::1", "::ffff:1.1.1.1", "10.0.0.1", "0.0.0.0", "169.254.1.20", "192.0.2.1"} {
		if _, e := WebsiteTCP4(netip.MustParseAddr(ip), func(context.Context, string, netip.AddrPort) (net.Conn, error) {
			t.Fatal("socket")
			return nil, errPeer
		}, "/example-route"); e == nil {
			t.Fatal(ip)
		}
	}
	for _, path := range []string{"", "/", "//example.com", "https://example.com", "/x/../example.com", "/example-route?a", "/example-route%2f", "/example-route/extra", "/example-route\r\n"} {
		if _, e := WebsiteTCP4(netip.MustParseAddr("1.1.1.1"), func(context.Context, string, netip.AddrPort) (net.Conn, error) {
			t.Fatal("socket")
			return nil, errPeer
		}, path); e == nil {
			t.Fatal(path)
		}
	}
}

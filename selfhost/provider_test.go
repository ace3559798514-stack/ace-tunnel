package selfhost

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
)

func testConfig() Config {
	return Config{
		Token: GenerateToken(), TicketTTL: 30 * time.Second, LeaseTTL: time.Minute,
		MaxPending: 2, MaxActive: 1,
		Exit: fusionnet.Exit{
			Pay: func(upload bool, n int) bool { return upload && n == 1 },
			TCP: func(context.Context, netip.AddrPort) (net.Conn, error) { return nil, ErrDenied },
			UDP: func(context.Context) (fusionnet.DatagramExit, error) { return nil, ErrDenied },
		},
	}
}

func providerFor(t *testing.T, c Config) *Provider {
	t.Helper()
	p, err := NewProvider(t.Context(), c)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Revoke)
	return p
}

func TestRequiresLimitsAndPolicy(t *testing.T) {
	for _, change := range []func(*Config){
		func(c *Config) { c.Token = randomTicket() },
		func(c *Config) { c.Token = tokenPrefix + "password" },
		func(c *Config) { c.TicketTTL = 0 },
		func(c *Config) { c.TicketTTL = time.Minute + 1 },
		func(c *Config) { c.LeaseTTL = 0 },
		func(c *Config) { c.MaxPending = 0 },
		func(c *Config) { c.MaxActive = 0 },
		func(c *Config) { c.Exit.Pay = nil },
		func(c *Config) { c.Exit.TCP = nil },
		func(c *Config) { c.Exit.UDP = nil },
	} {
		c := testConfig()
		change(&c)
		if p, err := NewProvider(t.Context(), c); p != nil || err != ErrConfig {
			t.Fatal("accepted invalid configuration")
		}
	}
}

func TestTicketLifecycle(t *testing.T) {
	c := testConfig()
	p := providerFor(t, c)
	var claim fusionnet.Authorize = p.Authorize
	client := clientFor(t, p, c.Token)
	ctx := t.Context()
	if _, _, _, err := claim(c.Token); err != ErrDenied {
		t.Fatal("static credential accepted for admission")
	}
	first, err := client.Ticket(ctx)
	if err != nil || !validTicket(first) {
		t.Fatal("first ticket failed", err)
	}
	second, err := client.Ticket(ctx)
	if err != nil || second == first {
		t.Fatal("second ticket failed", err)
	}
	if _, err := client.Ticket(ctx); err != ErrLimit {
		t.Fatal("pending limit ignored")
	}
	lease, exit, release, err := claim(first)
	if err != nil || lease.Err() != nil || !exit.Pay(true, 1) || exit.Pay(false, 1) {
		t.Fatal("lease or accounting missing")
	}
	if _, err := exit.TCP(ctx, netip.AddrPort{}); err != ErrDenied {
		t.Fatal("TCP policy changed")
	}
	if _, err := exit.UDP(ctx); err != ErrDenied {
		t.Fatal("UDP policy changed")
	}
	if _, _, _, err := claim(second); err != ErrLimit {
		t.Fatal("concurrent lease limit ignored")
	}
	if _, err := client.Ticket(ctx); err != ErrLimit {
		t.Fatal("issued during saturation")
	}
	release()
	release()
	if lease.Err() != context.Canceled {
		t.Fatal("release failed to cancel")
	}
	for _, ticket := range []string{first, second} {
		if _, _, _, err := claim(ticket); err != ErrDenied {
			t.Fatal("consumed ticket accepted twice")
		}
	}
	x, err := client.Ticket(ctx)
	if err != nil {
		t.Fatal("slot was not released", err)
	}
	y, err := client.Ticket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lease, _, release, err = claim(x)
	if err != nil {
		t.Fatal(err)
	}
	p.Revoke()
	p.Revoke()
	if lease.Err() != context.Canceled {
		t.Fatal("revocation did not reach active lease")
	}
	release()
	if _, _, _, err := claim(y); err != ErrDenied {
		t.Fatal("revoked pending ticket accepted")
	}
	if _, err := client.Ticket(ctx); err != ErrDenied {
		t.Fatal("revoked principal received a new ticket")
	}
}

func TestConcurrentSingleClaim(t *testing.T) {
	c := testConfig()
	c.MaxActive = 64
	p := providerFor(t, c)
	ticket, err := p.issue(t.Context(), c.Token)
	if err != nil {
		t.Fatal(err)
	}
	var claims atomic.Int32
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			_, _, release, err := p.Authorize(ticket)
			if err == nil {
				claims.Add(1)
				release()
			} else if err != ErrDenied {
				t.Error("unexpected claim failure")
			}
		})
	}
	wg.Wait()
	if claims.Load() != 1 {
		t.Fatal("concurrent ticket claim count", claims.Load())
	}
}

func TestExpiryAndParentCancellation(t *testing.T) {
	c := testConfig()
	c.LeaseTTL = 10 * time.Millisecond
	c.TicketTTL = 20 * time.Millisecond
	p := providerFor(t, c)
	ctx := t.Context()
	first, err := p.issue(ctx, c.Token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.issue(ctx, c.Token); err != nil {
		t.Fatal(err)
	}
	<-time.After(c.TicketTTL)
	if _, _, _, err := p.Authorize(first); err != ErrDenied {
		t.Fatal("expired ticket admitted")
	}
	for range c.MaxPending {
		if _, err := p.issue(ctx, c.Token); err != nil {
			t.Fatal("expired pending tickets held capacity")
		}
	}
	c.TicketTTL = time.Minute
	p = providerFor(t, c)
	ticket, err := p.issue(ctx, c.Token)
	if err != nil {
		t.Fatal(err)
	}
	lease, _, release, err := p.Authorize(ticket)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-lease.Done():
	case <-time.After(time.Second):
		t.Fatal("lease failed to expire")
	}
	if lease.Err() != context.DeadlineExceeded {
		t.Fatal("missing lease deadline")
	}
	release()
	if _, err := p.issue(ctx, c.Token); err != nil {
		t.Fatal(err)
	}
	parent, cancel := context.WithCancel(ctx)
	defer cancel()
	c.LeaseTTL = time.Minute
	p, err = NewProvider(parent, c)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err = p.issue(ctx, c.Token)
	if err != nil {
		t.Fatal(err)
	}
	lease, _, release, err = p.Authorize(ticket)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	defer release()
	if lease.Err() != context.Canceled {
		t.Fatal("parent cancellation did not reach lease")
	}
	if _, err := p.issue(ctx, c.Token); err != ErrDenied {
		t.Fatal("issued after shutdown")
	}
}

func TestHandlerRejectsInvalidRequests(t *testing.T) {
	c := testConfig()
	p := providerFor(t, c)
	for _, change := range []func(*http.Request){
		func(r *http.Request) { r.TLS = nil },
		func(r *http.Request) { r.TLS.Version = tls.VersionTLS12 },
		func(r *http.Request) { r.Method = http.MethodGet },
		func(r *http.Request) { r.URL.RawQuery = "x=1" },
		func(r *http.Request) { r.URL.Path += "/" },
		func(r *http.Request) { r.ContentLength = 1 },
		func(r *http.Request) { r.Header.Del("Authorization") },
		func(r *http.Request) { r.Header.Add("Authorization", "Bearer "+c.Token) },
		func(r *http.Request) { r.Header.Set("Authorization", "Bearer "+GenerateToken()) },
	} {
		r := httptest.NewRequest(http.MethodPost, "https://example.invalid"+TicketPath, nil)
		r.TLS.Version = tls.VersionTLS13
		r.Header.Set("Authorization", "Bearer "+c.Token)
		change(r)
		w := httptest.NewRecorder()
		p.ServeHTTP(w, r)
		if w.Code != http.StatusForbidden || w.Header().Get("Cache-Control") != "no-store" ||
			strings.Contains(w.Body.String(), c.Token) {
			t.Fatal("unexpected response to invalid request")
		}
	}
}

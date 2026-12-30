package aceoutbound

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	"github.com/ace3559798514-stack/ace-tunnel/selfhost"
	M "github.com/sagernet/sing/common/metadata"
)

func TestSelfHostedProvider(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	f := new(fixture)
	token := selfhost.GenerateToken()
	issuer, err := selfhost.NewProvider(ctx, selfhost.Config{
		Token: token, TicketTTL: 30 * time.Second, LeaseTTL: time.Minute,
		MaxPending: 2, MaxActive: 2, Exit: f.exit(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer issuer.Revoke()
	var requests, opened atomic.Int32
	web := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		issuer.ServeHTTP(w, r)
	}))
	defer web.Close()
	pool := x509.NewCertPool()
	pool.AddCert(web.Certificate())
	client, err := selfhost.NewClient(web.URL+selfhost.TicketPath, token, pool)
	if err != nil {
		t.Fatal(err)
	}
	ep, cert := fixtureEndpoint(t)
	server, err := fusionnet.NewAcceptorForEndpoint(ctx, issuer.Authorize, fusion.Hooks{}, ep)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	config, err := server.TCPServerConfig(cert)
	if err != nil {
		t.Fatal(err)
	}
	selector, err := fusionnet.NewSelector(ep)
	if err != nil {
		t.Fatal(err)
	}
	address := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(ep.FirstPort))
	offer := fusionnet.Candidate{
		Network: "tcp4", Address: address,
		OpenTCP: func(_ context.Context, network string, addr netip.AddrPort) (net.Conn, error) {
			opened.Add(1)
			if network != "tcp4" || addr != address {
				return nil, ErrBinding
			}
			left, right := net.Pipe()
			go func() {
				conn := tls.Server(right, config)
				if conn.HandshakeContext(ctx) != nil || server.AcceptTCP(conn) != nil {
					_ = right.Close()
				}
			}()
			return left, nil
		},
	}
	node := SelfHostedNode{Issuer: client, Selector: selector, Candidates: []fusionnet.Candidate{offer}, Mode: "auto", Demand: 1}
	for _, change := range []func(*SelfHostedNode){
		func(p *SelfHostedNode) { p.Issuer = nil },
		func(p *SelfHostedNode) { p.Selector = nil },
		func(p *SelfHostedNode) { p.Selector = &fusionnet.Selector{} },
		func(p *SelfHostedNode) { p.Candidates = nil },
		func(p *SelfHostedNode) { p.Candidates = []fusionnet.Candidate{offer, offer} },
		func(p *SelfHostedNode) { p.Mode = "udp6" },
		func(p *SelfHostedNode) { p.Demand = -1 },
	} {
		bad := node
		change(&bad)
		if _, err := NewSelfHostedProvider(map[string]SelfHostedNode{"bound": bad}); !errors.Is(err, ErrBinding) {
			t.Fatal("invalid binding accepted")
		}
	}
	for _, bad := range []map[string]SelfHostedNode{nil, {"": node}, {" bound": node}, {"bound ": node}} {
		if _, err := NewSelfHostedProvider(bad); !errors.Is(err, ErrBinding) {
			t.Fatal("invalid tag accepted")
		}
	}
	bindings := map[string]SelfHostedNode{"bound": node}
	provider, err := NewSelfHostedProvider(bindings)
	if err != nil {
		t.Fatal(err)
	}
	delete(bindings, "bound")
	node.Candidates[0] = fusionnet.Candidate{}
	*client = selfhost.Client{}
	if _, err := provider(ctx, "other"); !errors.Is(err, ErrBinding) {
		t.Fatal("unknown tag")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if _, err := provider(canceled, "bound"); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled context")
	}
	if requests.Load() != 0 || opened.Load() != 0 {
		t.Fatal("premature admission")
	}
	o := testOutbound(t, Options{}, provider)
	defer o.Close()
	flow := func(dst string) {
		t.Helper()
		conn, err := o.DialContext(ctx, "tcp", M.ParseSocksaddr(dst))
		if err != nil {
			t.Fatal(err)
		}
		echo(t, conn)
	}
	flow("example.org:443")
	flow("1.1.1.1:443")
	if requests.Load() != 1 || opened.Load() != 1 || f.lookups.Load() != 1 {
		t.Fatal("wrong per-session or remote DNS count", requests.Load(), opened.Load(), f.lookups.Load())
	}
	if err := o.Reset(); err != nil {
		t.Fatal(err)
	}
	flow("[2606:4700:4700::1111]:443")
	if requests.Load() != 2 || opened.Load() != 2 {
		t.Fatal("did not acquire a new ticket after reset")
	}
	issuer.Revoke()
	if err := o.Reset(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := o.DialContext(ctx, "tcp", M.ParseSocksaddr("example.org:443")); !errors.Is(err, ErrUnavailable) {
			t.Fatal("revocation", err)
		}
	}
	if requests.Load() != 3 || opened.Load() != 2 {
		t.Fatal("retried denial or selected a transport after denial")
	}
}

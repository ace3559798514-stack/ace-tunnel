//go:build adaptivepaths

package fusionnet

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRefusedConfirmationIsNotConnected(t *testing.T) {
	p := newLocalPeer(t)
	var primary, extra, claims atomic.Int32
	// Reproduce a verified TCP + TLS + echo with no positive tunnel receipt.
	p.a.authorize = func(string) (context.Context, Exit, func(), error) {
		claims.Add(1)
		return nil, Exit{}, nil, errPolicy
	}
	offers := []Candidate{loopOffer(p, "tcp4", &primary), loopOffer(p, "tcp6", &extra)}
	var s Selector
	c, info, err := s.dial(p.ctx, offers, "auto", strings.Repeat("T", 43), 1, p.cache)
	if err == nil || c != nil || claims.Load() != 1 || primary.Load() != 1 || extra.Load() != 0 ||
		info.Network != "" || info.Paths != 0 || info.Address.IsValid() || info.Failures[2] != "confirmation" || info.Attempted != 1 {
		t.Fatalf("failed authorization looked like a route or was replayed: %+v", info)
	}
	if h, _, _ := s.preferred(time.Now()); h != (Choice{}) {
		t.Fatal("cached failed receipt")
	}
}

func TestResetDuringPendingDial(t *testing.T) {
	p := newLocalPeer(t)
	var s Selector
	var attempt atomic.Int32
	started := make(chan struct{})
	o := loopOffer(p, "tcp4", &attempt)
	o.OpenTCP = func(ctx context.Context, _ string, _ netip.AddrPort) (net.Conn, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	call := func() error {
		_, _, e := s.dial(p.ctx, []Candidate{o}, "auto", strings.Repeat("T", 43), 1, p.cache)
		return e
	}
	result := make(chan error, 1)
	go func() { result <- call() }()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("dial never began")
	}
	if e := call(); !errors.Is(e, errPolicy) {
		t.Fatal("parallel click accepted", e)
	}
	s.Reset()
	select {
	case e := <-result:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-time.After(time.Second):
		t.Fatal("old network still pending")
	}
	if p.claims.Load() != 0 {
		t.Fatal("stale credential submitted")
	}
	c, w, e := s.dial(p.ctx, []Candidate{loopOffer(p, "tcp4", &attempt)}, "auto", strings.Repeat("T", 43), 1, p.cache)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if w.Network != "tcp4" || w.Failures != ([4]string{}) || p.claims.Load() != 1 {
		t.Fatal(w)
	}
}

func TestOpenVsTLSFailures(t *testing.T) {
	p := newLocalPeer(t)
	var count atomic.Int32
	a, b := loopOffer(p, "tcp4", &count), loopOffer(p, "tcp6", &count)
	a.OpenTCP = func(context.Context, string, netip.AddrPort) (net.Conn, error) { return nil, context.DeadlineExceeded }
	b.OpenTCP = func(context.Context, string, netip.AddrPort) (net.Conn, error) {
		x, y := net.Pipe()
		_ = y.Close()
		return x, nil
	}
	var s Selector
	c, v, e := s.dial(p.ctx, []Candidate{b, a}, "auto", strings.Repeat("T", 43), 1, p.cache)
	if !errors.Is(e, ErrNoPath) || c != nil || v.Attempted != 2 || v.Failures != [4]string{"", "", "open", "tls"} || p.claims.Load() != 0 {
		t.Fatal(v, e)
	}
}

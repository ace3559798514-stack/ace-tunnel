//go:build adaptivepaths

package fusionnet

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestWebsiteOverlapAndPrimaryRequirement(t *testing.T) {
	for _, mode := range []string{"both", "primary_failure", "spare_identity", "late_identity"} {
		t.Run(mode, func(t *testing.T) {
			p := newLocalPeer(t)
			backend, e := p.a.WebsiteHandler(p.cert)
			if e != nil {
				t.Fatal(e)
			}
			site := loopWebsite(t, p, WebsiteHost, backend)
			open := site.OpenTCP
			var calls, active, other atomic.Int32
			spareStarted := make(chan struct{})
			site.OpenTCP = func(ctx context.Context, n string, a netip.AddrPort) (net.Conn, error) {
				active.Add(1)
				defer active.Add(-1)
				if calls.Add(1) == 1 {
					// This cannot finish unless another dial actually overlaps it.
					select {
					case <-spareStarted:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					if mode == "primary_failure" {
						return nil, context.DeadlineExceeded
					}
				} else {
					close(spareStarted)
					if mode == "late_identity" {
						<-ctx.Done()
						return nil, errPeer
					}
					if mode == "spare_identity" {
						return nil, errPeer
					}
				}
				return open(ctx, n, a)
			}
			offers := []Candidate{site}
			if strings.Contains(mode, "identity") {
				offers = append(offers, loopOffer(p, "tcp6", &other))
			}
			ctx, cancel := context.WithTimeout(p.ctx, 3*time.Second)
			defer cancel()
			var selector Selector
			c, v, e := selector.dial(ctx, offers, "auto", strings.Repeat("T", 43), 2, p.cache)
			if c != nil {
				defer c.Close()
			}
			if active.Load() != 0 || calls.Load() != 2 || other.Load() != 0 {
				t.Fatal(active.Load(), calls.Load(), other.Load())
			}
			if mode == "both" {
				if e != nil || c == nil || v.Paths != 2 || p.claims.Load() != 1 {
					t.Fatal(v, e, p.claims.Load())
				}
				return
			}
			if c != nil || e == nil || v.Network != "" || v.Paths != 0 || p.claims.Load() != 0 {
				t.Fatal(v, e, p.claims.Load())
			}
			if mode == "primary_failure" {
				if !errors.Is(e, ErrNoPath) {
					t.Fatal(e)
				}
			} else if !errors.Is(e, errPeer) || v.Failures[2] != "identity" {
				t.Fatal(v, e)
			}
		})
	}
}

func TestWebsiteResetCancelsEveryProbe(t *testing.T) {
	p := newLocalPeer(t)
	var s Selector
	entered := make(chan struct{}, 3)
	var active atomic.Int32
	site := Candidate{Address: netip.MustParseAddrPort("1.1.1.1:443"), Network: "tcp4", site: true}
	site.OpenTCP = func(ctx context.Context, _ string, _ netip.AddrPort) (net.Conn, error) {
		active.Add(1)
		defer active.Add(-1)
		entered <- struct{}{}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	result := make(chan error, 1)
	go func() {
		_, _, e := s.dial(p.ctx, []Candidate{site}, "auto", strings.Repeat("T", 43), 6, p.cache)
		result <- e
	}()
	for range 3 {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("missing bounded parallel probe")
		}
	}
	s.Reset()
	select {
	case e := <-result:
		if !errors.Is(e, context.Canceled) || active.Load() != 0 || p.claims.Load() != 0 {
			t.Fatal(e, active.Load(), p.claims.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("selection outlived network reset")
	}
}

func TestWebsiteTransportClosesPendingDial(t *testing.T) {
	entered := make(chan struct{})
	stopped := make(chan struct{})
	site, e := WebsiteTCP4(netip.MustParseAddr("1.1.1.1"), func(ctx context.Context, _ string, _ netip.AddrPort) (net.Conn, error) {
		close(entered)
		defer close(stopped)
		<-ctx.Done()
		return nil, ctx.Err()
	}, "/example-route")
	if e != nil {
		t.Fatal(e)
	}
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	result := make(chan error, 1)
	go func() {
		_, e := site.OpenTCP(ctx, site.Network, site.Address)
		result <- e
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("open not called")
	}
	stop()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("transport orphaned dial")
	}
	if e := <-result; e == nil {
		t.Fatal("cancel accepted")
	}
}

func TestWebsiteCancelDuringOuterHandshake(t *testing.T) {
	client, peer := net.Pipe()
	defer peer.Close()
	site, e := WebsiteTCP4(netip.MustParseAddr("1.1.1.1"), func(context.Context, string, netip.AddrPort) (net.Conn, error) {
		return client, nil
	}, "/example-route")
	if e != nil {
		t.Fatal(e)
	}
	ctx, stop := context.WithTimeout(context.Background(), 3*time.Second)
	defer stop()
	result := make(chan error, 1)
	go func() {
		_, e := site.OpenTCP(ctx, site.Network, site.Address)
		result <- e
	}()
	_ = peer.SetReadDeadline(time.Now().Add(2*time.Second))
	var one [1]byte
	if _, e = peer.Read(one[:]); e != nil {
		t.Fatal("outer handshake never started", e)
	}
	stop()
	// An outstanding HTTP dial may have detached from the request.
	// The transport must close it even when the peer never replies.
	if _, e = io.Copy(io.Discard, peer); e != nil {
		t.Fatal("detached handshake", e)
	}
	if e = <-result; e == nil {
		t.Fatal("canceled handshake accepted")
	}
}

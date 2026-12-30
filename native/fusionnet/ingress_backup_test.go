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

func TestWebsiteBackupBeforeAdmission(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail error
		want bool
	}{
		{"timeout", context.DeadlineExceeded, true},
		{"upstream", &websiteFailure{502, errors.New("unavailable")}, true},
		{"no-ticket", &websiteFailure{404, errors.New("unavailable")}, false},
		{"identity", &websiteFailure{0, errPeer}, false},
		{"policy", errPolicy, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newLocalPeer(t)
			h, err := p.a.WebsiteHandler(p.cert)
			if err != nil {
				t.Fatal(err)
			}
			backup := loopWebsite(t, p, WebsiteHost, h)
			first := Candidate{site: true, Network: "tcp4", Address: netip.MustParseAddrPort("1.0.0.1:443"), backup: &backup}
			first.OpenTCP = func(context.Context, string, netip.AddrPort) (net.Conn, error) { return nil, tc.fail }
			var selector Selector
			c, x, e := selector.dial(p.ctx, []Candidate{first}, "auto", strings.Repeat("T", 43), 2, p.cache)
			if tc.want {
				// On Windows the loopback echo may finish within one clock tick.
				if e != nil || c == nil || x.Address != backup.Address || x.RoundTrip < 0 || x.Network != "tcp4" {
					t.Fatal(x, e)
				}
				defer c.Close()
				exerciseAutomatic(t, p, c)
			} else if e == nil || c != nil || p.claims.Load() != 0 || x.Address.IsValid() {
				t.Fatal("must not fall through", x, e)
			}
		})
	}
}

// The slow edge has already upgraded the socket but the TLS peer stalls.
// A real loopback WebSocket + TLS exchange at the alternative must win
// before the old fixed 3/5 split would even have started it.
func TestWebsiteDelayedEdgeHandover(t *testing.T) {
	for _, mode := range []string{"inner-stall", "late-identity", "late-refusal", "slow-good", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			p := newLocalPeer(t)
			h, e := p.a.WebsiteHandler(p.cert)
			if e != nil {
				t.Fatal(e)
			}
			backup := loopWebsite(t, p, WebsiteHost, h)
			open := backup.OpenTCP
			var active, attempts, spares atomic.Int32
			sawBackup := make(chan struct{}, 1)
			backup.OpenTCP = func(ctx context.Context, n string, dst netip.AddrPort) (net.Conn, error) {
				active.Add(1)
				defer active.Add(-1)
				if spares.Add(1) != 1 {
					return nil, errPolicy
				}
				sawBackup <- struct{}{}
				if mode == "cancel" {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				if mode == "slow-good" {
					return nil, context.DeadlineExceeded
				}
				return open(ctx, n, dst)
			}
			primary := Candidate{site: true, Network: "tcp4", Address: netip.MustParseAddrPort("1.0.0.1:443"), backup: &backup}
			primary.OpenTCP = func(ctx context.Context, n string, dst netip.AddrPort) (net.Conn, error) {
				active.Add(1)
				defer active.Add(-1)
				attempts.Add(1)
				switch mode {
				case "inner-stall":
					c, peer := net.Pipe()
					t.Cleanup(func() { _ = peer.Close() })
					return c, nil
				case "slow-good":
					select {
					case <-time.After(2200 * time.Millisecond):
						return open(ctx, n, backup.Address)
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				<-ctx.Done()
				switch mode {
				case "late-identity":
					return nil, errPeer
				case "late-refusal":
					return nil, &websiteFailure{403, errors.New("denied")}
				}
				return nil, ctx.Err()
			}
			var sel Selector
			limit := 5 * time.Second
			if mode == "slow-good" {
				limit = 3300 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(p.ctx, limit)
			defer cancel()
			if mode == "cancel" {
				go func() {
					select {
					case <-sawBackup:
						sel.Reset()
					case <-ctx.Done():
					}
				}()
			}
			now := time.Now()
			c, info, err := sel.dial(ctx, []Candidate{primary}, "auto", strings.Repeat("T", 43), 2, p.cache)
			elapsed := time.Since(now)
			if c != nil {
				defer c.Close()
			}
			if active.Load() != 0 || attempts.Load() != 2 || spares.Load() != 1 {
				t.Fatal("unbounded race", active.Load(), attempts.Load(), spares.Load())
			}
			if mode == "inner-stall" || mode == "slow-good" {
				want, lanes := backup.Address, 1
				if mode == "slow-good" {
					want, lanes = primary.Address, 2
				}
				if err != nil || c == nil || info.Address != want || info.Paths != lanes || p.claims.Load() != 1 || elapsed >= 2900*time.Millisecond {
					t.Fatal(mode, info, err, p.claims.Load(), elapsed)
				}
				exerciseAutomatic(t, p, c)
				return
			}
			if err == nil || c != nil || p.claims.Load() != 0 || mode == "cancel" && !errors.Is(err, context.Canceled) || mode == "late-identity" && !trustFailure(err) {
				t.Fatal("must stop before admission", info, err, p.claims.Load())
			}
		})
	}
}

func TestBoundedSpareAfterDelayedFlight(t *testing.T) {
	p := newLocalPeer(t)
	var tries atomic.Int32
	o := loopOffer(p, "udp6", &tries)
	original := o.OpenUDP
	o.OpenUDP = func(a *net.UDPAddr) (net.PacketConn, error) {
		if a.Port == FirstPort+1 {
			time.Sleep(228 * time.Millisecond)
		}
		return original(a)
	}
	a := attempt{offer: o, setup: 1050 * time.Millisecond, rtt: 78 * time.Millisecond}
	if a.budget(2) != 2 || a.budget(1) != 1 || a.spareTimeout() > 1050*time.Millisecond {
		t.Fatal("bad spare budget")
	}
	a.rtt = 310 * time.Millisecond
	if a.budget(2) != 1 {
		t.Fatal("slow path should not widen")
	}
	var selector Selector
	c, x, e := selector.dial(p.ctx, []Candidate{o}, "auto", strings.Repeat("T", 43), 2, p.cache)
	if e != nil || c == nil || x.Paths != 2 || tries.Load() != 2 {
		t.Fatal(x, e, tries.Load())
	}
	defer c.Close()
	exerciseAutomatic(t, p, c)
}

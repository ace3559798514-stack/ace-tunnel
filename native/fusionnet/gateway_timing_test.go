//go:build adaptivepaths

package fusionnet

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Reproduce the same scheduling sample on an older core by copying just
// this test file there. This is a delay before each loopback website dial,
// not a simulation of wide-area throughput or loss.
func TestWebsiteSetupTiming(t *testing.T) {
	for _, tc := range []struct {
		name         string
		demand, want int
		slow         bool
	}{
		{"two", 2, 2, false},
		{"three", 6, 3, false},
		{"missing_spare", 2, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newLocalPeer(t)
			backend, e := p.a.WebsiteHandler(p.cert)
			if e != nil {
				t.Fatal(e)
			}
			site := loopWebsite(t, p, WebsiteHost, backend)
			open := site.OpenTCP
			var attempts, active atomic.Int32
			site.OpenTCP = func(ctx context.Context, family string, addr netip.AddrPort) (net.Conn, error) {
				active.Add(1)
				defer active.Add(-1)
				delay := 240 * time.Millisecond
				if attempts.Add(1) > 1 && tc.slow {
					delay = 3 * time.Second
				}
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(delay):
					return open(ctx, family, addr)
				}
			}
			start := time.Now()
			var selector Selector
			c, info, e := selector.dial(p.ctx, []Candidate{site}, "auto", strings.Repeat("T", 43), tc.demand, p.cache)
			elapsed := time.Since(start)
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			if info.Paths != tc.want || p.claims.Load() != 1 || active.Load() != 0 || attempts.Load() != int32(max(2, tc.want)) {
				t.Fatal(info, p.claims.Load(), active.Load(), attempts.Load())
			}
			t.Logf("confirmed=%d setup_ms=%.3f", info.Paths, float64(elapsed)/float64(time.Millisecond))
		})
	}
}

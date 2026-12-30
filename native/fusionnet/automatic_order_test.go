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

func TestExactPriority(t *testing.T) {
	order := []string{"udp4", "udp6", "tcp4", "tcp6"}
	for pos, winner := range order {
		t.Run(winner, func(t *testing.T) {
			p := newLocalPeer(t)
			var count atomic.Int32
			var tried []string
			var offers []Candidate
			for _, name := range []string{"tcp6", "tcp4", "udp6", "udp4"} {
				o := loopOffer(p, name, &count)
				openTCP, openUDP := o.OpenTCP, o.OpenUDP
				if openTCP != nil {
					o.OpenTCP = func(ctx context.Context, n string, a netip.AddrPort) (net.Conn, error) {
						tried = append(tried, name)
						if name != winner {
							return nil, context.DeadlineExceeded
						}
						return openTCP(ctx, n, a)
					}
				} else {
					o.OpenUDP = func(a *net.UDPAddr) (net.PacketConn, error) {
						tried = append(tried, name)
						if name != winner {
							return nil, context.DeadlineExceeded
						}
						return openUDP(a)
					}
				}
				offers = append(offers, o)
			}
			s := &Selector{hint: Choice{Network: "tcp6", Address: offers[0].Address}, until: time.Now().Add(time.Minute)}
			c, r, e := s.dial(p.ctx, offers, "auto", strings.Repeat("T", 43), 1, p.cache)
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			if r.Network != winner || r.Attempted != pos+1 || strings.Join(tried, ",") != strings.Join(order[:pos+1], ",") || count.Load() != 1 || p.claims.Load() != 1 {
				t.Fatal(r, tried, p.claims.Load())
			}
		})
	}
}

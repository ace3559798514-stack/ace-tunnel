//go:build adaptivepaths && splitflows && nativecover && compactpayload && !tenpaths && !singletrial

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

// Receipt bits from a 200-packet WLAN -> HK IPv6 echo sample, 35 replies.
// Replay only the receipt pattern over local DTLS. Reusing the same pattern
// for v4 is deliberate fault injection, not a measurement of the IPv4 path.
const hkReplyTrace = "0010000000000000000101000000000000010000101000000001000000100000000010000000110011000000000000001000" +
	"1000001000000000000100100000000100001110010000100100001000000000000000000100001000000011000001011101"

type traceReturns struct {
	net.PacketConn
	seq *atomic.Uint32
}

func (s *traceReturns) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		n, a, e := s.PacketConn.ReadFrom(b)
		if e != nil || hkReplyTrace[(s.seq.Add(1)-1)%uint32(len(hkReplyTrace))] == '1' {
			return n, a, e
		}
	}
}

func TestHKReturnLossBeforeTicket(t *testing.T) {
	for _, mode := range []string{"auto", "udp6"} {
		t.Run(mode, func(t *testing.T) {
			p := newLocalPeer(t)
			backend, e := p.a.WebsiteHandler(p.cert)
			if e != nil {
				t.Fatal(e)
			}
			var seq atomic.Uint32
			var udp4, udp6, primary, secondary atomic.Int32
			var sel Selector
			drop := func(family string, calls *atomic.Int32) Candidate {
				o := loopOffer(p, family, calls)
				factory := o.OpenUDP
				o.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
					pc, err := factory(dst)
					if err != nil {
						return nil, err
					}
					return &traceReturns{pc, &seq}, nil
				}
				return o
			}
			backup := loopWebsite(t, p, WebsiteHost, backend)
			dial := backup.OpenTCP
			backup.OpenTCP = func(ctx context.Context, n string, ep netip.AddrPort) (net.Conn, error) {
				secondary.Add(1)
				return dial(ctx, n, ep)
			}
			first := Candidate{site: true, Network: "tcp4", Address: netip.MustParseAddrPort("1.0.0.1:443"), backup: &backup}
			first.OpenTCP = func(ctx context.Context, _ string, _ netip.AddrPort) (net.Conn, error) {
				primary.Add(1)
				<-ctx.Done()
				return nil, ctx.Err()
			}
			start := time.Now()
			c, v, e := sel.dial(p.ctx, []Candidate{first, drop("udp6", &udp6), drop("udp4", &udp4)}, mode, strings.Repeat("T", 43), 2, p.cache)
			if c != nil {
				defer c.Close()
			}
			t.Logf("mode=%s udp4=%d udp6=%d incoming=%d site=%d backup=%d chosen=%q admissions=%d elapsed_ms=%d", mode, udp4.Load(), udp6.Load(), seq.Load(), primary.Load(), secondary.Load(), v.Network, p.claims.Load(), time.Since(start).Milliseconds())
			if udp6.Load() != 3 || seq.Load() < 3 {
				t.Fatal("datagram ports not exercised")
			}
			if mode == "udp6" {
				if c != nil || !errors.Is(e, ErrNoPath) || udp4.Load() != 0 || primary.Load() != 0 || secondary.Load() != 0 || p.claims.Load() != 0 {
					t.Fatal("forced UDP crossed transport boundary", v, e)
				}
				return
			}
			if e != nil || c == nil || v.Network != "tcp4" || v.Attempted != 3 || v.Address != backup.Address || udp4.Load() != 3 || primary.Load() != 2 || secondary.Load() != 1 || p.claims.Load() != 1 {
				t.Fatal("fallback or admission mismatch", v, e)
			}
			exerciseAutomatic(t, p, c)
		})
	}
}

//go:build adaptivepaths && nativecover && compactpayload && splitflows && !tenpaths && !singletrial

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

// Exercise the actual HK envelope, repair receipts, DTLS and two successful
// size probes. A silent UDP socket would test only the older timeout branch.
func TestHKRepairedEchoIsNotEnough(t *testing.T) {
	p := newLocalPeer(t)
	site, err := p.a.WebsiteHandler(p.cert)
	if err != nil {
		t.Fatal(err)
	}
	web := loopWebsite(t, p, WebsiteHost, site)
	ticket := strings.Repeat("T", 43)
	var count atomic.Uint32
	bad := hkLossFixture(t, p, "udp4", ticket, &count)
	var s Selector
	c, v, err := s.dial(p.ctx, []Candidate{web, bad}, "auto", ticket, 1, p.cache)
	if c != nil {
		defer c.Close()
	}
	if err != nil || c == nil || v.Network != "tcp4" || v.Failures[0] != "" ||
		v.Attempted != 2 || p.claims.Load() != 1 || count.Load() < 16 {
		t.Fatalf("measured delivery not used after successful repair: %v %v packets=%d admissions=%d", v, err, count.Load(), p.claims.Load())
	}
	exerciseAutomatic(t, p, c)
}

type measuredUDP struct {
	net.PacketConn
	loss   int
	closed *atomic.Int32
}

func (m *measuredUDP) returnLoss() int { return m.loss }
func (m *measuredUDP) Close() error {
	m.closed.Add(1)
	return m.PacketConn.Close()
}

func measuredOffer(p *localPeer, family string, starts, closed *atomic.Int32, scores ...int) Candidate {
	o := loopOffer(p, family, starts)
	original := o.OpenUDP
	o.OpenUDP = func(a *net.UDPAddr) (net.PacketConn, error) {
		u, err := original(a)
		if err != nil {
			return nil, err
		}
		slot := a.Port - FirstPort
		return &measuredUDP{u, scores[min(slot, len(scores)-1)], closed}, nil
	}
	return o
}

func TestHKQualitySelection(t *testing.T) {
	for _, tc := range []struct {
		name, mode string
		v4, v6     int
		tcpFailure error
		want       string
		trials     int
	}{
		{"healthy-udp", "auto", 10, 0, nil, "udp4", 1},
		{"insufficient-or-clean", "auto", 0, 5, nil, "udp4", 1},
		{"near-threshold", "auto", 59, 0, nil, "udp4", 1},
		{"prefer-better-udp", "auto", 60, 18, nil, "udp6", 2},
		{"both-poor", "auto", 87, 78, nil, "tcp4", 3},
		{"forced-v4", "udp4", 95, 1, nil, "udp4", 1},
		{"forced-v6", "udp6", 8, 90, nil, "udp6", 1},
		{"reserve-v4", "auto", 73, 87, context.DeadlineExceeded, "udp4", 3},
		{"reserve-v6", "auto", 91, 75, context.DeadlineExceeded, "udp6", 3},
		{"no-fallback-on-trust", "auto", 90, 92, errPeer, "", 3},
		{"no-fallback-on-policy", "auto", 90, 92, errPolicy, "", 3},
		{"no-fallback-on-refusal", "auto", 90, 92, &websiteFailure{403, errors.New("refused")}, "", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newLocalPeer(t)
			var s Selector
			var opened, closed, web atomic.Int32
			tcp := loopOffer(p, "tcp4", &web)
			if tc.tcpFailure != nil {
				tcp.OpenTCP = func(context.Context, string, netip.AddrPort) (net.Conn, error) {
					web.Add(1)
					return nil, tc.tcpFailure
				}
			}
			offers := []Candidate{tcp, measuredOffer(p, "udp6", &opened, &closed, tc.v6), measuredOffer(p, "udp4", &opened, &closed, tc.v4)}
			c, v, e := s.dial(p.ctx, offers, tc.mode, strings.Repeat("T", 43), 1, p.cache)
			if c != nil {
				defer c.Close()
			}
			if v.Network != tc.want || v.Attempted != tc.trials || (tc.trials == 3) != (web.Load() != 0) {
				t.Fatal("wrong selection", v, web.Load(), e)
			}
			if tc.want == "" {
				if e == nil || c != nil || p.claims.Load() != 0 {
					t.Fatal("untrusted candidate admitted")
				}
			} else {
				if e != nil || c == nil || p.claims.Load() != 1 {
					t.Fatal("admission mismatch", e)
				}
				exerciseAutomatic(t, p, c)
			}
			live := int32(0)
			if strings.HasPrefix(tc.want, "udp") {
				live = 1
			}
			if opened.Load()-closed.Load() != live {
				t.Fatal("abandoned socket", opened.Load(), closed.Load())
			}
		})
	}
}

func TestHKKeepHealthySpareSlot(t *testing.T) {
	p := newLocalPeer(t)
	var s Selector
	var opened, closed atomic.Int32
	o := measuredOffer(p, "udp4", &opened, &closed, 90, 3, 3)
	c, v, e := s.dial(p.ctx, []Candidate{o}, "udp4", strings.Repeat("T", 43), 2, p.cache)
	if c != nil {
		defer c.Close()
	}
	if e != nil || c == nil || v.Paths != 1 || c.selection != profileTag|2 || opened.Load() != 2 || closed.Load() != 1 || p.claims.Load() != 1 {
		t.Fatal("healthy spare lost physical slot", v, e, opened.Load(), closed.Load())
	}
	exerciseAutomatic(t, p, c)
}

func TestHKResetBeforeAdmissionClosesReserve(t *testing.T) {
	p := newLocalPeer(t)
	var s Selector
	var opened, closed atomic.Int32
	o := measuredOffer(p, "udp4", &opened, &closed, 85)
	web := loopOffer(p, "tcp4", &atomic.Int32{})
	web.OpenTCP = func(ctx context.Context, _ string, _ netip.AddrPort) (net.Conn, error) {
		s.Reset()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
			return nil, errPeer
		}
	}
	c, _, e := s.dial(p.ctx, []Candidate{o, web}, "auto", strings.Repeat("T", 43), 1, p.cache)
	if c != nil || !errors.Is(e, context.Canceled) || p.claims.Load() != 0 || opened.Load() != closed.Load() {
		t.Fatal("stale reserve", e, opened.Load(), closed.Load())
	}
}

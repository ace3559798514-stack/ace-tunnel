package fusionnet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
)

func TestPathPolicy(t *testing.T) {
	for _, x := range []struct {
		ms   [3]int
		code byte
	}{
		{[3]int{90, 78, 110}, 0xa7},
		{[3]int{0, 67, 93}, 0xa6},
		{[3]int{122, 390, 95}, 0xa5},
		{[3]int{0, 780, 830}, 0xa2},
		{[3]int{780, 780, 0}, 0xa1},
		{[3]int{0, 0, 5000}, 0xa4},
		{[3]int{}, 0},
	} {
		var d []time.Duration
		for _, n := range x.ms {
			d = append(d, time.Duration(n)*time.Millisecond)
		}
		if got := pickGroup(d); got != x.code {
			t.Fatalf("%v: %x != %x", x.ms, got, x.code)
		}
	}
	for code := 0; code <= 255; code++ {
		for i := -1; i <= 3; i++ {
			want := code >= 0xa1 && code <= 0xa7 && i >= 0 && i < 3 && code&(1<<i) != 0
			if acceptsJoin(byte(code), i) != want {
				t.Fatal(code, i)
			}
		}
	}
	if !linkPolicy(fusion.Hooks{}, 0xa7).Recovering || !linkPolicy(fusion.Hooks{}, 0xa4).Recovering {
		t.Fatal("policy")
	}
}

func TestLiveSubsets(t *testing.T) {
	for _, which := range []int{7, 5, 6, 3, 4, 2, 1, 0, -1} {
		t.Run(string(rune('B'+which)), func(t *testing.T) {
			p := newLocalPeer(t)
			ctx, stop := context.WithTimeout(context.Background(), 6*time.Second)
			defer stop()
			open := func(dst *net.UDPAddr) (net.PacketConn, error) {
				i := dst.Port - FirstPort
				if which == -1 && i == 0 {
					return nil, errPolicy
				}
				if which&(1<<i) == 0 {
					return nil, context.DeadlineExceeded
				}
				return p.open(dst)
			}
			c, e := dial(ctx, netip.MustParseAddr("127.0.0.1"), strings.Repeat("T", 43), open, p.cache)
			if which <= 0 {
				if c != nil || e == nil || p.claims.Load() != 0 || which == -1 && !errors.Is(e, errPolicy) {
					t.Fatal("unsafe fallback", e)
				}
				return
			}
			if e != nil {
				t.Fatal(e)
			}
			defer c.Close()
			if p.claims.Load() != 1 || int(c.selection) != 0xa0+which || len(c.links) != widthOf(c.selection) {
				t.Fatal("wrong subset", c.selection)
			}
			u, e := c.Packets()
			if e != nil {
				t.Fatal(e)
			}
			defer u.Close()
			if e = u.Send([]byte("ok"), "1.1.1.1:53"); e != nil {
				t.Fatal(e)
			}
			if b, _, e := u.Receive(); e != nil || string(b) != "ok" {
				t.Fatal("UDP", e)
			}
			s, e := c.TCP("1.1.1.1:443")
			if e != nil {
				t.Fatal(e)
			}
			defer s.Close()
			_ = s.SetDeadline(time.Now().Add(2 * time.Second))
			body := bytes.Repeat([]byte("verified"), 2500)
			if _, e = s.Write(body); e != nil {
				t.Fatal(e)
			}
			b := make([]byte, len(body))
			if _, e = io.ReadFull(s, b); e != nil || !bytes.Equal(body, b) {
				t.Fatal("TCP", e)
			}
		})
	}
}

//go:build adaptivepaths && splitflows && nativecover && compactpayload && !tenpaths && !singletrial

package fusionnet

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Lose a single full-size challenge response in a genuine, certificate-checked
// loopback DTLS session. No network other than the loopback interface is used.
type loseSizeReply struct {
	net.PacketConn
	lost *atomic.Int32
	once bool
}

func (s *loseSizeReply) ReadFrom(b []byte) (int, net.Addr, error) {
	for {
		n, a, err := s.PacketConn.ReadFrom(b)
		if err == nil && n >= fullProbe && !s.once {
			s.once = true
			s.lost.Add(1)
			continue
		}
		return n, a, err
	}
}

func TestUDPProbeDropBeforeAdmission(t *testing.T) {
	for _, x := range []struct {
		name                      string
		first, last, calls, paths int32
		mask                      byte
	}{
		{"primary", 1, 1, 3, 2, 6},
		{"spare", 2, 2, 3, 2, 5},
		{"spare-unreachable", 2, 3, 3, 1, 1},
		{"last-only", 1, 2, 3, 1, 4},
	} {
		t.Run(x.name, func(t *testing.T) {
			p := newLocalPeer(t)
			var calls, lost atomic.Int32
			var reserved [3]atomic.Bool
			o := loopOffer(p, "udp6", &calls)
			open := o.OpenUDP
			o.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
				slot := dst.Port - FirstPort
				// Like ace-node's book.reserve: a physical slot for this ticket
				// cannot be acquired twice, including after a missing proof.
				if slot < 0 || slot >= len(reserved) || !reserved[slot].CompareAndSwap(false, true) {
					t.Error("reused or invalid physical slot", slot)
					return nil, errPolicy
				}
				pc, e := open(dst)
				if n := int32(slot + 1); e == nil && n >= x.first && n <= x.last {
					return &loseSizeReply{PacketConn: pc, lost: &lost}, nil
				}
				return pc, e
			}
			var sel Selector
			start := time.Now()
			c, ch, e := sel.dial(p.ctx, []Candidate{o}, "udp6", strings.Repeat("T", 43), 2, p.cache)
			if c != nil {
				defer c.Close()
			}
			t.Log("elapsed", time.Since(start), "sockets", calls.Load(), "lost", lost.Load(), "paths", ch.Paths, "leases", p.claims.Load())
			if e != nil || c == nil || ch.Network != "udp6" || int32(ch.Paths) != x.paths || calls.Load() != x.calls || lost.Load() != x.last-x.first+1 || p.claims.Load() != 1 {
				t.Fatal("unexpected probe recovery", e)
			}
			if c.selection != profileTag|x.mask {
				t.Fatalf("slot mismatch %x", c.selection)
			}
			msg := []byte("once only")
			u, e := c.OpenDNS(msg, netip.MustParseAddrPort("1.1.1.1:53"))
			if e != nil {
				t.Fatal(e)
			}
			defer u.Close()
			got, _, e := u.Receive()
			if e != nil || !bytes.Equal(got, msg) || p.up.Load() != int64(len(msg)) || p.down.Load() != p.up.Load() {
				t.Fatal("datagram replay or loss")
			}
		})
	}
}

// A missing DTLS flight on the first two ports must not consume the complete
// setup window. Only the real loopback peer on the third slot can admit data.
func TestUDPThirdPortAfterSilentHandshakes(t *testing.T) {
	for _, network := range []string{"udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			p := newLocalPeer(t)
			var calls atomic.Int32
			var reserved [3]atomic.Bool
			o := loopOffer(p, network, &calls)
			open := o.OpenUDP
			o.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
				i := dst.Port - FirstPort
				if i < 0 || i >= len(reserved) || !reserved[i].CompareAndSwap(false, true) {
					t.Error("reused or invalid physical slot", i)
					return nil, errPolicy
				}
				if i == 2 {
					return open(dst)
				}
				pc, err := net.ListenUDP(network, &net.UDPAddr{IP: dst.IP})
				if err != nil {
					return nil, err
				}
				return &blackhole{pc}, nil
			}
			var sel Selector
			c, ch, err := sel.dial(p.ctx, []Candidate{o}, network, strings.Repeat("T", 43), 2, p.cache)
			if c != nil {
				defer c.Close()
			}
			if err != nil || c == nil || c.selection != profileTag|4 || ch.Network != network || ch.Paths != 1 || !reserved[0].Load() || !reserved[1].Load() || calls.Load() != 1 || p.claims.Load() != 1 {
				t.Fatal("third port failed to recover handshake", ch.Paths, err)
			}
			exerciseAutomatic(t, p, c)
		})
	}
}

func TestUDPFaultReportsCompletedHandshake(t *testing.T) {
	p := newLocalPeer(t)
	var calls, lost atomic.Int32
	o := loopOffer(p, "udp6", &calls)
	open := o.OpenUDP
	o.OpenUDP = func(a *net.UDPAddr) (net.PacketConn, error) {
		if a.Port == FirstPort {
			s, err := open(a)
			if err != nil {
				return nil, err
			}
			return &loseSizeReply{PacketConn: s, lost: &lost}, nil
		}
		s, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
		if err != nil {
			return nil, err
		}
		return &blackhole{s}, nil
	}
	ctx, stop := context.WithTimeout(p.ctx, 970*time.Millisecond)
	defer stop()
	var sel Selector
	c, info, err := sel.dial(ctx, []Candidate{o}, "udp6", strings.Repeat("T", 43), 2, p.cache)
	if c != nil {
		defer c.Close()
	}
	if c != nil || err == nil || p.claims.Load() != 0 || lost.Load() != 1 || info.Failures[1] != "probe" {
		t.Fatal("handshake evidence lost", info, err, p.claims.Load(), lost.Load())
	}
}

func TestUDPSelectionCancellation(t *testing.T) {
	p := newLocalPeer(t)
	var sockets, lost atomic.Int32
	o := loopOffer(p, "udp4", &sockets)
	open := o.OpenUDP
	o.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
		pc, e := open(dst)
		if e != nil {
			return nil, e
		}
		return &loseSizeReply{PacketConn: pc, lost: &lost}, nil
	}
	ctx, end := context.WithTimeout(p.ctx, 170*time.Millisecond)
	defer end()
	var sel Selector
	c, _, e := sel.dial(ctx, []Candidate{o}, "udp4", strings.Repeat("T", 43), 2, p.cache)
	if c != nil {
		c.Close()
		t.Fatal("unexpected admission")
	}
	if e == nil || sockets.Load() != 1 || p.claims.Load() != 0 || lost.Load() != 1 || (!errors.Is(e, context.DeadlineExceeded) && !errors.Is(e, ErrNoPath)) {
		t.Fatal(e, sockets.Load(), lost.Load())
	}
}

func TestUDPConcurrentBalance(t *testing.T) {
	ok := syntheticDelay(false)
	a := laneLoad{quality: []receiveQuality{ok, ok}}
	defer func() {
		if a.packets[0] != 0 || a.packets[1] != 0 {
			t.Error("UDP reservation leak", a.packets)
		}
	}()
	a.active[0] = 1
	var n [2]int
	for range 7 {
		i, free := a.acquire(2, true)
		if i < 0 || i >= len(n) {
			t.Fatal(i)
		}
		n[i]++
		defer free()
		defer free()
	}
	if n != [2]int{3, 4} || a.active[0] != 1 || a.active[1] != 0 || a.peak != 0 {
		t.Fatal("imbalanced", n, a.active)
	}
	a.quality[1] = syntheticDelay(true)
	i, free := a.acquire(2, true)
	free()
	if i != 0 {
		t.Fatal("ignored gap")
	}
	a.quality[1] = ok
	a.opening(1, time.Now().Add(-time.Second))
	a.opened(1, time.Now().Add(-time.Second), true)
	if a.choose(2, 2, time.Now()) != 0 || a.choose(2, 2, time.Now().Add(3*time.Second)) != 1 {
		t.Fatal("late successful reply did not cool off")
	}
}

// Pause only the first inbound socket, after both paths were admitted.
// The new DNS association must not wait for the first socket to resume.
type pausedReply struct {
	net.PacketConn
	hold    atomic.Bool
	paused  chan struct{}
	release chan struct{}
}

func (a *pausedReply) ReadFrom(b []byte) (int, net.Addr, error) {
	n, src, e := a.PacketConn.ReadFrom(b)
	if e == nil && a.hold.CompareAndSwap(true, false) {
		close(a.paused)
		select {
		case <-a.release:
		case <-time.After(2500 * time.Millisecond):
		}
	}
	return n, src, e
}

func TestUDPStalledLaneIsolation(t *testing.T) {
	p := newLocalPeer(t)
	var calls atomic.Int32
	o := loopOffer(p, "udp6", &calls)
	open := o.OpenUDP
	block := &pausedReply{paused: make(chan struct{}), release: make(chan struct{})}
	o.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
		pc, e := open(dst)
		if e == nil && dst.Port == FirstPort {
			block.PacketConn = pc
			return block, nil
		}
		return pc, e
	}
	var sel Selector
	c, ch, e := sel.dial(p.ctx, []Candidate{o}, "udp6", strings.Repeat("T", 43), 2, p.cache)
	if e != nil || ch.Paths != 2 {
		t.Fatal("loopback dual admission", e, ch.Paths)
	}
	defer c.Close()
	unblock := sync.OnceFunc(func() { close(block.release) })
	defer unblock()
	echo := func(body string) error {
		u, err := c.OpenDNS([]byte(body), netip.MustParseAddrPort("1.1.1.1:53"))
		if err != nil {
			return err
		}
		defer u.Close()
		b, _, err := u.Receive()
		if err != nil {
			return err
		}
		if string(b) != body {
			return errors.New("wrong response")
		}
		return nil
	}
	if err := echo("warm"); err != nil {
		t.Fatal(err)
	}
	block.hold.Store(true)
	done := make(chan error, 2)
	go func() { done <- echo("blocked") }()
	select {
	case <-block.paused:
	case <-time.After(2 * time.Second):
		t.Fatal("no inbound frame")
	}
	// Wait for the local request to be admitted on the first lane before
	// launching the second one. No pending-timeout heuristic is needed.
	until := time.Now().Add(200 * time.Millisecond)
	for p.up.Load() < int64(len("warmblocked")) && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if p.up.Load() != int64(len("warmblocked")) {
		t.Fatal("first request not forwarded")
	}
	start := time.Now()
	second := make(chan error, 1)
	go func() { second <- echo("healthy") }()
	select {
	case err := <-second:
		if err != nil {
			t.Fatal(err)
		}
		t.Log("unaffected association returned in", time.Since(start))
	case <-time.After(800 * time.Millisecond):
		t.Fatal("healthy path blocked by first path")
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("recovery failed")
	}
	if p.claims.Load() != 1 || p.up.Load() != int64(len("warmblockedhealthy")) || p.down.Load() != p.up.Load() {
		t.Fatal("accounting changed")
	}
}

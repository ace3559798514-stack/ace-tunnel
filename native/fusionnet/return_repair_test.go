package fusionnet

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
)

type repairCachedHello struct {
	net.PacketConn
	hello []byte
	peer  net.Addr
}

func (c *repairCachedHello) ReadFrom(b []byte) (int, net.Addr, error) {
	if c.hello != nil {
		h := c.hello
		c.hello = nil
		if len(b) < len(h) {
			return 0, nil, io.ErrShortBuffer
		}
		return copy(b, h), c.peer, nil
	}
	return c.PacketConn.ReadFrom(b)
}
func (c *repairCachedHello) WriteBatchTo(frames [][]byte, a net.Addr) error {
	return c.PacketConn.(batchWriter).WriteBatchTo(frames, a)
}

func serveReturnFixture(p *localPeer, wire net.PacketConn, key string, lane int) error {
	pc, e := MaskPackets(wire, key, lane, true)
	if e != nil {
		return e
	}
	_ = pc.SetReadDeadline(time.Now().Add(5 * time.Second))
	var buf [maxPacket]byte
	n, peer, e := pc.ReadFrom(buf[:])
	if e != nil {
		return e
	}
	_ = pc.SetReadDeadline(time.Time{})
	pc, h := ReturnRepairServer(pc, buf[:n], peer)
	if _, ok := pc.(*repairSender); !ok {
		return invalidMask
	}
	c, e := dtls.Server(&repairCachedHello{pc, h, peer}, peer, ServerConfig(p.cert))
	if e != nil {
		_ = pc.Close()
		return e
	}
	ctx, end := context.WithTimeout(p.ctx, 6*time.Second)
	defer end()
	if e = c.HandshakeContext(ctx); e != nil {
		_ = c.Close()
		return e
	}
	stop := context.AfterFunc(p.ctx, func() { _ = c.SetDeadline(time.Now()) })
	defer stop()
	return p.a.Accept(c, lane)
}

func repairLossFixture(t *testing.T, p *localPeer, network, ticket string, wireCount *atomic.Uint32) Candidate {
	t.Helper()
	addr := "127.0.0.1"
	if network == "udp6" {
		addr = "::1"
	}
	ip := netip.MustParseAddr(addr)
	local := net.UDPAddrFromAddrPort(netip.AddrPortFrom(ip, 0))
	key := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{7}, 32))
	open, e := WithPacketMask(func(dst *net.UDPAddr) (net.PacketConn, error) {
		client, err := net.ListenUDP(network, local)
		if err != nil {
			return nil, err
		}
		server, err := net.ListenUDP(network, local)
		if err != nil {
			_ = client.Close()
			return nil, err
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			stop := context.AfterFunc(p.ctx, func() { _ = server.Close() })
			defer stop()
			if serveReturnFixture(p, server, key, dst.Port-FirstPort) != nil {
				_ = server.Close()
			}
		}()
		return &traceReturns{&localUDP{client, server.LocalAddr(), dst}, wireCount}, nil
	}, ticket, key)
	if e != nil {
		t.Fatal(e)
	}
	return Candidate{Network: network, Address: netip.AddrPortFrom(ip, FirstPort), OpenUDP: WithReturnRepair(open)}
}

func TestPathReturnRepair(t *testing.T) {
	for _, network := range []string{"udp4", "udp6"} {
		t.Run(network, func(t *testing.T) {
			p := newLocalPeer(t)
			var wireCount atomic.Uint32
			ticket := strings.Repeat("T", 43)
			o := repairLossFixture(t, p, network, ticket, &wireCount)
			var s Selector
			start := time.Now()
			c, v, e := s.dial(p.ctx, []Candidate{o}, network, ticket, 1, p.cache)
			if e != nil {
				t.Fatal("setup", v.Failures, wireCount.Load(), e)
			}
			defer c.Close()
			if v.Network != network || p.claims.Load() != 1 {
				t.Fatal("wrong route/lease", v)
			}
			t.Logf("admitted in %v, %d downlink packets", time.Since(start), wireCount.Load())
			exerciseAutomatic(t, p, c)
			t.Logf("confirmed %d bytes each way, time=%v, wire count=%d", p.down.Load(), time.Since(start), wireCount.Load())
		})
	}
}

func TestPathLegacyNoRepair(t *testing.T) {
	raw, e := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if e != nil {
		t.Fatal(e)
	}
	defer raw.Close()
	pc, e := MaskPackets(raw, base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{5}, 32)), 0, true)
	if e != nil {
		t.Fatal(e)
	}
	for _, b := range [][]byte{nil, []byte(repairOffer), append([]byte{22}, make([]byte, 55)...), append([]byte(repairOffer), make([]byte, 89)...)} {
		got, h := ReturnRepairServer(pc, b, raw.LocalAddr())
		if got != pc || !bytes.Equal(h, b) {
			t.Fatal("legacy or invalid hello altered")
		}
	}
}

func TestPathReturnStopsAndBounds(t *testing.T) {
	raw, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	pc, err := MaskPackets(raw, base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{3}, 32)), 0, true)
	if err != nil {
		t.Fatal(err)
	}
	hello := append(append([]byte(repairOffer), 22), make([]byte, 124)...)
	wrapped, first := ReturnRepairServer(pc, hello, raw.LocalAddr())
	s, ok := wrapped.(*repairSender)
	if !ok || !bytes.Equal(first, hello[len(repairOffer):]) {
		t.Fatal("opt-in unavailable")
	}
	defer s.Close()
	s.wait = time.Hour
	for i := 0; i < repairWindow+12; i++ {
		data := []byte{23, byte(i), byte(i >> 8)}
		if e := s.remember([][]byte{data}); e != nil {
			t.Fatal(e)
		}
		data[0] = 0 // upstream is free to overwrite its buffers
	}
	if len(s.pending) != repairWindow || s.credit != 0 || s.confirmed {
		t.Fatal("unbounded or unconfirmed credit")
	}
	for _, p := range s.pending {
		if p.record[0] != 23 {
			t.Fatal("borrowed record not copied")
		}
		p.next = time.Now().Add(-time.Second)
	}
	s.timer.Stop()
	s.repair()
	s.mu.Lock()
	for _, p := range s.pending {
		if p.retries != 0 {
			s.mu.Unlock()
			t.Fatal("repair without return-path credit")
		}
	}
	s.mu.Unlock()
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	if e := s.Close(); e != nil {
		t.Fatal(e)
	}
	if n, e := s.WriteTo([]byte{1}, raw.LocalAddr()); e != net.ErrClosed || n != 0 {
		t.Fatal("write after stop")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.pending) != 0 {
		t.Fatal("retained packets after stop")
	}
}

func TestPathReturnReceiptsDoNotRedeliver(t *testing.T) {
	ip := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, e := net.ListenUDP("udp4", ip)
	if e != nil {
		t.Fatal(e)
	}
	defer client.Close()
	server, e := net.ListenUDP("udp4", ip)
	if e != nil {
		t.Fatal(e)
	}
	defer server.Close()
	key := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{8}, 32))
	m, e := MaskPackets(client, key, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	remote := server.LocalAddr().(*net.UDPAddr)
	r, e := WithReturnRepair(func(*net.UDPAddr) (net.PacketConn, error) { return m, nil })(remote)
	if e != nil {
		t.Fatal(e)
	}
	out, e := MaskPackets(server, key, 0, true)
	if e != nil {
		t.Fatal(e)
	}
	until := time.Now().Add(time.Second)
	_ = r.SetDeadline(until)
	_ = out.SetDeadline(until)
	a := bytes.Repeat([]byte{23}, maxPacket-envelopeSize)
	b := []byte{23, 9, 7}
	// Each record, including the repeat, must use a fresh outer nonce.
	if e = out.(batchWriter).WriteBatchTo([][]byte{a, a, b}, client.LocalAddr()); e != nil {
		t.Fatal(e)
	}
	var dst [maxPacket]byte
	for _, want := range [][]byte{a, b} {
		n, _, e := r.ReadFrom(dst[:])
		if e != nil || !bytes.Equal(dst[:n], want) {
			t.Fatal("duplicate or truncated delivery", e)
		}
	}
	for _, want := range [][]byte{a, a, b} {
		n, _, e := out.ReadFrom(dst[:])
		tag := recordTag(want)
		if e != nil || !bytes.Equal(dst[:n], append(append([]byte(repairReceipt), tag[:]...), repairUnknown)) {
			t.Fatal("receipt absent or mismatched", e)
		}
	}
	if m.(*maskedPackets).tx.next != 3 || out.(*maskedPackets).tx.next != 3 {
		t.Fatal("sequence reuse")
	}
}

func TestPathSampleRecovers(t *testing.T) {
	var w repairSample
	for i := uint32(0); i < 15; i++ {
		if w.note(i) != repairUnknown {
			t.Fatal("small sample trusted")
		}
	}
	if w.note(15) != 0 {
		t.Fatal("clean path")
	}
	for i := uint32(16); i < 80; i += 4 {
		w.note(i)
	}
	if got := w.note(80); got != 75 {
		t.Fatal("loss", got)
	}
	for i := uint32(17); i <= 80; i++ {
		w.note(i)
	}
	if w.note(80) != 0 || w.note(0) != 0 {
		t.Fatal("reordering or stale delivery")
	}
	if w.note(800) < 95 {
		t.Fatal("large gap")
	}
	for i := uint32(801); i < 864; i++ {
		w.note(i)
	}
	if w.note(863) != 0 {
		t.Fatal("sticky repair after recovery")
	}
}

func TestPathRepeatedClientHello(t *testing.T) {
	ip := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	c, err := net.ListenUDP("udp4", ip)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	s, err := net.ListenUDP("udp4", ip)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	d := time.Now().Add(2 * time.Second)
	_ = c.SetDeadline(d)
	_ = s.SetDeadline(d)
	key := base64.RawURLEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32))
	open := WithReturnRepair(func(*net.UDPAddr) (net.PacketConn, error) { return MaskPackets(c, key, 0, false) })
	addr := s.LocalAddr().(*net.UDPAddr)
	r, err := open(addr)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := MaskPackets(s, key, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	hello := append([]byte{22}, make([]byte, 120)...)
	var buf [maxPacket]byte
	for i := 0; i < 3; i++ {
		if _, err = r.WriteTo(hello, addr); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			if _, _, err = s.ReadFrom(buf[:]); err != nil {
				t.Fatal(err)
			}
			continue
		}
		n, peer, e := wire.ReadFrom(buf[:])
		if e != nil {
			t.Fatal(e)
		}
		data := buf[:n]
		if i == 1 {
			wire, data = ReturnRepairServer(wire, data, peer)
			if _, ok := wire.(*repairSender); !ok {
				t.Fatal("missing repair offer on retry")
			}
			defer wire.Close()
		}
		if !bytes.Equal(hello, data) {
			t.Fatal("offer visible to DTLS")
		}
	}
}

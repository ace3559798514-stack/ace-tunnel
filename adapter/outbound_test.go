package aceoutbound

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func testOutbound(t *testing.T, options Options, provider Provider) *Outbound {
	t.Helper()
	registry := outbound.NewRegistry()
	if err := Register(registry, provider); err != nil {
		t.Fatal(err)
	}
	if err := Register(registry, provider); err == nil {
		t.Fatal("duplicate registration")
	}
	raw, ok := registry.CreateOptions(Type)
	if !ok {
		t.Fatal("unregistered type")
	}
	*raw.(*Options) = options
	created, err := registry.CreateOutbound(t.Context(), nil, nil, "bound", Type, raw)
	if err != nil {
		t.Fatal(err)
	}
	o := created.(*Outbound)
	if o.Tag() != "bound" || o.Type() != Type || len(o.Dependencies()) != 0 || len(o.Network()) != 2 || !o.MultiplexEnabled() {
		t.Fatal("unexpected metadata")
	}
	t.Cleanup(func() { _ = o.Close() })
	return o
}

func echo(t *testing.T, c net.Conn) {
	t.Helper()
	defer c.Close()
	if err := c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if n, err := c.Write([]byte("hi")); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	var got [2]byte
	if _, err := io.ReadFull(c, got[:]); err != nil || string(got[:]) != "hi" {
		t.Fatal(got, err)
	}
}

func TestRegisteredOutbound(t *testing.T) {
	f := new(fixture)
	client := admitted(t, f.exit())
	var calls atomic.Int32
	o := testOutbound(t, Options{}, func(_ context.Context, tag string) (*fusionnet.Client, error) {
		if tag != "bound" || calls.Add(1) != 1 {
			return nil, ErrBinding
		}
		return client, nil
	})
	scope := adapter.NewScope(t.Context(), nil)
	defer scope.Close()
	if err := o.Start(adapter.StartStateInitialize, scope); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ network, addr string }{
		{"tcp4", "1.1.1.1:443"}, {"tcp6", "[2606:4700:4700::1111]:443"}, {"tcp", "example.org:443"},
		{"udp4", "1.1.1.1:53"}, {"udp6", "[2606:4700:4700::1111]:53"}, {"udp", "example.org:443"},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		c, err := o.DialContext(ctx, tc.network, M.ParseSocksaddr(tc.addr))
		cancel() // An established stream outlives its dial context.
		if err != nil {
			t.Fatal(tc, err)
		}
		echo(t, c)
	}
	if calls.Load() != 1 || f.lookups.Load() != 2 || f.uploads.Load() != 12 || f.downloads.Load() != 12 {
		t.Fatal(calls.Load(), f.lookups.Load(), f.uploads.Load(), f.downloads.Load())
	}
	if err := scope.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-client.Done():
	case <-time.After(time.Second):
		t.Fatal("scope did not release client")
	}
	if _, err := o.ListenPacket(t.Context(), M.Socksaddr{}); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

func TestPacketConn(t *testing.T) {
	for _, extended := range []bool{false, true} {
		f := new(fixture)
		exit := f.exit()
		if !extended {
			exit.Destinations = nil
		} // This peer only supports the baseline.
		client := admitted(t, exit)
		o := testOutbound(t, Options{ExtendedUDP: extended}, func(context.Context, string) (*fusionnet.Client, error) { return client, nil })
		target := M.ParseSocksaddr("1.1.1.1:53")
		if !extended {
			if _, err := o.DialContext(t.Context(), "tcp", M.ParseSocksaddr("example.org:443")); err == nil {
				t.Fatal("silent fallback")
			}
			c, err := o.DialContext(t.Context(), "tcp", M.ParseSocksaddr("1.1.1.1:443"))
			if err != nil {
				t.Fatal(err)
			}
			echo(t, c)
		}
		p, err := o.ListenPacket(t.Context(), target)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		deadline := time.Now().Add(3 * time.Second)
		if p.LocalAddr() == nil || p.SetDeadline(deadline) != nil || p.SetReadDeadline(deadline) != nil || p.SetWriteDeadline(deadline) != nil {
			t.Fatal("deadline or address")
		}
		if _, err := p.WriteTo(nil, target); !errors.Is(err, ErrPacketSize) {
			t.Fatal(err)
		}
		if _, err := p.WriteTo(make([]byte, 2049), target); !errors.Is(err, ErrPacketSize) {
			t.Fatal(err)
		}
		for _, bad := range []net.Addr{nil, (*net.UDPAddr)(nil), &net.UDPAddr{IP: net.IPv4(1, 1, 1, 1), Port: 65537}, &net.UDPAddr{IP: net.IPv4(1, 1, 1, 1), Port: -1}, M.ParseSocksaddr("127.0.0.1:53"), &net.TCPAddr{Port: 53}} {
			if _, err := p.WriteTo([]byte{1}, bad); !errors.Is(err, ErrDestination) {
				t.Fatal(bad, err)
			}
		}
		payload := bytes.Repeat([]byte{7}, 2048)
		if n, err := p.WriteTo(payload, &net.UDPAddr{IP: net.IPv4(1, 1, 1, 1), Port: 53}); n != 2048 || err != nil {
			t.Fatal(n, err)
		}
		var b [8]byte
		if n, a, err := p.ReadFrom(b[:]); n != 8 || !errors.Is(err, io.ErrShortBuffer) || a.String() != "1.1.1.1:53" || !bytes.Equal(b[:], payload[:8]) {
			t.Fatal(n, a, err)
		}
		name := M.ParseSocksaddr("example.org:443")
		if !extended {
			if _, err := p.WriteTo([]byte{42}, name); !errors.Is(err, ErrExtendedUDP) {
				t.Fatal(err)
			}
			continue
		}
		for range 2 {
			if n, err := p.WriteTo([]byte{42}, &name); n != 1 || err != nil {
				t.Fatal(n, err)
			}
			if n, a, err := p.ReadFrom(b[:]); n != 1 || err != nil || b[0] != 42 || a.String() != "[2606:4700:4700::1111]:443" {
				t.Fatal(n, a, err)
			}
		}
		if f.lookups.Load() != 1 {
			t.Fatal("server did not pin DNS")
		}
	}
}

func TestRequiresProviderAndValidTarget(t *testing.T) {
	registry := outbound.NewRegistry()
	if !errors.Is(Register(registry, nil), ErrBinding) || len(registry.OptionTypes()) != 0 {
		t.Fatal("implicit binding")
	}
	var calls atomic.Int32
	o := testOutbound(t, Options{}, func(context.Context, string) (*fusionnet.Client, error) {
		calls.Add(1)
		return nil, errors.New("private provider details")
	})
	ambiguous := M.Socksaddr{Addr: netip.MustParseAddr("1.1.1.1"), Fqdn: "example.org", Port: 53}
	for _, dst := range []M.Socksaddr{ambiguous, {}, M.ParseSocksaddr("example.org:0"), M.ParseSocksaddr("10.0.0.1:53"), {Fqdn: "bad host", Port: 80}} {
		if _, err := o.DialContext(t.Context(), "tcp", dst); !errors.Is(err, ErrDestination) {
			t.Fatal(err)
		}
	}
	dst := M.ParseSocksaddr("example.org:443")
	if _, err := o.DialContext(t.Context(), "tcp6", dst); !errors.Is(err, ErrDestination) {
		t.Fatal(err)
	}
	if _, err := o.DialContext(t.Context(), "tcp-other", dst); !errors.Is(err, N.ErrUnknownNetwork) {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, err := o.DialContext(ctx, "tcp", dst); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatal("bad input invoked provider")
	}
	for range 2 {
		if _, err := o.DialContext(t.Context(), "tcp", dst); err != ErrUnavailable {
			t.Fatal("provider failure was not sanitized")
		}
	}
	if calls.Load() != 1 {
		t.Fatal("retried failed binding")
	}
}

func TestLateStreamIsClosed(t *testing.T) {
	f := new(fixture)
	exit := f.exit()
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	started := make(chan struct{})
	closed := make(chan struct{})
	exit.TCP = func(ctx context.Context, _ netip.AddrPort) (net.Conn, error) {
		close(started)
		select {
		case <-release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		left, right := net.Pipe()
		go func() { defer right.Close(); _, _ = io.Copy(io.Discard, right); close(closed) }()
		return left, nil
	}
	client := admitted(t, exit)
	o := testOutbound(t, Options{}, func(context.Context, string) (*fusionnet.Client, error) { return client, nil })
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	defer resume()
	result := make(chan error, 1)
	go func() { _, err := o.DialContext(ctx, "tcp", M.ParseSocksaddr("1.1.1.1:443")); result <- err }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("open not started")
	}
	stop()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("caller blocked until open completed")
	}
	resume()
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("late stream leaked")
	}
	select {
	case <-client.Done():
		t.Fatal("dial cancellation killed the shared client")
	default:
	}
}

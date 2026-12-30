package fusionnet

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
)

func testIdentity(tb *testing.T) (tls.Certificate, *x509.CertPool) {
	return identityForTest(tb, Name)
}
func identityForTest(tb *testing.T, host string) (tls.Certificate, *x509.CertPool) {
	tb.Helper()
	key, e := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if e != nil {
		tb.Fatal(e)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(11), NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{host}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, e := x509.CreateCertificate(rand.Reader, leaf, leaf, &key.PublicKey, key)
	if e != nil {
		tb.Fatal(e)
	}
	cert, e := x509.ParseCertificate(der)
	if e != nil {
		tb.Fatal(e)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}, pool
}

// All real UDP traffic is confined to ephemeral loopback ports.
type localUDP struct {
	*net.UDPConn
	real, fixed net.Addr
}

func (l *localUDP) WriteTo(b []byte, _ net.Addr) (int, error) { return l.UDPConn.WriteTo(b, l.real) }
func (l *localUDP) ReadFrom(b []byte) (int, net.Addr, error) {
	n, src, e := l.UDPConn.ReadFrom(b)
	if e == nil && src.String() != l.real.String() {
		return 0, nil, errPeer
	}
	return n, l.fixed, e
}

type localPeer struct {
	tb               *testing.T
	cache            *x509.CertPool
	cert             tls.Certificate
	a                *Acceptor
	ctx              context.Context
	stop             context.CancelFunc
	wg               sync.WaitGroup
	claims, releases atomic.Int32
	up, down         atomic.Int64
	permitted        atomic.Bool
}

func (p *localPeer) open(addr *net.UDPAddr) (net.PacketConn, error) {
	if !addr.IP.IsLoopback() || addr.Port < FirstPort || addr.Port >= FirstPort+PathCount {
		return nil, errPeer
	}
	ip := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}
	client, e := net.ListenUDP("udp4", ip)
	if e != nil {
		return nil, e
	}
	listener, e := net.ListenUDP("udp4", ip)
	if e != nil {
		client.Close()
		return nil, e
	}
	c, e := dtls.Server(listener, client.LocalAddr(), ServerConfig(p.cert))
	if e != nil {
		client.Close()
		listener.Close()
		return nil, e
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ctx, cancel := context.WithTimeout(p.ctx, 4*time.Second)
		defer cancel()
		if err := c.HandshakeContext(ctx); err != nil {
			_ = c.Close()
			return
		}
		_ = p.a.Accept(c, addr.Port-FirstPort)
	}()
	return &localUDP{client, listener.LocalAddr(), addr}, nil
}

type echoUDP struct {
	b    chan []byte
	done chan struct{}
	once sync.Once
}

func (u *echoUDP) Close() error { u.once.Do(func() { close(u.done) }); return nil }
func (u *echoUDP) Send(data []byte, addr string) error {
	if addr != "1.1.1.1:53" {
		return errFlow
	}
	select {
	case u.b <- data:
		return nil
	case <-u.done:
		return io.EOF
	}
}
func (u *echoUDP) Receive() ([]byte, string, error) {
	select {
	case b := <-u.b:
		return b, "1.1.1.1:53", nil
	case <-u.done:
		return nil, "", io.EOF
	}
}

func newLocalPeer(tb *testing.T) *localPeer {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	p := &localPeer{tb: tb, ctx: ctx, stop: cancel}
	p.cert, p.cache = testIdentity(tb)
	p.permitted.Store(true)
	p.a = NewAcceptor(ctx, func(ticket string) (context.Context, Exit, func(), error) {
		if ticket != strings.Repeat("T", 43) || !p.claims.CompareAndSwap(0, 1) {
			return nil, Exit{}, nil, errPolicy
		}
		ex := Exit{
			TCP: func(_ context.Context, target netip.AddrPort) (net.Conn, error) {
				if target.String() != "1.1.1.1:443" {
					return nil, errFlow
				}
				c, s := net.Pipe()
				go func() { defer s.Close(); _, _ = io.Copy(s, s) }()
				return c, nil
			},
			UDP: func(_ context.Context) (DatagramExit, error) {
				return &echoUDP{b: make(chan []byte, 3), done: make(chan struct{})}, nil
			},
			Pay: func(up bool, n int) bool {
				if !p.permitted.Load() {
					return false
				}
				if up {
					p.up.Add(int64(n))
				} else {
					p.down.Add(int64(n))
				}
				return true
			},
		}
		return ctx, ex, func() { p.releases.Add(1) }, nil
	}, fusion.Hooks{})
	tb.Cleanup(func() { cancel(); p.a.Close(); p.wg.Wait() })
	return p
}
func (p *localPeer) dial(ctx context.Context) (*Client, error) {
	return dial(ctx, netip.MustParseAddr("127.0.0.1"), strings.Repeat("T", 43), p.open, p.cache)
}

func TestRealSession(tb *testing.T) {
	peer := newLocalPeer(tb)
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	c, e := peer.dial(ctx)
	if e != nil {
		tb.Fatal(e)
	}
	defer c.Close()
	if peer.claims.Load() != 1 {
		tb.Fatal("not one device lease")
	}
	for _, bad := range []string{"10.0.0.1:22", "127.0.0.1:22", "169.254.169.254:80", "100.64.0.1:53", "[::1]:53", "service.invalid:80", "[::ffff:1.1.1.1]:53", "0.1.2.3:443", "1.1.1.1:0"} {
		if _, e = c.TCP(bad); !errors.Is(e, errFlow) {
			tb.Fatal("unexpected destination accepted")
		}
	}
	u, e := c.Packets()
	if e != nil {
		tb.Fatal(e, c.link.Err())
	}
	defer u.Close()
	if u.Send([]byte("x"), "192.168.0.2:53") == nil || u.Send(make([]byte, maxDatagram+1), "1.1.1.1:53") == nil {
		tb.Fatal("invalid packet")
	}
	const count = 3
	done := make(chan error, count)
	payload := bytes.Repeat([]byte("fragmented-v96-data"), 41100)
	for range count {
		go func() {
			tcp, e := c.TCP("1.1.1.1:443")
			if e != nil {
				done <- e
				return
			}
			defer tcp.Close()
			tcp.SetDeadline(time.Now().Add(8 * time.Second))
			outgoing := make(chan error, 1)
			go func() { outgoing <- writeFull(tcp, payload) }()
			b := make([]byte, len(payload))
			if _, e = io.ReadFull(tcp, b); e != nil {
				done <- e
				return
			}
			if !bytes.Equal(b, payload) {
				done <- errPeer
				return
			}
			done <- <-outgoing
		}()
	}
	for _, b := range [][]byte{{0, 2, 3, 0}, bytes.Repeat([]byte{7}, 1201)} {
		if e = u.Send(b, "1.1.1.1:53"); e != nil {
			tb.Fatal(e)
		}
		got, addr, e := u.Receive()
		if e != nil || addr != "1.1.1.1:53" || !bytes.Equal(b, got) {
			tb.Fatal("packet not intact", e)
		}
	}
	for range count {
		if e := <-done; e != nil {
			tb.Fatal("copy", e, c.link.Err())
		}
	}
	want := int64(count*len(payload) + 1205)
	if peer.up.Load() != want || peer.down.Load() != want {
		tb.Fatal("incorrect meter", peer.up.Load(), peer.down.Load(), want)
	}
	peer.permitted.Store(false)
	_ = u.Send([]byte("blocked"), "1.1.1.1:53")
	if _, _, e = u.Receive(); e == nil {
		tb.Fatal("quota bypass")
	}
	peer.stop()
	select {
	case <-c.Done():
	case <-time.After(3 * time.Second):
		tb.Fatal("revocation timeout")
	}
	if _, e = c.TCP("1.1.1.1:443"); e == nil {
		tb.Fatal("revoked session accepted")
	}
}
func TestUntrustedAndInvalid(tb *testing.T) {
	p := newLocalPeer(tb)
	target := netip.MustParseAddr("127.0.0.1")
	if _, e := dial(p.ctx, target, strings.Repeat("T", 43), p.open, x509.NewCertPool()); e == nil || p.claims.Load() != 0 {
		tb.Fatal("trusted unknown identity")
	}
	if _, e := dial(p.ctx, target, strings.Repeat("X", 43), p.open, p.cache); e == nil || p.claims.Load() != 0 {
		tb.Fatal("unknown ticket accepted")
	}
	c, e := p.dial(p.ctx)
	if e != nil {
		tb.Fatal(e)
	}
	defer c.Close()
	if _, e = p.dial(p.ctx); e == nil {
		tb.Fatal("ticket accepted twice")
	}
}

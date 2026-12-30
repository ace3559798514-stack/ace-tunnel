package aceoutbound

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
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
	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
)

func fixtureEndpoint(t *testing.T) (fusionnet.EndpointConfig, tls.Certificate) {
	t.Helper()
	const host = "node.example.invalid"
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{host},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Minute),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	ep := fusionnet.EndpointConfig{ServerName: host, FirstPort: 24430, RootCAs: roots}
	return ep, tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// This fixture creates an already admitted client. Both TLS and the TCP
// exit use net.Pipe. The UDP exit and resolver only exchange memory values.
func admitted(t *testing.T, exit fusionnet.Exit) *fusionnet.Client {
	t.Helper()
	ep, cert := fixtureEndpoint(t)
	ctx, stop := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(stop)
	ticket := strings.Repeat("A", 43)
	var claimed atomic.Bool
	server, err := fusionnet.NewAcceptorForEndpoint(ctx, func(token string) (context.Context, fusionnet.Exit, func(), error) {
		if token != ticket || !claimed.CompareAndSwap(false, true) {
			return nil, fusionnet.Exit{}, nil, ErrUnavailable
		}
		return ctx, exit, func() {}, nil
	}, fusion.Hooks{}, ep)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	config, err := server.TCPServerConfig(cert)
	if err != nil {
		t.Fatal(err)
	}
	selector, err := fusionnet.NewSelector(ep)
	if err != nil {
		t.Fatal(err)
	}
	offer := fusionnet.Candidate{
		Address: netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), uint16(ep.FirstPort)), Network: "tcp4",
		OpenTCP: func(context.Context, string, netip.AddrPort) (net.Conn, error) {
			left, right := net.Pipe()
			go func() {
				s := tls.Server(right, config)
				if s.HandshakeContext(ctx) != nil || server.AcceptTCP(s) != nil {
					_ = right.Close()
				}
			}()
			return left, nil
		},
	}
	client, _, err := selector.Dial(ctx, []fusionnet.Candidate{offer}, "tcp4", ticket, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type fixture struct {
	lookups, uploads, downloads atomic.Int32
}

func (f *fixture) LookupNetIP(ctx context.Context, network, name string) ([]netip.Addr, error) {
	f.lookups.Add(1)
	if ctx.Err() != nil || network != "ip" || name != "example.org." {
		return nil, ErrDestination
	}
	return []netip.Addr{netip.MustParseAddr("2606:4700:4700::1111")}, nil
}

func (f *fixture) exit() fusionnet.Exit {
	return fusionnet.Exit{
		Destinations: &fusionnet.DestinationPolicy{IPv6: true, Resolver: f},
		TCP: func(_ context.Context, target netip.AddrPort) (net.Conn, error) {
			if target.String() != "1.1.1.1:443" && target.String() != "[2606:4700:4700::1111]:443" {
				return nil, ErrDestination
			}
			left, right := net.Pipe()
			go func() { defer right.Close(); _, _ = io.Copy(right, right) }()
			return left, nil
		},
		UDP: func(context.Context) (fusionnet.DatagramExit, error) {
			return &echoPackets{packets: make(chan packet, 4), done: make(chan struct{})}, nil
		},
		Pay: func(upload bool, n int) bool {
			if upload {
				f.uploads.Add(int32(n))
			} else {
				f.downloads.Add(int32(n))
			}
			return true
		},
	}
}

type packet struct {
	b   []byte
	src string
}

type echoPackets struct {
	packets chan packet
	done    chan struct{}
	close   sync.Once
}

func (e *echoPackets) Send(b []byte, src string) error {
	if _, err := netip.ParseAddrPort(src); err != nil {
		return err
	}
	select {
	case <-e.done:
		return io.EOF
	case e.packets <- packet{b, src}:
		return nil
	}
}

func (e *echoPackets) Receive() ([]byte, string, error) {
	select {
	case <-e.done:
		return nil, "", io.EOF
	case p := <-e.packets:
		return p.b, p.src, nil
	}
}

func (e *echoPackets) Close() error {
	e.close.Do(func() { close(e.done) })
	return nil
}

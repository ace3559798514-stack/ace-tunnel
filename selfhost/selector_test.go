//go:build fusionlab

package selfhost

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
)

// Exercise both TLS legs and the native group admission without an external
// node, a relay destination or a persistent test key.
func TestTicketToSelector(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{fusionnet.Name},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Minute),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	native := fusionnet.TCPServerConfig(tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key})
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	c := testConfig()
	p := providerFor(t, c)
	ticket, err := clientFor(t, p, c.Token).Ticket(ctx)
	if err != nil {
		t.Fatal(err)
	}
	acceptor := fusionnet.NewAcceptor(ctx, p.Authorize, fusion.Hooks{})
	defer acceptor.Close()
	server := make(chan error, 1)
	offer := fusionnet.Candidate{
		Network: "tcp4", Address: netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), fusionnet.FirstPort),
		OpenTCP: func(context.Context, string, netip.AddrPort) (net.Conn, error) {
			local, remote := net.Pipe()
			go func() {
				conn := tls.Server(remote, native)
				if err := conn.HandshakeContext(ctx); err != nil {
					remote.Close()
					server <- err
					return
				}
				server <- acceptor.AcceptTCP(conn)
			}()
			return local, nil
		},
	}
	var selector fusionnet.Selector
	client, choice, err := selector.DialFixture(ctx, []fusionnet.Candidate{offer}, "auto", ticket, 1, roots)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := <-server; err != nil || choice.Network != "tcp4" || choice.Paths != 1 {
		t.Fatal("native admission failed", err)
	}
	if _, _, _, err := p.Authorize(ticket); err != ErrDenied {
		t.Fatal("native claim left ticket reusable")
	}
	p.Revoke()
	select {
	case <-client.Done():
		if ctx.Err() != nil {
			t.Fatal("session closed by test deadline")
		}
	case <-ctx.Done():
		t.Fatal("revocation did not close native session")
	}
}

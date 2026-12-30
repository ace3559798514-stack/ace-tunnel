//go:build adaptivepaths && nativecover && compactpayload && splitflows

package fusionnet

import (
	"context"
	"crypto/ecdsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/dtls/v3"
)

type observeHandshakeSize struct {
	net.PacketConn
	longest atomic.Int32
}

func (o *observeHandshakeSize) WriteTo(b []byte, a net.Addr) (int, error) {
	for cur := o.longest.Load(); cur < int32(len(b)); cur = o.longest.Load() {
		if o.longest.CompareAndSwap(cur, int32(len(b))) {
			break
		}
	}
	return o.PacketConn.WriteTo(b, a)
}

// The short test leaf fits in one record, production chains do not.
// Exercise the same packet boundary, including the authenticated outer layer.
func TestACEHandshakeCertificateFragments(t *testing.T) {
	for _, names := range []int{0, 130} {
		t.Run(fmt.Sprintf("extra-names-%d", names), func(t *testing.T) {
			cert, pool := testIdentity(t)
			if names != 0 {
				key := cert.PrivateKey.(*ecdsa.PrivateKey)
				tmpl := *cert.Leaf
				for n := 0; n < names; n++ {
					tmpl.DNSNames = append(tmpl.DNSNames, fmt.Sprintf("extra-%d.certificate.test", n))
				}
				leaf, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
				if err != nil {
					t.Fatal(err)
				}
				cert.Leaf, err = x509.ParseCertificate(leaf)
				if err != nil {
					t.Fatal(err)
				}
				if len(leaf) < 3000 {
					t.Fatal("long certificate fixture too short")
				}
				cert.Certificate = [][]byte{leaf}
				pool = x509.NewCertPool()
				pool.AddCert(cert.Leaf)
			}
			var key [32]byte
			if _, err := rand.Read(key[:]); err != nil {
				t.Fatal(err)
			}
			socket := func(server bool) net.PacketConn {
				pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = pc.Close() })
				wrapper, err := MaskPackets(pc, base64.RawURLEncoding.EncodeToString(key[:]), 0, server)
				if err != nil {
					t.Fatal(err)
				}
				return wrapper
			}
			a, b := socket(false), &observeHandshakeSize{PacketConn: socket(true)}
			srv, err := dtls.Server(b, a.LocalAddr(), ServerConfig(cert))
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			cfg := secureConfig()
			cfg.RootCAs = pool
			cfg.ServerName = Name
			client, err := dtls.Client(a, b.LocalAddr(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				e := srv.HandshakeContext(ctx)
				if e != nil {
					cancel()
				}
				done <- e
			}()
			ce := client.HandshakeContext(ctx)
			se := <-done
			t.Logf("certificate=%d largest_record=%d inner_budget=%d", len(cert.Certificate[0]), b.longest.Load(), recordMTU)
			if ce != nil || se != nil || b.longest.Load() > int32(recordMTU) || !negotiated(client) || !negotiated(srv) {
				t.Fatalf("client %v server %v", ce, se)
			}
		})
	}
}

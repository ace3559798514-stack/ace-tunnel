//go:build adaptivepaths

package fusionnet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"regexp"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// The website carries opaque TLS records. Admission, origin identity,
// accounting and the multiplexed ACE protocol stay inside end-to-end TLS.
const (
	WebsiteHost   = "edge.example.invalid"
	WebsitePath   = "/test/transport/v106"
	webFrameLimit = 128 << 10
)

type webStream struct {
	net.Conn
	ws *websocket.Conn
}

func (s *webStream) Close() error { return s.ws.CloseNow() }

func wrapSite(lifetime context.Context, ws *websocket.Conn) net.Conn {
	c := websocket.NetConn(lifetime, ws, websocket.MessageBinary)
	// NetConn disables frame limits when constructed. Restore one here.
	ws.SetReadLimit(webFrameLimit)
	return &webStream{Conn: c, ws: ws}
}

var channelRoute = regexp.MustCompile(`^/[A-Za-z0-9._~-]{8,110}$`)

// The A record is obtained on the current network before TUN setup. Both
// accounts enter the same website. Inner admission alone identifies a user.
func WebsiteTCP4(ip netip.Addr, open OpenTCP, route string) (Candidate, error) {
	return website(ip, open, route, nil)
}

// A second address of the same website can be used before admission only.
// Keep all connections in the chosen group pinned to one physical address.
func WithWebsiteBackup(first Candidate, ip netip.Addr, open OpenTCP, route string) (Candidate, error) {
	if !first.site || !first.valid() || first.backup != nil || first.Address.Addr() == ip {
		return Candidate{}, errPolicy
	}
	second, err := WebsiteTCP4(ip, open, route)
	if err != nil {
		return Candidate{}, err
	}
	first.backup = &second
	return first, nil
}
func website(ip netip.Addr, open OpenTCP, route string, roots *x509.CertPool) (Candidate, error) {
	return websiteChannel(ip, open, route, "core-v106", roots)
}

func websiteChannel(ip netip.Addr, open OpenTCP, route, channel string, roots *x509.CertPool) (Candidate, error) {
	path := strings.TrimSuffix(route, "/example-peer")
	ep := netip.AddrPortFrom(ip, 443)
	if open == nil || !ip.Is4() || !allowed(ep) || !channelRoute.MatchString(path) {
		return Candidate{}, errPolicy
	}
	cache := tls.NewLRUClientSessionCache(2)
	site := Candidate{Address: ep, Network: "tcp4", site: true}
	site.OpenTCP = func(ctx context.Context, n string, dst netip.AddrPort) (net.Conn, error) {
		if n != "tcp4" || dst != ep {
			return nil, errPolicy
		}
		cfg := &tls.Config{ServerName: WebsiteHost, MinVersion: tls.VersionTLS12,
			RootCAs: roots, NextProtos: []string{"http/1.1"}, ClientSessionCache: cache}
		tr := &http.Transport{
			TLSClientConfig: cfg, DisableCompression: true, MaxResponseHeaderBytes: 16384,
			DialContext: func(c context.Context, netw, addr string) (net.Conn, error) {
				if addr != WebsiteHost+":443" || (netw != "tcp" && netw != "tcp4") {
					return nil, errPolicy
				}
				// Transport can detach a dial from the request to pool it.
				// This one-use transport must also obey probe cancellation.
				dial, cancel := context.WithCancel(c)
				defer cancel()
				stop := context.AfterFunc(ctx, cancel)
				defer stop()
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				return open(dial, n, ep)
			},
		}
		defer tr.CloseIdleConnections()
		cli := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return errPeer }}
		ws, resp, e := websocket.Dial(ctx, "wss://"+WebsiteHost+path, &websocket.DialOptions{
			HTTPClient: cli, CompressionMode: websocket.CompressionDisabled,
			HTTPHeader: http.Header{"X-Ace-Channel": []string{channel}},
		})
		if e != nil {
			status := 0
			if resp != nil {
				status = resp.StatusCode
			}
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			if trustFailure(e) || errors.Is(e, errPolicy) {
				return nil, &websiteFailure{status, errPeer}
			}
			return nil, &websiteFailure{status, e}
		}
		if resp == nil || resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 || resp.StatusCode != http.StatusSwitchingProtocols {
			_ = ws.CloseNow()
			return nil, errPeer
		}
		// ctx belongs to connection setup only. The mux owns and closes this
		// socket from here, including cancellation and failed handshakes.
		return wrapSite(context.Background(), ws), nil
	}
	return site, nil
}

// WebsiteHandler is mounted on a private HTTP listener behind the existing
// HTTPS origin. It never chooses destinations or creates an independent exit.
// An authenticated ACE ticket is still required by AcceptTCP.
func (a *Acceptor) WebsiteHandler(cert tls.Certificate) (http.Handler, error) {
	if a == nil || a.ctx.Err() != nil || len(cert.Certificate) == 0 || cert.PrivateKey == nil {
		return nil, errPolicy
	}
	config := TCPServerConfig(cert)
	permits := make(chan struct{}, 6)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodGet || r.ProtoMajor != 1 || r.Host != WebsiteHost || r.RequestURI != WebsitePath ||
			r.Header.Get("Origin") != "" || r.ContentLength != 0 || len(r.TransferEncoding) != 0 ||
			r.Header.Get("Authorization") != "" || r.Header.Get("Cookie") != "" || a.ctx.Err() != nil {
			http.NotFound(w, r)
			return
		}
		select {
		case permits <- struct{}{}:
			defer func() { <-permits }()
		default:
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		ws, e := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
		if e != nil {
			return
		}
		stream := wrapSite(a.ctx, ws)
		c := tls.Server(stream, config)
		life, cancel := context.WithTimeout(a.ctx, 5*time.Second)
		e = c.HandshakeContext(life)
		cancel()
		if e != nil {
			_ = stream.Close()
			return
		}
		_ = a.AcceptTCP(c)
	}), nil
}

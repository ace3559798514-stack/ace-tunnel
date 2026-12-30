package fusionnet

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"
)

// No magic on a public listener. Only an authenticated, versioned TLS or
// DTLS session passed in by its owner can reach the existing one-use gate.
const (
	tcpProtocol = Protocol + "-tcp"
	pathProbe   = 0xd9
	smallProbe  = 64
	fullProbe   = 1152
)

func TCPServerConfig(cert tls.Certificate) *tls.Config {
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, NextProtos: []string{tcpProtocol}}
}

func goodTLS(c *tls.Conn, name string) bool {
	s := c.ConnectionState()
	return name != "" && s.HandshakeComplete && s.Version >= tls.VersionTLS13 && s.NegotiatedProtocol == tcpProtocol && s.ServerName == name
}

// Called after TLS/DTLS only. No dial, account lookup, arbitrary response,
// retained payload, probing loop or new background worker. Even a peer that
// never joins is limited to one small echo plus one UDP size check.
func readAdmission(c net.Conn, dst []byte, tcp bool) (int, error) {
	if !adaptivePaths {
		return c.Read(dst)
	}
	var buf [fullProbe + 1]byte
	defer clear(buf[:])
	seen := byte(0)
	for {
		var n int
		var e error
		if tcp {
			if _, e = io.ReadFull(c, buf[:1]); e != nil {
				return 0, e
			}
			n = joinSize
			if buf[0] == pathProbe {
				n = smallProbe
			}
			_, e = io.ReadFull(c, buf[1:n])
		} else {
			n, e = c.Read(buf[:])
		}
		if e != nil {
			return 0, e
		}
		if n == joinSize && buf[0] != pathProbe {
			return copy(dst, buf[:n]), nil
		}
		if n < 2 || buf[0] != pathProbe || buf[1] > 1 || seen&(1<<buf[1]) != 0 || (buf[1] == 0 && n != smallProbe) || (buf[1] == 1 && (tcp || n != fullProbe)) {
			return 0, errPeer
		}
		seen |= 1 << buf[1]
		if e = writeFull(c, buf[:n]); e != nil {
			return 0, e
		}
	}
}

func (a *Acceptor) AcceptTCP(c *tls.Conn) error {
	if c == nil {
		return errPeer
	}
	accepted := false
	defer func() {
		if !accepted {
			_ = c.Close()
		}
	}()
	if !adaptivePaths || a == nil || a.ctx.Err() != nil || !goodTLS(c, a.endpoint.settings().ServerName) {
		return errPeer
	}
	if e := c.SetDeadline(time.Now().Add(setupTimeout)); e != nil {
		return e
	}
	var b [joinSize]byte
	defer clear(b[:])
	n, e := readAdmission(c, b[:], true)
	if e != nil {
		return e
	}
	idx := int(b[1])
	if n != joinSize || !acceptsJoin(b[0], idx) || !ticketForm.Match(b[18:]) {
		return errPeer
	}
	if e = a.add(request{c, string(b[18:]), [16]byte(b[2:18]), idx, b[0]}); e != nil {
		return e
	}
	accepted = true
	return nil
}

type OpenTCP func(context.Context, string, netip.AddrPort) (net.Conn, error)

func handshakeTCP(ctx context.Context, open OpenTCP, addr netip.AddrPort, ep EndpointConfig) (*tls.Conn, error) {
	if !adaptivePaths || open == nil || !validNodeIP(addr.Addr()) || addr.Port() == 0 || ep.ServerName == "" {
		return nil, errPolicy
	}
	family := "tcp4"
	if addr.Addr().Is6() {
		family = "tcp6"
	}
	raw, e := open(ctx, family, addr)
	if e != nil {
		return nil, e
	}
	if raw == nil {
		return nil, errPeer
	}
	c := tls.Client(raw, &tls.Config{ServerName: ep.ServerName, RootCAs: ep.RootCAs, MinVersion: tls.VersionTLS13, NextProtos: []string{tcpProtocol}})
	if e = c.HandshakeContext(ctx); e != nil {
		_ = raw.Close()
		return nil, e
	}
	if !goodTLS(c, ep.ServerName) || len(c.ConnectionState().VerifiedChains) == 0 {
		_ = raw.Close()
		return nil, errPeer
	}
	return c, nil
}

// Exactly one confirmation for TCP. For a datagram candidate both sizes
// must be returned, in either order. No periodic probe after selection.
func roundTrip(ctx context.Context, c net.Conn, tcp bool) (time.Duration, error) {
	end, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil {
		return 0, context.DeadlineExceeded
	}
	if e := c.SetDeadline(end); e != nil {
		return 0, e
	}
	stop := wakeOnCancel(ctx, c)
	defer stop()
	var body [fullProbe]byte
	if _, e := rand.Read(body[:]); e != nil {
		return 0, e
	}
	body[0], body[1] = pathProbe, 0
	at := time.Now()
	if e := writeFull(c, body[:smallProbe]); e != nil {
		return 0, e
	}
	count := 1
	if !tcp {
		body[1] = 1
		if e := writeFull(c, body[:]); e != nil {
			return 0, e
		}
		count = 2
	}
	var seen byte
	var buf [fullProbe + 1]byte
	for range count {
		var n int
		var e error
		if tcp {
			n, e = io.ReadFull(c, buf[:smallProbe])
		} else {
			n, e = c.Read(buf[:])
		}
		if e != nil {
			return 0, e
		}
		if n < 2 || buf[1] >= byte(count) || seen&(1<<buf[1]) != 0 {
			return 0, errPeer
		}
		want := smallProbe
		if buf[1] == 1 {
			want = fullProbe
		}
		body[1] = buf[1]
		if n != want || !bytes.Equal(body[:want], buf[:n]) {
			return 0, errPeer
		}
		seen |= 1 << buf[1]
	}
	return time.Since(at), c.SetDeadline(time.Time{})
}

func wakeOnCancel(ctx context.Context, c net.Conn) func() {
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = c.SetDeadline(time.Now()); close(done) })
	return func() {
		if !stop() {
			<-done
		}
	}
}

func joinTCP(ctx context.Context, c *tls.Conn, ticket string, id [16]byte, idx int, profile byte, name string) error {
	end, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil || !acceptsJoin(profile, idx) || !ticketForm.MatchString(ticket) ||
		!goodTLS(c, name) || len(c.ConnectionState().VerifiedChains) == 0 {
		return errPolicy
	}
	if e := c.SetDeadline(end); e != nil {
		return e
	}
	stop := wakeOnCancel(ctx, c)
	defer stop()
	var b [joinSize]byte
	defer clear(b[:])
	b[0], b[1] = profile, byte(idx)
	copy(b[2:], id[:])
	copy(b[18:], ticket)
	if e := writeFull(c, b[:]); e != nil {
		return e
	}
	if _, e := io.ReadFull(c, b[:2]); e != nil {
		return e
	}
	if b[0] != 0xac || b[1] != byte(idx) || ctx.Err() != nil {
		return errPolicy
	}
	return c.SetDeadline(time.Time{})
}

// Ownership is the same for TCP and UDP. Loss of the transport, explicit
// disconnect and lease expiry all terminate the mux, including idle sockets.
type tcpLink struct {
	*tls.Conn
	ctx    context.Context
	cancel context.CancelCauseFunc
	once   sync.Once
}

func bindTCP(ctx context.Context, c *tls.Conn) *tcpLink {
	life, stop := context.WithCancelCause(ctx)
	l := &tcpLink{Conn: c, ctx: life, cancel: stop}
	context.AfterFunc(life, func() { _ = l.Close() })
	return l
}
func (l *tcpLink) Done() <-chan struct{} { return l.ctx.Done() }
func (l *tcpLink) Err() error            { return context.Cause(l.ctx) }
func (l *tcpLink) fail(e error) {
	if e == nil {
		return
	}
	var opt net.Error
	if !errors.As(e, &opt) || !opt.Timeout() {
		l.cancel(e)
	}
}
func (l *tcpLink) Read(p []byte) (int, error)  { n, e := l.Conn.Read(p); l.fail(e); return n, e }
func (l *tcpLink) Write(p []byte) (int, error) { n, e := l.Conn.Write(p); l.fail(e); return n, e }
func (l *tcpLink) Close() error {
	l.once.Do(func() { l.cancel(net.ErrClosed); _ = l.Conn.NetConn().Close() })
	return nil
}

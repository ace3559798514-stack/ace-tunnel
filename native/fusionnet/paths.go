package fusionnet

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/netip"
	"regexp"
	"sync"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
)

const (
	Name      = "node.example.invalid"
	FirstPort = 11807
)

var ticketForm = regexp.MustCompile("^[a-zA-Z0-9_-]{43}$")

type OpenSocket func(*net.UDPAddr) (net.PacketConn, error)

func secureConfig() *dtls.Config {
	return &dtls.Config{
		CipherSuites:         []dtls.CipherSuiteID{dtls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, dtls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256},
		ExtendedMasterSecret: dtls.RequireExtendedMasterSecret,
		SupportedProtocols:   []string{Protocol}, MTU: recordMTU, ReplayProtectionWindow: 1024,
		MaxEncryptedRecordsPerEpoch: 1 << 24,
		BatchApplicationRead:        true, FlightInterval: 200 * time.Millisecond, DisableRetransmitBackoff: boundedTrialFlights,
	}
}

func ServerConfig(cert tls.Certificate) *dtls.Config {
	cfg := secureConfig()
	cfg.Certificates = []tls.Certificate{cert}
	return cfg
}

func negotiated(c *dtls.Conn) bool {
	state, ok := c.ConnectionState()
	return ok && state.NegotiatedProtocol == Protocol
}

// Dial retains the original UDP-only example endpoint and system roots.
// Use NewSelector and Selector.Dial for a configured node.
func Dial(ctx context.Context, ip netip.Addr, ticket string, open OpenSocket) (*Client, error) {
	return dial(ctx, ip, ticket, open, nil)
}

func dial(ctx context.Context, ip netip.Addr, ticket string, open OpenSocket, roots *x509.CertPool) (*Client, error) {
	if ctx == nil || !validNodeIP(ip) || open == nil || !ticketForm.MatchString(ticket) {
		return nil, errPolicy
	}
	setup, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()
	var id [16]byte
	if _, e := rand.Read(id[:]); e != nil {
		return nil, e
	}
	ep := EndpointConfig{ServerName: Name, FirstPort: FirstPort, RootCAs: roots}
	if adaptivePaths {
		return dialSelected(ctx, setup, open, ip, ep, ticket, id)
	}
	paths := make([]*dtls.Conn, PathCount)
	var workers sync.WaitGroup
	errs := make(chan error, len(paths))
	for index := range paths {
		workers.Add(1)
		go func() {
			defer workers.Done()
			c, e := openPath(setup, open, ip, ep, ticket, id, index)
			if e != nil {
				errs <- e
				cancel()
				return
			}
			paths[index] = c
		}()
	}
	workers.Wait()
	close(errs)
	stop := func() {
		for _, c := range paths {
			if c != nil {
				_ = c.Close()
			}
		}
	}
	if e := <-errs; e != nil {
		stop()
		return nil, e
	}
	if setup.Err() != nil {
		stop()
		return nil, setup.Err()
	}
	stream, e := groupLinks(ctx, paths, linkPolicy(fusion.Hooks{ClientUpload: true, Startup: func(i int, msg []byte) (bool, error) {
		return len(msg) == 2 && msg[0] == 0xac && msg[1] == byte(i), nil
	}}, PathCount))
	if e != nil {
		stop()
		return nil, e
	}
	return newGroupClient(stream)
}

const joinSize = 2 + 16 + 43

func openPath(ctx context.Context, open OpenSocket, ip netip.Addr, ep EndpointConfig, ticket string, id [16]byte, index int) (*dtls.Conn, error) {
	c, err := handshakePath(ctx, open, ip, ep, index)
	if err != nil {
		return nil, err
	}
	return joinPath(ctx, c, ticket, id, index, PathCount)
}

func handshakePath(ctx context.Context, open OpenSocket, ip netip.Addr, ep EndpointConfig, index int) (*dtls.Conn, error) {
	if index < 0 || index >= PathCount || open == nil || !validNodeIP(ip) || ep.ServerName == "" {
		return nil, errPolicy
	}
	dst := net.UDPAddrFromAddrPort(netip.AddrPortFrom(ip, uint16(ep.FirstPort+index)))
	pc, e := open(dst)
	if e != nil {
		return nil, e
	}
	if pc == nil {
		return nil, errPeer
	}
	cfg := secureConfig()
	cfg.ServerName = ep.ServerName
	cfg.RootCAs = ep.RootCAs
	cfg.VerifyPeerCertificate = func(_ [][]byte, verified [][]*x509.Certificate) error {
		if len(verified) == 0 {
			return errPeer
		}
		return nil
	}
	c, e := dtls.Client(pc, dst, cfg)
	if e != nil {
		_ = pc.Close()
		return nil, e
	}
	success := false
	defer func() {
		if !success {
			_ = c.Close()
		}
	}()
	if e = c.HandshakeContext(ctx); e != nil {
		return nil, e
	}
	if !negotiated(c) {
		return nil, errPeer
	}
	success = true
	return c, nil
}

func joinPath(ctx context.Context, c *dtls.Conn, ticket string, id [16]byte, index int, profile byte) (*dtls.Conn, error) {
	success := false
	defer func() {
		if !success {
			_ = c.Close()
		}
	}()
	var e error
	ready := make(chan struct{})
	wake := context.AfterFunc(ctx, func() { _ = c.SetDeadline(time.Now()); close(ready) })
	defer func() {
		if !wake() {
			<-ready
		}
	}()
	end, ok := ctx.Deadline()
	if !ok || c.SetDeadline(end) != nil {
		return nil, errPeer
	}
	var b [joinSize]byte
	b[0], b[1] = profile, byte(index)
	copy(b[2:], id[:])
	copy(b[18:], ticket)
	defer clear(b[:])
	var accepted [1500]byte
	var retry time.Time
	attempt := 0
	for {
		if !time.Now().Before(end) || ctx.Err() != nil {
			return nil, context.DeadlineExceeded
		}
		if !time.Now().Before(retry) {
			if e = writeFull(c, b[:]); e != nil {
				return nil, e
			}
			retry = time.Now().Add(time.Duration(min(900, 220+attempt*130)) * time.Millisecond)
			attempt++
			if retry.After(end) {
				retry = end
			}
			if e = c.SetReadDeadline(retry); e != nil {
				return nil, e
			}
		}
		n, e := c.Read(accepted[:])
		if e != nil {
			var ne net.Error
			if errors.As(e, &ne) && ne.Timeout() && ctx.Err() == nil {
				continue
			}
			return nil, e
		}
		// A reliable Settings record can arrive before the one-off acceptance.
		// Its own loss recovery will retransmit it after the link takes ownership.
		if n == 28 && accepted[0] == 2 && accepted[1] == 1 {
			continue
		}
		if n != 2 || accepted[0] != 0xac || int(accepted[1]) != index {
			return nil, errPolicy
		}
		break
	}
	if ctx.Err() != nil || c.SetDeadline(time.Time{}) != nil {
		return nil, errPeer
	}
	success = true
	return c, nil
}

type request struct {
	conn    net.Conn
	ticket  string
	id      [16]byte
	idx     int
	profile byte
}

func readRequest(c *dtls.Conn, idx int) (request, error) {
	if !negotiated(c) || idx < 0 || idx >= PathCount {
		return request{}, errPeer
	}
	if c.SetDeadline(time.Now().Add(setupTimeout)) != nil {
		return request{}, errPeer
	}
	var b [joinSize + 1]byte
	defer clear(b[:])
	n, e := readAdmission(c, b[:], false)
	if e != nil {
		return request{}, e
	}
	if n != joinSize || !acceptsJoin(b[0], idx) || int(b[1]) != idx || !ticketForm.Match(b[18:joinSize]) {
		return request{}, errPeer
	}
	return request{c, string(b[18:joinSize]), [16]byte(b[2:18]), idx, b[0]}, nil
}

// Authorize atomically claims exactly one short-lived ticket and returns
// per-device quota/ACL handlers and a context bound to its actual expiry.
// release is called once, including on partial activation and peer failure.
type Authorize func(ticket string) (lease context.Context, exit Exit, release func(), err error)

type pending struct {
	id      [16]byte
	profile byte
	ticket  string
	sockets [PathCount]net.Conn
	tcp     bool
	count   int
	timer   *time.Timer
}

func (p *pending) close() {
	for _, c := range p.sockets {
		if c != nil {
			_ = c.Close()
		}
	}
}

// Acceptor never listens by itself. Input is already authenticated by the
// DTLS server and only a complete group can claim a manager-issued ticket.
type Acceptor struct {
	endpoint  *EndpointConfig
	mu        sync.Mutex
	pending   map[[16]byte]*pending
	closed    bool
	authorize Authorize
	hooks     fusion.Hooks
	ctx       context.Context
	cancel    context.CancelFunc
	active    chan struct{}
}

func NewAcceptor(ctx context.Context, auth Authorize, h fusion.Hooks) *Acceptor {
	return newAcceptor(ctx, auth, h, nil)
}

func newAcceptor(ctx context.Context, auth Authorize, h fusion.Hooks, endpoint *EndpointConfig) *Acceptor {
	if ctx == nil || auth == nil {
		return nil
	}
	life, cancel := context.WithCancel(ctx)
	a := &Acceptor{endpoint: endpoint, pending: map[[16]byte]*pending{}, authorize: auth, hooks: h, ctx: life, cancel: cancel, active: make(chan struct{}, 4)}
	context.AfterFunc(life, a.Close)
	return a
}

func (a *Acceptor) Close() {
	a.cancel()
	a.mu.Lock()
	a.closed = true
	partial := a.pending
	a.pending = nil
	a.mu.Unlock()
	for _, p := range partial {
		p.timer.Stop()
		p.close()
	}
}

func (a *Acceptor) Accept(c *dtls.Conn, index int) error {
	if c == nil {
		return errPeer
	}
	r, e := readRequest(c, index)
	if e != nil {
		_ = c.Close()
		return e
	}
	if e = a.add(r); e != nil {
		_ = c.Close()
		return e
	}
	return nil
}
func (a *Acceptor) add(r request) error {
	a.mu.Lock()
	if a.closed || a.ctx.Err() != nil || r.conn == nil || !acceptsJoin(r.profile, r.idx) {
		a.mu.Unlock()
		return errPolicy
	}
	_, tcp := r.conn.(*tls.Conn)
	if _, datagram := r.conn.(*dtls.Conn); !tcp && !datagram || tcp && !adaptivePaths {
		a.mu.Unlock()
		return errPeer
	}
	p := a.pending[r.id]
	if p == nil {
		if len(a.pending) >= 8 {
			a.mu.Unlock()
			return errPolicy
		}
		p = &pending{ticket: r.ticket, id: r.id, profile: r.profile, tcp: tcp}
		a.pending[r.id] = p
		p.timer = time.AfterFunc(setupTimeout, func() {
			a.mu.Lock()
			expired := a.pending[r.id] == p
			if expired {
				delete(a.pending, r.id)
			}
			a.mu.Unlock()
			if expired {
				p.close()
			}
		})
	}
	if p.ticket != r.ticket || p.profile != r.profile || p.tcp != tcp || p.sockets[r.idx] != nil {
		a.mu.Unlock()
		return errPolicy
	}
	p.sockets[r.idx] = r.conn
	p.count++
	if p.count < widthOf(p.profile) {
		a.mu.Unlock()
		return nil
	}
	p.timer.Stop()
	delete(a.pending, r.id)
	a.mu.Unlock()
	select {
	case a.active <- struct{}{}:
		go func() { defer func() { <-a.active }(); a.serve(p) }()
	default:
		p.close()
		return errPolicy
	}
	return nil
}

func (a *Acceptor) serve(p *pending) {
	defer p.close()
	lease, exit, release, e := a.authorize(p.ticket)
	if release != nil {
		defer release()
	}
	if e != nil || lease == nil || release == nil || lease.Err() != nil || a.ctx.Err() != nil || exit.Pay == nil || exit.TCP == nil || exit.UDP == nil {
		return
	}
	ctx, stop := context.WithCancel(lease)
	defer stop()
	unregister := context.AfterFunc(a.ctx, stop)
	defer unregister()
	selected, indices := members(p.profile, p.sockets[:])
	for pos, c := range selected {
		i := indices[pos]
		if ctx.Err() != nil || writeFull(c, []byte{0xac, byte(i)}) != nil || c.SetDeadline(time.Time{}) != nil {
			return
		}
	}
	sem := make(chan struct{}, maxFlows)
	if p.tcp {
		// TLS/TCP already supplies ordered reliable bytes. Never nest the
		// datagram retransmitter, its queues or another cipher in this path.
		var serving sync.WaitGroup
		for _, c := range selected {
			serving.Add(1)
			go func() { defer serving.Done(); defer stop(); _ = servePart(ctx, c, exit, sem, len(selected)) }()
		}
		serving.Wait()
		return
	}
	hooks := linkPolicy(a.hooks, p.profile)
	allowedUntil := time.Now().Add(2 * setupTimeout)
	var replies [PathCount]uint8
	hooks.Startup = func(pos int, b []byte) (bool, error) {
		i := indices[pos]
		if len(b) != joinSize || b[0] != p.profile || int(b[1]) != i || [16]byte(b[2:18]) != p.id ||
			subtle.ConstantTimeCompare(b[18:], []byte(p.ticket)) != 1 || time.Now().After(allowedUntil) || replies[i] >= 18 {
			return false, errPeer
		}
		replies[i]++
		return true, writeFull(p.sockets[i], []byte{0xac, byte(i)})
	}
	dgrams := make([]*dtls.Conn, len(selected))
	for i, c := range selected {
		dgrams[i] = c.(*dtls.Conn)
	}
	streams, e := groupLinks(ctx, dgrams, hooks)
	if e != nil {
		return
	}
	var serving sync.WaitGroup
	for _, l := range streams {
		serving.Add(1)
		go func() { defer serving.Done(); defer stop(); _ = servePart(ctx, l, exit, sem, len(streams)) }()
	}
	serving.Wait()
}

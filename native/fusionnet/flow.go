// Package fusionnet provides ACE v96 client streams and an isolated peer.
// Each mux belongs to one authenticated, independently revocable session.
package fusionnet

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"time"

	"ace.local/loopback/fusion"
	"github.com/sagernet/smux"
)

const (
	maxDatagram      = 2048
	copyChunk        = 32768
	openTimeout      = 7 * time.Second
	codecTCP    byte = 1
	codecUDP    byte = 2
	maxFlows         = 160
)

var (
	errFlow   = errors.New("fusion flow refused")
	errPeer   = errors.New("invalid fusion peer")
	errPolicy = errors.New("fusion authorization unavailable")
	be        = binary.BigEndian
	forbidden = []netip.Prefix{
		netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
		netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
		netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
		netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	}
)

// Like the Singapore exit, never resolve an untrusted hostname, forward
// IPv6 unexpectedly, or allow access to metadata, private or local systems.
func allowed(a netip.AddrPort) bool {
	ip := a.Addr()
	if !ip.Is4() || a.Port() == 0 || !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return false
	}
	for _, prefix := range forbidden {
		if prefix.Contains(ip) {
			return false
		}
	}
	return true
}

// The address format of this protocol is always IPv4, independent of
// the family used to get to the node. Enforce it before accepting a TUN
// flow so a rejected datagram cannot close an unrelated association.
func CanRelayIP(ip netip.Addr) bool {
	return allowed(netip.AddrPortFrom(ip.Unmap(), 1))
}

func putAddr(b []byte, a netip.AddrPort) {
	ip := a.Addr().As4()
	copy(b, ip[:])
	be.PutUint16(b[4:], a.Port())
}
func getAddr(b []byte) netip.AddrPort {
	return netip.AddrPortFrom(netip.AddrFrom4([4]byte(b[:4])), be.Uint16(b[4:]))
}

func config() *smux.Config {
	cfg := smux.DefaultConfig()
	cfg.Version = 2
	cfg.MaxReceiveBuffer = 12 << 20
	cfg.MaxStreamBuffer = 6 << 20
	cfg.MaxFrameSize = copyChunk
	cfg.KeepAliveInterval = 12 * time.Second
	cfg.KeepAliveTimeout = 42 * time.Second
	return cfg
}

type managedLink interface {
	net.Conn
	Done() <-chan struct{}
	Err() error
}

type Client struct {
	selection byte
	link      managedLink
	links     []managedLink
	mux       []*smux.Session
	load      laneLoad
	closeOnce sync.Once
}

func NewClient(l *fusion.Link) (*Client, error) {
	if l == nil {
		return nil, errPeer
	}
	return newGroupClient([]*fusion.Link{l})
}
func newGroupClient[T managedLink](links []T) (*Client, error) {
	if len(links) == 0 || len(links) > PathCount {
		return nil, errPeer
	}
	c := &Client{link: links[0], links: make([]managedLink, 0, len(links))}
	for _, l := range links {
		c.links = append(c.links, l)
		if q, ok := any(l).(receiveQuality); ok && len(links) > 1 {
			c.load.quality = append(c.load.quality, q)
		}
	}
	for _, l := range links {
		m, err := smux.Client(l, groupConfig(len(links)))
		if err != nil {
			c.Close()
			return nil, err
		}
		c.mux = append(c.mux, m)
	}
	for i, l := range c.links {
		go func() {
			select {
			case <-l.Done():
			case <-c.mux[i].CloseChan():
			}
			_ = c.Close()
		}()
	}
	return c, nil
}

func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		for _, m := range c.mux {
			_ = m.Close()
		}
		for _, l := range c.links {
			_ = l.Close()
		}
	})
	return nil
}

func (c *Client) Done() <-chan struct{} { return c.link.Done() }

func (c *Client) open(init []byte) (net.Conn, error) {
	index, free := c.load.acquire(len(c.mux), init[0] == codecUDP)
	opened := false
	if len(c.mux) > 1 {
		start := time.Now()
		c.load.opening(index, start)
		defer func() { c.load.opened(index, start, opened) }()
	}
	defer func() {
		if !opened {
			free()
		}
	}()
	s, e := c.mux[index].OpenStream()
	if e != nil {
		return nil, e
	}
	_ = s.SetDeadline(time.Now().Add(openTimeout))
	var reply [1]byte
	if e = writeFull(s, init); e == nil {
		_, e = io.ReadFull(s, reply[:])
	}
	if e != nil || reply[0] != 1 {
		_ = s.Close()
		return nil, errFlow
	}
	if e = s.SetDeadline(time.Time{}); e != nil {
		_ = s.Close()
		return nil, e
	}
	opened = true
	return &streamLease{Conn: s, free: free}, nil
}
func (c *Client) TCP(addr string) (net.Conn, error) {
	a, e := netip.ParseAddrPort(addr)
	if e != nil || !allowed(a) {
		return nil, errFlow
	}
	var head [7]byte
	head[0] = codecTCP
	putAddr(head[1:], a)
	return c.open(head[:])
}
func (c *Client) Packets() (*Packets, error) {
	s, e := c.open([]byte{codecUDP, 0, 0, 0, 0, 0, 0})
	if e != nil {
		return nil, e
	}
	return &Packets{c: s}, nil
}

// DNS can use the existing session and send its first question in the
// same ordered stream write as the seven-byte datagram opener. The node
// still verifies the opener, source and quota before forwarding. Never
// retry a question after any part has been put on the wire.
func (c *Client) OpenDNS(data []byte, target netip.AddrPort) (*Packets, error) {
	if !allowed(target) || target.Port() != 53 || len(data) == 0 || len(data) > maxDatagram {
		return nil, errFlow
	}
	buf := make([]byte, 7+8+len(data))
	buf[0] = codecUDP
	putAddr(buf[7:], target)
	be.PutUint16(buf[13:], uint16(len(data)))
	copy(buf[15:], data)
	s, err := c.open(buf)
	if err != nil {
		return nil, err
	}
	return &Packets{c: s}, nil
}

func writeFull(w io.Writer, b []byte) error {
	n, e := w.Write(b)
	if e == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return e
}

// Datagram boundaries and the source IP survive stream segmentation.
// One blocked UDP association cannot consume unbounded stream buffers.
type Packets struct {
	c      net.Conn
	send   sync.Mutex
	recv   sync.Mutex
	frame  [8 + maxDatagram]byte // protected by send, never handed to DatagramExit
	header [8]byte               // protected by recv
}

func (u *Packets) Close() error { return u.c.Close() }
func (u *Packets) Send(data []byte, addr string) error {
	a, e := netip.ParseAddrPort(addr)
	if e != nil || !allowed(a) || len(data) == 0 || len(data) > maxDatagram {
		return errFlow
	}
	return u.sendChecked(data, a)
}

// Both callers have checked the address and payload size. A synchronous
// net.Conn.Write cannot retain frame, so later sends can reuse its storage.
func (u *Packets) sendChecked(data []byte, a netip.AddrPort) error {
	u.send.Lock()
	defer u.send.Unlock()
	frame := u.frame[:8+len(data)]
	putAddr(frame, a)
	be.PutUint16(frame[6:], uint16(len(data)))
	copy(frame[8:], data)
	e := writeFull(u.c, frame)
	if e != nil {
		_ = u.c.Close()
	}
	return e
}
func (u *Packets) Receive() ([]byte, string, error) {
	u.recv.Lock()
	defer u.recv.Unlock()
	hdr := u.header[:]
	if _, err := io.ReadFull(u.c, hdr); err != nil {
		return nil, "", err
	}
	addr := getAddr(hdr)
	n := int(be.Uint16(hdr[6:]))
	if !allowed(addr) || n < 1 || n > maxDatagram {
		_ = u.Close()
		return nil, "", errFlow
	}
	// Callers and third-party exits can retain this slice after the next read.
	b := make([]byte, n)
	_, err := io.ReadFull(u.c, b)
	if err != nil {
		return nil, "", err
	}
	return b, addr.String(), nil
}

// Exit must be supplied by the service, never by a client. There is no
// implicit dialer or unmetered fallback. ctx and Pay are session-specific.
type Exit struct {
	TCP func(context.Context, netip.AddrPort) (net.Conn, error)
	UDP func(context.Context) (DatagramExit, error)
	Pay func(upload bool, n int) bool
}
type DatagramExit interface {
	Send([]byte, string) error
	Receive() ([]byte, string, error)
	Close() error
}

func Serve(ctx context.Context, l *fusion.Link, exit Exit) error {
	if l == nil {
		return errPeer
	}
	return servePart(ctx, l, exit, make(chan struct{}, maxFlows), 1)
}
func servePart(ctx context.Context, l net.Conn, exit Exit, sem chan struct{}, parts int) error {
	if l == nil {
		return errPeer
	}
	defer l.Close()
	if ctx == nil || ctx.Err() != nil || exit.TCP == nil || exit.UDP == nil || exit.Pay == nil {
		return errPolicy
	}
	m, e := smux.Server(l, groupConfig(parts))
	if e != nil {
		return e
	}
	ctx, cancel := context.WithCancel(ctx)
	var active sync.WaitGroup
	defer active.Wait()
	defer cancel()
	defer m.Close()
	stop := context.AfterFunc(ctx, func() { _ = m.Close() })
	defer stop()
	for {
		conn, e := m.AcceptStream()
		if e != nil {
			return e
		}
		select {
		case sem <- struct{}{}:
			active.Add(1)
			go func() {
				defer active.Done()
				defer func() { <-sem }()
				defer conn.Close()
				serveFlow(ctx, conn, exit)
			}()
		default:
			_ = conn.Close()
		}
	}
}

func serveFlow(ctx context.Context, s net.Conn, exit Exit) {
	var h [7]byte
	_ = s.SetDeadline(time.Now().Add(openTimeout))
	if _, e := io.ReadFull(s, h[:]); e != nil || ctx.Err() != nil {
		return
	}
	attempt, stop := context.WithTimeout(ctx, openTimeout)
	defer stop()
	if h[0] == codecTCP {
		addr := getAddr(h[1:])
		if !allowed(addr) {
			return
		}
		peer, e := exit.TCP(attempt, addr)
		if e != nil || peer == nil {
			return
		}
		defer peer.Close()
		if writeFull(s, []byte{1}) != nil || s.SetDeadline(time.Time{}) != nil {
			return
		}
		pump(ctx, func() { _ = peer.Close(); _ = s.Close() },
			func() { copyPaid(ctx, peer, s, true, exit.Pay) },
			func() { copyPaid(ctx, s, peer, false, exit.Pay) })
	} else if h[0] == codecUDP && bytes.Equal(h[1:], []byte{0, 0, 0, 0, 0, 0}) {
		peer, e := exit.UDP(attempt)
		if e != nil || peer == nil {
			return
		}
		defer peer.Close()
		if writeFull(s, []byte{1}) != nil || s.SetDeadline(time.Time{}) != nil {
			return
		}
		packet := &Packets{c: s}
		if socket, ok := peer.(AddrPortExit); ok {
			pump(ctx, func() { _ = peer.Close(); _ = s.Close() },
				func() { copyNodePackets(ctx, packet, socket, true, exit.Pay) },
				func() { copyNodePackets(ctx, packet, socket, false, exit.Pay) })
			return
		}
		pump(ctx, func() { _ = peer.Close(); _ = s.Close() },
			func() { copyDatagrams(ctx, peer, packet, true, exit.Pay) },
			func() { copyDatagrams(ctx, packet, peer, false, exit.Pay) })
	}
}

func pump(ctx context.Context, stop, send, receive func()) {
	done := make(chan struct{}, 2)
	go func() { send(); done <- struct{}{} }()
	go func() { receive(); done <- struct{}{} }()
	remaining := 2
	select {
	case <-ctx.Done():
	case <-done:
		remaining--
	}
	stop()
	for range remaining {
		<-done
	}
}

var copyBuffers = sync.Pool{New: func() any { return new([copyChunk]byte) }}

// Only smux supplies borrowed receive frames. The writer consumes each one
// synchronously, before smux recycles it. Even an oversized peer frame must
// cross the same cancellation and per-chunk payment gates as a normal Read.
type paidUpload struct {
	ctx context.Context
	to  io.Writer
	pay func(bool, int) bool
}

func (w paidUpload) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		size := min(len(p), copyChunk)
		if e := w.ctx.Err(); e != nil {
			return written, e
		}
		if !w.pay(true, size) {
			return written, errPolicy
		}
		n, e := w.to.Write(p[:size:size])
		written += n
		if e != nil {
			return written, e
		}
		if n != size {
			return written, io.ErrShortWrite
		}
		p = p[size:]
	}
	return written, nil
}

func copyPaid(ctx context.Context, to io.Writer, from io.Reader, up bool, pay func(bool, int) bool) {
	if s, ok := from.(*smux.Stream); ok && up {
		if ctx.Err() == nil {
			_, _ = s.WriteTo(paidUpload{ctx, to, pay})
			// AcceptStream puts a finalizer on the wrapper; WriteTo runs
			// on the embedded stream and does not itself retain the wrapper.
			runtime.KeepAlive(s)
		}
		return
	}
	buf := copyBuffers.Get().(*[copyChunk]byte)
	defer copyBuffers.Put(buf)
	for ctx.Err() == nil {
		n, e := from.Read(buf[:])
		if n > 0 && (ctx.Err() != nil || !pay(up, n) || writeFull(to, buf[:n]) != nil) {
			return
		}
		if e != nil || n == 0 {
			return
		}
	}
}
func copyDatagrams(ctx context.Context, to, from DatagramExit, up bool, pay func(bool, int) bool) {
	_, checkedSource := from.(*Packets)
	dst, localDestination := to.(*Packets)
	for ctx.Err() == nil {
		b, addr, e := from.Receive()
		if e != nil || ctx.Err() != nil || len(b) == 0 || len(b) > maxDatagram {
			return
		}
		// Only our concrete decoder has already checked the wire address.
		// An arbitrary exit always goes through parsing and policy before Pay.
		var a netip.AddrPort
		if !checkedSource || localDestination {
			a, e = netip.ParseAddrPort(addr)
			if e != nil || !allowed(a) {
				return
			}
		}
		if !pay(up, len(b)) {
			return
		}
		if localDestination {
			e = dst.sendChecked(b, a)
		} else {
			e = to.Send(b, addr)
		}
		if e != nil {
			return
		}
	}
}

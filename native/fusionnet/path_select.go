package fusionnet

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/bits"
	"net/netip"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	"github.com/ace3559798514-stack/ace-tunnel/loopback/fusion"
)

// Selection uses authenticated handshakes from this connection only. It
// never changes the endpoint, CA, ticket, IP family or encryption profile.
const (
	profileTag = 0xa0
	gatherFor  = 120 * time.Millisecond
	fastStart  = 640 * time.Millisecond
)

func acceptsJoin(code byte, i int) bool {
	if i < 0 || i >= PathCount {
		return false
	}
	if !adaptivePaths {
		return code == PathCount
	}
	return code&0xf8 == profileTag && code&(1<<i) != 0
}
func widthOf(code byte) int {
	if !adaptivePaths {
		return PathCount
	}
	return bits.OnesCount8(code & 7)
}

func members[T any](code byte, sockets []T) ([]T, []int) {
	subset := make([]T, 0, len(sockets))
	ids := make([]int, 0, len(sockets))
	for i, p := range sockets {
		if acceptsJoin(code, i) {
			subset = append(subset, p)
			ids = append(ids, i)
		}
	}
	return subset, ids
}

func linkPolicy(h fusion.Hooks, code byte) fusion.Hooks {
	// Only authenticated datagram groups take this path. The fixed profile
	// and every negotiated width share the same bounded recovery policy.
	h.Recovering = true
	if adaptivePaths {
		h.JoinCode = code
		if widthOf(code) == 1 {
			h.StreamLimit = 1
			h.SlotBlocks = 12
		}
	}
	return h
}

// Nothing is sent to the ticket gate until the chosen set is final. All
// members must present the identical subset and the original physical ID.
type handshake struct {
	i       int
	c       *dtls.Conn
	elapsed time.Duration
	err     error
}

func pickGroup(samples []time.Duration) byte {
	first := time.Duration(1<<63 - 1)
	for _, d := range samples {
		if d > 0 && d < first {
			first = d
		}
	}
	var mask byte
	for i, d := range samples {
		if d <= 0 || d > first+gatherFor {
			continue
		}
		if first > fastStart {
			if d == first {
				return profileTag | (1 << i)
			}
			continue
		}
		if d <= fastStart {
			mask |= 1 << i
		}
	}
	if mask == 0 {
		return 0
	}
	return profileTag | mask
}

func trustFailure(err error) bool {
	var bad *tls.CertificateVerificationError
	var signer x509.UnknownAuthorityError
	var host x509.HostnameError
	var cert x509.CertificateInvalidError
	return errors.Is(err, errPeer) || errors.Is(err, errPolicy) || errors.As(err, &bad) || errors.As(err, &signer) || errors.As(err, &host) || errors.As(err, &cert)
}

func dialSelected(ctx, setup context.Context, open OpenSocket, ip netip.Addr, ep EndpointConfig, ticket string, id [16]byte) (*Client, error) {
	run, stop := context.WithCancel(setup)
	defer stop()
	start := time.Now()
	ready := make(chan handshake, PathCount)
	for i := range PathCount {
		go func() {
			c, e := handshakePath(run, open, ip, ep, i)
			ready <- handshake{i, c, max(1, time.Since(start)), e}
		}()
	}
	all := make([]*dtls.Conn, PathCount)
	elapsed := make([]time.Duration, PathCount)
	defer func() {
		for _, c := range all {
			if c != nil {
				_ = c.Close()
			}
		}
	}()
	var fatal, last error
	var gather *time.Timer
	for range PathCount {
		r := <-ready
		if r.err != nil {
			if trustFailure(r.err) {
				fatal = r.err
				stop()
			}
			if last == nil || errors.Is(last, context.Canceled) {
				last = r.err
			}
			continue
		}
		all[r.i], elapsed[r.i] = r.c, r.elapsed
		if gather == nil {
			if r.elapsed > fastStart {
				stop()
			} else {
				gather = time.AfterFunc(gatherFor, stop)
			}
		}
	}
	if gather != nil {
		gather.Stop()
	}
	stop()
	if fatal != nil {
		return nil, fmt.Errorf("verify peer: %w", fatal)
	}
	code := pickGroup(elapsed)
	if code == 0 {
		return nil, fmt.Errorf("secure handshake: %w", last)
	}
	if setup.Err() != nil {
		return nil, setup.Err()
	}
	selected, ids := members(code, all)
	for i, c := range all {
		if c != nil && !acceptsJoin(code, i) {
			_ = c.Close()
			all[i] = nil
		}
	}
	join, finish := context.WithCancel(setup)
	defer finish()
	joined := make(chan error, len(ids))
	for pos, i := range ids {
		go func() {
			_, e := joinPath(join, selected[pos], ticket, id, i, code)
			joined <- e
		}()
	}
	var failed error
	for range ids {
		if e := <-joined; e != nil && failed == nil {
			failed = e
			finish()
		}
	}
	if failed != nil {
		return nil, fmt.Errorf("join selected paths: %w", failed)
	}
	if setup.Err() != nil {
		return nil, setup.Err()
	}
	h := linkPolicy(fusion.Hooks{ClientUpload: true}, code)
	h.Startup = func(pos int, msg []byte) (bool, error) {
		return len(msg) == 2 && msg[0] == 0xac && int(msg[1]) == ids[pos], nil
	}
	links, e := groupLinks(ctx, selected, h)
	if e != nil {
		return nil, e
	}
	for _, i := range ids {
		all[i] = nil
	}
	c, e := newGroupClient(links)
	if e == nil {
		c.selection = code
	}
	return c, e
}

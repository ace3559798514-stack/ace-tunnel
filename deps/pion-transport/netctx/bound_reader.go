// SPDX-License-Identifier: MIT

package netctx

import (
	"context"
	"net"
	"sync"
	"time"
)

// BindReader amortizes cancellation registration for a loop which uses one
// context for its entire lifetime. The owner must release the binding after
// its last read. Reads still take the packet connection's normal direction
// lock. A different reader is never interrupted by this context.
func BindReader(ctx context.Context, conn PacketConn) (read func([]byte) (int, net.Addr, error), release func()) {
	p, ok := conn.(*packetConn)
	if !ok {
		return func(b []byte) (int, net.Addr, error) { return conn.ReadFromContext(ctx, b) }, func() {}
	}
	r := &boundReader{p: p, ctx: ctx}
	stop := context.AfterFunc(ctx, r.interrupt)
	return r.read, func() {
		stop()
		r.mu.Lock()
		r.finished = true
		r.mu.Unlock()
	}
}

type boundReader struct {
	p                             *packetConn
	ctx                           context.Context
	mu                            sync.Mutex
	active, interrupted, finished bool
	interruptErr                  error
}

func (r *boundReader) interrupt() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active {
		// The read owns p.readMu until this deadline is reset.
		r.interrupted = true
		r.interruptErr = r.p.nextConn.SetReadDeadline(veryOld)
	}
}

func (r *boundReader) read(b []byte) (int, net.Addr, error) {
	p := r.p
	p.readMu.Lock()
	defer p.readMu.Unlock()
	select {
	case <-p.closed:
		return 0, nil, net.ErrClosed
	default:
	}
	r.mu.Lock()
	if r.finished {
		r.mu.Unlock()
		return 0, nil, net.ErrClosed
	}
	if e := r.ctx.Err(); e != nil {
		r.mu.Unlock()
		return 0, nil, e
	}
	r.active = true
	r.mu.Unlock()
	n, addr, err := p.nextConn.ReadFrom(b)
	r.mu.Lock()
	r.active = false
	if r.interrupted {
		de := r.interruptErr
		if de == nil {
			de = p.nextConn.SetReadDeadline(time.Time{})
		}
		if err == nil {
			err = de
		}
		r.interrupted = false
	}
	r.mu.Unlock()
	if e := r.ctx.Err(); e != nil && n == 0 {
		err = e
	}
	return n, addr, err
}

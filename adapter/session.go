package aceoutbound

import (
	"context"
	"io"
	"net"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
)

// One acquisition per generation. The outbound mutex protects all fields
// until ready closes. After publication the client pointer never changes.
type generation struct {
	ctx     context.Context
	cancel  context.CancelFunc
	ready   chan struct{}
	waiters int
	used    bool
	failed  bool
	client  *fusionnet.Client
}

func (o *Outbound) retire(permanent bool) error {
	o.mu.Lock()
	o.closed = o.closed || permanent
	g := o.current
	o.current = nil
	if g != nil {
		g.cancel()
	}
	o.mu.Unlock()
	if g != nil && g.client != nil {
		return g.client.Close()
	}
	return nil
}

func (o *Outbound) supply(g *generation) {
	if g.ctx.Err() != nil {
		close(g.ready)
		return
	}
	client, err := o.provider(g.ctx, o.Tag())
	o.mu.Lock()
	g.failed = err != nil || client == nil
	if !g.failed && o.current == g && g.ctx.Err() == nil {
		g.client = client
		client = nil
	}
	close(g.ready)
	o.mu.Unlock()
	// A provider that finished after reset, cancellation or rejection
	// cannot republish its stale client into a new generation.
	if client != nil {
		_ = client.Close()
	}
}

func (o *Outbound) acquire(ctx context.Context) (*generation, error) {
	if ctx == nil {
		return nil, ErrBinding
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	o.mu.Lock()
	if o.closed || o.ctx.Err() != nil {
		o.mu.Unlock()
		return nil, net.ErrClosed
	}
	g := o.current
	if g == nil {
		lifetime, cancel := context.WithCancel(o.ctx)
		g = &generation{ctx: lifetime, cancel: cancel, ready: make(chan struct{})}
		o.current = g
		go o.supply(g)
	}
	g.waiters++
	o.mu.Unlock()

	select {
	case <-ctx.Done():
	case <-g.ctx.Done():
	case <-g.ready:
	}
	o.mu.Lock()
	g.waiters--
	if err := ctx.Err(); err != nil {
		abandon := o.current == g && g.waiters == 0 && !g.used && !g.failed
		if abandon {
			o.current = nil
			g.cancel()
		}
		o.mu.Unlock()
		if abandon && g.client != nil {
			_ = g.client.Close()
		}
		return nil, err
	}
	defer o.mu.Unlock()
	if o.current != g || g.ctx.Err() != nil {
		return nil, net.ErrClosed
	}
	// Do not retry a rejection for each arriving flow or expose raw
	// provider errors, which may contain credentials or service URLs.
	if g.client == nil {
		return nil, ErrUnavailable
	}
	select {
	case <-g.client.Done():
		return nil, ErrUnavailable
	default:
	}
	g.used = true
	return g, nil
}

// Client stream opens have their own transport timeout. An unbuffered
// handoff gives exactly one side ownership even if cancellation races a
// successful open. The dial context does not govern an established flow.
func open[T io.Closer](ctx context.Context, o *Outbound, start func(*fusionnet.Client) (T, error)) (T, error) {
	var zero T
	g, err := o.acquire(ctx)
	if err != nil {
		return zero, err
	}
	select {
	case o.pending <- struct{}{}:
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-g.ctx.Done():
		return zero, net.ErrClosed
	case <-g.client.Done():
		return zero, net.ErrClosed
	}
	type result struct {
		value T
		err   error
	}
	ready := make(chan result)
	abandoned := make(chan struct{})
	defer close(abandoned)
	go func() {
		defer func() { <-o.pending }()
		if ctx.Err() != nil || g.ctx.Err() != nil {
			return
		}
		v, err := start(g.client)
		select {
		case ready <- result{v, err}:
		case <-abandoned:
			if err == nil {
				_ = v.Close()
			}
		}
	}()
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-g.ctx.Done():
		return zero, net.ErrClosed
	case <-g.client.Done():
		return zero, net.ErrClosed
	case r := <-ready:
		select {
		case <-g.client.Done():
		default:
			if ctx.Err() == nil && g.ctx.Err() == nil {
				return r.value, r.err
			}
		}
		if r.err == nil {
			_ = r.value.Close()
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		return zero, net.ErrClosed
	}
}

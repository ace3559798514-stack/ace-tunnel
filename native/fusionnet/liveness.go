package fusionnet

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Observe bytes handed to the mux (including its own control frames).
// Interface byte counters and successful lease renewals do not measure this.
// A connection without application demand never fails just for being quiet.
type observedLink struct {
	managedLink
	reads        atomic.Uint64
	writes       atomic.Uint64 // the mux has a single writer, odd while blocked
	mu           sync.Mutex
	seen         uint64
	lastRead     time.Time
	pending      int
	firstPending time.Time
	misses       int
	lastMiss     time.Time
	writeEpoch   uint64
	writeSince   time.Time
	writeOrigin  time.Time
	writeStart   atomic.Int64
}

func (l *observedLink) Read(p []byte) (int, error) {
	n, err := l.managedLink.Read(p)
	if n > 0 {
		l.reads.Add(1)
	}
	return n, err
}

func (l *observedLink) Write(p []byte) (int, error) {
	if !l.writeOrigin.IsZero() {
		l.writeStart.Store(time.Since(l.writeOrigin).Nanoseconds() + 1)
	}
	l.writes.Add(1)
	n, err := l.managedLink.Write(p)
	l.writes.Add(1)
	if !l.writeOrigin.IsZero() {
		l.writeStart.Store(0)
	}
	return n, err
}

// smux serializes writes. A SYN issued behind an already blocked write
// must wait for it too. Reuse the outstanding-open threshold only for
// picking a new lane, never as a health failure or a data timeout.
func (l *observedLink) writeBacklogged(now time.Time) bool {
	if l == nil {
		return false
	}
	start := l.writeStart.Load()
	return start > 0 && now.Sub(l.writeOrigin)-time.Duration(start-1) >= 480*time.Millisecond &&
		l.writeStart.Load() == start
}

func (l *observedLink) observe(now time.Time) {
	if seq := l.reads.Load(); seq != l.seen || l.lastRead.IsZero() {
		l.seen, l.lastRead, l.misses = seq, now, 0
	}
}

func (l *observedLink) begin(now time.Time) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.observe(now)
	if l.pending == 0 {
		l.firstPending = now
	}
	l.pending++
	return l.seen
}

func (l *observedLink) finish(now time.Time, before uint64, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pending--
	l.observe(now)
	var timeout net.Error
	if err == nil {
		l.misses = 0
	} else if before == l.seen && errors.As(err, &timeout) && timeout.Timeout() {
		if now.Sub(l.lastMiss) > 3*openTimeout {
			l.misses = 0
		}
		l.lastMiss = now
		l.misses++
	}
}

// No external probes. A timed-out destination alone never demotes a lane.
// Two requests with no reply *or even mux control traffic* over two full
// timeouts, or a write that cannot complete, are evidence of a stuck lane.
func (l *observedLink) stalled(now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.observe(now)
	w := l.writes.Load()
	if w != l.writeEpoch {
		l.writeEpoch, l.writeSince = w, now
	}
	if w&1 != 0 && now.Sub(l.writeSince) >= 3*openTimeout {
		return true
	}
	if now.Sub(l.lastRead) < 2*openTimeout {
		return false
	}
	if l.misses >= 2 && now.Sub(l.lastMiss) <= 3*openTimeout {
		return true
	}
	return l.pending > 0 && now.Sub(l.firstPending) >= 3*openTimeout
}

// Healthy is checked by the owner of the tunnel. Explicit link or mux errors
// are terminal for a group; merely stalled lanes are avoided for new opens
// while at least one other authenticated lane is making progress.
func (c *Client) Healthy() bool { return c.healthyAt(time.Now()) }
func (c *Client) healthyAt(now time.Time) bool {
	if c == nil || len(c.links) == 0 || len(c.links) != len(c.mux) || len(c.watch) != len(c.links) {
		return false
	}
	healthy := false
	for i, link := range c.links {
		if link.Err() != nil || c.mux[i].IsClosed() {
			return false
		}
		select {
		case <-link.Done():
			return false
		default:
		}
		if c.watch[i].stalled(now) {
			c.load.mu.Lock()
			c.load.until[i] = now.Add(2 * time.Second)
			c.load.mu.Unlock()
		} else {
			healthy = true
		}
	}
	return healthy
}

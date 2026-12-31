// Package fusion adapts the ACE transport to a bounded full-duplex stream.
// Callers supply authenticated DTLS associations belonging to ONE lease.
// No listener, system route, secret, or origin address is configured here.
package fusion

import (
	"context"
	"encoding/binary"
	"errors"
	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-transport/deadline"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-dtls"
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
)

const (
	header          = t.OrderedHeader // absolute record number + bytes used, followed by zero padding
	useful          = t.OrderedData
	window          = 8192
	quantum         = 25
	creditTag  byte = 0xd3
	requestTag byte = 0xd4
)

var be = binary.BigEndian

// Hooks must be nonblocking. CPUTime is valid only for a dedicated worker.
// Never attribute whole-machine or other sessions' CPU to this connection.
type Hooks struct {
	Busy    func() bool
	CPUTime func() time.Duration
	Plan    func(t.DownloadPlan)
	Ended   func(error)
	// Startup handles retransmitted authenticated join messages only.
	Startup func(int, []byte) (bool, error)
	// Optional exact join discriminator for negotiated subsets.
	JoinCode    byte
	Recovering  bool
	StreamLimit int
	// Bound retransmission storage on a high-count independent link.
	SlotBlocks int
	// ClientUpload bounds the queue before record numbering on a client
	// sending interactive and bulk application streams together.
	ClientUpload bool
}

type Link struct {
	rmu, wmu   sync.Mutex
	rd, wd     *deadline.Deadline
	reported   uint64
	paths      []*dtls.Conn
	hooks      Hooks
	start      time.Time
	ctx        context.Context
	cancel     context.CancelCauseFunc
	closed     chan struct{}
	workers    sync.WaitGroup
	ready      chan struct{}
	delivered  atomic.Uint64
	gapSince   atomic.Int64
	consume    chan struct{}
	notices    chan notice
	upload     chan *chunk
	unassigned atomic.Int64
	queue      reorder
}

type chunk struct {
	n    int
	data [quantum * useful]byte
}

var chunks = sync.Pool{New: func() any { return new(chunk) }}

func uploadQueue(h Hooks) chan *chunk {
	// Keep room for another complete smux frame while the sender works.
	// Twelve 32 KiB frames alone take 12.8 s to drain at 30 KiB/s.
	if h.ClientUpload {
		return make(chan *chunk, 2)
	}
	return make(chan *chunk, 12)
}

// UploadBacklogged is a passive hint for new streams only. Count bytes
// waiting for sender credit, including the blocked writer and partial head,
// not acknowledged traffic or a mere burst of small control frames.
func (l *Link) UploadBacklogged() bool { return l.unassigned.Load() >= 24*useful }

// New takes ownership of all paths on success. The session's supervising
// lease MUST cancel ctx on expiry, revocation, loss of clock or logout.
func New(ctx context.Context, paths []*dtls.Conn, hooks Hooks) (*Link, error) {
	if ctx == nil || ctx.Err() != nil || len(paths) < 1 || len(paths) > 3 || (t.Payload != 1366 && t.Payload != 1334) {
		return nil, t.ErrState
	}
	for i, c := range paths {
		if c == nil {
			return nil, t.ErrState
		}
		for _, v := range paths[:i] {
			if v == c {
				return nil, t.ErrState
			}
		}
		if cs, ok := c.ConnectionState(); !ok || cs.CipherSuiteID == 0 {
			return nil, t.ErrState
		}
	}

	life, cancel := context.WithCancelCause(ctx)
	l := &Link{rd: deadline.New(), wd: deadline.New(), paths: append([]*dtls.Conn(nil), paths...), hooks: hooks, start: time.Now(),
		ctx: life, cancel: cancel, closed: make(chan struct{}), ready: make(chan struct{}, 1),
		consume: make(chan struct{}, 1), notices: make(chan notice, 256), upload: uploadQueue(hooks)}
	l.workers.Add(1 + len(paths))
	go l.run(l.send)
	for i := range l.paths {
		go l.run(func() error { return l.receive(i) })
	}
	go func() {
		<-life.Done()
		if hooks.Ended != nil {
			hooks.Ended(context.Cause(life))
		}
		l.rd.Set(time.Time{})
		l.wd.Set(time.Time{})
		// Wake reads and blocked writes before waiting on a DTLS close alert.
		for _, c := range l.paths {
			_ = c.SetDeadline(time.Now())
		}
		for _, c := range l.paths {
			_ = c.Close()
		}
		l.workers.Wait()
		close(l.closed)
	}()
	return l, nil
}

func (l *Link) run(f func() error)    { defer l.workers.Done(); l.cancel(f()) }
func (l *Link) Close() error          { l.cancel(net.ErrClosed); <-l.closed; return nil }
func (l *Link) Done() <-chan struct{} { return l.closed }
func (l *Link) Err() error            { return context.Cause(l.ctx) }

type record struct {
	size int
	b    [useful]byte
}

var records = sync.Pool{New: func() any { return new(record) }}

type reorder struct {
	mu      sync.Mutex
	next    uint64
	high    uint64
	blocked time.Time
	partial int
	slots   [window]*record
}

func (q *reorder) put(frame []byte) (bool, error) {
	if len(frame) != t.Payload {
		return false, t.ErrFrame
	}
	seq, n := be.Uint64(frame), int(be.Uint16(frame[8:]))
	if n < 1 || n > useful {
		return false, t.ErrFrame
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	idx := seq % window
	if seq < q.next || seq-q.next >= window || q.slots[idx] != nil {
		return false, t.ErrFrame
	}
	r := records.Get().(*record)
	r.size = n
	copy(r.b[:], frame[header:header+n])
	q.slots[idx] = r
	q.high = max(q.high, seq+1)
	q.checkGap()
	return seq == q.next, nil
}

func (q *reorder) checkGap() {
	if q.next < q.high && q.slots[q.next%window] == nil {
		if q.blocked.IsZero() {
			q.blocked = time.Now()
		}
	} else if !q.blocked.IsZero() {
		q.blocked = time.Time{}
	}
}

// Detect an ordered receive gap, not a slow reader. high includes all
// component streams. The receiver can also have an earlier gap inside
// one component, before any fragments have reached this queue.
func (l *Link) ReceiveBlocked(now time.Time) bool {
	const threshold = 260 * time.Millisecond
	q := &l.queue
	q.mu.Lock()
	defer q.mu.Unlock()
	at := l.gapSince.Load()
	return q.slots[q.next%window] == nil && ((!q.blocked.IsZero() && now.Sub(q.blocked) >= threshold) ||
		at != 0 && now.Sub(l.start)-time.Duration(at) >= threshold)
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// The aggregate receive window is independent of the per-path transport ACK.
// A stalled consumer stops new input without stalling the return ACK path.
type notice struct {
	i, n int
	data [t.Header + 8 + 16*t.MaxRanges]byte
}

const lifetime = 24 * time.Hour // upper bound, supervisory lease is much shorter

func (l *Link) receive(i int) error {
	o := t.Sustained()
	o.ProbeSparse = true
	o.RelaxACK = true
	r := t.NewReceiver(o, lifetime)
	c := l.paths[i]
	var buf [t.MaxWire + t.PackedHeadroom + 1]byte
	input := buf[t.PackedHeadroom:]
	deliver := func(id uint32, b []byte, last, datagram bool) error {
		if id == 0 || id > 7 || last || datagram {
			return t.ErrFrame
		}
		wake, e := l.queue.put(b)
		if wake {
			signal(l.ready)
		}
		return e
	}
	var deadline, since time.Duration
	var delivered uint64
	for {
		wake := min(lifetime, r.NextWake())
		if wake != deadline {
			deadline = wake
			if err := c.SetReadDeadline(l.start.Add(wake)); err != nil {
				return err
			}
		}
		n, err := c.Read(input)
		now := time.Since(l.start)
		if l.ctx.Err() != nil {
			return l.ctx.Err()
		}
		if now >= lifetime {
			return t.ErrExpired
		}
		if err != nil {
			var ne net.Error
			if !errors.As(err, &ne) || !ne.Timeout() {
				return err
			}
		} else if l.hooks.Startup != nil && (n == 2 && input[0] == 0xac || n == 61 && l.joinCode(input[0])) {
			consumed, e := l.hooks.Startup(i, input[:n])
			if e != nil {
				return e
			}
			if !consumed {
				return t.ErrFrame
			}
			continue
		} else if n == 1 && input[0] == requestTag && i == 0 {
			signal(l.consume)
		} else if n == 9 && input[0] == creditTag && i == 0 || n >= t.Header && input[0] == t.Version && (input[1] == t.Ack || input[1] == t.AckMask) {
			msg := notice{i: i, n: n}
			if n > len(msg.data) {
				return t.ErrFrame
			}
			copy(msg.data[:], input[:n])
			select {
			case l.notices <- msg:
			case <-l.ctx.Done():
				return l.ctx.Err()
			}
		} else {
			raw, e := t.ExpandPackedRecord(buf[:], input[:n])
			if e != nil {
				return e
			}
			if e = r.Input(now, raw, deliver); e != nil {
				return e
			}
			if r.WaitingForGap() {
				if progress := l.delivered.Load(); since == 0 || progress != delivered {
					since, delivered = max(now, time.Nanosecond), progress
					l.gapSince.Store(int64(since))
				}
			} else if since != 0 {
				since = 0
				l.gapSince.Store(0)
			}
		}
		if a := r.AckDue(now); a != nil {
			_, err = c.Write(a.Bytes())
			a.Release()
			if err != nil {
				return err
			}
		}
	}
}

func (l *Link) joinCode(b byte) bool {
	if l.hooks.JoinCode != 0 {
		return b == l.hooks.JoinCode
	}
	return b >= 1 && b <= 3 || (l.hooks.SlotBlocks > 0 && b == 10)
}

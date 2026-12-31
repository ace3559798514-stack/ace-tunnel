package fusion

import (
	"net"
	"os"
	"time"
)

var _ net.Conn = (*Link)(nil)

// Only the last reader of a fully consumed record releases its receive
// credit. The multiplexer may read eight-byte headers across frame boundaries.
func (q *reorder) readInto(dst []byte) (int, uint64) {
	q.mu.Lock()
	defer q.mu.Unlock()
	n := 0
	for n < len(dst) {
		idx := q.next % window
		r := q.slots[idx]
		if r == nil {
			break
		}
		used := copy(dst[n:], r.b[q.partial:r.size])
		q.partial += used
		n += used
		if q.partial < r.size {
			break
		}
		q.slots[idx] = nil
		q.next++
		q.partial = 0
		records.Put(r)
	}
	q.checkGap()
	return n, q.next
}

func (l *Link) Read(b []byte) (int, error) {
	l.rmu.Lock()
	defer l.rmu.Unlock()
	for {
		if l.ctx.Err() != nil {
			return 0, net.ErrClosed
		}
		if len(b) == 0 {
			return 0, nil
		}
		timeout := l.rd.Done()
		select {
		case <-timeout:
			return 0, os.ErrDeadlineExceeded
		default:
		}
		if size, pos := l.queue.readInto(b); size > 0 {
			l.delivered.Store(pos)
			if pos-l.reported >= window/32 {
				signal(l.consume)
				l.reported = pos
			}
			return size, nil
		}
		select {
		case <-l.ctx.Done():
			return 0, net.ErrClosed
		case <-timeout:
			return 0, os.ErrDeadlineExceeded
		case <-l.ready:
		}
	}
}

// Copy once into a bounded queue owned by the sender. In particular do
// not retain any buffers owned by smux after returning to the caller.
func (l *Link) Write(b []byte) (int, error) {
	l.wmu.Lock()
	defer l.wmu.Unlock()
	if l.ctx.Err() != nil {
		return 0, net.ErrClosed
	}
	n := 0
	for n < len(b) {
		if l.ctx.Err() != nil {
			return n, net.ErrClosed
		}
		timeout := l.wd.Done()
		select {
		case <-timeout:
			return n, os.ErrDeadlineExceeded
		default:
		}
		x := chunks.Get().(*chunk)
		x.n = copy(x.data[:], b[n:])
		count := x.n
		if l.hooks.ClientUpload {
			l.unassigned.Add(int64(count))
		}
		select {
		case <-l.ctx.Done():
			if l.hooks.ClientUpload {
				l.unassigned.Add(-int64(count))
			}
			chunks.Put(x)
			return n, net.ErrClosed
		case <-timeout:
			if l.hooks.ClientUpload {
				l.unassigned.Add(-int64(count))
			}
			chunks.Put(x)
			return n, os.ErrDeadlineExceeded
		case l.upload <- x:
			n += count
		}
	}
	return n, nil
}

func (l *Link) LocalAddr() net.Addr  { return l.paths[0].LocalAddr() }
func (l *Link) RemoteAddr() net.Addr { return l.paths[0].RemoteAddr() }
func (l *Link) SetReadDeadline(t time.Time) error {
	if l.ctx.Err() != nil {
		return net.ErrClosed
	}
	l.rd.Set(t)
	if l.ctx.Err() != nil {
		l.rd.Set(time.Time{})
		return net.ErrClosed
	}
	return nil
}
func (l *Link) SetWriteDeadline(t time.Time) error {
	if l.ctx.Err() != nil {
		return net.ErrClosed
	}
	l.wd.Set(t)
	if l.ctx.Err() != nil {
		l.wd.Set(time.Time{})
		return net.ErrClosed
	}
	return nil
}
func (l *Link) SetDeadline(t time.Time) error {
	if e := l.SetReadDeadline(t); e != nil {
		return e
	}
	return l.SetWriteDeadline(t)
}

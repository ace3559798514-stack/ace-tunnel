package fusion

import (
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
	"bytes"
	"context"
	"errors"
	"github.com/ace3559798514-stack/ace-tunnel/deps/pion-transport/deadline"
	"net"
	"os"
	"testing"
	"time"
)

func isolatedLink(tb *testing.T) *Link {
	tb.Helper()
	ctx, stop := context.WithCancelCause(context.Background())
	l := &Link{ctx: ctx, cancel: stop, rd: deadline.New(), wd: deadline.New(), ready: make(chan struct{}, 1), consume: make(chan struct{}, 1), upload: make(chan *chunk, 1)}
	tb.Cleanup(func() { stop(net.ErrClosed); l.rd.Set(time.Time{}); l.wd.Set(time.Time{}) })
	return l
}
func queueFragment(tb *testing.T, l *Link, pos uint64, b []byte) {
	tb.Helper()
	var frame [t.Payload]byte
	be.PutUint64(frame[:], pos)
	be.PutUint16(frame[8:], uint16(len(b)))
	copy(frame[header:], b)
	wake, e := l.queue.put(frame[:])
	if e != nil {
		tb.Fatal(e)
	}
	if wake {
		signal(l.ready)
	}
}

func TestDirectFragmentCreditAndOrder(tb *testing.T) {
	l := isolatedLink(tb)
	start := uint64(window - 1)
	l.queue.next = start
	l.reported = start
	l.delivered.Store(start)
	queueFragment(tb, l, start+1, []byte("ghi"))
	queueFragment(tb, l, start, []byte("abcdef"))
	for i, expect := range []string{"ab", "cdefg", "hi"} {
		b := make([]byte, len(expect))
		n, e := l.Read(b)
		if e != nil || n != len(b) || string(b) != expect || l.delivered.Load() != start+uint64(i) {
			tb.Fatalf("read %d: %v %q credit=%d", i, e, b, l.delivered.Load())
		}
	}
}

func TestDirectDeadlineAndCancellation(tb *testing.T) {
	l := isolatedLink(tb)
	l.SetDeadline(time.Now().Add(-time.Second))
	if _, e := l.Read(make([]byte, 1)); !errors.Is(e, os.ErrDeadlineExceeded) {
		tb.Fatal(e)
	}
	if _, e := l.Write([]byte{1}); !errors.Is(e, os.ErrDeadlineExceeded) {
		tb.Fatal(e)
	}
	l.SetDeadline(time.Time{})
	payload := bytes.Repeat([]byte{17}, quantum*useful+1)
	l.SetWriteDeadline(time.Now().Add(40 * time.Millisecond))
	n, e := l.Write(payload)
	if n != len(payload)-1 || !errors.Is(e, os.ErrDeadlineExceeded) {
		tb.Fatal(n, e)
	}
	x := <-l.upload
	payload[0] = 18
	if x.n != n || x.data[0] != 17 {
		tb.Fatal("borrowed user memory")
	}
	chunks.Put(x)
	l.SetDeadline(time.Time{})
	result := make(chan error, 1)
	go func() { _, e := l.Read(make([]byte, 8)); result <- e }()
	l.cancel(net.ErrClosed)
	select {
	case e := <-result:
		if !errors.Is(e, net.ErrClosed) {
			tb.Fatal(e)
		}
	case <-time.After(time.Second):
		tb.Fatal("blocked after close")
	}
	if _, e := l.Write([]byte{7}); !errors.Is(e, net.ErrClosed) {
		tb.Fatal(e)
	}
}

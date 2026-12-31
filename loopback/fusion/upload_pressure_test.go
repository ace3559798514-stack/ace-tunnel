package fusion

import (
	"errors"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

func TestClientUploadQueueBound(t *testing.T) {
	if cap(uploadQueue(Hooks{})) != 12 {
		t.Fatal("changed server queue")
	}
	synctest.Test(t, func(t *testing.T) {
		l := isolatedLink(t)
		l.hooks.ClientUpload = true
		l.upload = uploadQueue(l.hooks)
		if cap(l.upload) != 2 {
			t.Fatal("bounded client queue required")
		}
		frame := make([]byte, 12*useful)
		for i := 0; i < 2; i++ {
			if n, err := l.Write(frame); n != len(frame) || err != nil {
				t.Fatal(n, err)
			}
			if l.UploadBacklogged() != (i == 1) {
				t.Fatal("wrong byte threshold")
			}
		}
		if e := l.SetWriteDeadline(time.Now().Add(time.Second)); e != nil {
			t.Fatal(e)
		}
		if n, e := l.Write(frame); n != 0 || !errors.Is(e, os.ErrDeadlineExceeded) {
			t.Fatal(n, e)
		}
		if got := l.unassigned.Load(); got != int64(2*len(frame)) {
			t.Fatal("deadline leak", got)
		}
		if e := l.SetWriteDeadline(time.Time{}); e != nil {
			t.Fatal(e)
		}
		exited := make(chan error, 1)
		go func() { _, err := l.Write(frame); exited <- err }()
		synctest.Wait()
		if got := l.unassigned.Load(); got != int64(3*len(frame)) {
			t.Fatal("blocked writer uncounted", got)
		}
		l.cancel(net.ErrClosed)
		if e := <-exited; !errors.Is(e, net.ErrClosed) {
			t.Fatal(e)
		}
		if got := l.unassigned.Load(); got != int64(2*len(frame)) {
			t.Fatal("cancellation leak", got)
		}
		for len(l.upload) > 0 {
			chunks.Put(<-l.upload)
		}
	})
}

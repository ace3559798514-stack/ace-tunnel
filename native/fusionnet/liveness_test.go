package fusionnet

import (
	"errors"
	"net"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

func TestOpenWatchRequiresDemandAndSilence(t *testing.T) {
	now := time.Unix(100, 0)
	for _, test := range []struct {
		name  string
		steps int
		reply bool
		err   error
		want  bool
	}{
		{"idle", 0, false, nil, false},
		{"one timeout", 1, false, os.ErrDeadlineExceeded, false},
		{"two timeouts", 2, false, os.ErrDeadlineExceeded, true},
		{"active peer", 2, true, os.ErrDeadlineExceeded, false},
		{"refused destination", 3, false, net.ErrClosed, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			w := new(observedLink)
			if w.stalled(now) {
				t.Fatal("premature")
			}
			for i := range test.steps {
				at := now.Add(time.Duration(i) * openTimeout)
				seq := w.begin(at)
				if test.reply {
					w.reads.Add(1)
				}
				w.finish(at.Add(openTimeout), seq, test.err)
			}
			if w.stalled(now.Add(2*openTimeout)) != test.want {
				t.Fatal("wrong stall verdict")
			}
			w.reads.Add(1)
			if w.stalled(now.Add(3*openTimeout)) || w.stalled(now.Add(time.Hour)) {
				t.Fatal("recovered or idle")
			}
		})
	}
}
func TestPendingFlowOrBlockedWrite(t *testing.T) {
	now := time.Unix(100, 0)
	w := new(observedLink)
	w.writes.Add(1)
	if w.stalled(now) || !w.stalled(now.Add(3*openTimeout)) {
		t.Fatal("writer timeout")
	}
	w.writes.Add(1)
	if w.stalled(now.Add(3 * openTimeout)) {
		t.Fatal("recovered writer")
	}
	w = new(observedLink)
	seq := w.begin(now)
	if w.stalled(now.Add(2*openTimeout)) || !w.stalled(now.Add(3*openTimeout)) {
		t.Fatal("pending open")
	}
	w.finish(now.Add(3*openTimeout), seq, nil)
	if w.stalled(now.Add(4 * openTimeout)) {
		t.Fatal("completed open")
	}
}

type quietPipe struct {
	net.Conn
	done chan struct{}
	err  error
}

func (q *quietPipe) Done() <-chan struct{} { return q.done }
func (q *quietPipe) Err() error            { return q.err }
func TestHealthyEveryLane(t *testing.T) {
	if PathCount < 2 {
		t.Skip("single lane")
	}
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer b.Close()
		x, y := net.Pipe()
		defer y.Close()
		second := &quietPipe{x, make(chan struct{}), nil}
		c, e := newGroupClient([]*quietPipe{{a, make(chan struct{}), nil}, second})
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		at := time.Now()
		if !c.healthyAt(at) {
			t.Fatal("fresh group")
		}
		hold := func(l *observedLink) {
			for range 2 {
				seq := l.begin(at)
				l.finish(at.Add(openTimeout), seq, os.ErrDeadlineExceeded)
			}
		}
		hold(c.watch[0])
		if !c.healthyAt(at.Add(2*openTimeout)) || c.load.choose(2, 2, at.Add(2*openTimeout)) != 1 {
			t.Fatal("should isolate first lane")
		}
		hold(c.watch[1])
		if c.healthyAt(at.Add(2 * openTimeout)) {
			t.Fatal("all stalled")
		}
		for _, w := range c.watch {
			w.reads.Add(1)
		}
		if !c.healthyAt(at.Add(3 * openTimeout)) {
			t.Fatal("late read")
		}
		second.err = errors.New("link terminated before Done")
		if c.Healthy() {
			t.Fatal("second lane error ignored")
		}
	})
}
func TestSocketErrorBeforeCloseChan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, peer := net.Pipe()
		c, e := newGroupClient([]*quietPipe{{client, make(chan struct{}), nil}})
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		peer.Close()
		synctest.Wait()
		select {
		case <-c.mux[0].CloseChan():
			t.Fatal("expected error, not close")
		default:
		}
		if c.Healthy() {
			t.Fatal("ignored mux read error")
		}
	})
}

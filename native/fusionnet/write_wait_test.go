package fusionnet

import (
	"net"
	"testing"
	"testing/synctest"
	"time"
)

func TestBlockedWriteSteersNewOpensOnly(t *testing.T) {
	if PathCount < 2 {
		t.Skip("single lane")
	}
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		x, y := net.Pipe()
		defer b.Close()
		defer y.Close()
		c, err := newGroupClient([]*quietPipe{{a, make(chan struct{}), nil}, {x, make(chan struct{}), nil}})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		// No application data is replayed. Simulate a sole blocked mux writer.
		hold := func(w *observedLink) <-chan error {
			ret := make(chan error, 1)
			go func() { _, e := w.Write([]byte("x")); ret <- e }()
			synctest.Wait()
			return ret
		}
		check := func(want int) {
			for _, dns := range []bool{false, true} {
				got, free := c.load.acquire(2, dns)
				free()
				if got != want {
					t.Fatalf("dns=%v got=%d want=%d", dns, got, want)
				}
			}
			if !c.Healthy() {
				t.Fatal("routing hint marked a group unhealthy")
			}
		}
		read := func(peer net.Conn, done <-chan error) {
			var p [1]byte
			if n, e := peer.Read(p[:]); n != 1 || e != nil || p[0] != 'x' {
				t.Fatal(n, e, p)
			}
			if e := <-done; e != nil {
				t.Fatal(e)
			}
		}
		first := hold(c.watch[0])
		time.Sleep(479 * time.Millisecond)
		check(0)
		time.Sleep(time.Millisecond)
		check(1)
		second := hold(c.watch[1])
		time.Sleep(500 * time.Millisecond)
		check(0) // all waiting, preserve ordinary balancing
		read(y, second)
		check(1)
		read(b, first)
		check(0)
	})
}

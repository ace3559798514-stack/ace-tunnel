package aceoutbound

import (
	"context"
	"errors"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ace3559798514-stack/ace-tunnel/native/fusionnet"
	M "github.com/sagernet/sing/common/metadata"
)

func TestSharedAcquisitionAndReset(t *testing.T) {
	f := new(fixture)
	first := admitted(t, f.exit())
	next := admitted(t, f.exit())
	gate := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(gate) })
	defer unblock()
	var calls atomic.Int32
	o := testOutbound(t, Options{}, func(ctx context.Context, _ string) (*fusionnet.Client, error) {
		switch calls.Add(1) {
		case 1:
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-gate:
				return first, nil
			}
		case 2:
			return next, nil
		default:
			return nil, ErrUnavailable
		}
	})
	dst := M.ParseSocksaddr("1.1.1.1:443")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		_, err := o.DialContext(ctx, "tcp", dst)
		stopped <- err
	}()
	const workers = 6
	ch := make(chan net.Conn, workers)
	for range workers {
		go func() {
			c, _ := o.DialContext(t.Context(), "tcp", dst)
			ch <- c
		}()
	}
	limit := time.Now().Add(3 * time.Second)
	for {
		o.mu.Lock()
		waiting := o.current != nil && o.current.waiters == workers+1
		o.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(limit) {
			t.Fatal("callers did not share acquisition")
		}
		runtime.Gosched()
	}
	cancel()
	select {
	case err := <-stopped:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled waiter hung")
	}
	unblock()
	for range workers {
		select {
		case c := <-ch:
			if c == nil {
				t.Fatal("one canceled waiter affected its peers")
			}
			echo(t, c)
		case <-time.After(3 * time.Second):
			t.Fatal("shared acquisition hung")
		}
	}
	if calls.Load() != 1 {
		t.Fatal("duplicate provider calls")
	}
	o.InterfaceUpdated(t.Context())
	select {
	case <-first.Done():
	case <-time.After(time.Second):
		t.Fatal("old client leaked")
	}
	c, err := o.DialContext(t.Context(), "tcp", dst)
	if err != nil {
		t.Fatal(err)
	}
	echo(t, c)
	if calls.Load() != 2 {
		t.Fatal("reset reused old client")
	}
	_ = o.Close()
	_ = o.Close()
	_ = o.Reset()
	if _, err := o.DialContext(t.Context(), "tcp", dst); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	select {
	case <-next.Done():
	case <-time.After(time.Second):
		t.Fatal("new client leaked")
	}
}

func TestProviderFinishingAfterReset(t *testing.T) {
	for _, action := range []string{"cancel", "reset", "close"} {
		t.Run(action, func(t *testing.T) {
			client := admitted(t, new(fixture).exit())
			entered := make(chan struct{})
			wake := make(chan struct{})
			release := sync.OnceFunc(func() { close(wake) })
			defer release()
			o := testOutbound(t, Options{}, func(context.Context, string) (*fusionnet.Client, error) {
				close(entered)
				<-wake // Simulate provider delivery racing cancellation.
				return client, nil
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				_, err := o.ListenPacket(ctx, M.Socksaddr{})
				result <- err
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("provider not invoked")
			}
			want := net.ErrClosed
			switch action {
			case "cancel":
				cancel()
				want = context.Canceled
			case "reset":
				_ = o.Reset()
			case "close":
				_ = o.Close()
			}
			select {
			case err := <-result:
				if !errors.Is(err, want) {
					t.Fatal(err)
				}
			case <-time.After(time.Second):
				t.Fatal("blocked by late provider")
			}
			release()
			select {
			case <-client.Done():
			case <-time.After(time.Second):
				t.Fatal("late provider result leaked")
			}
		})
	}
}

func TestLatePacketAndHostShutdown(t *testing.T) {
	f := new(fixture)
	exit := f.exit()
	entered := make(chan struct{})
	gate := make(chan struct{})
	resume := sync.OnceFunc(func() { close(gate) })
	defer resume()
	udp := &echoPackets{packets: make(chan packet), done: make(chan struct{})}
	exit.UDP = func(ctx context.Context) (fusionnet.DatagramExit, error) {
		close(entered)
		select {
		case <-gate:
			return udp, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	client := admitted(t, exit)
	host, shutdown := context.WithCancel(t.Context())
	defer shutdown()
	o, err := New(host, "bound", Options{}, func(context.Context, string) (*fusionnet.Client, error) { return client, nil })
	if err != nil {
		t.Fatal(err)
	}
	defer o.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := o.ListenPacket(ctx, M.ParseSocksaddr("example.org:53"))
		result <- err
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("UDP open not started")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("UDP open blocked after cancellation")
	}
	resume()
	select {
	case <-udp.done:
	case <-time.After(3 * time.Second):
		t.Fatal("late UDP association leaked")
	}
	select {
	case <-client.Done():
		t.Fatal("UDP cancellation killed the shared client")
	default:
	}
	shutdown()
	select {
	case <-client.Done():
	case <-time.After(time.Second):
		t.Fatal("host cancellation leaked session")
	}
	if _, err := o.ListenPacket(t.Context(), M.Socksaddr{}); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
}

package fusionnet

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	tr "github.com/ace3559798514-stack/ace-tunnel/transport"
)

type pacedTurn struct {
	net.Conn
	waits   []time.Duration
	backlog bool
	sizes   []int
	got     []byte
	fail    int
	partial bool
}

func TestAdaptiveConcurrentWrites(t *testing.T) {
	for _, mode := range []string{"drain", "deadline", "close"} {
		t.Run(mode, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()
			defer b.Close()
			if e := b.SetDeadline(time.Now().Add(3 * time.Second)); e != nil {
				t.Fatal(e)
			}
			s := &streamLease{Conn: a, upload: &pacedTurn{backlog: true}, limited: true, free: func() {}}
			first := bytes.Repeat([]byte{0xa7}, copyChunk*3+1)
			short := bytes.Repeat([]byte{0x42}, 99)
			type result struct {
				n int
				e error
			}
			one, two := make(chan result, 1), make(chan result, 1)
			write := func(p []byte, done chan<- result) { n, e := s.Write(p); done <- result{n, e} }
			go write(first, one)
			got := make([]byte, len(first)+len(short))
			// Keep the first underlying Write blocked on an unread suffix.
			if _, e := io.ReadFull(b, got[:1]); e != nil {
				t.Fatal(e)
			}
			if s.writeMu.TryLock() {
				s.writeMu.Unlock()
				t.Fatal("write turn unlocked too early")
			}
			go write(short, two)
			if mode == "drain" {
				if _, e := io.ReadFull(b, got[1:]); e != nil {
					t.Fatal(e)
				}
				if !bytes.Equal(got[:len(first)], first) || !bytes.Equal(got[len(first):], short) {
					t.Fatal("interleaved Write calls")
				}
			} else {
				interrupt := make(chan error, 1)
				go func() {
					if mode == "close" {
						interrupt <- s.Close()
						return
					}
					interrupt <- s.SetWriteDeadline(time.Now().Add(-time.Second))
				}()
				select {
				case e := <-interrupt:
					if e != nil {
						t.Fatal(e)
					}
				case <-time.After(time.Second):
					t.Fatal("control blocked by writer")
				}
			}
			for ix, ch := range []chan result{one, two} {
				select {
				case r := <-ch:
					if mode == "drain" {
						if r.e != nil || r.n != []int{len(first), len(short)}[ix] {
							t.Fatal(r)
						}
					} else {
						want := io.ErrClosedPipe
						if mode == "deadline" {
							want = os.ErrDeadlineExceeded
						}
						if !errors.Is(r.e, want) || r.n != 1-ix {
							t.Fatal(ix, r.n, r.e)
						}
					}
				case <-time.After(time.Second):
					t.Fatal("writer left behind")
				}
			}
		})
	}
}

func (p *pacedTurn) UploadBacklogged() bool { return p.backlog }
func (p *pacedTurn) Write(b []byte) (int, error) {
	ix := len(p.sizes)
	p.sizes = append(p.sizes, len(b))
	if ix < len(p.waits) {
		time.Sleep(p.waits[ix])
	}
	if p.fail == ix+1 {
		p.got = append(p.got, b[:3]...)
		if p.partial {
			return 3, nil
		}
		return 3, io.ErrClosedPipe
	}
	p.got = append(p.got, b...)
	return len(b), nil
}

func TestAdaptiveUploadTurns(t *testing.T) {
	const short = 8*tr.OrderedData - 8
	const bulk = copyChunk
	synctest.Test(t, func(t *testing.T) {
		slow, fast := 60*time.Millisecond, 7*time.Millisecond
		for _, tc := range []struct {
			name         string
			backlog, tcp bool
			waits        []time.Duration
			n            int
			sizes        []int
		}{
			{"fresh queue", true, false, []time.Duration{slow - time.Millisecond}, 2 * bulk, []int{bulk, bulk}},
			{"slow no queue", false, false, []time.Duration{slow}, 2 * bulk, []int{bulk, bulk}},
			{"pressure then still busy", true, false, []time.Duration{slow, 8 * time.Millisecond, 9 * time.Millisecond}, bulk + 2*short + 7, []int{bulk, short, short, 7}},
			{"pressure then restored", true, false, []time.Duration{slow, fast}, 2*bulk + short, []int{bulk, short, bulk}},
			{"tcp unchanged", true, true, []time.Duration{slow}, 2 * bulk, []int{2 * bulk}},
		} {
			p := &pacedTurn{waits: tc.waits, backlog: tc.backlog}
			s := &streamLease{Conn: p}
			if !tc.tcp {
				s.upload = p
			}
			b := make([]byte, tc.n)
			for i := range b {
				b[i] = byte(i*3 + i/41)
			}
			n, e := s.Write(b)
			if n != len(b) || e != nil || !bytes.Equal(b, p.got) || !reflect.DeepEqual(p.sizes, tc.sizes) {
				t.Fatalf("%s: n=%d err=%v sizes=%v", tc.name, n, e, p.sizes)
			}
		}
		for _, partial := range []bool{false, true} {
			p := &pacedTurn{backlog: true, waits: []time.Duration{slow}, fail: 2, partial: partial}
			s := &streamLease{Conn: p, upload: p}
			n, e := s.Write(make([]byte, 3*bulk))
			want := io.ErrClosedPipe
			if partial {
				want = io.ErrShortWrite
			}
			if n != bulk+3 || !errors.Is(e, want) || len(p.sizes) != 2 || len(p.got) != n {
				t.Fatal(n, e, p.sizes)
			}
		}
	})
}

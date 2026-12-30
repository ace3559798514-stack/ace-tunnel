package fusionnet

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/smux"
)

// Both the SG datagram transport and HK website hand their streams to
// copyPaid. A net.Pipe deliberately excludes external networks and crypto.
// Run the identical file on each revision with -bench=BenchmarkForward
// -benchmem -count=5. Figures include both ends of the local mux.
func BenchmarkForwardTCPUpload(b *testing.B) {
	left, right := net.Pipe()
	client, e := smux.Client(left, config())
	if e != nil {
		b.Fatal(e)
	}
	defer client.Close()
	server, e := smux.Server(right, config())
	if e != nil {
		b.Fatal(e)
	}
	defer server.Close()
	out, e := client.OpenStream()
	if e != nil {
		b.Fatal(e)
	}
	in, e := server.AcceptStream()
	if e != nil {
		b.Fatal(e)
	}
	defer in.Close()
	payload := make([]byte, 32768)
	var charged int64
	finished := make(chan struct{})
	go func() {
		copyPaid(context.Background(), io.Discard, in, true, func(up bool, n int) bool {
			if !up || n < 1 || n > len(payload) {
				return false
			}
			charged += int64(n)
			return true
		})
		close(finished)
	}()
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if e := writeFull(out, payload); e != nil {
			b.Fatal(e)
		}
	}
	if e := out.Close(); e != nil {
		b.Fatal(e)
	}
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		b.Fatal("upload did not drain")
	}
	b.StopTimer()
	if charged != int64(b.N)*int64(len(payload)) {
		b.Fatalf("charge %d", charged)
	}
}

type benchDatagrams struct {
	left int
	body []byte
	sent int
}

func (s *benchDatagrams) Close() error { return nil }
func (s *benchDatagrams) Receive() ([]byte, string, error) {
	if s.left == 0 {
		return nil, "", io.EOF
	}
	s.left--
	return s.body, "1.1.1.1:53", nil
}
func (s *benchDatagrams) Send(p []byte, addr string) error {
	if addr != "1.1.1.1:53" || len(p) != len(s.body) || p[0] != s.body[0] {
		return errFlow
	}
	s.sent++
	return nil
}

type benchFrames struct {
	net.Conn
	left, sent int
	payload    bool
	frame      []byte
}

func (w *benchFrames) Read(p []byte) (int, error) {
	if w.left == 0 {
		return 0, io.EOF
	}
	w.payload = !w.payload
	if w.payload {
		return copy(p, w.frame[:8]), nil
	}
	w.left--
	return copy(p, w.frame[8:]), nil
}
func (w *benchFrames) Write(p []byte) (int, error) {
	if len(p) != len(w.frame) || p[8] != w.frame[8] {
		return 0, errFlow
	}
	w.sent++
	return len(p), nil
}

func BenchmarkForwardUDP(b *testing.B) {
	for _, up := range []bool{true, false} {
		name := "Download"
		if up {
			name = "Upload"
		}
		b.Run(name, func(b *testing.B) {
			const size = 1232
			frame := make([]byte, 8+size)
			copy(frame, []byte{1, 1, 1, 1, 0, 53, size >> 8, size & 255, 42})
			wire := &benchFrames{left: b.N, frame: frame}
			peer := &benchDatagrams{left: b.N, body: frame[8:]}
			var from, to DatagramExit = &Packets{c: wire}, peer
			if !up {
				from, to = to, from
			}
			var paid int
			b.SetBytes(size)
			b.ReportAllocs()
			b.ResetTimer()
			copyDatagrams(context.Background(), to, from, up, func(upload bool, n int) bool {
				paid++
				return upload == up && n == size
			})
			b.StopTimer()
			if paid != b.N || wire.sent+peer.sent != b.N {
				b.Fatalf("paid %d sent %d", paid, wire.sent+peer.sent)
			}
		})
	}
}

//go:build adaptivepaths && splitflows && nativecover && compactpayload && !tenpaths && !singletrial

package fusionnet

import (
	"bytes"
	"math/rand"
	"net"
	"net/netip"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Test-only delay line, confined to the UDP listener created by loopOffer.
// Start impairment only after a verified admission. Packets age in parallel,
// so the injected delay is not multiplied by the number of queued datagrams.
type mixedPacket struct {
	data []byte
	from net.Addr
	at   time.Time
}

type mixedUDP struct {
	net.PacketConn
	packets        chan mixedPacket
	closed         chan struct{}
	once           sync.Once
	run            *atomic.Bool
	dropped, total *atomic.Int32
}

func (p *mixedUDP) Close() error {
	p.once.Do(func() { close(p.closed) })
	return p.PacketConn.Close()
}

func (p *mixedUDP) pipe(seed int64) {
	defer close(p.packets)
	r := rand.New(rand.NewSource(seed))
	var buf [2048]byte
	for {
		n, src, e := p.PacketConn.ReadFrom(buf[:])
		if e != nil {
			return
		}
		at := time.Now()
		if p.run.Load() {
			p.total.Add(1)
			if r.Intn(100) < 15 {
				p.dropped.Add(1)
				continue
			}
			at = at.Add(78 * time.Millisecond)
		}
		select {
		case <-p.closed:
			return
		case p.packets <- mixedPacket{bytes.Clone(buf[:n]), src, at}:
		}
	}
}

func (p *mixedUDP) ReadFrom(b []byte) (int, net.Addr, error) {
	select {
	case <-p.closed:
		return 0, nil, net.ErrClosed
	case v, ok := <-p.packets:
		if !ok {
			return 0, nil, net.ErrClosed
		}
		if d := time.Until(v.at); d > 0 {
			time.Sleep(d)
		}
		return copy(b, v.data), v.from, nil
	}
}

func TestUDPConcurrentLossTrace(t *testing.T) {
	for _, variant := range []struct {
		name     string
		n, burst int
	}{
		{"single", 1, 0}, {"dual", 2, 0}, {"single-burst", 1, 256}, {"dual-burst", 2, 256},
	} {
		t.Run(variant.name, func(t *testing.T) {
			n := variant.n
			p := newLocalPeer(t)
			var calls, lost, total atomic.Int32
			var run atomic.Bool
			o := loopOffer(p, "udp6", &calls)
			open := o.OpenUDP
			o.OpenUDP = func(dst *net.UDPAddr) (net.PacketConn, error) {
				pc, e := open(dst)
				if e != nil {
					return nil, e
				}
				g := &mixedUDP{PacketConn: pc, run: &run, closed: make(chan struct{}), packets: make(chan mixedPacket, 64), dropped: &lost, total: &total}
				go g.pipe(4103 + int64(dst.Port-FirstPort))
				return g, nil
			}
			var sel Selector
			c, ch, e := sel.dial(p.ctx, []Candidate{o}, "udp6", strings.Repeat("T", 43), n, p.cache)
			if e != nil || ch.Paths != n {
				t.Fatal("admission", e, ch.Paths)
			}
			defer c.Close()
			run.Store(true)
			const payloadSize = 1200
			bulk := make(chan error, 2)
			if variant.burst > 0 {
				u, err := c.Packets()
				if err != nil {
					t.Fatal(err)
				}
				defer u.Close()
				go func() {
					for i := range variant.burst {
						if e := u.Send(bytes.Repeat([]byte{byte(i)}, payloadSize), "1.1.1.1:53"); e != nil {
							bulk <- e
							return
						}
					}
					bulk <- nil
				}()
				go func() {
					for i := range variant.burst {
						b, _, e := u.Receive()
						if e != nil || !bytes.Equal(b, bytes.Repeat([]byte{byte(i)}, payloadSize)) {
							bulk <- errFlow
							return
						}
					}
					bulk <- nil
				}()
			}
			const requests = 32
			result := make(chan int, requests)
			for i := range requests {
				go func() {
					start := time.Now()
					body := bytes.Repeat([]byte{byte(i + 1)}, 48)
					u, err := c.OpenDNS(body, netip.MustParseAddrPort("1.1.1.1:53"))
					if err != nil {
						result <- -1
						return
					}
					defer u.Close()
					got, _, err := u.Receive()
					if err != nil || !bytes.Equal(got, body) {
						result <- -1
						return
					}
					result <- int(time.Since(start).Milliseconds())
				}()
				time.Sleep(58 * time.Millisecond)
			}
			var elapsed []int
			for range requests {
				select {
				case d := <-result:
					elapsed = append(elapsed, d)
				case <-p.ctx.Done():
					t.Fatal("no progress", len(elapsed))
				}
			}
			sort.Ints(elapsed)
			if variant.burst > 0 {
				for range 2 {
					select {
					case err := <-bulk:
						if err != nil {
							t.Fatal(err)
						}
					case <-p.ctx.Done():
						t.Fatal("bulk transfer stalled")
					}
				}
			}
			t.Log("return packets lost/total", lost.Load(), total.Load(), "elapsed ms", elapsed)
			if elapsed[0] < 0 || lost.Load() == 0 || p.up.Load() != int64(48*requests+payloadSize*variant.burst) || p.up.Load() != p.down.Load() || p.claims.Load() != 1 {
				t.Fatal("failed or replayed requests")
			}
		})
	}
}

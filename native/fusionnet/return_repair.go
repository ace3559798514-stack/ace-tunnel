package fusionnet

import (
	"bytes"
	"crypto/sha256"
	"io"
	"math/bits"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Clients opt in explicitly. The marker is inside the existing authenticated
// packet envelope; it is never sent on a bare socket. DTLS records retain
// their full MTU. Tickets, admission, application ACKs and billing are unchanged.
const (
	repairOffer   = "\xf1HK\x01"
	repairReceipt = "\xf2HK\x01"
	repairWindow  = 192
	repairTick    = 4 * time.Millisecond
	repairUnknown = 255
)

type recordID [16]byte

func recordTag(record []byte) recordID {
	sum := sha256.Sum256(record)
	return recordID(sum[:16])
}

type repairReceiver struct {
	*maskedPackets
	peer    *net.UDPAddr
	replied atomic.Bool
	// Stored after validation, so selection never blocks on the next read.
	observedLoss atomic.Uint32
	read         sync.Mutex
	recent       map[recordID]struct{}
	ring         [2 * repairWindow]recordID
	cursor       int
	window       repairSample
}

// Only the return-repair wrapper reports this signal. Zero also covers startup
// with fewer than 16 transmitted datagrams, where a loss estimate is unsafe.
func (r *repairReceiver) returnLoss() int { return int(r.observedLoss.Load()) }

// Use authenticated outer datagram numbers, including *all* retries. A late
// original must not make the sender infer high loss from a high RTT alone.
// Delayed frames fill holes; age out old loss once the path has recovered.
type repairSample struct {
	high uint32
	seen uint64
}

func (w *repairSample) note(seq uint32) byte {
	if seq > w.high {
		w.seen <<= seq - w.high
		w.high = seq
	}
	w.seen |= uint64(1) << (w.high - seq)
	n := min(64, int(w.high)+1)
	if n < 16 {
		return repairUnknown
	}
	return byte(100 * (n - bits.OnesCount64(w.seen)) / n)
}

// WithReturnRepair wraps an existing per-lane packet mask, never an
// unauthenticated or shared listener. Only the selected peer gets receipts.
func WithReturnRepair(open OpenSocket) OpenSocket {
	return func(dst *net.UDPAddr) (net.PacketConn, error) {
		if dst == nil || open == nil {
			return nil, invalidMask
		}
		pc, err := open(dst)
		if err != nil {
			return nil, err
		}
		m, ok := pc.(*maskedPackets)
		if !ok {
			if pc != nil {
				_ = pc.Close()
			}
			return nil, invalidMask
		}
		return &repairReceiver{maskedPackets: m, peer: net.UDPAddrFromAddrPort(dst.AddrPort()), recent: make(map[recordID]struct{})}, nil
	}
}

func (r *repairReceiver) WriteTo(b []byte, peer net.Addr) (int, error) {
	// The very first ClientHello may be lost *before* reaching the listener.
	// Repeat the offer on DTLS's own retries until a valid reply arrives.
	if r.replied.Load() {
		return r.maskedPackets.WriteTo(b, peer)
	}
	if len(b) < 13 || b[0] != 22 || len(b)+len(repairOffer) > maxPacket-envelopeSize {
		return 0, invalidMask
	}
	if _, err := r.maskedPackets.WriteTo(append([]byte(repairOffer), b...), peer); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (r *repairReceiver) ReadFrom(buf []byte) (int, net.Addr, error) {
	r.read.Lock()
	defer r.read.Unlock()
	for {
		n, a, err := r.maskedPackets.ReadFrom(buf)
		if err != nil {
			return 0, a, err
		}
		peer, ok := a.(*net.UDPAddr)
		if !ok || peer.Port != r.peer.Port || !peer.IP.Equal(r.peer.IP) || peer.Zone != r.peer.Zone {
			continue
		}
		r.replied.Store(true)
		id := recordTag(buf[:n])
		var ack [len(repairReceipt) + len(recordID{}) + 1]byte
		copy(ack[:], repairReceipt)
		copy(ack[len(repairReceipt):], id[:])
		// r.read serializes this lane's sole reader. ReadFrom returned a
		// verified record, so rx.meta belongs to that exact datagram.
		ack[len(ack)-1] = r.window.note(be.Uint32(r.rx.meta[12:]))
		if loss := ack[len(ack)-1]; loss != repairUnknown {
			r.observedLoss.Store(uint32(loss))
		}
		// Re-ack duplicates after a lost receipt, but never redeliver them.
		// A local write failure must not hide a successfully received record.
		_, _ = r.maskedPackets.WriteTo(ack[:], r.peer)
		if _, old := r.recent[id]; old {
			continue
		}
		delete(r.recent, r.ring[r.cursor])
		r.ring[r.cursor] = id
		r.cursor = (r.cursor + 1) % len(r.ring)
		r.recent[id] = struct{}{}
		return n, a, nil
	}
}

type repairPending struct {
	record     []byte
	sent, next time.Time
	retries    int
}

type repairSender struct {
	*maskedPackets
	peer              net.Addr
	mu                sync.Mutex
	pending           map[recordID]*repairPending
	timer             *time.Timer
	closed, confirmed bool
	credit            int
	wait              time.Duration
	loss              int
}

// ReturnRepairServer is called after the listener has authenticated the first
// packet, reserved its unique grant slot and connected a per-peer UDP socket.
// Older clients continue on the exact original path.
func ReturnRepairServer(pc net.PacketConn, first []byte, peer net.Addr) (net.PacketConn, []byte) {
	m, ok := pc.(*maskedPackets)
	if !ok || len(first) < len(repairOffer)+13 || !bytes.HasPrefix(first, []byte(repairOffer)) || first[len(repairOffer)] != 22 {
		return pc, first
	}
	return &repairSender{maskedPackets: m, peer: peer, pending: make(map[recordID]*repairPending), credit: 3 * (len(first) + envelopeSize), wait: 60 * time.Millisecond}, first[len(repairOffer):]
}

func (s *repairSender) ReadFrom(buf []byte) (int, net.Addr, error) {
	for {
		n, peer, err := s.maskedPackets.ReadFrom(buf)
		if err != nil {
			return 0, peer, err
		}
		if n >= len(repairOffer)+13 && bytes.HasPrefix(buf[:n], []byte(repairOffer)) && buf[len(repairOffer)] == 22 {
			n = copy(buf, buf[len(repairOffer):n])
		}
		if n != len(repairReceipt)+len(recordID{})+1 || !bytes.HasPrefix(buf[:n], []byte(repairReceipt)) {
			s.mu.Lock()
			if !s.confirmed {
				s.credit = min(3*maxPacket, s.credit+3*(n+envelopeSize))
			}
			s.mu.Unlock()
			return n, peer, nil
		}
		id := recordID(buf[len(repairReceipt) : n-1])
		s.mu.Lock()
		if p := s.pending[id]; p != nil {
			s.confirmed = true
			if loss := int(buf[n-1]); loss <= 100 {
				s.loss = loss
			}
			if p.retries == 0 {
				// Only unambiguous first transmissions sample the RTT.
				delay := min(390*time.Millisecond, max(40*time.Millisecond, time.Since(p.sent)*3/2+8*time.Millisecond))
				s.wait = (s.wait*7 + delay) / 8
			}
			delete(s.pending, id)
		}
		s.mu.Unlock()
	}
}

func (s *repairSender) remember(frames [][]byte) error {
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return net.ErrClosed
	}
	delay := s.wait
	// Shorten the first repair only after the peer has measured a large
	// fraction of actual missing datagrams. A later clean sample returns to
	// measuring first delivery times with the original retransmission timer.
	if s.confirmed && s.loss >= 65 {
		delay = repairTick
	} else if s.confirmed && s.loss >= 40 {
		delay = min(delay, 20*time.Millisecond)
	}
	for _, f := range frames {
		if len(f) == 0 || len(f) > maxPacket-envelopeSize {
			return io.ErrShortWrite
		}
		if !s.confirmed {
			s.credit = max(0, s.credit-len(f)-envelopeSize)
		}
		if len(s.pending) >= repairWindow {
			continue
		} // upper layer still handles loss
		id := recordTag(f)
		if _, tracked := s.pending[id]; !tracked {
			s.pending[id] = &repairPending{record: bytes.Clone(f), sent: now, next: now.Add(delay)}
		}
	}
	if s.timer == nil && len(s.pending) > 0 {
		s.timer = time.AfterFunc(delay, s.repair)
	}
	return nil
}

func (s *repairSender) WriteTo(b []byte, a net.Addr) (int, error) {
	if err := s.remember([][]byte{b}); err != nil {
		return 0, err
	}
	return s.maskedPackets.WriteTo(b, a)
}
func (s *repairSender) WriteBatchTo(frames [][]byte, a net.Addr) error {
	if len(frames) == 0 || len(frames) > maxRecords {
		return io.ErrShortWrite
	}
	if err := s.remember(frames); err != nil {
		return err
	}
	return s.maskedPackets.WriteBatchTo(frames, a)
}

// At most 16 extra datagrams per tick, no retries once acknowledged, no
// idle polling. Before a peer proves receipt, additional response bytes
// are bounded by incoming bytes. A missing return path cannot run forever.
func (s *repairSender) repair() {
	var frames [16][]byte
	n := 0
	now := time.Now()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	for id, p := range s.pending {
		if now.Sub(p.sent) > 1450*time.Millisecond || p.retries >= 40 {
			delete(s.pending, id)
			continue
		}
		if now.Before(p.next) {
			continue
		}
		if !s.confirmed {
			if cost := len(p.record) + envelopeSize; s.credit < cost {
				continue
			} else {
				s.credit -= cost
			}
		}
		// On a proven, lossy path front-load a small fraction of the
		// expected attempts. Share the same per-tick budget among all
		// pending records and allow feedback to catch up before another wave.
		burst := 1
		if s.confirmed && s.loss >= 70 && p.retries < 4 && len(s.pending) < len(frames) {
			burst = min(len(frames)-n, 2)
			if s.loss >= 83 && p.retries == 0 {
				burst = min(len(frames)-n, 3)
			}
		}
		for range burst {
			frames[n] = p.record
			n++
		}
		p.retries += burst
		gap := min(80*time.Millisecond, s.wait/2)
		if s.loss >= 65 || s.loss >= 40 && p.retries >= 2 {
			gap = repairTick
			if p.retries >= 4 && p.retries%4 == 0 && s.loss < 91 {
				gap = min(s.wait/3, 16*time.Millisecond)
			}
		} else if p.retries >= 2 {
			gap = 12 * time.Millisecond
		}
		if p.retries >= 24 {
			gap = max(20*time.Millisecond, gap)
		}
		p.next = now.Add(gap)
		if n == len(frames) {
			break
		}
	}
	s.mu.Unlock()
	// Go through the mask again on every retry; never replay ciphertext
	// or allocate a second writer/sequence space for the same association.
	if n != 0 {
		_ = s.maskedPackets.WriteBatchTo(frames[:n], s.peer)
	}
	s.mu.Lock()
	if !s.closed && len(s.pending) != 0 {
		s.timer.Reset(repairTick)
	} else {
		s.timer = nil
	}
	s.mu.Unlock()
}

func (s *repairSender) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	clear(s.pending)
	if s.timer != nil {
		s.timer.Stop()
	}
	s.mu.Unlock()
	return s.maskedPackets.Close()
}

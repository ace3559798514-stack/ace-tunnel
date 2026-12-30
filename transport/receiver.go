package transport

import (
	"bytes"
	"slices"
	"time"
)

// A 16384-packet sliding bitmap, with no heap allocations on rotation.
const history = 16384

type replayWindow struct {
	top  uint64
	bits [history / 64]uint64
}

func (w *replayWindow) seen(p uint64) bool {
	return p != 0 && p <= w.top && w.top-p < history && w.bits[p%history/64]&(uint64(1)<<(p%64)) != 0
}
func (w *replayWindow) duplicate(p uint64) bool {
	return p == 0 || (p <= w.top && (w.top-p >= history || w.seen(p)))
}
func (w *replayWindow) accept(p uint64) bool {
	if w.duplicate(p) {
		return false
	}
	if p > w.top {
		if p-w.top >= history {
			clear(w.bits[:])
		} else {
			for i := w.top + 1; ; {
				end := min(i|63, p)
				mask := (^uint64(0) << (i % 64)) & (^uint64(0) >> (63 - end%64))
				w.bits[i%history/64] &^= mask
				if end == p {
					break
				}
				i = end + 1
			}
		}
		w.top = p
	}
	w.bits[p%history/64] |= uint64(1) << (p % 64)
	return true
}

type fragment struct {
	data  []byte
	final bool
}
type inbound struct {
	next, end        uint64
	closed, datagram bool
	pending          map[uint64]fragment
	ring             []fragment
	queued           int
	high             uint64
}
type shard struct {
	pn   uint64
	data [Header + Payload]byte
}
type Receiver struct {
	even   bool
	opt    Options
	window replayWindow
	flow   map[uint32]*inbound
	// Fixed storage independent of remote packet numbers.
	recent             *[64]shard
	bytes              int
	freeFragments      [][]byte // session-local bounded recycle cache
	created            int
	ring               []fragment
	owner              *inbound
	active             bool
	expires, now, due  time.Duration
	pending            []uint64
	seq, repair, gapAt uint64
	cadence            int
	arrival            time.Duration
	terminal           error
	Stats              Stats
}

func NewReceiver(o Options, expires time.Duration) *Receiver {
	return &Receiver{opt: o, expires: expires, flow: make(map[uint32]*inbound), cadence: 2}
}

// WaitingForGap is sampled by the receiving goroutine, after Input. A quiet
// lane with no out-of-order data must not be classified as a stalled lane.
func (r *Receiver) WaitingForGap() bool { return r.bytes != 0 }

// Delivery borrows the slice only during this call. The sink must consume
// all data or return an error, which aborts the session.
type Delivery func(id uint32, data []byte, final, datagram bool) error

func (r *Receiver) check(now time.Duration) error {
	if r.terminal != nil {
		return r.terminal
	}
	if now < r.now {
		return ErrState
	}
	r.now = now
	if now >= r.expires {
		r.terminal = ErrExpired
	}
	return r.terminal
}
func (r *Receiver) Renew(now, end time.Duration) error {
	if e := r.check(now); e != nil {
		return e
	}
	if end <= now {
		r.terminal = ErrExpired
		return r.terminal
	}
	r.expires = end
	return nil
}
func (r *Receiver) deliver(f Frame, deliver Delivery) error {
	if (f.Flow%2 == 0) != r.even {
		return ErrFrame
	}
	j := r.flow[f.Flow]
	if j == nil {
		if len(r.flow) >= MaxFlows {
			return ErrFull
		}
		j = &inbound{pending: make(map[uint64]fragment), datagram: f.Kind == Datagram}
		r.flow[f.Flow] = j
	}
	if j.datagram != (f.Kind == Datagram) {
		return ErrFrame
	}
	end := f.Offset + uint64(len(f.Data))
	if j.datagram {
		if j.closed {
			return ErrFrame
		}
		if e := deliver(f.Flow, f.Data, true, true); e != nil {
			return e
		}
		r.Stats.Delivered += uint64(len(f.Data))
		j.closed = true
		return nil
	}
	if (j.end != 0 && (end > j.end || f.Flags&1 == 1 && end != j.end)) || (f.Flags&1 == 1 && end < j.next) {
		return ErrFrame
	}
	if f.Offset < j.next || j.closed {
		if end > j.next || f.Flags&1 == 1 && (!j.closed || end != j.next) {
			return ErrFrame
		}
		return nil
	}
	if end-j.next > uint64(r.opt.capacity()) {
		return ErrFull
	}
	if f.Flags&1 == 1 {
		if j.high > end {
			return ErrFrame
		}
		j.end = end
	}
	if f.Offset > j.next {
		if old, ok := j.lookup(f.Offset); ok {
			if old.final != (f.Flags&1 == 1) || !bytes.Equal(old.data, f.Data) {
				return ErrFrame
			}
			return nil
		}
		if r.bytes+len(f.Data) > r.opt.capacity() || j.queued >= r.opt.capacity()/Payload {
			return ErrFull
		}
		data := r.copyFragment(f.Data)
		if data == nil {
			return ErrFull
		}
		r.store(j, f.Offset, fragment{data, f.Flags&1 == 1})
		r.bytes += len(f.Data)
		r.Stats.MaxReorder = max(r.Stats.MaxReorder, uint64(r.bytes))
		return nil
	}
	seg := fragment{f.Data, f.Flags&1 == 1}
	owned := false
	for {
		if e := deliver(f.Flow, seg.data, seg.final, false); e != nil {
			return e
		}
		j.next += uint64(len(seg.data))
		r.Stats.Delivered += uint64(len(seg.data))
		if owned {
			r.reclaim(seg.data)
		}
		if seg.final {
			if j.queued != 0 {
				return ErrFrame
			}
			if r.owner == j {
				j.ring = nil
				r.owner = nil
			}
			j.closed = true
			return nil
		}
		v, ok := j.lookup(j.next)
		if !ok {
			return nil
		}
		j.remove(j.next)
		r.bytes -= len(v.data)
		seg = v
		owned = true
	}
}
func (r *Receiver) schedule(pn uint64, immediate bool) {
	// A delayed wake can hold up an entire opening flight on a sleeping
	// receiver. Spend at most 32 prompt ACKs. Keep bulk cadence untouched.
	if r.opt.ProbeSparse && r.opt.MaskACK && r.Stats.Received <= 32 {
		immediate = true
	}
	if len(r.pending) == 0 {
		r.due = r.now + 2*time.Millisecond
		if r.opt.RelaxACK && r.opt.MaskACK && r.cadence == 96 {
			r.due += 500 * time.Microsecond
		}
	}
	r.pending = append(r.pending, pn)
	if immediate || len(r.pending) >= r.cadence {
		r.due = r.now
	}
}
func (r *Receiver) recover(f Frame, deliver Delivery) error {
	if r.recent == nil {
		return nil
	}
	missing := uint64(0)
	for pn := f.Offset; pn < f.PN; pn++ {
		if r.recent[pn%64].pn != pn {
			if missing != 0 || r.window.duplicate(pn) {
				return nil
			}
			missing = pn
		}
	}
	if missing == 0 {
		return nil
	}
	buf := r.recent[missing%64].data[:]
	copy(buf, f.Data)
	for pn := f.Offset; pn < f.PN; pn++ {
		if pn != missing {
			xorInto(buf, r.recent[pn%64].data[:])
		}
	}
	lost, e := Decode(buf)
	if e != nil || lost.Kind != Stream || lost.Flags&2 == 0 || lost.PN != missing {
		return ErrFrame
	}
	if e = r.deliver(lost, deliver); e != nil {
		return e
	}
	r.recent[missing%64].pn = missing
	r.window.accept(missing)
	r.schedule(missing, true)
	r.repair = missing
	r.Stats.Recovered++
	return nil
}

// Input consumes one authenticated record. Drain ACKs after each receive batch.
func (r *Receiver) Input(now time.Duration, b []byte, deliver Delivery) error {
	if e := r.check(now); e != nil {
		return e
	}
	if len(r.pending) > MaxRanges*10-2 {
		return ErrFull
	}
	f, e := Decode(b)
	if e != nil || f.Kind == Ack || f.Kind == AckMask || deliver == nil || (f.PN == 1) != (f.Kind == Settings) {
		return ErrFrame
	}
	if f.Kind == Settings && f.Flags != r.opt.setting() {
		return ErrFrame
	}
	if !r.active && f.Kind != Settings {
		return ErrState
	}
	if (f.Kind == Parity || f.Kind == Stream && f.Flags&2 != 0) && !r.opt.AdaptiveFEC {
		return ErrFrame
	}
	if r.window.duplicate(f.PN) {
		if !r.window.seen(f.PN) {
			return nil
		}
		r.Stats.Duplicates++
		r.schedule(f.PN, !r.opt.MaskACK || f.Kind == Settings || r.Stats.Received < 128)
		return nil
	}
	gap := r.window.top+1 != f.PN
	switch f.Kind {
	case Settings:
		r.active = true
	case Parity:
		e = r.recover(f, deliver)
	default:
		e = r.deliver(f, deliver)
		if e == nil && f.Kind == Stream && f.Flags&2 != 0 {
			if r.recent == nil {
				r.recent = new([64]shard)
			}
			slot := &r.recent[f.PN%64]
			slot.pn = f.PN
			copy(slot.data[:], b)
		}
	}
	if e != nil {
		r.terminal = e
		return e
	}
	r.window.accept(f.PN)
	r.Stats.Received++
	if r.opt.AdaptiveACK {
		if gap || now-r.arrival > time.Millisecond {
			r.cadence = 2
		} else if r.opt.Wide && r.Stats.Received > 1024 {
			r.cadence = 108
		} else if now-r.arrival < 150*time.Microsecond {
			r.cadence = 8
			if r.opt.Wide && r.Stats.Received > 128 {
				r.cadence = 54
			}
		} else {
			r.cadence = 4
		}
	}
	if gap {
		r.gapAt = r.Stats.Received
	}
	if r.recentGap() && r.Stats.Received >= 128 && now-r.arrival <= time.Millisecond && (gap || r.cadence > 12) {
		// On a run with holes, bound ACK traffic without losing pending ranges.
		// A full MaxRanges worth of distinct numbers always fits in a frame.
		r.cadence = 12
		gap = false
	}
	if r.opt.MaskACK && r.Stats.Received > 128 && now-r.arrival < 2*time.Millisecond {
		r.cadence = 64
		// 449+ covered sequence numbers in each bitmap. Keep overlap
		// between reports and retain the faster cadence at low rates.
		if r.opt.RelaxACK && r.Stats.Received > 4096 && now-r.arrival <= 500*time.Microsecond {
			r.cadence = 96
		}
		gap = false
	}
	r.arrival = now
	r.schedule(f.PN, gap || f.Kind == Settings || f.Flags&1 == 1 || f.Kind == Datagram)
	return nil
}
func (r *Receiver) recentGap() bool {
	return r.opt.Recovery && r.gapAt != 0 && r.Stats.Received-r.gapAt < 64
}
func (r *Receiver) AckDue(now time.Duration) *Packet {
	if r.check(now) != nil || len(r.pending) == 0 || now < r.due {
		return nil
	}
	if r.opt.MaskACK && r.repair == 0 {
		if p := r.maskACK(); p != nil {
			return p
		}
	}
	a := r.pending
	slices.Sort(a)
	slices.Reverse(a)
	var data [1 + 16*MaxRanges]byte
	n := 0
	for len(a) > 0 && n < MaxRanges {
		lo, hi := a[0], a[0]
		a = a[1:]
		for len(a) > 0 && a[0]+1 >= lo {
			lo = a[0]
			a = a[1:]
		}
		// Repeat the last small contiguous prefix without growing the wire
		// format. One lost ACK need not trigger retransmission of a whole batch.
		if r.opt.AdaptiveACK && len(a) == 0 && hi-lo < MaxOutstanding-8 {
			span := 6
			if r.opt.Wide {
				span = min(108, MaxOutstanding-1-int(hi-lo))
			}
			for count := 0; count < span && lo > 1 && r.window.seen(lo-1); count++ {
				lo--
			}
		}
		be.PutUint64(data[1+16*n:], lo)
		be.PutUint64(data[9+16*n:], hi)
		n++
	}
	// Repeat up to four earlier received runs across gaps. Never acknowledge
	// an unseen packet, and never displace a pending confirmation.
	if r.recentGap() && len(a) == 0 && n < MaxRanges {
		edge := be.Uint64(data[1+16*(n-1):])
		bottom := max(uint64(1), edge-min(edge, 64))
		for i := 0; i < 4 && edge > bottom && n < MaxRanges; i++ {
			hi := edge - 1
			for hi >= bottom && !r.window.seen(hi) {
				hi--
			}
			if hi < bottom {
				break
			}
			lo := hi
			for lo > bottom && r.window.seen(lo-1) {
				lo--
			}
			be.PutUint64(data[1+16*n:], lo)
			be.PutUint64(data[9+16*n:], hi)
			n++
			edge = lo
		}
	}
	r.pending = append(r.pending[:0], a...)
	data[0] = byte(n)
	r.seq++
	var flag byte
	if r.repair != 0 {
		flag = 1
	}
	p := packet(Frame{Kind: Ack, PN: r.seq, Flags: flag, Offset: r.repair, Data: data[:1+16*n]})
	r.repair = 0
	r.Stats.ACKs++
	r.Stats.ACKBytes += uint64(p.n)
	return p
}

func (r *Receiver) NextWake() time.Duration {
	if len(r.pending) > 0 {
		return min(r.due, r.expires)
	}
	return r.expires
}

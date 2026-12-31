package transport

import (
	"math"
	"time"
)

type job struct {
	sparse                *slotMap
	backing               int
	records               []Packet
	capacity              int
	id                    uint32
	data                  []byte
	pos, base, end        int
	ring, final           bool
	done                  map[int]bool
	doneBits              []uint64
	interactive, datagram bool
}
type outstanding struct {
	redundant   bool
	slow        uint8
	frame       Frame
	sent, first time.Duration
	retries     int
	priorPN     [12]uint64 // bounded prior attempts for a reliable frame
	owner       *job
	prev, next  *outstanding
}
type Sender struct {
	picker                            jobPicker
	headPN, headCopies, backlogGrants uint64
	lastScarceRepair                  time.Duration
	expiredCopies, reservedCopies     uint64
	failure                           DeliveryFailure
	streamRetired                     uint64
	rejoin                            rejoin
	writeViews                        [MaxWideBatch][]byte
	observeWord                       func(word, confirmed uint64)
	physical                          int
	fast                              []*outstanding
	slots                             int
	repairs                           *repairQueue
	direct                            bool
	packDirect                        bool
	even                              bool
	control                           controller
	flightList
	slowFlights                  [3]flightList
	held                         int
	free                         *outstanding
	index                        map[uint64]*outstanding
	aliases                      map[uint64]*outstanding // prior transmission IDs, not in-flight credits
	jobs                         []*job
	queued, turn, cursor, urgent int
	sequence                     uint64
	ackWindow                    replayWindow
	confirmed                    [16]ackWord
	highs                        [3]uint64
	active, hello                bool
	group, count                 int
	parity                       [Header + Payload]byte
	expiry, now                  time.Duration
	terminal                     error
	Stats                        Stats
}

func NewSender(o Options, expiry time.Duration) *Sender {
	s := &Sender{control: newControl(o), expiry: expiry, index: make(map[uint64]*outstanding)}
	if o.FastIndex {
		s.fast = make([]*outstanding, 2*o.flight())
	}
	return s
}
func (s *Sender) Model() Model { return s.control.Model }
func (s *Sender) Done() bool {
	return s.terminal == nil && s.active && s.countActive() == 0 && s.queued == 0 && s.count == 0
}
func (s *Sender) Renew(now, end time.Duration) error {
	if e := s.check(now); e != nil {
		return e
	}
	if end <= now {
		s.terminal = ErrExpired
		return s.terminal
	}
	s.expiry = end
	return nil
}
func (s *Sender) check(now time.Duration) error {
	if s.terminal != nil {
		return s.terminal
	}
	if now < s.now {
		return ErrState
	}
	s.now = now
	if now >= s.expiry {
		s.terminal = ErrExpired
	}
	return s.terminal
}

// Enqueue owns a bounded copy. One object per flow in this prototype.
func (s *Sender) Enqueue(data []byte, interactive, datagram bool) (uint32, error) {
	return s.enqueue(data, interactive, datagram, true)
}

// EnqueueBorrowed avoids a queue copy. Keep the buffer immutable until Done
// or until this Sender is discarded. Use Enqueue for reusable read buffers.
func (s *Sender) EnqueueBorrowed(data []byte, interactive, datagram bool) (uint32, error) {
	return s.enqueue(data, interactive, datagram, false)
}
func (s *Sender) enqueue(data []byte, interactive, datagram, clone bool) (uint32, error) {
	if s.terminal != nil {
		return 0, s.terminal
	}
	if len(data) == 0 || (datagram && len(data) > Payload) {
		return 0, ErrFrame
	}
	if len(s.jobs) >= MaxFlows || len(data) > s.control.opt.sendCapacity()-s.physical || len(data) > s.control.opt.capacity()-s.queued {
		return 0, ErrFull
	}
	if clone {
		data = append([]byte(nil), data...)
	}
	id := uint32(2*len(s.jobs) + 1)
	if s.even {
		id++
	}
	s.jobs = append(s.jobs, &job{id: id, backing: len(data), data: data, capacity: len(data), end: len(data), final: true, interactive: interactive, datagram: datagram})
	s.queued += len(data)
	s.physical += len(data)
	s.Stats.MaxQueue = max(s.Stats.MaxQueue, uint64(s.queued))
	return id, nil
}

// Jobs are append-only. Cache only the rotating origin for this clock tick,
// plus the result of an empty interactive scan. Never cache byte credit,
// the next job itself, its position or a congestion window.
type jobPicker struct {
	at, rtt     time.Duration
	n, origin   int
	maybeUrgent bool
}

func (s *Sender) selectJob() *job {
	n := len(s.jobs)
	if n == 0 {
		return nil
	}
	if n == 1 {
		if j := s.jobs[0]; j.pos < j.end {
			return j
		}
		return nil
	}
	m := &s.picker
	if m.n != n {
		m.n, m.at, m.maybeUrgent = n, -1, true
	}
	urgent := s.turn%4 != 3
	for pass := 0; pass < 2; pass++ {
		// Service interactive flows in three of four slots. Bulk cohorts rotate
		// at each RTT, so limiting the cohort does not strand later flows.
		start := 0
		limit := n
		cursor := &s.cursor
		if urgent {
			if !m.maybeUrgent {
				urgent = false
				continue
			}
			cursor = &s.urgent
		} else if s.control.opt.DynamicFlows {
			limit = min(n, s.control.ActiveFlows)
			if m.at != s.now || m.rtt != s.control.RTT {
				m.at, m.rtt = s.now, s.control.RTT
				m.origin = int(s.now/max(m.rtt, time.Millisecond)) % n
			}
			start = m.origin
		}
		pos := *cursor
		if pos >= limit {
			pos %= limit
		}
		for i := 0; i < n; i++ {
			if i == limit {
				pos = i
			}
			idx := start + pos
			if idx >= n {
				idx -= n
			}
			pos++
			if pos == limit {
				pos = 0
			}
			j := s.jobs[idx]
			if j.interactive != urgent || j.pos >= j.end {
				continue
			}
			if n == limit {
				*cursor = pos
			} else {
				*cursor = (idx - start + n + 1) % limit
			}
			s.turn++
			return j
		}
		if urgent {
			m.maybeUrgent = false
		}
		urgent = !urgent
	}
	return nil
}
func (s *Sender) send(o *outstanding, now time.Duration) *Packet {
	f := &o.frame
	if f.Kind == Settings {
		s.sequence = 1
	} else {
		s.sequence++
	}
	f.PN = s.sequence
	o.sent = now
	o.redundant = false

	var p *Packet
	if s.direct && o.owner != nil && o.owner.ring {
		p = o.owner.slot(int(f.Offset))
		// Ring data already sits at Header. Write its final stream prefix
		// once instead of serializing, decoding and packing the same frame.
		p.compact = s.packDirect && packRingHeader(p.raw[:Header], *f)
		if !p.compact {
			writeHeader(p.raw[:], *f)
		}
		p.n = Header + len(f.Data)
		p.pinned = true
	} else {
		p = packet(*f)
	}
	if s.control.opt.Fusion && s.first == nil && s.held == 0 {
		s.control.noteIdleFlight(o, now)
	} else if s.control.delivery.idleSent != 0 && s.control.path.drops != 0 {
		// Loss in a multi-packet flight cannot qualify as a lone retry.
		s.control.delivery.idleSent = 0
	}
	s.trackSend(o)
	s.putActive(o)
	p.rescue = 0
	if s.control.opt.ImpairedPath && s.packDirect && o.retries >= 2 {
		if want := s.rescueCount(now, o); want > 0 {
			p.rescue = uint8(min(uint64(want), s.rescueBudget()))
			if p.rescue > 0 {
				// Other packets from the same Poll must not promise this credit again.
				s.reservedCopies += uint64(p.rescue)
				o.redundant = true
			}
		}
	}
	s.Stats.Sent++
	s.Stats.WireBytes += uint64(p.n)
	if o.retries > 0 {
		s.Stats.Retransmits++
		s.Stats.RetryBytes += uint64(p.n)
	}
	if f.Kind == Parity {
		s.Stats.ParityPackets++
		s.Stats.ParityBytes += uint64(p.n)
	}
	s.control.debit(now, p.n)
	return p
}
func (s *Sender) resetParity() {
	if s.count != 0 {
		s.count = 0
		s.group = 0
		clear(s.parity[:])
	}
}
func (s *Sender) pop(el *outstanding) {
	if s.headPN == el.frame.PN {
		s.headPN = 0
	}
	s.removeActive(el)
	if el.slow == 0 {
		s.flightList.unlink(el)
	} else {
		s.slowFlights[el.slow-1].unlink(el)
		s.held--
	}
}

// Free nodes are session-local and contain no payload or account data.
func (s *Sender) fresh(f Frame, now time.Duration, j *job) *outstanding {
	o := s.free
	if o == nil {
		o = new(outstanding)
	} else {
		s.free = o.next
	}
	// finish has already cleared all fields on the session-local free list.
	o.frame, o.first, o.owner, o.next = f, now, j, nil
	return o
}

// ConfirmedBytes measures fresh unique stream retirements for scheduling.
// A late ACK for an older PN may retire a frame, never a second time.
func (s *Sender) ConfirmedBytes() uint64 { return s.streamRetired }
func (s *Sender) finish(o *outstanding) {
	if o.frame.Kind == Stream {
		s.streamRetired += uint64(len(o.frame.Data))
	}
	j := o.owner
	if o.retries > 0 && len(s.aliases) > 0 {
		for _, pn := range o.priorPN[:min(o.retries, len(o.priorPN))] {
			if pn != 0 {
				delete(s.aliases, pn)
			}
		}
	}
	off := int(o.frame.Offset)
	*o = outstanding{next: s.free}
	s.free = o
	if j == nil {
		return
	}
	j.releaseSlot(off)
	if off != j.base {
		if j.ring && len(j.doneBits) > 0 {
			idx := (off / Payload) % (j.capacity / Payload)
			j.doneBits[idx/64] |= uint64(1) << uint(idx%64)
		} else {
			if j.done == nil {
				j.done = make(map[int]bool)
			}
			j.done[off] = true
		}
		return
	}
	j.base += min(Payload, j.end-j.base)
	if j.ring && len(j.doneBits) > 0 {
		for j.base < j.end {
			idx := (j.base / Payload) % (j.capacity / Payload)
			mask := uint64(1) << uint(idx%64)
			if j.doneBits[idx/64]&mask == 0 {
				break
			}
			j.doneBits[idx/64] &^= mask
			j.base += min(Payload, j.end-j.base)
		}
	} else {
		for j.done[j.base] {
			delete(j.done, j.base)
			j.base += min(Payload, j.end-j.base)
		}
	}
	if j.final && j.base == j.end {
		s.queued -= j.capacity
		s.physical -= j.backing
		j.sparse = nil
		j.records = nil
		j.data = nil
		j.end = 0
		j.pos = 0
		j.base = 0
		j.done = nil
		j.doneBits = nil
	}
}
func (s *Sender) produce(now time.Duration) (*Packet, error) {
	if s.sequence >= math.MaxUint64-1 {
		return nil, ErrState
	}
	if !s.hello {
		s.hello = true
		var settings [4]byte
		be.PutUint16(settings[:], Payload)
		be.PutUint16(settings[2:], MaxFlows)
		return s.send(s.fresh(Frame{Kind: Settings, Flags: s.control.opt.setting(), Data: settings[:]}, now, nil), now), nil
	}
	// Ordered by transmission time. Retransmit only missing reliable content.
	if el, at := s.dueFlight(); el != nil {
		old := el

		if now-old.first >= 15*time.Second {
			s.markFailure(old, now)
			s.Stats.TimeoutAge++
			return nil, ErrTimeout
		}
		if s.headPN != 0 {
			if p := s.headRepair(now); p != nil {
				return p, nil
			}
		}
		if now >= at {
			s.pop(el)
			if old.frame.Kind != Settings || old.retries >= s.earlySetupRounds() {
				s.control.loss(now)
				s.Stats.Lost++
			}
			if old.frame.Kind == Parity || old.frame.Kind == Datagram {
				s.finish(old)
				return nil, nil
			}
			limit := 5
			if old.frame.Kind == Settings && s.earlySetupRounds() == 3 {
				limit++ // retain the ordinary backoff after the extra short probe
			}
			if old.frame.Kind == Settings && s.control.opt.ImpairedPath {
				limit = 9
			}
			if s.control.opt.Recovery && old.frame.Kind == Stream {
				// Exact time and total wire limits still apply. A lost tail ACK
				// must not prematurely exhaust the reliable delivery attempts.
				limit = len(old.priorPN)
			}
			if old.retries >= limit {
				s.markFailure(old, now)
				s.Stats.TimeoutRetries++
				return nil, ErrTimeout
			}
			if s.control.opt.Recovery && old.frame.Kind == Stream {
				if s.aliases == nil {
					s.aliases = make(map[uint64]*outstanding)
				}
				old.priorPN[old.retries] = old.frame.PN
				s.aliases[old.frame.PN] = old
			}
			old.retries++
			if old.frame.Kind == Stream {
				old.frame.Flags &= 1
			}
			s.resetParity()
			p := s.send(old, now)
			if old.retries >= 6 && s.control.opt.ProbeSparse && old.frame.Kind == Stream &&
				old.owner != nil && old.owner.ring && !old.owner.interactive && old.frame.Offset == uint64(old.owner.base) {
				s.headPN = old.frame.PN
			}
			s.scheduleRepair(now, old)
			return p, nil
		}
	}
	if p := s.nextRepair(now); p != nil {
		return p, nil
	}
	if !s.active || s.countActive() >= int(s.control.Window) {
		return nil, nil
	}
	if s.count > 0 && s.count == s.group {
		f := Frame{Kind: Parity, Flags: byte(s.group), Offset: s.sequence + 1 - uint64(s.group), Data: s.parity[:]}
		p := s.send(s.fresh(f, now, nil), now)
		s.resetParity()
		return p, nil
	}
	j := s.selectJob()
	if j == nil {
		s.resetParity()
		return nil, nil
	}
	length := min(Payload, j.end-j.pos)
	var d []byte
	if j.ring {
		d = j.slot(j.pos).raw[Header : Header+length]
	} else {
		d = j.data[j.pos : j.pos+length]
	}
	f := Frame{Kind: Stream, Flow: j.id, Offset: uint64(j.pos), Data: d}
	j.pos += len(f.Data)
	if j.datagram {
		f.Kind = Datagram
	} else if j.final && j.pos == j.end {
		f.Flags = 1
	}
	protect := s.control.Group > 0 && f.Kind == Stream && len(f.Data) == Payload
	if protect {
		f.Flags |= 2
	}
	o := s.fresh(f, now, j)
	p := s.send(o, now)
	if (s.control.opt.Sustain && j.final && j.ring && j.end-int(f.Offset) <= 32*Payload) || s.shortMessage(o) {
		s.scheduleRepair(now, o)
	}
	if protect {
		if s.count == 0 {
			s.group = s.control.Group
		}
		xorInto(s.parity[:], p.Bytes())
		s.count++
	} else if s.count > 0 {
		s.resetParity()
	}
	return p, nil
}

// Poll returns a bounded batch of due sends. A caller must release all packets.
func (s *Sender) Poll(now time.Duration, dst []*Packet) (int, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	limit := min(len(dst), MaxBatch)
	if s.control.opt.Wide && !s.control.conserve {
		limit = min(len(dst), MaxWideBatch)
		if c := s.control.opt.SegmentGroup; c > 0 {
			limit = min(limit, c)
		}
	}
	if !s.control.opt.Batch {
		limit = min(1, limit)
	}
	n := 0
	// Send a bounded micro-batch only when the first packet is due.
	// Debit every packet in full; never wait deliberately to fill a batch.
	horizon := now
	if now >= s.control.next && s.control.opt.Wide && s.control.opt.Batch && !s.control.conserve && s.control.Window >= 32 {
		lead := 250 * time.Microsecond
		if s.control.opt.Recovery && s.control.Window >= 256 && s.control.MinRTT >= 40*time.Millisecond && s.control.RTT-s.control.MinRTT <= s.control.MinRTT/10 {
			// Spread timer overhead across at most 1/80 of a base RTT on long paths.
			// Credit and congestion control still account for every packet.
			lead = min(900*time.Microsecond, s.control.MinRTT/80)
		}
		if s.control.opt.MaskACK && s.control.Window >= 512 && s.control.MinRTT >= 40*time.Millisecond && s.control.RTT-s.control.MinRTT <= s.control.MinRTT/5 {
			lead = min(time.Millisecond, s.control.MinRTT/72)
		}
		dt := s.control.spacing()
		lead = max(lead, s.control.laneLead(now))
		if s.control.opt.EvenPacing {
			if group := s.control.trainAt(now, dt); group > 0 {
				lead = min(lead, dt*time.Duration(group-1))
				limit = min(limit, group+max(group/3, 2))
			}
		}
		horizon += min(lead, dt*time.Duration(min(MaxWideBatch, int(s.control.Window)/8)-1))
	}
	for n < limit && horizon >= s.control.next {
		p, e := s.produce(now)
		if e != nil {
			s.terminal = e
			return n, e
		}
		if p == nil {
			break
		}
		dst[n] = p
		n++
	}
	if n > 0 {
		s.Stats.Batches++
	}
	return n, nil
}
func (s *Sender) Feedback(now time.Duration, b []byte) error {
	if e := s.check(now); e != nil {
		return e
	}
	f, e := Decode(b)
	if e != nil {
		return e
	}
	if f.Kind == AckMask {
		if !s.control.opt.MaskACK || (f.Flags == 1) != s.control.opt.arrivalEnabled() || f.Offset > s.sequence {
			return ErrFrame
		}
		if !s.ackWindow.accept(f.PN) {
			return nil
		}
		s.applyMask(now, f)
		return nil
	}
	if f.Kind != Ack || be.Uint64(f.Data[9:]) > s.sequence {
		return ErrFrame
	}
	if f.Offset > s.sequence || f.Flags == 1 && !s.control.opt.AdaptiveFEC {
		return ErrFrame
	}
	if !s.ackWindow.accept(f.PN) {
		return nil
	}
	if f.Flags == 1 && s.activeAt(f.Offset) != nil {
		s.control.loss(now)
		s.Stats.Recovered++
	}
	var newest uint64
	var sample time.Duration
	aggregate := s.control.opt.DeepBuffer && s.control.opt.Recovery && !s.control.conserve
	ackedCount, ackedBytes := 0, 0
	for d := f.Data[1:]; len(d) > 0; d = d[16:] {
		lo, hi := be.Uint64(d), be.Uint64(d[8:])
		first := s.oldestFlight()
		if first == nil {
			break
		}
		if len(s.aliases) == 0 {
			lo = max(lo, first.frame.PN)
		}
		for pn := lo; pn <= hi; pn++ {
			el := s.oldestFlight()
			if el == nil {
				break
			}
			if el.frame.PN != pn {
				el = s.activeAt(pn)
			}
			if el == nil && len(s.aliases) > 0 {
				el = s.aliases[pn]
				if el != nil {
					s.Stats.LateACKs++
				}
			}
			if el == nil {
				continue
			}
			o := el
			if o.frame.Kind == Settings {
				s.active = true
			}
			if pn > newest && s.canTime(o, pn) && (o.retries == 0 || f.Flags == 0) {
				sample = now - o.sent
			}
			newest = max(newest, pn)
			if aggregate {
				ackedCount++
				ackedBytes += len(o.frame.Data) + Header
			} else {
				s.control.ack(now, len(o.frame.Data)+Header)
			}
			s.pop(el)
			s.finish(o)
			for k, v := range s.highs {
				if pn > v {
					copy(s.highs[k+1:], s.highs[k:])
					s.highs[k] = pn
					break
				}
			}
		}
	}
	if ackedCount > 0 {
		s.control.ackCount(now, ackedCount, ackedBytes)
	}
	if sample > 0 {
		s.control.sample(sample)
	}
	return nil
}

// NextWake is a monotonic deadline, not a polling interval. New application
// data or authenticated feedback must also wake the owner. Only one owner
// drives a session; no timer per packet, no busy wait.
func (s *Sender) NextWake() time.Duration {
	if s.terminal != nil {
		return s.expiry
	}
	due := s.expiry
	if s.headPN != 0 {
		if at, ok := s.headWake(); ok {
			due = min(due, at)
		}
	}
	if q := s.repairs; q != nil && q.read < q.write {
		due = min(due, max(s.control.next, q.slots[q.read%uint64(len(q.slots))].at))
	}
	if p, at := s.dueFlight(); p != nil {
		due = min(due, p.first+15*time.Second, max(s.control.next, at))
	}
	if !s.hello {
		return s.now
	}
	if s.active && s.countActive() < int(s.control.Window) {
		if s.count > 0 && s.count == s.group {
			return min(due, max(s.now, s.control.next))
		}
		for _, j := range s.jobs {
			if j.pos < j.end {
				return min(due, max(s.now, s.control.next))
			}
		}
	}
	return due
}
func (s *Sender) earlySetupRounds() int {
	if !s.control.opt.RapidProbe {
		return 0
	}
	if s.control.opt.Sustain {
		return 3
	}
	return 2
}

func (s *Sender) lossDue(o *outstanding) time.Duration {
	if s.control.opt.ImpairedPath && o.frame.Kind == Settings && o.retries >= 3 {
		return o.sent + time.Duration(min(800, 160*(o.retries-2)))*time.Millisecond
	}
	// Preserve a reordering margin for gaps, including clocks where a
	// delayed batch of ACKs arrives just after a nominal timeout.
	// Before any unambiguous RTT sample, avoid a spurious loss and
	// congestion collapse on the initial flight.
	if o.frame.Kind == Settings && s.control.MinRTT == 0 {
		if count := s.earlySetupRounds(); count != 0 {
			// Only the 28-byte settings record may be sent on this schedule.
			// No user payload may leave before an actual settings acknowledgement.
			if o.retries < count {
				if s.control.opt.Sustain {
					return o.sent + (16 * time.Millisecond << o.retries)
				}
				return o.sent + time.Duration(o.retries+1)*24*time.Millisecond
			}
			return o.sent + (300 * time.Millisecond << min(3, o.retries-count))
		}
		return o.sent + (300 * time.Millisecond << min(3, o.retries))
	}
	margin := s.control.RTT
	if o.owner != nil && !o.owner.interactive && (s.control.Jitter > s.control.RTT/50 || s.control.opt.Forecast && (s.control.reorderBudget > 0 || s.control.Loss > .02)) {
		margin = margin * 4 / 3
	}
	wait := max(s.control.rto(), margin) << min(3, o.retries)
	if s.control.opt.ImpairedPath && o.frame.Kind == Stream && o.retries > 0 && !s.control.hostBusy && !s.control.conserve {
		// Sparse tails have no later ACKs to trigger gap repair. Keep a
		// measured RTT floor, slow down on silence and retain the 15 s cap.
		tail := max(s.control.rto(), margin)
		if s.control.path.lastAck == 0 || o.sent-s.control.path.lastAck > max(2*tail, 350*time.Millisecond) {
			tail = max(tail, time.Duration(min(650, 125*o.retries))*time.Millisecond)
		}
		wait = min(wait, tail)
	}
	if s.control.opt.Recovery && o.frame.Kind == Stream && s.control.path.lastAck > o.sent {
		// A newly confirmed neighbour proves the return path works. A previous
		// failed attempt need not extend the current tail probe exponentially.
		wait = min(wait, max(s.control.rto(), margin))
	}
	if s.control.opt.ImpairedPath && o.frame.Kind == Stream && o.retries < 3 && s.countActive() <= 8 {
		// A short burst (for example a DNS reply) can end before three
		// later ACKs exist. A few old jitter samples must not stretch this
		// flight by seconds while a peer is still returning timely ACKs.
		// Do not add a copy or increase the flight limit. For silent peers,
		// busy hosts and rising queues retain the normal backoff.
		c := &s.control
		if !c.hostBusy && !c.conserve && c.MinRTT >= 20*time.Millisecond &&
			c.RTT <= c.MinRTT+c.MinRTT/3 && c.path.lastAck != 0 &&
			c.path.lastAck >= o.sent-max(3*c.RTT, 250*time.Millisecond) {
			grace := min(c.RTT/3, max(8*time.Millisecond, 3*c.Jitter))
			wait = min(wait, max(55*time.Millisecond, margin, c.RTT+grace))
		}
	}
	if o.retries == 0 && o.frame.Kind == Stream && o.sent < s.control.floorTrack.retryUntil && s.control.smallLane() && s.countActive() <= 10 {
		wait = max(wait, s.control.floorTrack.retryFloor)
	}
	if o.frame.PN < s.highs[2] {
		if s.control.opt.Recovery {
			// Three distinct higher confirmations are evidence of a gap. Wait for
			// measured jitter, without applying exponential backoff to fresh gaps.
			margin = s.control.RTT + min(s.control.RTT/3, max(2*time.Millisecond, 3*s.control.Jitter))
			// A large gap with fresh higher confirmations on a flat
			// path justifies a nearer deadline, but keep at least the
			// measured base RTT and the smoothed RTT less a tiny margin.
			if s.control.opt.DeepBuffer && s.highs[2]-o.frame.PN > 128 && s.control.MinRTT > 0 && s.control.RTT-s.control.MinRTT <= s.control.MinRTT/8 {
				margin = max(s.control.MinRTT, s.control.RTT-min(4*time.Millisecond, s.control.RTT/20))
				if s.control.opt.ClockPacing && s.control.opt.SparseRing && s.control.Window >= 512 {
					// Enough independent storage to tolerate short reordering bursts.
					margin = s.control.RTT + min(3*time.Millisecond, max(time.Millisecond, 2*s.control.Jitter))
					c := &s.control
					if c.opt.Sustain && c.opt.Cohorts && !c.hostBusy && !c.conserve && c.meter.next > o.frame.PN/64 && c.path.lastAck > o.sent && c.Loss < .26 {
						// The entire confirmation word already aged out. Keep
						// a full measured round in case of long reordering.
						margin = max(c.RTT, c.MinRTT)
					}
				}
			}
		}
		wait = min(wait, margin)
	}
	if o.slow > 0 {
		wait = max(wait, min(1200*time.Millisecond, max(s.control.MinRTT, s.control.RTT, 40*time.Millisecond)<<o.slow))
	}
	return o.sent + wait
}

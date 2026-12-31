package fusion

import (
	t "github.com/ace3559798514-stack/ace-tunnel/transport"
	"time"
)

type lane struct {
	s                        *t.Sender
	due                      time.Duration
	ids                      []uint32
	rr                       int
	queued                   int
	sent, retried, confirmed uint64
}

func (p *lane) activate(now time.Duration, i, k, slotBlocks int) error {
	// A single independent association need not reserve the capacity
	// of an entire three-path aggregate for every sender. Retain headroom
	// for RTT variation, retransmission and selective ACK gaps.
	slots := [4]int{96, 56, 36, 24}
	if i != 0 {
		slots = [4]int{84, 48, 32, 24}
	}
	if k < 0 || k > len(slots) {
		return t.ErrState
	}
	if slotBlocks >= 8 && slotBlocks <= 96 && k == 1 {
		slots[0] = slotBlocks
	}
	for len(p.ids) < k {
		id, e := p.s.Begin(now, slots[len(p.ids)]*48*t.Payload, false)
		if e != nil {
			return e
		}
		p.ids = append(p.ids, id)
	}
	p.due = 0
	return nil
}

func (p *lane) measure() (int, time.Duration, uint64, uint64) {
	n := p.s.ConfirmedBytes()
	bytes := n - p.confirmed
	count, retry := p.s.Stats.Sent-p.sent, p.s.Stats.Retransmits-p.retried
	p.confirmed, p.sent, p.retried = n, p.s.Stats.Sent, p.s.Stats.Retransmits
	m := p.s.Model()
	return int(bytes), max(0, m.RTT-m.MinRTT), count, retry
}

// Borrow a single scheduling quantum. A slow association continues draining
// its records but cannot hold up independent pacing on a healthy one.
func (p *lane) quota(k int) (uint32, int) {
	if k == 0 {
		return 0, 0
	}
	allowance := queueBudget(k, p.s.Model()) - (p.queued - int(p.s.ConfirmedBytes()/t.Payload))
	if allowance <= 0 {
		return 0, 0
	}
	for range k {
		id := p.ids[p.rr%k]
		p.rr = (p.rr + 1) % k
		if n := p.s.Credit(id) / t.Payload; n > 0 {
			return id, min(n, allowance, quantum)
		}
	}
	return 0, 0
}

// At a two-record congestion window, 50 queued records cost 25 round trips
// before a new DNS open or TLS flight can even get to the wire. Let the mux
// apply backpressure earlier in recovery. Leave startup and bulk unchanged.
func queueBudget(k int, m t.Model) int {
	budget := min(5376, max(2*k*quantum, int(1.55*m.Window)))
	if m.MinRTT > 0 && m.Window < 24 {
		return min(budget, max(4, int(2*m.Window)+2))
	}
	return budget
}

// A SYN, window update, small DNS request and FIN are ordinary bytes on
// this ordered link. Combine already queued tiny writes into one record.
// Never wait to fill a record, fragment a bulk write, or change byte order.
func coalesceReady(front *chunk, offset int, in <-chan *chunk) *chunk {
	if front.n-offset >= useful || len(in) == 0 {
		return nil
	}
	for range 12 {
		select {
		case next := <-in:
			if next == nil {
				return nil
			}
			if next.n > useful-(front.n-offset) || next.n > len(front.data)-front.n {
				return next
			}
			front.n += copy(front.data[front.n:], next.data[:next.n])
			chunks.Put(next)
		default:
			return nil
		}
	}
	return nil
}

type scheduler struct {
	lanes                   []lane
	plan                    t.DownloadPlan
	model                   *t.DownloadAdvisor
	last, next, previousCPU time.Duration
	sent, read              uint64
	cursor                  int
	loadDue                 time.Duration
	hostBusy                bool
}

func (s *scheduler) apply(now time.Duration, p t.DownloadPlan, h Hooks) error {
	for i := range s.lanes {
		if e := s.lanes[i].activate(now, i, p[i], h.SlotBlocks); e != nil {
			return e
		}
	}
	if h.Plan != nil {
		h.Plan(p)
	}
	s.plan = p
	return nil
}

// The throughput model skips sparse flows. Check pressure on their active
// send loop as well, including the first packet and the wake after an idle.
func (s *scheduler) checkPressure(now time.Duration, h Hooks) {
	if h.Busy == nil || now < s.loadDue {
		return
	}
	s.loadDue = now + 100*time.Millisecond
	busy := h.Busy()
	if busy != s.hostBusy {
		s.hostBusy = busy
		for i := range s.lanes {
			s.lanes[i].s.SetHostBusy(busy)
			s.lanes[i].due = 0
		}
	}
}

func (s *scheduler) sample(now time.Duration, h Hooks) error {
	ev := t.DownloadEvidence{At: now, Span: now - s.last, Busy: s.hostBusy}
	var sent, retry uint64
	for i := range s.lanes {
		p := &s.lanes[i]
		p.due = 0
		progress, q, n, r := p.measure()
		if s.plan[i] > 0 {
			ev.Bytes[i] = progress
			ev.Queue = max(ev.Queue, q)
			sent += n
			retry += r
		}
	}
	ev.Retry = float64(retry) / float64(max(1, sent))
	if h.CPUTime != nil {
		cpu := h.CPUTime()
		if s.previousCPU > 0 && cpu > s.previousCPU {
			ev.CPU = cpu - s.previousCPU
		}
		s.previousCPU = cpu
	}
	first := s.last == 0
	s.last = now
	s.next = now + 900*time.Millisecond
	if first && !ev.Busy {
		return nil
	}
	next, _ := s.model.Observe(ev)
	if next == s.plan {
		return nil
	}
	s.last = 0
	if next.Lanes() <= s.plan.Lanes() {
		s.next = now + 450*time.Millisecond
	}
	return s.apply(now, next, h)
}

func (s *scheduler) accept(now time.Duration, msg notice) error {
	if msg.data[0] == creditTag {
		end := be.Uint64(msg.data[1:])
		if end > s.sent {
			return t.ErrFrame
		}
		s.read = max(s.read, end)
		return nil
	}
	p := &s.lanes[msg.i]
	p.due = 0
	return p.s.Feedback(now, msg.data[:msg.n])
}

func (s *scheduler) enqueue(now time.Duration, src []byte) (int, error) {
	if s.sent-s.read >= window {
		return 0, nil
	}
	for range s.lanes {
		i := s.cursor
		s.cursor = (s.cursor + 1) % len(s.lanes)
		p := &s.lanes[i]
		id, count := p.quota(s.plan[i])
		count = min(count, window-int(s.sent-s.read), (len(src)+useful-1)/useful)
		if count == 0 {
			continue
		}
		used := min(count*useful, len(src))
		if e := p.s.AppendNumbered(now, id, s.sent, src[:used]); e != nil {
			return 0, e
		}
		p.queued += count
		p.due = 0
		s.sent += uint64(count)
		return used, nil
	}
	return 0, nil
}

func (l *Link) send() error {
	ceiling := l.hooks.StreamLimit
	if ceiling < 1 || ceiling > 4 {
		ceiling = 4
	}
	s := scheduler{lanes: make([]lane, len(l.paths)), model: t.NewDownloadAdvisor(len(l.paths), ceiling), next: 450 * time.Millisecond}
	for i := range s.lanes {
		opt := t.FusedLane()
		opt.ImpairedPath = l.hooks.Recovering
		s.lanes[i].s = t.NewSender(opt, lifetime)
	}
	if e := s.apply(0, s.model.Plan(), l.hooks); e != nil {
		return e
	}
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	var front, ahead *chunk
	defer func() {
		if front != nil {
			chunks.Put(front)
		}
		if ahead != nil {
			chunks.Put(ahead)
		}
	}()
	var offset int
	var saved notice
	var haveNotice, returnCredit bool
	var armed time.Duration
	var ask time.Duration
	var begin int
	var credit [9]byte
	credit[0] = creditTag
	for {
		if l.ctx.Err() != nil {
			return l.ctx.Err()
		}
		now := time.Since(l.start)
		if now >= lifetime {
			return t.ErrExpired
		}
		if haveNotice {
			if e := s.accept(now, saved); e != nil {
				return e
			}
			haveNotice = false
		}
		if !returnCredit {
			select {
			case <-l.consume:
				returnCredit = true
			default:
			}
		}
		if returnCredit {
			be.PutUint64(credit[1:], l.delivered.Load())
			if _, e := l.paths[0].Write(credit[:]); e != nil {
				return e
			}
			returnCredit = false
		}
	drain:
		for range 48 {
			select {
			case msg := <-l.notices:
				if e := s.accept(now, msg); e != nil {
					return e
				}
			default:
				break drain
			}
		}
		for range 16 {
			if front == nil {
				select {
				case front = <-l.upload:
				default:
				}
				if front == nil {
					break
				}
			}
			if ahead == nil {
				ahead = coalesceReady(front, offset, l.upload)
			}
			used, e := s.enqueue(now, front.data[offset:front.n])
			if e != nil {
				return e
			}
			if used == 0 {
				break
			}
			if l.hooks.ClientUpload {
				l.unassigned.Add(-int64(used))
			}
			offset += used
			if offset == front.n {
				chunks.Put(front)
				front, ahead = ahead, nil
				offset = 0
			}
		}
		busy := front != nil || s.sent > s.read && s.sent-s.read >= window/32
		s.checkPressure(now, l.hooks)
		if now >= s.next && (busy || s.plan.Count() > 1 || len(l.upload) > 0) {
			if e := s.sample(now, l.hooks); e != nil {
				return e
			}
		}
		wake := time.Duration(lifetime)
		if busy || s.plan.Count() > 1 {
			wake = min(wake, s.next)
		}
		for k := range s.lanes {
			i := (begin + k) % len(s.lanes)
			p := &s.lanes[i]
			if now >= p.due {
				if _, e := p.s.WritePackedDue(now, l.paths[i].WriteApplicationBatch); e != nil {
					return e
				}
				p.due = p.s.NextWake()
			}
			wake = min(wake, p.due)
		}
		begin = (begin + 1) % len(s.lanes)
		if front != nil && s.sent-s.read >= window {
			if ask <= now {
				if _, e := l.paths[0].Write([]byte{requestTag}); e != nil {
					return e
				}
				ask = now + 250*time.Millisecond
			}
			wake = min(wake, ask)
		}
		in := l.upload
		if front != nil {
			in = nil
		}
		// The sender owns both input queues. Process already-ready work
		// without arming an immediate timer or boxing the next ACK.
		if len(l.notices) > 0 || len(in) > 0 || len(l.consume) > 0 {
			continue
		}
		wait := wake - time.Since(l.start)
		if wait <= 0 {
			continue
		}
		if armed != wake {
			timer.Reset(wait)
			armed = wake
		}
		select {
		case <-l.ctx.Done():
			return l.ctx.Err()
		case saved = <-l.notices:
			haveNotice = true
		case front = <-in:
		case <-l.consume:
			returnCredit = true
		case <-timer.C:
			armed = 0
		}
	}
}

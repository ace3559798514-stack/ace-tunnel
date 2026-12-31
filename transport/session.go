package transport

import (
	"errors"
	"sync/atomic"
	"time"
)

// Budget is shared by all sessions on one process. Reserve worst-case
// application send and reorder bytes, not the process's total RSS.
type Budget struct{ held atomic.Int64 }

const PayloadBudget = 48 << 20
const reserve = MaxQueued + MaxReorder

func (b *Budget) InUse() int64 { return b.held.Load() }
func (b *Budget) take(cost int64) bool {
	for {
		n := b.held.Load()
		if n+cost > PayloadBudget {
			return false
		}
		if b.held.CompareAndSwap(n, n+cost) {
			return true
		}
	}
}

var ErrCutoff = errors.New("emergency cutoff")
var ErrRevoked = errors.New("session revoked")
var ErrClosed = errors.New("closed session")

// Binding and lease updates are local inputs from the authenticated policy
// owner. Never parse these from peer-supplied frames or infer them from CPU.
type Binding struct{ Device, Generation uint64 }
type Lease struct {
	Binding
	Revision uint64
	Until    time.Duration
	Revoked  bool
}
type Pressure uint8

const (
	Normal Pressure = iota
	Conserve
	Cutoff
)

// The outer service is responsible for existing rate caps and cutoff hold
// time. A missing reading is not proof of either recovery or revocation.
func Classify(cpu float64, previous Pressure) Pressure {
	if !(cpu >= 0 && cpu <= 100) {
		return previous
	}
	if cpu >= 98 {
		return Cutoff
	}
	if cpu >= 90 {
		return Conserve
	}
	return Normal
}

// Session is owned by one event loop per endpoint. All times refer to a
// common monotonic clock. Call Close on disposal, even on socket failure.
type Session struct {
	budget   *Budget
	reserved int64
	tx       *Sender
	rx       *Receiver
	lease    Lease
	last     time.Duration
	pressure Pressure
	terminal error
}
type Snapshot struct {
	Sent, Received Stats
	Pressure       Pressure
	Model          Model
	LeaseUntil     time.Duration
}

type Role uint8

const (
	Client Role = iota + 1
	Server
)

func NewSession(b *Budget, l Lease, now time.Duration, role Role) (*Session, error) {
	return newSession(b, l, now, role, Efficient())
}

// NewWideSession reserves twice the payload credit, from the same process
// budget. Select it only after both sides agree on the larger limit.
func NewWideSession(b *Budget, l Lease, now time.Duration, role Role) (*Session, error) {
	return newSession(b, l, now, role, Wide())
}
func newSession(b *Budget, l Lease, now time.Duration, role Role, o Options) (*Session, error) {
	if role != Client && role != Server {
		return nil, ErrState
	}
	if b == nil || l.Device == 0 || l.Generation == 0 || l.Revision == 0 || now < 0 {
		return nil, ErrState
	}
	if l.Revoked {
		return nil, ErrRevoked
	}
	if l.Until <= now {
		return nil, ErrExpired
	}
	cost := int64(o.capacity() + o.sendCapacity())
	if !b.take(cost) {
		return nil, ErrFull
	}
	s := &Session{budget: b, reserved: cost, lease: l, last: now, tx: NewSender(o, l.Until), rx: NewReceiver(o, l.Until)}
	s.tx.even = role == Server
	s.rx.even = role == Client
	return s, nil
}
func (s *Session) Stats() Snapshot {
	return Snapshot{s.tx.Stats, s.rx.Stats, s.pressure, s.tx.Model(), s.lease.Until}
}
func (s *Session) stop(e error) error {
	if s.terminal == nil {
		s.terminal = e
		*s.tx = Sender{Stats: s.tx.Stats, terminal: e}
		*s.rx = Receiver{Stats: s.rx.Stats, terminal: e}
		s.budget.held.Add(-s.reserved)
	}
	return s.terminal
}
func (s *Session) Close() { s.stop(ErrClosed) }
func (s *Session) check(now time.Duration) error {
	if s.terminal != nil {
		return s.terminal
	}
	if now < s.last {
		return ErrState
	}
	s.last = now
	if now >= s.lease.Until {
		return s.stop(ErrExpired)
	}
	return nil
}
func (s *Session) Renew(now time.Duration, l Lease) error {
	if e := s.check(now); e != nil {
		return e
	}
	if l.Binding != s.lease.Binding || l.Revision <= s.lease.Revision {
		return ErrState
	}
	if l.Revoked {
		return s.stop(ErrRevoked)
	}
	if l.Until <= now {
		return s.stop(ErrExpired)
	}
	if e := s.tx.Renew(now, l.Until); e != nil {
		return s.stop(e)
	}
	if e := s.rx.Renew(now, l.Until); e != nil {
		return s.stop(e)
	}
	s.lease = l
	return nil
}

// Soft pressure changes only optional work. It cannot clear the lease,
// manufacture a renewal or reset transport state. Control remains callable.
func (s *Session) SetPressure(now time.Duration, p Pressure) error {
	if e := s.check(now); e != nil {
		return e
	}
	if p > Cutoff {
		return ErrState
	}
	s.pressure = p
	if p == Cutoff {
		return s.stop(ErrCutoff)
	}
	s.tx.control.conserve = p == Conserve
	if p == Conserve {
		s.tx.control.resetFloorEvidence()
		s.tx.control.ActiveFlows = 1
	}
	return nil
}

// OpenStream uses one finite immutable object per flow in this prototype.
// Do not reuse its backing buffer until Drained or Close.
func (s *Session) OpenStream(now time.Duration, b []byte, interactive bool) (uint32, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	return s.tx.EnqueueBorrowed(b, interactive, false)
}
func (s *Session) SendDatagram(now time.Duration, b []byte) (uint32, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	return s.tx.Enqueue(b, true, true)
}
func (s *Session) Drained() bool { return s.tx.Done() }

// Input takes one already authenticated record. Call Poll after a batch of
// at most MaxBatch records. Delivery must not re-enter this session.
func (s *Session) Input(now time.Duration, b []byte, sink Delivery) error {
	if e := s.check(now); e != nil {
		return e
	}
	var e error
	if len(b) >= 2 && (b[1] == Ack || b[1] == AckMask) {
		e = s.tx.Feedback(now, b)
	} else {
		e = s.rx.Input(now, b, sink)
	}
	if e != nil {
		return s.stop(e)
	}
	return nil
}

// InputBatch consumes at most eight authenticated records per event. Eight
// also leaves room for recovered shards and a pending ACK. Inputs are
// borrowed only during the call. Poll before accepting another batch.
func (s *Session) InputBatch(now time.Duration, records [][]byte, sink Delivery) (int, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	if len(records) > MaxBatch/2 {
		return 0, ErrFull
	}
	for i, b := range records {
		if e := s.Input(now, b, sink); e != nil {
			return i, e
		}
	}
	return len(records), nil
}

func (s *Session) Poll(now time.Duration, out []*Packet) (int, error) {
	if e := s.check(now); e != nil {
		return 0, e
	}
	if len(out) == 0 {
		return 0, nil
	}
	limit := MaxBatch
	if s.tx.control.opt.Wide && !s.tx.control.conserve {
		limit = MaxWideBatch
	}
	out = out[:min(len(out), limit)]
	n := 0
	if a := s.rx.AckDue(now); a != nil {
		out[0] = a
		n++
	}
	m, e := s.tx.Poll(now, out[n:])
	if e != nil {
		for _, p := range out[:n+m] {
			p.Release()
		}
		return 0, s.stop(e)
	}
	return n + m, nil
}
func (s *Session) NextWake() (time.Duration, bool) {
	if s.terminal != nil {
		return 0, false
	}
	return min(s.tx.NextWake(), s.rx.NextWake()), true
}

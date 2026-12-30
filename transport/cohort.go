package transport

import (
	"math/bits"
	"time"
)

// Finalize aligned ACK words only after all normal redundant reports for
// that word have had a chance to arrive. This measures absent confirmations,
// not physical packet loss. Large ACK blackouts cost constant work.
type cohortMeter struct {
	next           uint64
	width, missing uint64
}

func (s *Sender) ageMasks(high uint64) {
	m := &s.control.meter
	if high < maskWords || high-maskWords < m.next {
		return
	}
	stop := high - maskWords + 1
	if stop-m.next > uint64(len(s.confirmed)) {
		skipped := stop - m.next - uint64(len(s.confirmed))
		m.width += skipped * 64
		m.missing += skipped * 64
		m.next += skipped
	}
	for m.next < stop {
		w := s.confirmed[m.next%uint64(len(s.confirmed))]
		received := 0
		if w.number == m.next {
			received = bits.OnesCount64(w.mask)
		}
		if s.observeWord != nil {
			mask := uint64(0)
			if w.number == m.next {
				mask = w.mask
			}
			s.observeWord(m.next, mask)
		}
		n := 64
		if m.next == 0 {
			n--
		} // PN zero is reserved
		m.width += uint64(n)
		m.missing += uint64(n - received)
		m.next++
	}
}

// ObserveMasks reports aged confirmation words to a synchronous,
// nonreentrant measurement callback. Missing bits are not proof of loss.
func (s *Sender) ObserveMasks(fn func(uint64, uint64)) { s.observeWord = fn }

// Trace rows: end, duration, floor (microseconds); old and new flight;
// delivered, declared losses, sampled PN count, missing confirmations, queue.
type RoundSample [10]int64

func (s *Sender) ObserveRounds(cb func(RoundSample)) { s.control.observe = cb }
func (c *controller) reportRound(now, elapsed time.Duration, old float64, queued bool) {
	p := &c.path
	m := &c.meter
	if c.observe != nil {
		detail := RoundSample{now.Microseconds(), elapsed.Microseconds(), p.floor.Microseconds(), int64(old), int64(c.Window), int64(p.delivered), int64(p.drops), int64(m.width), int64(m.missing)}
		if queued {
			detail[9] = 1
		}
		c.observe(detail)
	}
	m.width = 0
	m.missing = 0
}

// FeedbackSnapshot is read synchronously by the optional laboratory observer.
// Current RTT, minimum RTT (us), sample count, effective pacing and trial guard
// (packets/s), consecutive neutral rounds, hold, and host pressure. It neither
// samples the network nor changes the controller.
func (s *Sender) FeedbackSnapshot() [8]int64 {
	c := &s.control
	busy := int64(0)
	if c.hostBusy {
		busy = 1
	}
	return [8]int64{c.RTT.Microseconds(), c.MinRTT.Microseconds(), int64(c.path.samples),
		int64(c.clock.pace), int64(c.clock.trial.ceiling), int64(max(0, c.clock.trial.jitter-1)),
		int64(c.clock.trial.hold), busy}
}

// DualSnapshot exposes the number of accepted intervals on this active
// estimate, measured offered and useful records/s, number of timely
// samples in the current feedback interval, and pressure hold.
func (s *Sender) DualSnapshot() [5]int64 {
	c := &s.control
	if !c.clock.dual {
		return [5]int64{}
	}
	d := &c.dual
	return [5]int64{int64(d.turns), int64(d.offer), int64(d.useful), int64(d.early), int64(d.hold)}
}

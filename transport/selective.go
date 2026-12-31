package transport

import (
	"math/bits"
	"time"
)

// Eight aligned words acknowledge at least the most recent 449 transmissions.
// Word 0 contains the largest PN; bit b corresponds to PN%64 == b.
// Wire coordinates are absolute and can never confirm an unseen gap.
const maskWords = 8

type ackWord struct{ number, mask uint64 }

func validMask(f Frame) bool {
	if f.Flow != 0 || f.Flags > 1 || f.Offset == 0 || len(f.Data) != ackBitsBytes+int(f.Flags)*arrivalBytes {
		return false
	}
	if f.Flags == 1 {
		n := be.Uint64(f.Data[ackBitsBytes+8:])
		if n == 0 || n > f.Offset || be.Uint64(f.Data[ackBitsBytes:]) > uint64((time.Duration(1<<63-1)).Microseconds()) {
			return false
		}
	}
	hi := f.Offset >> 6
	if be.Uint64(f.Data)>>(f.Offset&63) != 1 {
		return false
	}
	if hi < maskWords && be.Uint64(f.Data[8*hi:])&1 != 0 {
		return false
	}
	if hi < maskWords-1 {
		for _, b := range f.Data[8*(hi+1) : ackBitsBytes] {
			if b != 0 {
				return false
			}
		}
	}
	return true
}

func (r *Receiver) maskACK() *Packet {
	top := r.window.top
	hi := top >> 6
	for _, pn := range r.pending {
		// Send range feedback for reordered records outside the current bitmap.
		if pn > top || hi-pn/64 >= maskWords {
			return nil
		}
	}
	var data [ackBitsBytes + arrivalBytes]byte
	for j := uint64(0); j < maskWords && j <= hi; j++ {
		word := r.window.bits[(hi-j)%(history/64)]
		// The remainder of the history word can contain stale bits after wrap.
		if j == 0 {
			word &= (uint64(1) << (top%64 + 1)) - 1
		}
		be.PutUint64(data[j*8:], word)
	}
	r.seq++
	r.pending = r.pending[:0]
	f := Frame{Kind: AckMask, PN: r.seq, Offset: top, Data: data[:ackBitsBytes]}
	if r.opt.arrivalEnabled() {
		f.Flags = 1
		f.Data = data[:]
		be.PutUint64(data[ackBitsBytes:], uint64(r.now.Microseconds()))
		be.PutUint64(data[ackBitsBytes+8:], r.Stats.Received)
	}
	p := packet(f)
	r.Stats.ACKs++
	r.Stats.ACKBytes += uint64(p.n)
	return p
}

func (s *Sender) applyMask(now time.Duration, f Frame) {
	high := f.Offset >> 6
	if s.control.opt.Cohorts || s.control.observe != nil {
		s.ageMasks(high)
	}
	var sample, sentAtEdge time.Duration
	var cleanRTT, lateAge time.Duration
	count, size := 0, 0
	fresh := 0
	var proof time.Duration
	// Take one sample, from the newest unambiguous observation.
	for j := uint64(0); j < maskWords && j <= high; j++ {
		number := high - j
		bitmap := be.Uint64(f.Data[j*8:])
		word := &s.confirmed[number%uint64(len(s.confirmed))]
		if word.number == number {
			bitmap &^= word.mask
			word.mask |= bitmap
		} else if number > word.number {
			*word = ackWord{number, bitmap}
		}
		for bitmap != 0 {
			bit := 63 - bits.LeadingZeros64(bitmap)
			bitmap &^= uint64(1) << bit
			pn := number*64 + uint64(bit)
			o := s.activeAt(pn)
			if o == nil && len(s.aliases) > 0 {
				o = s.aliases[pn]
				if o != nil {
					s.Stats.LateACKs++
				}
			}
			if o == nil {
				continue
			}
			if o.frame.Kind == Settings {
				s.active = true
			}
			if s.rejoin.fence != 0 && pn > s.rejoin.fence && o.frame.PN == pn && o.frame.Kind == Stream && !o.redundant &&
				(!s.rejoin.debt || (o.retries > 0 && s.timelyBacklog(now-o.sent))) {
				fresh++
				if proof == 0 {
					proof = now - o.sent
				}
			}
			if s.control.opt.DualClock && pn == f.Offset && s.canTime(o, pn) {
				sentAtEdge = o.sent
			}
			if sample == 0 && s.canTime(o, pn) {
				sample = now - o.sent
				if o.retries == 0 && o.frame.Kind == Stream {
					cleanRTT = sample
				}
			} else if o.retries == 1 && !o.redundant && o.frame.Kind == Stream && pn == o.priorPN[0] {
				lateAge = now - o.first
			}
			if s.control.conserve {
				s.control.ack(now, Header+len(o.frame.Data))
			} else {
				count++
				size += Header + len(o.frame.Data)
			}
			s.pop(o)
			s.finish(o)
			if pn > s.highs[2] {
				for k, v := range s.highs {
					if pn > v {
						copy(s.highs[k+1:], s.highs[k:])
						s.highs[k] = pn
						break
					}
				}
			}
		}
	}
	if count != 0 {
		if f.Flags == 1 && s.control.opt.arrivalEnabled() && !s.control.hostBusy && !s.control.conserve {
			a := arrivalPoint{seq: f.PN, us: be.Uint64(f.Data[ackBitsBytes:]), unique: be.Uint64(f.Data[ackBitsBytes+8:]), high: f.Offset, at: now}
			if s.control.opt.DualClock {
				s.control.dual.observe(a, sentAtEdge, count)
			} else {
				s.control.arrival.observe(a, s.control.RTT)
			}
		}
		s.rejoinACK(now, count, fresh, proof)
		// At two outstanding records the ACK that ends the round can be
		// the only timing sample. Charge it to this delivery, exactly once.
		if s.control.opt.ProbeSparse && s.control.opt.RetryClock && s.control.Window < 32 && !s.control.conserve {
			s.control.smallAck.current = sample
			if sample > 0 {
				s.control.sample(sample)
				sample = 0
			}
		} else {
			s.control.smallAck = smallAckEvidence{}
		}
		s.control.ackCount(now, count, size)
		s.restoreCredit()
		if s.control.opt.IndependentPath && s.control.Window <= 10 && s.countActive()+count <= 10 {
			if lateAge > 0 {
				s.control.lateOriginal(now, lateAge)
			}
			s.control.observeFloor(now, cleanRTT)
		} else if s.control.floorTrack.count != 0 || s.control.floorTrack.lateAt != 0 {
			s.control.resetFloorEvidence()
		}
	}
	if sample > 0 {
		s.control.sample(sample)
	}
}

// Diagnostic for a single, noninteractive ring-fed stream. 0 includes pacing,
// idle, tail and initial settings waits; 1 is ring head blocking; 2 is flight.
func (s *Sender) Blocked() int {
	if !s.active || len(s.jobs) != 1 {
		return 0
	}
	if s.countActive() >= int(s.control.Window) {
		return 2
	}
	j := s.jobs[0]
	if !j.final && j.pos == j.end {
		return 1
	}
	return 0
}

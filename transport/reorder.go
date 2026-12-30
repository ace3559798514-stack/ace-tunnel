package transport

// Stream offsets are aligned to Payload. Admission in deliver guarantees that
// all buffered offsets belong to [next,next+capacity). In the sparse profile
// capacity is a whole number of slots. Two live offsets of a single stream
// can therefore never alias the same slot. Promote at most one stream per
// receiver. Ordinary short and interleaved flows keep their compact maps.
const promoteBacklog = 128

func (j *inbound) lookup(off uint64) (fragment, bool) {
	if j.ring != nil {
		v := j.ring[off/Payload%uint64(len(j.ring))]
		return v, v.data != nil
	}
	v, ok := j.pending[off]
	return v, ok
}
func (j *inbound) remove(off uint64) {
	if j.ring != nil {
		j.ring[off/Payload%uint64(len(j.ring))] = fragment{}
	} else {
		delete(j.pending, off)
	}
	j.queued--
}
func (r *Receiver) store(j *inbound, off uint64, v fragment) {
	if j.ring == nil && r.opt.sparse() && j.queued >= promoteBacklog && r.owner == nil {
		if r.ring == nil {
			r.ring = make([]fragment, SparseBytes/Payload)
		}
		j.ring = r.ring
		r.owner = j
		for k, p := range j.pending {
			j.ring[k/Payload%uint64(len(j.ring))] = p
		}
		j.pending = nil
	}
	if j.ring == nil {
		j.pending[off] = v
	} else {
		j.ring[off/Payload%uint64(len(j.ring))] = v
	}
	j.queued++
	// A past, drained fragment ends at or before next, so retaining the high
	// mark still permits every legal FIN and costs O(1) even on a big gap.
	j.high = max(j.high, off+uint64(len(v.data)))
}

// Only full records enter the slab cache. Grow lazily by at most 64 slots;
// an idle or in-order stream reserves no slabs. No cache spans sessions.
func (r *Receiver) copyFragment(src []byte) []byte {
	if !r.opt.DeepBuffer || len(src) != Payload {
		return append([]byte(nil), src...)
	}
	if len(r.freeFragments) == 0 {
		count := 1
		if r.opt.sparse() {
			count = min(64, SparseBytes/Payload-r.created)
			if count <= 0 {
				return nil
			}
			r.created += count
		}
		slab := make([]byte, count*Payload)
		for i := 0; i < count; i++ {
			base := i * Payload
			r.freeFragments = append(r.freeFragments, slab[base:base+Payload:base+Payload])
		}
	}
	i := len(r.freeFragments) - 1
	dst := r.freeFragments[i]
	r.freeFragments[i] = nil
	r.freeFragments = r.freeFragments[:i]
	copy(dst, src)
	return dst
}
func (r *Receiver) reclaim(src []byte) {
	if !r.opt.DeepBuffer || len(src) != Payload || cap(src) != Payload {
		return
	}
	if r.opt.sparse() || len(r.freeFragments) < 2048 {
		r.freeFragments = append(r.freeFragments, src)
	}
}

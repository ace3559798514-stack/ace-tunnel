package transport

// Both peers negotiate the virtual byte limit. At most 16 MiB of sender
// payload and 31.25 MiB of pending receiver payload in the sparse profile.
// Acknowledgement returns actual storage immediately; only the contiguous
// prefix gives permission to *advance* the logical right edge.
const SparseBytes = ((32000 << 10) / (2 * Payload)) * (2 * Payload)

func Sparse() Options          { o := Indexed(); o.SparseRing = true; return o }
func (o Options) sparse() bool { return o.Wide && o.DeepBuffer && o.MaskACK && o.SparseRing }
func (o Options) sendCapacity() int {
	if o.sparse() {
		return 16 << 20
	}
	return o.capacity()
}

type slotMap struct {
	offsets []uint16
	free    []uint16
}

func (j *job) prepareSparse(n int) {
	table := &slotMap{offsets: make([]uint16, n), free: make([]uint16, len(j.records))}
	for k := range table.free {
		table.free[k] = uint16(len(table.free) - 1 - k)
	}
	j.sparse = table
}
func (j *job) reserveSlot(off int) *Packet {
	if j.sparse == nil {
		return j.slot(off)
	}
	u := j.sparse
	i := len(u.free) - 1
	v := u.free[i]
	u.free = u.free[:i]
	u.offsets[off/Payload%len(u.offsets)] = v
	return &j.records[v]
}
func (j *job) releaseSlot(off int) {
	if u := j.sparse; u != nil {
		id := off / Payload % len(u.offsets)
		u.free = append(u.free, u.offsets[id])
		u.offsets[id] = ^uint16(0)
	}
}
func (j *job) slot(off int) *Packet {
	if j.sparse != nil {
		return &j.records[j.sparse.offsets[off/Payload%len(j.sparse.offsets)]]
	}
	return &j.records[(off/Payload)%len(j.records)]
}

package media

import "sync/atomic"

// History is a ring of recently forwarded packets, indexed by sequence
// number. There is one per track layer and it is shared by every viewer and
// downstream node, so retransmission memory does not grow with the audience.
// One goroutine writes; any number may read.
type History struct {
	slots []atomic.Pointer[Packet]
	mask  uint16
}

// NewHistory returns a history holding size packets. Size must be a power of
// two no larger than 32768.
func NewHistory(size int) *History {
	return &History{slots: make([]atomic.Pointer[Packet], size), mask: uint16(size - 1)}
}

func (h *History) Put(p *Packet) {
	h.slots[p.Header.SequenceNumber&h.mask].Store(p)
}

// Get returns the packet with the given sequence number and SSRC, or nil if
// it has been overwritten or was never seen.
func (h *History) Get(seq uint16, ssrc uint32) *Packet {
	p := h.slots[seq&h.mask].Load()
	if p == nil || p.Header.SequenceNumber != seq || p.Header.SSRC != ssrc {
		return nil
	}
	return p
}

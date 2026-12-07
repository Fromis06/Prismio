package models

import (
	"sync/atomic"

	"my-cdc/internal/pb"
)

// SharedEventBag wraps an event slice (and optional pre-decoded rows) with a
// reference counter so underlying slices return to their pools only after all
// consumers finish processing them.
type SharedEventBag struct {
	Events   []*pb.ChangeEvent
	Decoded  []DecodedRow
	refCount atomic.Int32
}

// NewSharedEventBag creates a new shared bag with an initial reference count.
func NewSharedEventBag(events []*pb.ChangeEvent, count int32) *SharedEventBag {
	bag := &SharedEventBag{
		Events: events,
	}
	bag.refCount.Store(count)
	return bag
}

// NewSharedDecodedEventBag creates a shared bag carrying both ChangeEvent
// metadata and pre-decoded sorted columns to skip JSON marshal/unmarshal.
func NewSharedDecodedEventBag(events []*pb.ChangeEvent, decoded []DecodedRow, count int32) *SharedEventBag {
	bag := &SharedEventBag{
		Events:  events,
		Decoded: decoded,
	}
	bag.refCount.Store(count)
	return bag
}

// Done signals that a consumer has finished with the bag.
// It clears element references before returning slices to pools so the GC can
// promptly reclaim event payloads instead of pinning them in sync.Pool.
func (b *SharedEventBag) Done() {
	if b.refCount.Add(-1) == 0 {
		if b.Events != nil {
			clear(b.Events)
			ChangeEventBagPool.Put(b.Events[:0])
			b.Events = nil
		}
		if b.Decoded != nil {
			clear(b.Decoded)
			DecodedRowBagPool.Put(b.Decoded[:0])
			b.Decoded = nil
		}
	}
}

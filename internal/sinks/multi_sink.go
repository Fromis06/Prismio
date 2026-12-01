package sinks

import (
	"log/slog"
	"my-cdc/internal/models"
	"my-cdc/internal/pb"
)

// [Pattern: Broadcast / Pub-Sub] MultiSink copies and broadcasts event bags to multiple destinations.

type MultiSink struct {
	pipelines []Pipeline
}

type nonBlockingWriter interface {
	TryWriteShared(bag *models.SharedEventBag) bool
}

type decodedSupportChecker interface {
	SupportsDecoded() bool
}

func NewMultiSink() *MultiSink {
	return &MultiSink{pipelines: make([]Pipeline, 0)}
}

// AddPipeline adds a child pipeline to the list to receive data.
func (m *MultiSink) AddPipeline(p Pipeline) {
	m.pipelines = append(m.pipelines, p)
}

// SupportsDecoded reports whether every registered pipeline can consume
// pre-decoded rows directly without requiring JSON-encoded ChangeEvent payloads.
func (m *MultiSink) SupportsDecoded() bool {
	if len(m.pipelines) == 0 {
		return false
	}
	for _, p := range m.pipelines {
		checker, ok := p.(decodedSupportChecker)
		if !ok || !checker.SupportsDecoded() {
			return false
		}
	}
	return true
}

// TunablePipelines returns all currently active child pipelines that expose
// per-sink adaptive tuning controls.
func (m *MultiSink) TunablePipelines() []TunablePipeline {
	result := make([]TunablePipeline, 0, len(m.pipelines))
	for _, p := range m.pipelines {
		if !p.IsActive() {
			continue
		}
		if tp, ok := p.(TunablePipeline); ok {
			result = append(result, tp)
		}
	}
	return result
}

// PendingEvents returns the HIGHEST backpressure level among active child pipelines.
// The system is only as fast as its slowest sink.
func (m *MultiSink) PendingEvents() int64 {
	var maxPending int64
	for _, p := range m.pipelines {
		if !p.IsActive() {
			continue
		}
		if pe := p.PendingEvents(); pe > maxPending {
			maxPending = pe
		}
	}
	return maxPending
}

// Start starts all child pipelines.
func (m *MultiSink) Start() error {
	for _, p := range m.pipelines {
		if err := p.Start(); err != nil {
			slog.Warn("Failed to start child pipeline", "error", err)
		}
	}
	return nil
}

// Stop safely stops all child pipelines.
func (m *MultiSink) Stop() error {
	for _, p := range m.pipelines {
		_ = p.Stop() // Ignore errors from one pipeline to ensure others are still stopped.
	}
	return nil
}

// IsActive checks if at least one of its child pipelines is active.
// A MultiSink is considered active if it has at least one active destination.
func (m *MultiSink) IsActive() bool {
	for _, p := range m.pipelines {
		if p.IsActive() {
			return true
		}
	}
	return false
}

// WriteShared implements the Pipeline interface. This method is not expected to be
// called on a MultiSink, as the primary entry point is WriteBatch / WriteDecodedBatch.
func (m *MultiSink) WriteShared(bag *models.SharedEventBag) {
	bag.Done()
	slog.Error("MultiSink.WriteShared was called, which is not an expected workflow. The event bag was dropped to prevent data races.")
}

// WriteBatch sends an event bag to all registered child pipelines.
func (m *MultiSink) WriteBatch(events []*pb.ChangeEvent) error {
	return m.WriteDecodedBatch(events, nil)
}

// WriteDecodedBatch sends an event bag (with optional pre-decoded rows) to all
// active child pipelines. It uses a 2-pass dispatch so fast sinks with buffer
// room receive the bag immediately regardless of registration order before
// blocking on any slow sink whose channel is full.
func (m *MultiSink) WriteDecodedBatch(events []*pb.ChangeEvent, decoded []models.DecodedRow) error {
	if len(events) == 0 {
		return nil
	}

	activePipelines := make([]Pipeline, 0, len(m.pipelines))
	for _, p := range m.pipelines {
		if p.IsActive() {
			activePipelines = append(activePipelines, p)
		}
	}

	if len(activePipelines) == 0 {
		clear(events)
		models.ChangeEventBagPool.Put(events[:0])
		if decoded != nil {
			clear(decoded)
			models.DecodedRowBagPool.Put(decoded[:0])
		}
		return nil
	}

	sharedBag := models.NewSharedDecodedEventBag(events, decoded, int32(len(activePipelines)))

	// Pass 1: Deliver immediately to all sinks that have channel headroom so a
	// slow sink placed earlier in config does not delay faster siblings.
	var blocked []Pipeline
	for _, p := range activePipelines {
		if nb, ok := p.(nonBlockingWriter); ok {
			if nb.TryWriteShared(sharedBag) {
				continue
			}
			blocked = append(blocked, p)
			continue
		}
		p.WriteShared(sharedBag)
	}

	// Pass 2: Apply backpressure on any remaining saturated sinks.
	for _, p := range blocked {
		p.WriteShared(sharedBag)
	}

	return nil
}

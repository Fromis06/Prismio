package sinks

import (
	"testing"
	"time"

	"my-cdc/internal/config"
	"my-cdc/internal/models"
	"my-cdc/internal/pb"
)

func TestMultiSinkDeliversToFastSinkBeforeBlockingOnSlowSink(t *testing.T) {
	cfg := config.NewDefaultConfig()
	cfg.Pipeline.PipelineMaxSize.Store(1)
	state := models.NewGlobalState(5000)

	slow := NewDataProcessor("slow-first", cfg, nil, nil, state)
	fast := NewDataProcessor("fast-second", cfg, nil, nil, state)

	// Fill slow sink's buffer completely so its next send must block.
	slow.EventChan <- models.NewSharedEventBag([]*pb.ChangeEvent{{Table: "t"}}, 1)

	multi := NewMultiSink()
	multi.AddPipeline(slow) // Registered FIRST!
	multi.AddPipeline(fast)

	done := make(chan struct{})
	go func() {
		_ = multi.WriteDecodedBatch(
			[]*pb.ChangeEvent{{Table: "t"}},
			[]models.DecodedRow{{After: []models.ColumnValue{{Name: "id", Value: "1"}}}},
		)
		close(done)
	}()

	// Fast sink MUST receive the bag immediately even while slow sink is blocked!
	select {
	case bag := <-fast.EventChan:
		bag.Done()
	case <-time.After(500 * time.Millisecond):
		t.Fatal("fast sink was blocked behind slow sink registered earlier")
	}

	// Drain slow sink so the broadcast finishes cleanly.
	<-slow.EventChan
	(<-slow.EventChan).Done()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("WriteDecodedBatch did not finish after slow sink drained")
	}
}

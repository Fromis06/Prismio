package tuning

import (
	"context"
	"testing"
	"time"

	"my-cdc/internal/config"
	"my-cdc/internal/models"
	"my-cdc/internal/pb"
	"my-cdc/internal/sinks"
)

type fakeTunablePipeline struct {
	name         string
	active       bool
	pending      int64
	probe        *models.FlushProbe
	batchMaxSize int64
	batchTimeout int64
}

func (f *fakeTunablePipeline) Start() error                          { return nil }
func (f *fakeTunablePipeline) WriteBatch([]*pb.ChangeEvent) error    { return nil }
func (f *fakeTunablePipeline) WriteShared(*models.SharedEventBag)    {}
func (f *fakeTunablePipeline) Stop() error                           { return nil }
func (f *fakeTunablePipeline) IsActive() bool                        { return f.active }
func (f *fakeTunablePipeline) PendingEvents() int64                  { return f.pending }
func (f *fakeTunablePipeline) SinkName() string                      { return f.name }
func (f *fakeTunablePipeline) Probe() *models.FlushProbe             { return f.probe }
func (f *fakeTunablePipeline) BatchMaxSize() int64                   { return f.batchMaxSize }
func (f *fakeTunablePipeline) SetBatchMaxSize(size int64)            { f.batchMaxSize = size }
func (f *fakeTunablePipeline) BatchTimeoutMs() int64                 { return f.batchTimeout }
func (f *fakeTunablePipeline) SetBatchTimeoutMs(ms int64)            { f.batchTimeout = ms }

func TestAutoTunerTunesEachSinkIndependently(t *testing.T) {
	cfg := config.NewDefaultConfig()
	cfg.Tuning.Mode = config.TuningModeAutomatic
	state := models.NewGlobalState(5000)

	fastSink := &fakeTunablePipeline{
		name:         "pg-fast",
		active:       true,
		probe:        models.NewFlushProbe(models.SafeMinBatch, models.SafeMaxBatch, 5000),
		batchMaxSize: 5000,
		batchTimeout: 200,
	}
	slowSink := &fakeTunablePipeline{
		name:         "mssql-slow",
		active:       true,
		probe:        models.NewFlushProbe(models.SafeMinBatch, models.SafeMaxBatch, 5000),
		batchMaxSize: 5000,
		batchTimeout: 200,
	}

	// Simulate fast sink (~50k EPS: 5000 rows in ~100ms) and slow sink (~1k EPS: 5000 rows in ~5s? Use small counts with controlled sleep).
	fastSink.probe.RecordFullFlush(5000)
	slowSink.probe.RecordFullFlush(200)
	time.Sleep(100 * time.Millisecond)
	fastSink.probe.RecordFullFlush(5000) // ~50,000 EPS -> timeout ~130ms
	slowSink.probe.RecordFullFlush(200)  // ~2,000 EPS  -> timeout ~3,250ms

	multi := sinks.NewMultiSink()
	multi.AddPipeline(fastSink)
	multi.AddPipeline(slowSink)

	tuner := NewAutoTuner(cfg, &models.EventsCount{}, state, multi)
	tuner.tickInterval = 10 * time.Second
	tuner.readMemory = func() (memorySnapshot, error) {
		return memorySnapshot{HostUsedPercent: 50, HostTotalBytes: 16 << 30, ProcessHeap: 64 << 20}, nil
	}

	tuner.tick()

	if fastSink.batchTimeout >= slowSink.batchTimeout {
		t.Fatalf("expected fast sink timeout (%dms) < slow sink timeout (%dms)",
			fastSink.batchTimeout, slowSink.batchTimeout)
	}
	if slowSink.batchTimeout < 1000 {
		t.Fatalf("expected slow sink timeout to reflect its own slow EPS, got %dms", slowSink.batchTimeout)
	}
}

func TestAutoTunerRAMGuardPausesInputWithoutCuttingBatchSize(t *testing.T) {
	cfg := config.NewDefaultConfig()
	cfg.Tuning.Mode = config.TuningModeAutomatic
	cfg.Batch.BatchMaxSize.Store(5000)
	state := models.NewGlobalState(5000)

	sink := &fakeTunablePipeline{
		name:         "pg-1",
		active:       true,
		probe:        models.NewFlushProbe(models.SafeMinBatch, models.SafeMaxBatch, 5000),
		batchMaxSize: 5000,
		batchTimeout: 200,
	}
	multi := sinks.NewMultiSink()
	multi.AddPipeline(sink)

	var currentSnap memorySnapshot
	tuner := NewAutoTuner(cfg, &models.EventsCount{}, state, multi)
	tuner.tickInterval = 10 * time.Second
	tuner.readMemory = func() (memorySnapshot, error) { return currentSnap, nil }

	// 1. Host RAM >= 95% but Prismio heap is tiny (100 MB) -> must NOT false-trigger.
	currentSnap = memorySnapshot{HostUsedPercent: 97.0, HostTotalBytes: 16 << 30, ProcessHeap: 100 << 20}
	tuner.tick()
	if state.IsRAMThrottled() {
		t.Fatal("RAM guard should not throttle when Prismio heap is tiny")
	}

	// 2. Host RAM >= 95% AND Prismio heap is large (700 MB) -> MUST set GlobalState.SetRAMThrottled(true)
	// and MUST NOT cut BatchMaxSize.
	currentSnap = memorySnapshot{HostUsedPercent: 96.0, HostTotalBytes: 16 << 30, ProcessHeap: 700 << 20}
	tuner.tick()
	if !state.IsRAMThrottled() {
		t.Fatal("expected GlobalState.IsRAMThrottled() to become true under genuine RAM pressure")
	}
	if sink.BatchMaxSize() != 5000 || cfg.Batch.BatchMaxSize.Load() != 5000 {
		t.Fatalf("RAM guard must not shrink BatchMaxSize, got sink=%d cfg=%d", sink.BatchMaxSize(), cfg.Batch.BatchMaxSize.Load())
	}

	// 3. RAM recovers below safe threshold -> MUST clear GlobalState.SetRAMThrottled(false).
	currentSnap = memorySnapshot{HostUsedPercent: 80.0, HostTotalBytes: 16 << 30, ProcessHeap: 200 << 20}
	tuner.tick()
	if state.IsRAMThrottled() {
		t.Fatal("expected GlobalState.IsRAMThrottled() to clear after RAM recovery")
	}
}

func TestAutoTunerStopsOnContextCancel(t *testing.T) {
	cfg := config.NewDefaultConfig()
	cfg.Tuning.Mode = config.TuningModeAutomatic
	cfg.Monitor.MonitorIntervalSec = 1
	state := models.NewGlobalState(5000)
	state.SetRAMThrottled(true)

	tuner := NewAutoTuner(cfg, &models.EventsCount{}, state, sinks.NewMultiSink())
	ctx, cancel := context.WithCancel(context.Background())
	tuner.Start(ctx)
	cancel()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if !state.IsRAMThrottled() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("expected AutoTuner to clear RAM throttle flag and exit when context is canceled")
}

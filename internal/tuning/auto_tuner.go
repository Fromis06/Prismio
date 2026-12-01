package tuning

import (
	"context"
	"log/slog"
	"runtime"
	"time"

	"my-cdc/internal/config"
	"my-cdc/internal/models"
	"my-cdc/internal/sinks"

	"github.com/shirou/gopsutil/v3/mem"
)

const (
	ramCeilingPercent    = 95.0
	ramSafeResumePercent = 85.0

	// Require Prismio itself to hold meaningful heap before host-wide RAM
	// pressure pauses WAL intake, preventing unrelated host processes from
	// throttling a lightweight Prismio instance.
	ramMinProcessHeapMB     = 512.0
	ramResumeProcessHeapMB  = 256.0
	ramProcessMaxPercent    = 50.0
	ramProcessResumePercent = 35.0

	backlogHighWatermarkSec = 1.5
	backlogLowWatermarkSec  = 0.1
	minWorkers              = 1

	minTimeoutMs int64 = 20
	maxTimeoutMs int64 = 5_000

	// timeoutMarginFactor adds a safety margin to the estimated time needed to
	// fill a batch, reducing false underfill signals caused by traffic jitter.
	timeoutMarginFactor = 1.3

	// idleStaleFactor defines how many tuner cycles may pass without a flush
	// before a sink is considered idle.
	idleStaleFactor = 2
)

type ramState int

const (
	ramNormal ramState = iota
	ramThrottled
)

type memorySnapshot struct {
	HostUsedPercent float64
	HostTotalBytes  uint64
	ProcessHeap     uint64
}

type tunableProvider interface {
	TunablePipelines() []sinks.TunablePipeline
}

// AutoTuner coordinates three runtime feedback loops:
//
//  1. RAM guard -> pauses WAL ingest via GlobalState.SetRAMThrottled(true)
//     (leaving sink batch sizes intact so backlog drains at full speed).
//  2. Backlog -> adjusts DataProcessingWorkerCount.
//  3. Per-sink FlushProbe SmoothedEPS + StableBatch -> independently updates
//     each sink's BatchTimeout so fast and slow destinations never interfere.
type AutoTuner struct {
	Config      *config.AppConfig
	Counts      *models.EventsCount
	GlobalState *models.GlobalState
	Pipeline    sinks.Pipeline

	ramState     ramState
	tickInterval time.Duration
	readMemory   func() (memorySnapshot, error)
}

func NewAutoTuner(cfg *config.AppConfig, counts *models.EventsCount, state *models.GlobalState, pipeline sinks.Pipeline) *AutoTuner {
	return &AutoTuner{
		Config:      cfg,
		Counts:      counts,
		GlobalState: state,
		Pipeline:    pipeline,
		ramState:    ramNormal,
		readMemory:  defaultMemoryReader,
	}
}

func defaultMemoryReader() (memorySnapshot, error) {
	v, err := mem.VirtualMemory()
	if err != nil {
		return memorySnapshot{}, err
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return memorySnapshot{
		HostUsedPercent: v.UsedPercent,
		HostTotalBytes:  v.Total,
		ProcessHeap:     ms.HeapAlloc,
	}, nil
}

// Start launches the auto-tuner loop and exits cleanly when ctx is canceled.
func (at *AutoTuner) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	slog.Info("AUTO-TUNER: Starting...")
	go at.runLoop(ctx)
}

func (at *AutoTuner) runLoop(ctx context.Context) {
	interval := time.Duration(at.Config.Monitor.MonitorIntervalSec*2) * time.Second
	if interval <= 0 {
		interval = 10 * time.Second
	}
	at.tickInterval = interval

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			at.setRAMThrottle(false, at.tunablePipelines())
			slog.Info("AUTO-TUNER: Stopped")
			return
		case <-ticker.C:
			// Keep a guard at the mutation boundary in case mode changes at runtime.
			if !at.Config.Tuning.IsAutomatic() {
				continue
			}
			at.tick()
		}
	}
}

func (at *AutoTuner) tick() {
	tunables := at.tunablePipelines()

	at.checkRAMGuard(tunables)
	at.tuneWorkerCount(tunables)
	at.tuneTimeouts(tunables)

	// Keep AppConfig.Batch in sync for single-sink setups (used by monitor/UI).
	if len(tunables) == 1 {
		at.Config.Batch.BatchMaxSize.Store(tunables[0].BatchMaxSize())
		at.Config.Batch.BatchTimeout.Store(tunables[0].BatchTimeoutMs())
	}

	if len(tunables) == 0 {
		slog.Info("AUTO-TUNER",
			"ram_state", at.ramStateLabel(),
			"pending_events", at.Pipeline.PendingEvents(),
			"workers", at.Config.DataProcessing.DataProcessingWorkerCount.Load(),
			"batch_size", at.Config.Batch.BatchMaxSize.Load(),
			"batch_timeout_ms", at.Config.Batch.BatchTimeout.Load(),
			"smoothed_eps", at.GlobalState.Probe.SmoothedEPS(),
		)
		return
	}

	for _, tp := range tunables {
		slog.Info("AUTO-TUNER",
			"sink", tp.SinkName(),
			"ram_state", at.ramStateLabel(),
			"pending_events", tp.PendingEvents(),
			"workers", at.Config.DataProcessing.DataProcessingWorkerCount.Load(),
			"batch_size", tp.BatchMaxSize(),
			"batch_timeout_ms", tp.BatchTimeoutMs(),
			"smoothed_eps", tp.Probe().SmoothedEPS(),
		)
	}
}

func (at *AutoTuner) tunablePipelines() []sinks.TunablePipeline {
	if at.Pipeline == nil {
		return nil
	}
	if provider, ok := at.Pipeline.(tunableProvider); ok {
		return provider.TunablePipelines()
	}
	if tp, ok := at.Pipeline.(sinks.TunablePipeline); ok && tp.IsActive() {
		return []sinks.TunablePipeline{tp}
	}
	return nil
}

func (at *AutoTuner) checkRAMGuard(tunables []sinks.TunablePipeline) {
	snap, err := at.readMemory()
	if err != nil {
		slog.Warn("AUTO-TUNER: Unable to read system memory; skipping this RAM guard cycle", "error", err)
		return
	}

	heapMB := float64(snap.ProcessHeap) / (1024 * 1024)
	var processPercent float64
	if snap.HostTotalBytes > 0 {
		processPercent = float64(snap.ProcessHeap) / float64(snap.HostTotalBytes) * 100.0
	}

	underPressure := (snap.HostUsedPercent >= ramCeilingPercent && heapMB >= ramMinProcessHeapMB) ||
		processPercent >= ramProcessMaxPercent
	safeToResume := (snap.HostUsedPercent < ramSafeResumePercent || heapMB < ramResumeProcessHeapMB) &&
		processPercent < ramProcessResumePercent

	switch at.ramState {
	case ramNormal:
		if underPressure {
			at.ramState = ramThrottled
			at.setRAMThrottle(true, tunables)
			slog.Warn("AUTO-TUNER: RAM pressure exceeded threshold; pausing WAL intake while sinks drain",
				"host_ram_used_percent", snap.HostUsedPercent,
				"process_heap_mb", heapMB,
				"process_ram_percent", processPercent)
		}

	case ramThrottled:
		if safeToResume {
			at.ramState = ramNormal
			at.setRAMThrottle(false, tunables)
			slog.Info("AUTO-TUNER: RAM usage recovered below safe threshold; resuming WAL intake and FlushProbe",
				"host_ram_used_percent", snap.HostUsedPercent,
				"process_heap_mb", heapMB,
				"process_ram_percent", processPercent)
		}
	}
}

func (at *AutoTuner) setRAMThrottle(throttled bool, tunables []sinks.TunablePipeline) {
	if at.GlobalState != nil {
		at.GlobalState.SetRAMThrottled(throttled)
		if at.GlobalState.Probe != nil {
			at.GlobalState.Probe.SetRAMThrottled(throttled)
		}
	}
	for _, tp := range tunables {
		if p := tp.Probe(); p != nil {
			p.SetRAMThrottled(throttled)
		}
	}
}

func (at *AutoTuner) ramStateLabel() string {
	if at.ramState == ramThrottled {
		return "throttled"
	}
	return "normal"
}

func (at *AutoTuner) tuneWorkerCount(tunables []sinks.TunablePipeline) {
	var backlogSec float64
	var pending int64

	if len(tunables) > 0 {
		for _, tp := range tunables {
			p := tp.PendingEvents()
			eps := tp.Probe().SmoothedEPS()
			b := float64(p) / max(eps, 1)
			if b > backlogSec {
				backlogSec = b
				pending = p
			}
		}
	} else if at.Pipeline != nil {
		pending = at.Pipeline.PendingEvents()
		eps := at.GlobalState.Probe.SmoothedEPS()
		backlogSec = float64(pending) / max(eps, 1)
	}

	workers := at.Config.DataProcessing.DataProcessingWorkerCount.Load()
	switch {
	case backlogSec > backlogHighWatermarkSec && int(workers) < runtime.NumCPU():
		at.Config.DataProcessing.DataProcessingWorkerCount.Store(workers + 1)
		slog.Info("AUTO-TUNER: Backlog exceeded threshold, increasing worker count",
			"backlog_sec", backlogSec, "pending_events", pending, "workers", workers+1)

	case backlogSec < backlogLowWatermarkSec && workers > minWorkers:
		at.Config.DataProcessing.DataProcessingWorkerCount.Store(workers - 1)
		slog.Info("AUTO-TUNER: Backlog low, decreasing worker count",
			"backlog_sec", backlogSec, "workers", workers-1)
	}
}

// tuneTimeouts computes an independent BatchTimeout for each active sink from
// that sink's own StableBatch and SmoothedEPS.
func (at *AutoTuner) tuneTimeouts(tunables []sinks.TunablePipeline) {
	if len(tunables) == 0 {
		if timeoutMs, ok := at.computeTimeoutMs(at.GlobalState.Probe); ok {
			at.Config.Batch.BatchTimeout.Store(timeoutMs)
		}
		return
	}

	for _, tp := range tunables {
		if timeoutMs, ok := at.computeTimeoutMs(tp.Probe()); ok {
			tp.SetBatchTimeoutMs(timeoutMs)
		}
	}
}

func (at *AutoTuner) computeTimeoutMs(probe *models.FlushProbe) (int64, bool) {
	if probe == nil {
		return 0, false
	}
	if at.tickInterval > 0 {
		lastFlush := probe.LastFlushAt()
		if lastFlush.IsZero() || time.Since(lastFlush) > at.tickInterval*idleStaleFactor {
			return 0, false
		}
	}

	eps := probe.SmoothedEPS()
	b, ok := probe.StableBatch()
	if !ok || eps <= 0 {
		return 0, false
	}

	timeoutMs := int64(float64(b) / eps * 1000.0 * timeoutMarginFactor)
	if timeoutMs < minTimeoutMs {
		timeoutMs = minTimeoutMs
	}
	if timeoutMs > maxTimeoutMs {
		timeoutMs = maxTimeoutMs
	}
	return timeoutMs, true
}

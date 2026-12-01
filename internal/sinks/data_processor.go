package sinks

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"my-cdc/internal/config"
	"my-cdc/internal/models"
	"my-cdc/internal/pb"
	"my-cdc/internal/utils"
)

// flushPipelineDepth gives the collector a small head start while a batch
// is flushing. Keep it low so backpressure still bounds memory.
const flushPipelineDepth = 3

// minBatchWorkerChunk keeps multi-row statements well-compacted when building
// batches in parallel across workers (e.g., SQL Server supports up to 1000 rows
// per MERGE VALUES clause).
const minBatchWorkerChunk = 1000

// readyBatch is passed from collecting to flushing.
type readyBatch struct {
	queries    []string
	args       [][]any
	eventCount int64  // Logical events covered by this batch (may exceed len(queries) when compacted).
	reason     string // "Batch full" | "Timeout" | "Shutdown"
	checkpoint uint64 // 0 means "no checkpoint to commit with this flush"
}

// DataProcessor collects events and flushes them in order for one destination.
type DataProcessor struct {
	Name          string                      // Identifier for the Sink.
	Config        *config.AppConfig           // Application configuration.
	Builder       QueryBuilder                // Block for converting ChangeEvent to SQL.
	Executor      DatabaseExecutor            // Block for executing SQL commands.
	EventChan     chan *models.SharedEventBag // Channel for receiving packaged event bags.
	readyChan     chan *readyBatch            // Bounded handoff between collectorLoop and flusherLoop (see flushPipelineDepth).
	stopChan      chan struct{}               // Signal channel to request a stop.
	ctx           context.Context             // Main context of the processor, canceled on Stop().
	cancel        context.CancelFunc          // Function to cancel the above context.
	GlobalState   *models.GlobalState         // Reference to the global state for reporting Checkpoints.
	wg            sync.WaitGroup              // Waits for BOTH collectorLoop and flusherLoop to finish before shutting down.
	isActive      atomic.Bool                 // Live/dead state of the Sink.
	pendingEvents atomic.Int64

	// Per-sink adaptive tuning state so multiple sinks never corrupt each
	// other's EPS probe, batch size, or batch timeout.
	probe        *models.FlushProbe
	batchMaxSize atomic.Int64
	batchTimeout atomic.Int64
}

func NewDataProcessor(name string, cfg *config.AppConfig, builder QueryBuilder, executor DatabaseExecutor, globalState *models.GlobalState) *DataProcessor {
	ctx, cancel := context.WithCancel(context.Background())
	initialBatch := cfg.Batch.BatchMaxSize.Load()
	if initialBatch <= 0 {
		initialBatch = models.SafeMinBatch
	}
	initialTimeout := cfg.Batch.BatchTimeout.Load()
	if initialTimeout <= 0 {
		initialTimeout = 200
	}

	dp := &DataProcessor{
		Name:        name,
		Config:      cfg,
		Builder:     builder,
		Executor:    executor,
		EventChan:   make(chan *models.SharedEventBag, cfg.Pipeline.PipelineMaxSize.Load()),
		readyChan:   make(chan *readyBatch, flushPipelineDepth),
		stopChan:    make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
		GlobalState: globalState,
		probe:       models.NewFlushProbe(models.SafeMinBatch, models.SafeMaxBatch, initialBatch),
	}
	dp.batchMaxSize.Store(initialBatch)
	dp.batchTimeout.Store(initialTimeout)
	dp.isActive.Store(true)
	return dp
}

// SinkName identifies this sink for per-sink tuning and diagnostics.
func (dp *DataProcessor) SinkName() string {
	return dp.Name
}

// Probe returns this sink's dedicated FlushProbe instance.
func (dp *DataProcessor) Probe() *models.FlushProbe {
	return dp.probe
}

// BatchMaxSize returns the active batch size target for this sink.
func (dp *DataProcessor) BatchMaxSize() int64 {
	return dp.currentBatchMaxSize()
}

// SetBatchMaxSize updates this sink's per-sink adaptive batch size target.
func (dp *DataProcessor) SetBatchMaxSize(size int64) {
	if size > 0 {
		dp.batchMaxSize.Store(size)
	}
}

// BatchTimeoutMs returns the active batch timeout (in milliseconds) for this sink.
func (dp *DataProcessor) BatchTimeoutMs() int64 {
	return dp.currentBatchTimeoutMs()
}

// SetBatchTimeoutMs updates this sink's per-sink adaptive batch timeout (in milliseconds).
func (dp *DataProcessor) SetBatchTimeoutMs(ms int64) {
	if ms > 0 {
		dp.batchTimeout.Store(ms)
	}
}

func (dp *DataProcessor) currentBatchMaxSize() int64 {
	var size int64
	if dp.Config.Tuning.IsAutomatic() {
		size = dp.batchMaxSize.Load()
	} else {
		size = dp.Config.Batch.BatchMaxSize.Load()
	}
	if size <= 0 {
		return 1
	}
	return size
}

func (dp *DataProcessor) currentBatchTimeoutMs() int64 {
	var ms int64
	if dp.Config.Tuning.IsAutomatic() {
		ms = dp.batchTimeout.Load()
	} else {
		ms = dp.Config.Batch.BatchTimeout.Load()
	}
	if ms <= 0 {
		return 1
	}
	return ms
}

// WriteBatch wraps events for this single consumer.
func (dp *DataProcessor) WriteBatch(events []*pb.ChangeEvent) error { // Implements Pipeline interface
	if len(events) > 0 {
		// Only this processor owns this bag.
		dp.WriteShared(models.NewSharedEventBag(events, 1))
	}
	return nil
}

// WriteShared receives a bag from MultiSink.
func (dp *DataProcessor) WriteShared(bag *models.SharedEventBag) {
	dp.pendingEvents.Add(int64(len(bag.Events)))
	dp.EventChan <- bag
}

// Start the collector and single flusher.
func (dp *DataProcessor) Start() error {
	dp.wg.Add(2)
	go dp.collectorLoop()
	go dp.flusherLoop()
	return nil
}

func (dp *DataProcessor) Stop() error {
	dp.cancel()        // Stop in-flight work.
	close(dp.stopChan) // Tell collector to finish.
	dp.wg.Wait()       // Collector flushes, flusher drains.

	// Release bags that never got processed.
	close(dp.EventChan)
	for sharedBag := range dp.EventChan {
		sharedBag.Done() // Return it when no consumer remains.
	}

	return dp.Executor.Close() // Then close the database connection.
}

// IsActive returns the operational state of the DataProcessor.
func (dp *DataProcessor) IsActive() bool { // Implements Pipeline interface
	return dp.isActive.Load()
}

func (dp *DataProcessor) PendingEvents() int64 {
	return dp.pendingEvents.Load()
}

// collectorLoop receives events, builds SQL statements (using multi-row batching
// when supported by the Builder), and cuts batches according to this sink's
// BatchMaxSize/BatchTimeout. It NEVER performs network I/O itself — enqueue()
// hands a fully-built batch off to flusherLoop through readyChan so gathering
// overlaps with destination RTT.
func (dp *DataProcessor) collectorLoop() {
	defer dp.wg.Done()
	defer close(dp.readyChan) // collectorLoop is the sole writer of readyChan — it is responsible for closing it.

	if batchBuilder, ok := dp.Builder.(BatchQueryBuilder); ok {
		dp.runBatchCollectorLoop(batchBuilder)
		return
	}

	dp.runSingleQueryCollectorLoop()
}

func (dp *DataProcessor) runBatchCollectorLoop(batchBuilder BatchQueryBuilder) {
	var currentEvents []*pb.ChangeEvent
	var currentLastCheckpoint uint64

	ticker := time.NewTicker(time.Duration(dp.currentBatchTimeoutMs()) * time.Millisecond)
	defer ticker.Stop()

	enqueue := func(n int64, reason string) {
		if n <= 0 || int64(len(currentEvents)) < n {
			if len(currentEvents) == 0 && currentLastCheckpoint > 0 {
				dp.GlobalState.UpdateCheckpoint(dp.Name, currentLastCheckpoint)
				currentLastCheckpoint = 0
			}
			return
		}

		flushQ, flushA := dp.buildBatchStatements(batchBuilder, currentEvents[:n])

		remaining := int64(len(currentEvents)) - n
		var ckpt uint64
		if remaining == 0 {
			ckpt = currentLastCheckpoint
			currentLastCheckpoint = 0
		}

		copy(currentEvents[:remaining], currentEvents[n:])
		clear(currentEvents[remaining:])
		currentEvents = currentEvents[:remaining]

		if len(flushQ) == 0 {
			models.QueryPool.Put(flushQ[:0])
			models.ArgsPool.Put(flushA[:0])
			if ckpt > 0 {
				dp.GlobalState.UpdateCheckpoint(dp.Name, ckpt)
			}
			return
		}

		dp.sendReadyBatch(&readyBatch{
			queries:    flushQ,
			args:       flushA,
			eventCount: n,
			reason:     reason,
			checkpoint: ckpt,
		})
	}

	for {
		select {
		case <-dp.stopChan:
			enqueue(int64(len(currentEvents)), "Shutdown")
			return

		case sharedBag := <-dp.EventChan:
			dp.pendingEvents.Add(-int64(len(sharedBag.Events)))
			if !dp.isActive.Load() {
				sharedBag.Done()
				continue
			}

			eventsBuffer := sharedBag.Events
			if len(eventsBuffer) > 0 {
				lastCheckPoint := eventsBuffer[len(eventsBuffer)-1].GetOffset().GetLsn()
				if lastCheckPoint > currentLastCheckpoint {
					currentLastCheckpoint = lastCheckPoint
				}
			}

			for _, e := range eventsBuffer {
				if e != nil && e.Table != "" {
					currentEvents = append(currentEvents, e)
				}
			}
			sharedBag.Done()

			if int64(len(currentEvents)) >= dp.currentBatchMaxSize() {
				ticker.Reset(time.Duration(dp.currentBatchTimeoutMs()) * time.Millisecond)
			}
			for int64(len(currentEvents)) >= dp.currentBatchMaxSize() {
				enqueue(dp.currentBatchMaxSize(), "Batch full")
			}

		case <-ticker.C:
			if dp.isActive.Load() {
				enqueue(int64(len(currentEvents)), "Timeout")
			}
			ticker.Reset(time.Duration(dp.currentBatchTimeoutMs()) * time.Millisecond)
		}
	}
}

func (dp *DataProcessor) buildBatchStatements(batchBuilder BatchQueryBuilder, events []*pb.ChangeEvent) ([]string, [][]any) {
	flushQ := models.QueryPool.Get().([]string)[:0]
	flushA := models.ArgsPool.Get().([][]any)[:0]

	numWorkers := int(dp.Config.DataProcessing.DataProcessingWorkerCount.Load())
	if numWorkers <= 1 || len(events) <= minBatchWorkerChunk {
		q, a := batchBuilder.BuildBatch(events)
		flushQ = append(flushQ, q...)
		flushA = append(flushA, a...)
		return flushQ, flushA
	}

	maxWorkers := (len(events) + minBatchWorkerChunk - 1) / minBatchWorkerChunk
	if numWorkers > maxWorkers {
		numWorkers = maxWorkers
	}
	chunkSize := (len(events) + numWorkers - 1) / numWorkers

	var wg sync.WaitGroup
	workerQueries := make([][]string, numWorkers)
	workerArgs := make([][][]any, numWorkers)

	for w := 0; w < numWorkers; w++ {
		wStart := w * chunkSize
		if wStart >= len(events) {
			break
		}
		wEnd := wStart + chunkSize
		if wEnd > len(events) {
			wEnd = len(events)
		}
		subChunk := events[wStart:wEnd]
		wg.Add(1)
		go func(workerID int, chunk []*pb.ChangeEvent) {
			defer wg.Done()
			workerQueries[workerID], workerArgs[workerID] = batchBuilder.BuildBatch(chunk)
		}(w, subChunk)
	}
	wg.Wait()

	for i := 0; i < numWorkers; i++ {
		flushQ = append(flushQ, workerQueries[i]...)
		flushA = append(flushA, workerArgs[i]...)
	}
	return flushQ, flushA
}

func (dp *DataProcessor) runSingleQueryCollectorLoop() {
	var currentQueries []string
	var currentArgs [][]any

	// Track the largest Checkpoint in the batch to update GlobalState.
	var currentLastCheckpoint uint64

	ticker := time.NewTicker(time.Duration(dp.currentBatchTimeoutMs()) * time.Millisecond)
	defer ticker.Stop()

	enqueue := func(n int64, reason string) {
		if n <= 0 || int64(len(currentQueries)) < n {
			// Update the checkpoint even when the batch is empty but contains dummy events.
			if len(currentQueries) == 0 && currentLastCheckpoint > 0 {
				dp.GlobalState.UpdateCheckpoint(dp.Name, currentLastCheckpoint)
				currentLastCheckpoint = 0
			}
			return
		}

		flushQ := models.QueryPool.Get().([]string)[:0]
		flushA := models.ArgsPool.Get().([][]any)[:0]
		flushQ = append(flushQ, currentQueries[:n]...)
		flushA = append(flushA, currentArgs[:n]...)

		remaining := int64(len(currentQueries)) - n
		var ckpt uint64
		if remaining == 0 {
			ckpt = currentLastCheckpoint
			currentLastCheckpoint = 0
		}

		currentQueries = append(currentQueries[:0], currentQueries[n:]...)
		currentArgs = append(currentArgs[:0], currentArgs[n:]...)

		dp.sendReadyBatch(&readyBatch{
			queries:    flushQ,
			args:       flushA,
			eventCount: n,
			reason:     reason,
			checkpoint: ckpt,
		})
	}

	for {
		select {
		case <-dp.stopChan:
			enqueue(int64(len(currentQueries)), "Shutdown")
			return

		case sharedBag := <-dp.EventChan:
			dp.pendingEvents.Add(-int64(len(sharedBag.Events)))
			if !dp.isActive.Load() {
				sharedBag.Done()
				continue
			}

			eventsBuffer := sharedBag.Events

			activeMaxSize := dp.currentBatchMaxSize()
			numWorkers := int(dp.Config.DataProcessing.DataProcessingWorkerCount.Load())
			if numWorkers <= 0 {
				numWorkers = 1
			}

			if len(eventsBuffer) > 0 {
				lastEvent := eventsBuffer[len(eventsBuffer)-1]
				lastCheckPoint := lastEvent.GetOffset().GetLsn()

				if lastCheckPoint > currentLastCheckpoint {
					currentLastCheckpoint = lastCheckPoint
				}
			}

			var wg sync.WaitGroup
			workerQueries := make([][]string, numWorkers)
			workerArgs := make([][][]any, numWorkers)
			chunkSize := (len(eventsBuffer) + numWorkers - 1) / numWorkers

			for w := 0; w < numWorkers; w++ {
				wg.Add(1)
				go func(workerID int) {
					defer wg.Done()
					wStart := workerID * chunkSize
					wEnd := wStart + chunkSize
					if wStart >= len(eventsBuffer) {
						return
					}
					if wEnd > len(eventsBuffer) {
						wEnd = len(eventsBuffer)
					}
					subChunk := eventsBuffer[wStart:wEnd]

					localQueries := models.QueryPool.Get().([]string)[:0]
					localArgs := models.ArgsPool.Get().([][]any)[:0]

					for _, e := range subChunk {
						q, a := dp.Builder.BuildQuery(e)

						if q != "" {
							localQueries = append(localQueries, q)
							localArgs = append(localArgs, a)
						}
					}
					workerQueries[workerID] = localQueries
					workerArgs[workerID] = localArgs
				}(w)
			}

			wg.Wait()

			for i := 0; i < numWorkers; i++ {
				if workerQueries[i] != nil {
					currentQueries = append(currentQueries, workerQueries[i]...)
					currentArgs = append(currentArgs, workerArgs[i]...)

					models.QueryPool.Put(workerQueries[i][:0])
					models.ArgsPool.Put(workerArgs[i][:0])
				}
			}

			if int64(len(currentQueries)) >= activeMaxSize {
				ticker.Reset(time.Duration(dp.currentBatchTimeoutMs()) * time.Millisecond)
			}
			for int64(len(currentQueries)) >= dp.currentBatchMaxSize() {
				n := dp.currentBatchMaxSize()
				enqueue(n, "Batch full")
			}
			sharedBag.Done()

		case <-ticker.C:
			if dp.isActive.Load() {
				enqueue(int64(len(currentQueries)), "Timeout")
			}
			ticker.Reset(time.Duration(dp.currentBatchTimeoutMs()) * time.Millisecond)
		}
	}
}

func (dp *DataProcessor) sendReadyBatch(rb *readyBatch) {
	select {
	case dp.readyChan <- rb:
	case <-dp.ctx.Done():
		// Shutting down mid-send: nobody will consume this batch now,
		// so return its slices to the pool ourselves to avoid a leak.
		models.QueryPool.Put(rb.queries[:0])
		models.ArgsPool.Put(rb.args[:0])
	}
}

// flusherLoop is the only goroutine per DataProcessor that talks to the
// destination. It drains readyChan strictly in order — one batch at a time,
// never concurrently — so checkpoints always commit in the order events
// actually occurred, and this sink's FlushProbe only ever sees one clean,
// sequential stream of EPS samples.
func (dp *DataProcessor) flusherLoop() {
	defer dp.wg.Done()

	for rb := range dp.readyChan { // Exits cleanly once collectorLoop closes readyChan.
		eventCount := rb.eventCount
		if eventCount <= 0 {
			eventCount = int64(len(rb.queries))
		}

		flushTimeout := time.Duration(dp.Config.Batch.FlushTimeoutMs.Load()) * time.Millisecond
		execCtx, execCancel := context.WithTimeout(dp.ctx, flushTimeout)
		startedAt := time.Now()
		err := utils.DoWithRetry(
			dp.Config.Retry.MaxRetries,
			time.Duration(dp.Config.Retry.BaseDelayMs)*time.Millisecond,
			time.Duration(dp.Config.Retry.MaxDelayTimeMs)*time.Millisecond,
			func() error { return dp.Executor.ExecuteBatch(execCtx, rb.queries, rb.args) },
		)
		execCancel()
		execDuration := time.Since(startedAt)

		if err != nil {
			slog.Error("Disconnecting sink due to critical error", "sink", dp.Name, "error", err)
			dp.isActive.Store(false)
			dp.GlobalState.RemoveSink(dp.Name)
		} else {
			if rb.checkpoint > 0 {
				dp.GlobalState.UpdateCheckpoint(dp.Name, rb.checkpoint)
			}

			// Batch-size probing is an AutoTuner responsibility even though it
			// runs on each flush. Manual mode must not feed the probe or write a
			// new target back to the batch size.
			if dp.Config.Tuning.IsAutomatic() && eventCount > 0 {
				var nextTarget int64
				switch rb.reason {
				case "Batch full":
					nextTarget = dp.probe.RecordFullFlush(eventCount)
				case "Timeout":
					nextTarget = dp.probe.RecordTimeoutFlush(eventCount)
				default:
					nextTarget = dp.batchMaxSize.Load()
				}
				dp.batchMaxSize.Store(nextTarget)
			}
		}

		stats := dp.probe.LastFlushStats()
		slog.Info("Flushing batch to destination",
			"sink", dp.Name, "reason", rb.reason,
			"query_count", eventCount, "statement_count", len(rb.queries),
			"checkpoint_lsn", rb.checkpoint,
			"exec_ms", execDuration.Milliseconds(),
			"raw_eps", stats.RawEPS, "smoothed_eps", stats.SmoothedEPS,
			"batch_current", stats.CurrentSize, "batch_stable", stats.StableSize,
			"next_batch_target", dp.currentBatchMaxSize(),
			"error", err,
		)

		models.QueryPool.Put(rb.queries[:0])
		models.ArgsPool.Put(rb.args[:0])
	}
}

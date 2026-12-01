package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"my-cdc/internal/app"
	"my-cdc/internal/config"
	_ "my-cdc/internal/drivers"
)

func pools(ctx context.Context) (*pgxpool.Pool, *pgxpool.Pool, error) {
	source, target := os.Getenv("SOURCE_URL"), os.Getenv("TARGET_URL")
	if source == "" || target == "" {
		return nil, nil, fmt.Errorf("SOURCE_URL and TARGET_URL must point to disposable stress databases")
	}
	sourceConfig, e := pgxpool.ParseConfig(source)
	if e != nil {
		return nil, nil, e
	}
	// Leave room for all configured writers plus readiness queries; connections open lazily.
	sourceConfig.MaxConns = 66
	s, e := pgxpool.NewWithConfig(ctx, sourceConfig)
	if e != nil {
		return nil, nil, e
	}
	t, e := pgxpool.New(ctx, target)
	if e != nil {
		s.Close()
		return nil, nil, e
	}
	return s, t, nil
}

// Called by the supervisor only after the worker has exited, including on timeout/cancel.
func cleanup() (cleanupErr error) {
	defer func() {
		cleanupErr = errors.Join(cleanupErr, os.RemoveAll(filepath.Join(os.TempDir(), "prismio-stress-checkpoint")))
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	s, t, e := pools(ctx)
	if e != nil {
		return e
	}
	defer s.Close()
	defer t.Close()
	// Drop the slot first so test WAL is no longer retained. Never touch other slots/tables.
	for _, q := range []string{
		`SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name='prismio_stress_slot'`,
		`DROP PUBLICATION IF EXISTS prismio_stress_pub`,
		`DROP TABLE IF EXISTS public.prismio_stress_events`,
	} {
		if _, e = s.Exec(ctx, q); e != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("source cleanup: %w", e))
		}
	}
	if _, e = t.Exec(ctx, `DROP TABLE IF EXISTS public.prismio_stress_events`); e != nil {
		cleanupErr = errors.Join(cleanupErr, fmt.Errorf("target cleanup: %w", e))
	}
	// CHECKPOINT allows WAL recycling; PostgreSQL retains its normal reusable WAL allocation.
	for _, p := range []*pgxpool.Pool{s, t} {
		if _, e = p.Exec(ctx, `CHECKPOINT`); e != nil {
			cleanupErr = errors.Join(cleanupErr, fmt.Errorf("checkpoint: %w", e))
		}
	}
	return cleanupErr
}

func worker(c Config, n int64) (result Result, err error) {
	result = Result{Events: n, Status: "failed", Samples: []Sample{}}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(c.TimeoutSeconds)*time.Second)
	defer cancel()
	s, t, e := pools(ctx)
	if e != nil {
		return result, e
	}
	defer s.Close()
	defer t.Close()
	if e = s.QueryRow(ctx, "SHOW server_version").Scan(&result.SourceVersion); e != nil {
		return result, e
	}
	if e = t.QueryRow(ctx, "SHOW server_version").Scan(&result.TargetVersion); e != nil {
		return result, e
	}
	ddl := `CREATE TABLE public.prismio_stress_events (id bigint PRIMARY KEY, payload text NOT NULL)`
	for _, p := range []*pgxpool.Pool{s, t} {
		if _, e = p.Exec(ctx, ddl); e != nil {
			return result, e
		}
	}
	if _, e = s.Exec(ctx, `CREATE PUBLICATION prismio_stress_pub FOR TABLE public.prismio_stress_events`); e != nil {
		return result, e
	}
	cfg := config.NewDefaultConfig()
	sourceURL, e := url.Parse(os.Getenv("SOURCE_URL"))
	if e != nil {
		return result, e
	}
	query := sourceURL.Query()
	query.Set("slot_name", "prismio_stress_slot")
	query.Set("publication_names", "prismio_stress_pub")
	sourceURL.RawQuery = query.Encode()
	cfg.Provider.Source = config.DBConnection{Name: "stress", Type: "postgres", URL: sourceURL.String(), IsActive: true}
	cfg.Consumers.List = []config.DBConnection{{Name: "stress-target", Type: "postgres", URL: os.Getenv("TARGET_URL"), IsActive: true}}
	cfg.DataProcessing.DataProcessingWorkerCount.Store(c.Workers)
	cfg.Batch.BatchMaxSize.Store(c.BatchSize)
	cfg.Batch.BatchTimeout.Store(c.BatchTimeoutMS)
	cfg.Tuning.Mode = c.Tuning
	dir := filepath.Join(os.TempDir(), "prismio-stress-checkpoint")
	e = os.MkdirAll(dir, 0755)
	if e != nil {
		return result, e
	}
	defer os.RemoveAll(dir)
	cfg.SaveDestination.Path = dir
	a, e := app.Bootstrap(ctx, cfg)
	if e != nil {
		return result, e
	}
	if e = a.MultiSink.Start(); e != nil {
		return result, e
	}
	done := make(chan error, 1)
	go func() { done <- a.Listener.Start(ctx, cfg.Provider.Source.URL, a.GlobalState) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
		_ = a.MultiSink.Stop()
	}()
	if cfg.Tuning.IsAutomatic() {
		a.AutoTuner.Start(ctx)
	}
	ready := time.NewTimer(30 * time.Second)
	defer ready.Stop()
	for {
		var active bool
		if e = s.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='prismio_stress_slot' AND active)`).Scan(&active); e != nil {
			return result, e
		}
		if active {
			break
		}
		select {
		case e = <-done:
			return result, fmt.Errorf("listener exited: %v", e)
		case <-ready.C:
			return result, fmt.Errorf("replication readiness timeout")
		case <-ctx.Done():
			return result, ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	started := time.Now()
	var generated, next, generateNanos atomic.Int64
	genDone := make(chan error, 1)
	go func() {
		var wg sync.WaitGroup
		errs := make(chan error, c.Writers)
		for range c.Writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					lo := next.Add(c.TransactionSize) - c.TransactionSize + 1
					if lo > n {
						return
					}
					hi := min(lo+c.TransactionSize-1, n)
					_, e := s.Exec(ctx, `INSERT INTO public.prismio_stress_events SELECT i, repeat('x',$3::integer) FROM generate_series($1::bigint,$2::bigint) i`, lo, hi, c.PayloadBytes)
					if e != nil {
						errs <- e
						return
					}
					generated.Add(hi - lo + 1)
				}
			}()
		}
		wg.Wait()
		generateNanos.Store(time.Since(started).Nanoseconds())
		close(errs)
		for e := range errs {
			genDone <- e
			return
		}
		genDone <- nil
	}()
	ticker := time.NewTicker(time.Duration(c.SampleMS) * time.Millisecond)
	defer ticker.Stop()
	var applied int64
	previous := started
	var prevCount int64
	generationFinished := false
	for {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case e := <-done:
			return result, fmt.Errorf("listener exited: %v", e)
		case e := <-genDone:
			if e != nil {
				return result, e
			}
			result.GenerateSeconds = time.Duration(generateNanos.Load()).Seconds()
			generationFinished = true
			genDone = nil
		case <-ticker.C:
			if !a.MultiSink.IsActive() {
				return result, fmt.Errorf("destination pipeline stopped")
			}
			if e = t.QueryRow(ctx, `SELECT count(*) FROM public.prismio_stress_events`).Scan(&applied); e != nil {
				return result, e
			}
			now := time.Now()
			var m runtime.MemStats
			runtime.ReadMemStats(&m)
			sample := Sample{Seconds: now.Sub(started).Seconds(), Generated: generated.Load(), Captured: a.EventsCount.InsertCount.Load(), Applied: applied, EPS: float64(applied-prevCount) / now.Sub(previous).Seconds(), HeapMB: float64(m.HeapAlloc) / (1024 * 1024)}
			result.Samples = append(result.Samples, sample)
			_ = json.NewEncoder(os.Stdout).Encode(map[string]any{"sample": sample})
			previous = now
			prevCount = applied
			if generationFinished && applied == n {
				result.Seconds = now.Sub(started).Seconds()
				result.EPS = float64(n) / result.Seconds
				// Verify every ID and payload outside the timed interval. PK + count + range proves full ID coverage.
				for _, p := range []*pgxpool.Pool{s, t} {
					var total, valid int64
					e = p.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE id BETWEEN 1 AND $1 AND payload=$2) FROM public.prismio_stress_events`, n, strings.Repeat("x", c.PayloadBytes)).Scan(&total, &valid)
					if e != nil {
						return result, e
					}
					if total != n || valid != n {
						return result, fmt.Errorf("integrity mismatch: total=%d valid=%d expected=%d", total, valid, n)
					}
				}
				result.Verified = true
				result.Status = "passed"
				return result, nil
			}
		}
	}
}

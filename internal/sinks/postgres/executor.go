package postgres

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// [Pattern: Connection Pool] Executor maintains a connection pool to speed up writes.
type Executor struct {
	Pool *pgxpool.Pool
}

// Init opens a connection using a connection pool instead of a single connection.
func (pe *Executor) Init(ctx context.Context, url string) error {
	slog.Info("SINK (Postgres): Initializing connection pool")
	var err error

	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		return err
	}
	// QueryExecModeExec pipelines multi-row batches in a single network
	// round-trip without extra Parse/Describe Sync trips or unbounded server
	// statement-cache growth for variable-sized tail batches.
	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return err
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return err
	}

	pe.Pool = pool
	slog.Info("SINK (Postgres): Connection pool is ready")
	return nil
}

// [Pattern: Batch Execution] ExecuteBatch pipelines all statements in a single
// network round-trip. PostgreSQL executes all extended-protocol queries sent
// before a single Sync inside one implicit atomic transaction, so any failure
// rolls back the whole flush cleanly without extra BEGIN/COMMIT round-trips.
func (pe *Executor) ExecuteBatch(ctx context.Context, queries []string, argsList [][]any) error {
	if len(queries) == 0 {
		return nil
	}
	if pe.Pool == nil {
		return fmt.Errorf("PostgreSQL connection pool is not initialized")
	}
	if len(queries) != len(argsList) {
		return fmt.Errorf("query and argument batch lengths differ: %d != %d", len(queries), len(argsList))
	}

	batch := &pgx.Batch{}
	for i, q := range queries {
		batch.Queue(q, argsList[i]...)
	}

	br := pe.Pool.SendBatch(ctx, batch)
	for i := 0; i < len(queries); i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("execute PostgreSQL statement %d: %w", i+1, err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("close PostgreSQL batch: %w", err)
	}
	return nil
}

// Close cleans up resources when the system shuts down.
func (pe *Executor) Close() error {
	if pe.Pool != nil {
		slog.Info("SINK (Postgres): Closing connection pool")
		pe.Pool.Close()
		pe.Pool = nil
	}
	return nil
}

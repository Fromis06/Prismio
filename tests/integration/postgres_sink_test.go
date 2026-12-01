//go:build integration

package integration_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultTargetURL       = "postgres://postgres:password@localhost:15433/targetdb?sslmode=disable"
	defaultLaggedTargetURL = "postgres://postgres:password@localhost:15434/targetdb?sslmode=disable"
)

// TestPostgresCDCDataIntegrity checks the final replicated state rather than
// merely checking whether Prismio stayed alive. It catches missing, duplicate,
// incorrectly updated, and incorrectly deleted rows.
func TestPostgresCDCDataIntegrity(t *testing.T) {
	ctx := context.Background()

	sourceURL := envOrDefault("TEST_SOURCE_DB_URL", defaultSourceURL)
	targetURL := envOrDefault("TEST_TARGET_DB_URL", defaultTargetURL)

	sourceDB := openPool(t, ctx, sourceURL, "source")
	defer sourceDB.Close()
	targetDB := openPool(t, ctx, targetURL, "target")
	defer targetDB.Close()

	prepareDatabases(t, ctx, sourceDB, targetDB)

	cfg := testConfig(t, sourceURL, targetURL, t.TempDir())
	cdc := startCDC(t, cfg)
	defer cdc.stop(t, true)

	waitForSlotActive(t, ctx, sourceDB, cdc.listenerResult)

	initial := []integrityRecord{
		{
			ID:         1,
			Name:       "Nguyễn Ánh 🌈",
			Email:      "anh@example.com",
			EmailValid: true,
			Quantity:   7,
			Active:     true,
			Note:       "dòng 1\ndòng 2 — dữ liệu Unicode",
		},
		{
			ID:         2,
			Name:       "Unchanged row",
			EmailValid: false,
			Quantity:   0,
			Active:     false,
			Note:       "must remain unchanged",
		},
	}

	insertRecords(t, ctx, sourceDB, initial)
	waitForExactTargetState(t, ctx, targetDB, cdc.listenerResult, initial, "INSERT")

	updated := slices.Clone(initial)
	updated[0] = integrityRecord{
		ID:         1,
		Name:       "Đã cập nhật ✅",
		EmailValid: false,
		Quantity:   -3,
		Active:     false,
		Note:       `quotes: 'single' and "double"`,
	}
	if _, err := sourceDB.Exec(ctx,
		`UPDATE prismio_integrity_records
		 SET name = $1, email = NULL, quantity = $2, active = $3, note = $4
		 WHERE id = $5`,
		updated[0].Name, updated[0].Quantity, updated[0].Active, updated[0].Note, updated[0].ID,
	); err != nil {
		t.Fatalf("update source row: %v", err)
	}
	waitForExactTargetState(t, ctx, targetDB, cdc.listenerResult, updated, "UPDATE")

	if _, err := sourceDB.Exec(ctx, `DELETE FROM prismio_integrity_records WHERE id = $1`, int64(1)); err != nil {
		t.Fatalf("delete source row: %v", err)
	}
	waitForExactTargetState(t, ctx, targetDB, cdc.listenerResult, updated[1:], "DELETE")
}

// TestPostgresCDCRecoversAfterInFlightCrash slows the target connection, waits
// until only part of a burst has arrived, and then stops Prismio without calling
// Application.Shutdown. The next instance must use the periodic checkpoint and
// retained WAL to converge on the exact source state without duplicates.
func TestPostgresCDCRecoversAfterInFlightCrash(t *testing.T) {
	ctx := context.Background()
	sourceURL := envOrDefault("TEST_SOURCE_DB_URL", defaultSourceURL)
	targetURL := envOrDefault("TEST_TARGET_DB_URL", defaultTargetURL)
	laggedTargetURL := envOrDefault("TEST_LAGGED_TARGET_DB_URL", defaultLaggedTargetURL)
	toxiproxyAPIURL := envOrDefault("TEST_TOXIPROXY_API_URL", defaultToxiproxyAPIURL)

	sourceDB := openPool(t, ctx, sourceURL, "source")
	defer sourceDB.Close()
	targetDB := openPool(t, ctx, targetURL, "target")
	defer targetDB.Close()
	prepareDatabases(t, ctx, sourceDB, targetDB)
	configureTargetLatency(t, ctx, toxiproxyAPIURL, 250*time.Millisecond)

	checkpointDir := t.TempDir()
	firstConfig := testConfig(t, sourceURL, laggedTargetURL, checkpointDir)
	firstConfig.Batch.BatchMaxSize.Store(2)
	firstConfig.Batch.BatchTimeout.Store(20)
	firstConfig.Retry.MaxRetries = 0
	firstRun := startCDC(t, firstConfig)
	defer firstRun.stop(t, false)
	waitForSlotActive(t, ctx, sourceDB, firstRun.listenerResult)

	beforeCrash := []integrityRecord{
		{
			ID:         10,
			Name:       "persisted before crash",
			Email:      "before@example.com",
			EmailValid: true,
			Quantity:   10,
			Active:     true,
			Note:       "this row must not be duplicated after replay",
		},
	}
	insertRecords(t, ctx, sourceDB, beforeCrash)
	waitForExactTargetState(t, ctx, targetDB, firstRun.listenerResult, beforeCrash, "PRE-CRASH INSERT")

	persistedLSN := waitForPersistedCheckpoint(t, firstConfig, 1)
	t.Logf("periodic checkpoint persisted at LSN %d", persistedLSN)

	burst := make([]integrityRecord, 0, crashBurstSize)
	for i := 0; i < crashBurstSize; i++ {
		record := integrityRecord{
			ID:         int64(1_000 + i),
			Name:       fmt.Sprintf("in-flight row %02d 🚧", i),
			EmailValid: i%2 == 0,
			Quantity:   int32(i - crashBurstSize/2),
			Active:     i%3 == 0,
			Note:       fmt.Sprintf("must survive crash and replay: %02d", i),
		}
		if record.EmailValid {
			record.Email = fmt.Sprintf("row-%02d@example.com", i)
		}
		burst = append(burst, record)
	}
	insertRecords(t, ctx, sourceDB, burst)

	expectedAfterRestart := append(slices.Clone(beforeCrash), burst...)
	partialCount := waitForPartialTransfer(
		t,
		ctx,
		targetDB,
		firstRun,
		int64(len(beforeCrash)),
		int64(len(expectedAfterRestart)),
	)
	t.Logf(
		"simulating crash while target has only %d/%d rows",
		partialCount,
		len(expectedAfterRestart),
	)

	// Simulate a crash: cancel in-flight work and release resources, but skip
	// Application.Shutdown so there is no final checkpoint save.
	firstRun.stop(t, false)

	secondConfig := testConfig(t, sourceURL, targetURL, checkpointDir)
	secondRun := startCDC(t, secondConfig)
	defer secondRun.stop(t, true)
	waitForSlotActive(t, ctx, sourceDB, secondRun.listenerResult)
	waitForExactTargetState(
		t,
		ctx,
		targetDB,
		secondRun.listenerResult,
		expectedAfterRestart,
		"IN-FLIGHT CRASH RECOVERY",
	)
}

func configureTargetLatency(t *testing.T, ctx context.Context, apiURL string, latency time.Duration) {
	t.Helper()
	configureDatabaseLatency(t, ctx, apiURL, "prismio_target", "0.0.0.0:8666", "postgres-target:5432", latency)
}

func waitForPartialTransfer(
	t *testing.T,
	ctx context.Context,
	targetDB *pgxpool.Pool,
	run *runningCDC,
	baselineCount int64,
	totalExpected int64,
) int64 {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	var lastCount int64
	var lastCaptured int64
	var lastErr error

	for time.Now().Before(deadline) {
		failIfListenerStopped(t, run.listenerResult)
		lastCaptured = run.application.EventsCount.InsertCount.Load()
		lastErr = targetDB.QueryRow(ctx, `SELECT COUNT(*) FROM prismio_integrity_records`).Scan(&lastCount)
		if lastErr == nil &&
			lastCaptured >= totalExpected &&
			lastCount > baselineCount &&
			lastCount < totalExpected {
			return lastCount
		}
		time.Sleep(25 * time.Millisecond)
	}

	t.Fatalf(
		"could not observe an in-flight partial transfer within %s (captured: %d, target: %d/%d, last error: %v)",
		testTimeout, lastCaptured, lastCount, totalExpected, lastErr,
	)
	return 0
}

func prepareDatabases(t *testing.T, ctx context.Context, sourceDB, targetDB *pgxpool.Pool) {
	t.Helper()
	prepareSourceDatabase(t, ctx, sourceDB)
	if _, err := targetDB.Exec(ctx, `
		DROP TABLE IF EXISTS prismio_integrity_records;
		CREATE TABLE prismio_integrity_records (
			id BIGINT PRIMARY KEY,
			name TEXT NOT NULL,
			email TEXT NULL,
			quantity INTEGER NOT NULL,
			active BOOLEAN NOT NULL,
			note TEXT NOT NULL
		);
	`); err != nil {
		t.Fatalf("prepare target database: %v", err)
	}
}

func waitForExactTargetState(
	t *testing.T,
	ctx context.Context,
	targetDB *pgxpool.Pool,
	listenerResult chan error,
	want []integrityRecord,
	operation string,
) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	var got []integrityRecord
	var lastErr error

	for time.Now().Before(deadline) {
		failIfListenerStopped(t, listenerResult)
		got, lastErr = readTargetState(ctx, targetDB)
		if lastErr == nil && slices.Equal(got, want) {
			t.Logf("%s replicated safely (%d exact rows)", operation, len(got))
			return
		}
		time.Sleep(100 * time.Millisecond)
	}

	t.Fatalf(
		"%s did not reach the expected target state within %s\nlast error: %v\ngot:  %+v\nwant: %+v",
		operation, testTimeout, lastErr, got, want,
	)
}

func readTargetState(ctx context.Context, targetDB *pgxpool.Pool) ([]integrityRecord, error) {
	rows, err := targetDB.Query(ctx, `
		SELECT id, name, COALESCE(email, ''), email IS NOT NULL, quantity, active, note
		FROM prismio_integrity_records
		ORDER BY id
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	records := make([]integrityRecord, 0)
	for rows.Next() {
		var record integrityRecord
		if err := rows.Scan(
			&record.ID,
			&record.Name,
			&record.Email,
			&record.EmailValid,
			&record.Quantity,
			&record.Active,
			&record.Note,
		); err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return records, nil
}

package postgres

import (
	"context"
	"strings"
	"testing"
)

func TestExecutorExecuteBatchEmptyIsNoOp(t *testing.T) {
	executor := &Executor{}

	if err := executor.ExecuteBatch(context.Background(), nil, nil); err != nil {
		t.Fatalf("expected nil error for nil batch, got %v", err)
	}
	if err := executor.ExecuteBatch(context.Background(), []string{}, [][]any{}); err != nil {
		t.Fatalf("expected nil error for empty batch, got %v", err)
	}
}

func TestExecutorExecuteBatchValidatesInput(t *testing.T) {
	executor := &Executor{}

	err := executor.ExecuteBatch(context.Background(), []string{"SELECT 1"}, [][]any{{}})
	if err == nil || !strings.Contains(err.Error(), "not initialized") {
		t.Fatalf("expected uninitialized pool error, got %v", err)
	}
}

func TestExecutorCloseNilPoolIsSafe(t *testing.T) {
	executor := &Executor{}
	if err := executor.Close(); err != nil {
		t.Fatalf("expected nil error closing uninitialized executor, got %v", err)
	}
}

func TestExecutorInitInvalidURL(t *testing.T) {
	executor := &Executor{}
	if err := executor.Init(context.Background(), "://invalid-url"); err == nil {
		t.Fatal("expected Init to fail for an invalid URL")
	}
	if executor.Pool != nil {
		t.Fatal("expected Pool to remain nil after failed Init")
	}
}

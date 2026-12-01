package postgres

import (
	"context"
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

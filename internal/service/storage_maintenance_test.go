package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

type testStorageFlusher struct {
	calls chan struct{}
	block <-chan struct{}
	err   error
	count atomic.Int32
}

func (f *testStorageFlusher) Flush() error {
	f.count.Add(1)
	select {
	case f.calls <- struct{}{}:
	default:
	}
	if f.block != nil {
		<-f.block
	}
	return f.err
}

func TestStorageMaintenanceFlushesPeriodically(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	flusher := &testStorageFlusher{
		calls: make(chan struct{}, 1),
	}
	stop := startStorageMaintenance(ctx, flusher, time.Millisecond, nil)
	defer func() {
		if err := stop(); err != nil {
			t.Errorf("stop storage maintenance: %v", err)
		}
	}()

	select {
	case <-flusher.calls:
	case <-time.After(time.Second):
		t.Fatal("storage flush was not called")
	}
}

func TestStorageMaintenanceDoesNotOverlapFlushes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	block := make(chan struct{})
	flusher := &testStorageFlusher{
		calls: make(chan struct{}, 1),
		block: block,
	}
	stop := startStorageMaintenance(ctx, flusher, time.Millisecond, nil)

	select {
	case <-flusher.calls:
	case <-time.After(time.Second):
		close(block)
		_ = stop()
		t.Fatal("storage flush was not called")
	}

	time.Sleep(10 * time.Millisecond)
	if got := flusher.count.Load(); got != 1 {
		close(block)
		_ = stop()
		t.Fatalf("flush count = %d, want 1 while first flush is running", got)
	}

	close(block)
	if err := stop(); err != nil {
		t.Fatal(err)
	}
}

func TestStorageMaintenanceStopWaitsForBlockedFlush(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	block := make(chan struct{})
	flusher := &testStorageFlusher{
		calls: make(chan struct{}, 1),
		block: block,
	}
	stop := startStorageMaintenance(ctx, flusher, time.Millisecond, nil)

	select {
	case <-flusher.calls:
	case <-time.After(time.Second):
		close(block)
		_ = stop()
		t.Fatal("storage flush was not called")
	}

	done := make(chan error, 1)
	go func() {
		done <- stop()
	}()

	select {
	case err := <-done:
		close(block)
		t.Fatalf("storage maintenance stopped before active flush completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(block)

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("storage maintenance did not join active flush")
	}
}

func TestStorageMaintenanceSavesRoutingNodes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	flusher := &testStorageFlusher{
		calls: make(chan struct{}, 1),
	}
	var saves atomic.Int32
	stop := startStorageMaintenance(ctx, flusher, time.Millisecond, func() error {
		saves.Add(1)
		return nil
	})

	select {
	case <-flusher.calls:
	case <-time.After(time.Second):
		_ = stop()
		t.Fatal("storage flush was not called")
	}

	if err := stop(); err != nil {
		t.Fatal(err)
	}
	if saves.Load() < 2 {
		t.Fatalf("routing saves = %d, want at least periodic and shutdown saves", saves.Load())
	}
}

func TestStorageMaintenanceStopPropagatesFinalFlushError(t *testing.T) {
	wantErr := errors.New("flush failed")
	flusher := &testStorageFlusher{
		calls: make(chan struct{}, 1),
		err:   wantErr,
	}
	stop := startStorageMaintenance(context.Background(), flusher, time.Hour, nil)

	if err := stop(); !errors.Is(err, wantErr) {
		t.Fatalf("stop error = %v, want %v", err, wantErr)
	}
	if got := flusher.count.Load(); got != 1 {
		t.Fatalf("flush count = %d, want one final flush", got)
	}
}

func TestStorageMaintenanceFinalFlushRunsAfterSaveFailure(t *testing.T) {
	wantErr := errors.New("save failed")
	flusher := &testStorageFlusher{
		calls: make(chan struct{}, 1),
	}
	stop := startStorageMaintenance(context.Background(), flusher, time.Hour, func() error {
		return wantErr
	})

	if err := stop(); !errors.Is(err, wantErr) {
		t.Fatalf("stop error = %v, want %v", err, wantErr)
	}
	if got := flusher.count.Load(); got != 1 {
		t.Fatalf("flush count = %d, want one final flush", got)
	}
}

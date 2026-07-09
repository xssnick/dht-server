package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type testStorageFlusher struct {
	calls chan struct{}
	block <-chan struct{}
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
	return nil
}

func TestStorageMaintenanceFlushesPeriodically(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	flusher := &testStorageFlusher{
		calls: make(chan struct{}, 1),
	}
	stop := startStorageMaintenance(ctx, flusher, time.Millisecond, nil)
	defer stop()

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
		stop()
		t.Fatal("storage flush was not called")
	}

	time.Sleep(10 * time.Millisecond)
	if got := flusher.count.Load(); got != 1 {
		close(block)
		stop()
		t.Fatalf("flush count = %d, want 1 while first flush is running", got)
	}

	close(block)
	stop()
}

func TestStorageMaintenanceStopDoesNotWaitForBlockedFlush(t *testing.T) {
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
		stop()
		t.Fatal("storage flush was not called")
	}

	done := make(chan struct{})
	go func() {
		stop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		close(block)
		t.Fatal("storage maintenance stop waited for blocked flush")
	}
	close(block)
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
		stop()
		t.Fatal("storage flush was not called")
	}

	stop()
	if saves.Load() < 2 {
		t.Fatalf("routing saves = %d, want at least periodic and shutdown saves", saves.Load())
	}
}

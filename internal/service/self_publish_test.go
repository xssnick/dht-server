package service

import (
	"context"
	"crypto/ed25519"
	"testing"
	"time"

	"dht-server/internal/config"

	"github.com/xssnick/tonutils-go/adnl/address"
)

type fakeSelfPublishServer struct {
	calls         chan struct{}
	waitForCancel bool
	stored        int
	id            []byte
	err           error
}

func (f *fakeSelfPublishServer) StoreAddress(ctx context.Context, _ address.List, _ time.Duration, _ ed25519.PrivateKey) (int, []byte, error) {
	select {
	case f.calls <- struct{}{}:
	default:
	}
	if f.waitForCancel {
		<-ctx.Done()
		return 0, nil, ctx.Err()
	}
	return f.stored, f.id, f.err
}

func TestSelfPublishLoopJoinsAfterCancellation(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := &fakeSelfPublishServer{
		calls:         make(chan struct{}, 1),
		waitForCancel: true,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := startSelfPublishLoop(ctx, server, address.List{}, nil, time.Hour, time.Hour, metrics)

	select {
	case <-server.calls:
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("self publish did not start")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("self publish did not join after cancellation")
	}
	if got := gatheredCounterValue(t, metrics, "test_dht_self_publish_total", "result", "error"); got != 1 {
		t.Fatalf("failed self publish count = %v, want 1", got)
	}
	if got := gatheredHistogramCount(t, metrics, "test_dht_self_publish_stored_nodes"); got != 1 {
		t.Fatalf("stored-node observations = %d, want 1", got)
	}
}

func TestSelfPublishLoopObservesStoredNodes(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	server := &fakeSelfPublishServer{
		calls:  make(chan struct{}, 1),
		stored: 4,
		id:     []byte{1},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := startSelfPublishLoop(ctx, server, address.List{}, nil, time.Hour, time.Hour, metrics)

	select {
	case <-server.calls:
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("self publish did not start")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("self publish did not join after cancellation")
	}

	if got := gatheredCounterValue(t, metrics, "test_dht_self_publish_total", "result", "success"); got != 1 {
		t.Fatalf("successful self publish count = %v, want 1", got)
	}
	if got := gatheredHistogramSum(t, metrics, "test_dht_self_publish_stored_nodes"); got != 4 {
		t.Fatalf("stored-node observation sum = %v, want 4", got)
	}
}

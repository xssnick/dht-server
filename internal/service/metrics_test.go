package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"syscall"
	"testing"
	"time"

	"dht-server/internal/config"
	"dht-server/internal/dht"
	"dht-server/internal/valuestore"
)

func TestNewServerMetricsDisabled(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if metrics != nil {
		t.Fatal("disabled metrics should be nil")
	}
}

func TestServerMetricsGather(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, func() int {
		return 7
	}, func() int {
		return 11
	})
	if err != nil {
		t.Fatal(err)
	}

	metrics.ObserveIncomingStore("accepted")
	metrics.ObserveLocalStore(nil)
	metrics.ObserveDHTQuery("findValue", nil)
	metrics.ObserveStorageFlush(25*time.Millisecond, nil)
	metrics.ObserveSelfPublish(3, nil)

	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}

	seen := map[string]bool{}
	for _, family := range families {
		seen[family.GetName()] = true
	}
	for _, name := range []string{
		"test_dht_incoming_store_total",
		"test_dht_local_store_total",
		"test_dht_stored_values",
		"test_dht_active_peers",
		"test_dht_dht_queries_total",
		"test_dht_storage_flush_total",
		"test_dht_storage_flush_duration_seconds",
		"test_dht_self_publish_total",
		"test_dht_self_publish_stored_nodes",
	} {
		if !seen[name] {
			t.Fatalf("metric %s was not gathered", name)
		}
	}
}

func TestMetricsHTTPServerStopsAndJoinsOnContextCancel(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	server, err := startMetricsServer(ctx, "127.0.0.1:0", metrics.Registry())
	if err != nil {
		if errors.Is(err, syscall.EPERM) {
			t.Skipf("loopback listener unavailable in sandbox: %v", err)
		}
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		_ = server.Stop()
	})

	client := http.Client{Timeout: time.Second}
	resp, err := client.Get("http://" + server.listener.Addr().String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	_, readErr := io.Copy(io.Discard, resp.Body)
	closeErr := resp.Body.Close()
	if readErr != nil || closeErr != nil {
		t.Fatalf("read metrics response: %v; close: %v", readErr, closeErr)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("metrics status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	cancel()
	select {
	case <-server.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("metrics Serve did not stop after context cancellation")
	}
	if err = server.Stop(); err != nil {
		t.Fatalf("Stop() error = %v", err)
	}
	select {
	case <-server.stopDone:
	default:
		t.Fatal("Stop returned before shutdown completion was joined")
	}
}

func TestMetricsHTTPServerImmediateStop(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	server, err := startMetricsServer(context.Background(), "127.0.0.1:0", metrics.Registry())
	if err != nil {
		if errors.Is(err, syscall.EPERM) {
			t.Skipf("loopback listener unavailable in sandbox: %v", err)
		}
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- server.Stop()
	}()
	select {
	case err = <-done:
		if err != nil {
			t.Fatalf("Stop() error = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("immediate Stop did not join Serve")
	}
}

func TestObservedStorePreservesOptionalStoreInterfaces(t *testing.T) {
	base, err := valuestore.Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}

	store := newObservedStore(base, nil)
	if _, ok := any(store).(interface {
		Keys() ([][]byte, error)
	}); !ok {
		t.Fatal("observed store does not expose Keys")
	}
	if _, ok := any(store).(interface {
		PageKeys([]byte, int) ([][]byte, bool, error)
	}); !ok {
		t.Fatal("observed store does not expose PageKeys")
	}
	if _, ok := any(store).(interface {
		NewKeyIterator() dht.ValueStoreKeyIterator
	}); !ok {
		t.Fatal("observed store does not expose NewKeyIterator")
	}
	if _, ok := any(store).(interface {
		Update([]byte, func(*dht.Value) (*dht.Value, bool, error)) (bool, error)
	}); !ok {
		t.Fatal("observed store does not expose Update")
	}
	if _, ok := any(store).(interface {
		DeleteExpired(int64) error
	}); !ok {
		t.Fatal("observed store does not expose DeleteExpired")
	}
}

func TestObservedStoreFlushMetrics(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	base, err := valuestore.Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = base.Close()
	})

	if err = newObservedStore(base, metrics).Flush(); err != nil {
		t.Fatal(err)
	}
	if got := gatheredCounterValue(t, metrics, "test_dht_storage_flush_total", "result", "success"); got != 1 {
		t.Fatalf("successful flush count = %v, want 1", got)
	}
	if got := gatheredHistogramCount(t, metrics, "test_dht_storage_flush_duration_seconds"); got != 1 {
		t.Fatalf("flush duration observations = %d, want 1", got)
	}
}

func TestObservedStoreUpdateMetrics(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	base, err := valuestore.Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = base.Close()
	})
	store := newObservedStore(base, metrics)
	keyID := make([]byte, 32)

	changed, err := store.Update(keyID, func(*dht.Value) (*dht.Value, bool, error) {
		return nil, false, nil
	})
	if err != nil || changed {
		t.Fatalf("no-op update = (%t, %v), want (false, nil)", changed, err)
	}
	if got := gatheredCounterValue(t, metrics, "test_dht_local_store_total", "result", "success"); got != 0 {
		t.Fatalf("no-op local store count = %v, want 0", got)
	}

	changed, err = store.Update(keyID, func(*dht.Value) (*dht.Value, bool, error) {
		return &dht.Value{}, true, nil
	})
	if err != nil || !changed {
		t.Fatalf("changed update = (%t, %v), want (true, nil)", changed, err)
	}
	if got := gatheredCounterValue(t, metrics, "test_dht_local_store_total", "result", "success"); got != 1 {
		t.Fatalf("successful local store count = %v, want 1", got)
	}

	wantErr := errors.New("update failed")
	changed, err = store.Update(keyID, func(*dht.Value) (*dht.Value, bool, error) {
		return nil, false, wantErr
	})
	if !errors.Is(err, wantErr) || changed {
		t.Fatalf("failed update = (%t, %v), want (false, %v)", changed, err, wantErr)
	}
	if got := gatheredCounterValue(t, metrics, "test_dht_local_store_total", "result", "error"); got != 1 {
		t.Fatalf("failed local store count = %v, want 1", got)
	}
}

func gatheredCounterValue(t *testing.T, metrics *serverMetrics, familyName, labelName, labelValue string) float64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != familyName {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == labelName && label.GetValue() == labelValue {
					return metric.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

func gatheredHistogramCount(t *testing.T, metrics *serverMetrics, familyName string) uint64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == familyName && len(family.GetMetric()) > 0 {
			return family.GetMetric()[0].GetHistogram().GetSampleCount()
		}
	}
	return 0
}

func gatheredHistogramSum(t *testing.T, metrics *serverMetrics, familyName string) float64 {
	t.Helper()
	families, err := metrics.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() == familyName && len(family.GetMetric()) > 0 {
			return family.GetMetric()[0].GetHistogram().GetSampleSum()
		}
	}
	return 0
}

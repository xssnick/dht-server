package service

import (
	"testing"

	"dht-server/internal/config"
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
	} {
		if !seen[name] {
			t.Fatalf("metric %s was not gathered", name)
		}
	}
	for _, name := range []string{
		"test_dht_storage_flush_total",
		"test_dht_storage_flush_duration_seconds",
		"test_dht_self_publish_total",
		"test_dht_self_publish_stored_nodes",
	} {
		if seen[name] {
			t.Fatalf("metric %s should not be registered", name)
		}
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
		DeleteExpired(int64) error
	}); !ok {
		t.Fatal("observed store does not expose DeleteExpired")
	}
}

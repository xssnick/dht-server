package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"dht-server/internal/config"
	"dht-server/internal/valuestore"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog/log"
	"github.com/xssnick/tonutils-go/adnl/dht"
)

type serverMetrics struct {
	registry       *prometheus.Registry
	localStores    *prometheus.CounterVec
	incomingStores *prometheus.CounterVec
	dhtQueries     *prometheus.CounterVec
}

func newServerMetrics(cfg config.MetricsConfig, valuesLen, activePeersLen func() int) (*serverMetrics, error) {
	if !cfg.Enabled {
		return nil, nil
	}

	namespace := strings.TrimSpace(cfg.Namespace)
	if namespace == "" {
		namespace = config.DefaultMetricsNamespace
	}
	if valuesLen == nil {
		valuesLen = func() int {
			return 0
		}
	}
	if activePeersLen == nil {
		activePeersLen = func() int {
			return 0
		}
	}

	m := &serverMetrics{
		registry: prometheus.NewRegistry(),
		localStores: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "local_store_total",
			Help:      "Total local DHT value store writes by result.",
		}, []string{"result"}),
		incomingStores: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "incoming_store_total",
			Help:      "Total incoming dht.store admissions by result.",
		}, []string{"result"}),
		dhtQueries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "dht_queries_total",
			Help:      "Total incoming DHT queries by method and result.",
		}, []string{"method", "result"}),
	}

	valueGauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "stored_values",
		Help:      "Current number of DHT values kept in memory.",
	}, func() float64 {
		return float64(valuesLen())
	})
	activePeersGauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "active_peers",
		Help:      "Current number of active DHT peers in routing buckets.",
	}, func() float64 {
		return float64(activePeersLen())
	})

	metricCollectors := []prometheus.Collector{
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		valueGauge,
		activePeersGauge,
		m.localStores,
		m.incomingStores,
		m.dhtQueries,
	}
	for _, collector := range metricCollectors {
		if err := m.registry.Register(collector); err != nil {
			return nil, fmt.Errorf("register metrics collector: %w", err)
		}
	}

	return m, nil
}

func (m *serverMetrics) Registry() *prometheus.Registry {
	return m.registry
}

func (m *serverMetrics) ObserveLocalStore(err error) {
	m.localStores.WithLabelValues(resultLabel(err)).Inc()
}

func (m *serverMetrics) ObserveIncomingStore(result string) {
	m.incomingStores.WithLabelValues(result).Inc()
}

func (m *serverMetrics) ObserveDHTQuery(method string, err error) {
	method = strings.TrimSpace(method)
	if method == "" {
		method = "unknown"
	}
	m.dhtQueries.WithLabelValues(method, resultLabel(err)).Inc()
}

func resultLabel(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}

func startMetricsServer(ctx context.Context, addr string, registry *prometheus.Registry) error {
	if strings.TrimSpace(addr) == "" || registry == nil {
		return nil
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	server := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			log.Warn().Err(err).Str("metrics_addr", listener.Addr().String()).Msg("failed to stop metrics server")
		}
	}()

	go func() {
		log.Info().
			Str("metrics_addr", listener.Addr().String()).
			Str("metrics_url", "http://"+listener.Addr().String()+"/metrics").
			Msg("started prometheus metrics server")
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Error().Err(err).Str("metrics_addr", listener.Addr().String()).Msg("metrics server stopped")
		}
	}()

	return nil
}

type observedStore struct {
	base    *valuestore.Store
	metrics *serverMetrics
}

func newObservedStore(base *valuestore.Store, metrics *serverMetrics) *observedStore {
	return &observedStore{
		base:    base,
		metrics: metrics,
	}
}

func (s *observedStore) Get(keyID []byte) (*dht.Value, error) {
	return s.base.Get(keyID)
}

func (s *observedStore) Put(keyID []byte, value *dht.Value) error {
	err := s.base.Put(keyID, value)
	if s.metrics != nil {
		s.metrics.ObserveLocalStore(err)
	}
	return err
}

func (s *observedStore) Delete(keyID []byte) error {
	return s.base.Delete(keyID)
}

func (s *observedStore) ForEach(fn func(keyID []byte, value *dht.Value) error) error {
	return s.base.ForEach(fn)
}

func (s *observedStore) Keys() ([][]byte, error) {
	return s.base.Keys()
}

func (s *observedStore) DeleteExpired(now int64) error {
	return s.base.DeleteExpired(now)
}

func (s *observedStore) Close() error {
	return s.base.Close()
}

func (s *observedStore) Flush() error {
	return s.base.Flush()
}

func (s *observedStore) LoadRoutingNodes() ([]*dht.Node, error) {
	return s.base.LoadRoutingNodes()
}

func (s *observedStore) StoreRoutingNodes(nodes []*dht.Node) error {
	return s.base.StoreRoutingNodes(nodes)
}

func (s *observedStore) Len() int {
	return s.base.Len()
}

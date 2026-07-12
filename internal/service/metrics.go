package service

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dht-server/internal/config"
	"dht-server/internal/dht"
	"dht-server/internal/valuestore"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog/log"
)

type serverMetrics struct {
	registry                   *prometheus.Registry
	localStores                *prometheus.CounterVec
	incomingStores             *prometheus.CounterVec
	dhtQueries                 *prometheus.CounterVec
	storageFlushes             *prometheus.CounterVec
	storageFlushDuration       prometheus.Histogram
	selfPublishes              *prometheus.CounterVec
	selfPublishStoredNodeCount prometheus.Histogram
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
		storageFlushes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "storage_flush_total",
			Help:      "Total value-store flushes by result.",
		}, []string{"result"}),
		storageFlushDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "storage_flush_duration_seconds",
			Help:      "Value-store flush duration in seconds.",
			Buckets:   prometheus.ExponentialBuckets(0.001, 2, 15),
		}),
		selfPublishes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: namespace,
			Name:      "self_publish_total",
			Help:      "Total self-address publish attempts by result.",
		}, []string{"result"}),
		selfPublishStoredNodeCount: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Name:      "self_publish_stored_nodes",
			Help:      "Number of DHT nodes that accepted each self-address publish attempt.",
			Buckets:   []float64{0, 1, 2, 3, 5, 8, 13, 20},
		}),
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
		m.storageFlushes,
		m.storageFlushDuration,
		m.selfPublishes,
		m.selfPublishStoredNodeCount,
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

func (m *serverMetrics) ObserveStorageFlush(duration time.Duration, err error) {
	m.storageFlushes.WithLabelValues(resultLabel(err)).Inc()
	m.storageFlushDuration.Observe(duration.Seconds())
}

func (m *serverMetrics) ObserveSelfPublish(storedNodes int, err error) {
	m.selfPublishes.WithLabelValues(resultLabel(err)).Inc()
	m.selfPublishStoredNodeCount.Observe(float64(storedNodes))
}

func resultLabel(err error) string {
	if err != nil {
		return "error"
	}
	return "success"
}

type metricsHTTPServer struct {
	server   *http.Server
	listener net.Listener

	serveDone chan struct{}
	stopWatch chan struct{}
	stopDone  chan struct{}
	stopOnce  sync.Once
	stopping  atomic.Bool

	serveErr error
	stopErr  error
}

func startMetricsServer(ctx context.Context, addr string, registry *prometheus.Registry) (*metricsHTTPServer, error) {
	if strings.TrimSpace(addr) == "" || registry == nil {
		return nil, nil
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}

	handle := &metricsHTTPServer{
		server: &http.Server{
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
		listener:  listener,
		serveDone: make(chan struct{}),
		stopWatch: make(chan struct{}),
		stopDone:  make(chan struct{}),
	}

	go func() {
		log.Info().
			Str("metrics_addr", listener.Addr().String()).
			Str("metrics_url", "http://"+listener.Addr().String()+"/metrics").
			Msg("started prometheus metrics server")
		handle.serveErr = handle.server.Serve(listener)
		if errors.Is(handle.serveErr, http.ErrServerClosed) ||
			handle.stopping.Load() && errors.Is(handle.serveErr, net.ErrClosed) {
			handle.serveErr = nil
		}
		close(handle.serveDone)
	}()

	go func() {
		select {
		case <-ctx.Done():
			if err := handle.Stop(); err != nil {
				log.Warn().Err(err).Str("metrics_addr", listener.Addr().String()).Msg("failed to stop metrics server")
			}
		case <-handle.serveDone:
		case <-handle.stopWatch:
		}
	}()

	return handle, nil
}

func (s *metricsHTTPServer) Done() <-chan struct{} {
	return s.serveDone
}

func (s *metricsHTTPServer) Stop() error {
	if s == nil {
		return nil
	}

	s.stopOnce.Do(func() {
		s.stopping.Store(true)
		close(s.stopWatch)

		listenerErr := s.listener.Close()
		if errors.Is(listenerErr, net.ErrClosed) {
			listenerErr = nil
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		shutdownErr := s.server.Shutdown(shutdownCtx)
		cancel()

		var closeErr error
		if shutdownErr != nil {
			closeErr = s.server.Close()
		}
		<-s.serveDone
		s.stopErr = errors.Join(listenerErr, shutdownErr, closeErr, s.serveErr)
		close(s.stopDone)
	})

	<-s.stopDone
	return s.stopErr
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

func (s *observedStore) Update(keyID []byte, update func(*dht.Value) (*dht.Value, bool, error)) (bool, error) {
	changed, err := s.base.Update(keyID, update)
	if s.metrics != nil && (changed || err != nil) {
		s.metrics.ObserveLocalStore(err)
	}
	return changed, err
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

func (s *observedStore) PageKeys(after []byte, limit int) ([][]byte, bool, error) {
	return s.base.PageKeys(after, limit)
}

func (s *observedStore) NewKeyIterator() dht.ValueStoreKeyIterator {
	return s.base.NewKeyIterator()
}

func (s *observedStore) DeleteExpired(now int64) error {
	return s.base.DeleteExpired(now)
}

func (s *observedStore) Close() error {
	return s.base.Close()
}

func (s *observedStore) Flush() error {
	if s.metrics == nil {
		return s.base.Flush()
	}

	startedAt := time.Now()
	err := s.base.Flush()
	s.metrics.ObserveStorageFlush(time.Since(startedAt), err)
	return err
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

package service

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	rand "math/rand/v2"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"dht-server/internal/config"
	"dht-server/internal/dht"
	"dht-server/internal/valuestore"

	"github.com/rs/zerolog/log"
	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/liteclient"
)

type Options struct {
	ConfigPath          string
	GlobalConfigURL     string
	ReplaceGlobalConfig bool
	SkipConfigCheck     bool
	PprofAddr           string
	ExternalIPLookup    func(context.Context) (string, error)
	ConsoleInput        io.Reader
	ConsoleOutput       io.Writer
}

func Run(opts Options) (resultErr error) {
	startedAt := time.Now()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startPprof(ctx, strings.TrimSpace(opts.PprofAddr))

	result, err := config.LoadOrCreate(ctx, opts.ConfigPath, opts.ExternalIPLookup)
	if err != nil {
		return err
	}
	if result.Created {
		if opts.SkipConfigCheck {
			fmt.Fprintf(os.Stdout, "created default config %s and continuing startup due --skip-cfg-check\n", displayConfigPath(opts.ConfigPath))
		} else {
			fmt.Fprintf(os.Stdout, "created default config %s; review and approve config.json settings, then start the server again\n", displayConfigPath(opts.ConfigPath))
			return nil
		}
	}
	cfg := result.Config

	key, err := cfg.PrivateKey()
	if err != nil {
		return err
	}

	gw := adnl.NewGateway(key)
	if err = gw.StartServer(cfg.ListenAddr); err != nil {
		return fmt.Errorf("start adnl gateway: %w", err)
	}

	addr, err := makePublicAddress(cfg.PublicAddr)
	if err != nil {
		return errors.Join(err, cleanupError("close adnl gateway", gw.Close()))
	}
	gw.SetAddressList([]address.Address{addr})
	gatewayAddresses := gw.GetAddressList()

	baseStore, err := valuestore.Open(cfg.Storage.Path, cfg.MaxKeys, cfg.Storage.IsEnabled())
	if err != nil {
		return errors.Join(err, cleanupError("close adnl gateway", gw.Close()))
	}
	if err = baseStore.StoreADNLStartTime(gatewayAddresses.ReinitDate); err != nil {
		return errors.Join(
			fmt.Errorf("persist ADNL start time: %w", err),
			cleanupError("close value store", baseStore.Close()),
			cleanupError("close adnl gateway", gw.Close()),
		)
	}

	var activePeersLen func() int
	metrics, err := newServerMetrics(cfg.Metrics, baseStore.Len, func() int {
		if activePeersLen == nil {
			return 0
		}
		return activePeersLen()
	})
	if err != nil {
		return errors.Join(
			err,
			cleanupError("close value store", baseStore.Close()),
			cleanupError("close adnl gateway", gw.Close()),
		)
	}
	store := newObservedStore(baseStore, metrics)

	storedRoutingNodes, err := loadStoredRoutingNodes(baseStore, cfg.Storage.IsEnabled())
	if err != nil {
		return errors.Join(
			err,
			cleanupError("close value store", store.Close()),
			cleanupError("close adnl gateway", gw.Close()),
		)
	}

	server, err := createDHTServer(ctx, gw, key, cfg, opts.GlobalConfigURL, opts.ReplaceGlobalConfig, storedRoutingNodes, store)
	if err != nil {
		return errors.Join(
			err,
			cleanupError("close value store", store.Close()),
			cleanupError("close adnl gateway", gw.Close()),
		)
	}

	activePeersLen = server.ActiveNodesCount
	var metricsHTTP *metricsHTTPServer
	if metrics != nil {
		server.SetQueryHook(metrics.ObserveDHTQuery)
		metricsHTTP, err = startMetricsServer(ctx, cfg.Metrics.ListenAddr, metrics.Registry())
		if err != nil {
			serverErr := server.Close()
			return errors.Join(
				fmt.Errorf("start metrics server: %w", err),
				cleanupError("stop dht server", serverErr),
				cleanupError("close value store", store.Close()),
			)
		}
	}

	storeLimiter := newStoreRateLimiter(cfg.StoreRateLimit)
	if hook := storeAdmissionHook(storeLimiter, metrics); hook != nil {
		server.SetQueryAdmissionHook(hook)
	}
	if storeLimiter != nil {
		defer storeLimiter.Close()
		log.Info().
			Float64("per_sec", cfg.StoreRateLimit.PerSecond).
			Int64("burst", cfg.StoreRateLimit.Burst).
			Msg("store rate limiter enabled")
	}
	defer func() {
		if err := server.Close(); err != nil {
			resultErr = errors.Join(resultErr, cleanupError("stop dht server", err))
		}
		// Store close is idempotent. Calling it explicitly also propagates the
		// completed close result if the server initiated shutdown first.
		if err := store.Close(); err != nil {
			resultErr = errors.Join(resultErr, cleanupError("close value store", err))
		}
	}()
	metricsStopped := false
	defer func() {
		if metricsHTTP == nil || metricsStopped {
			return
		}
		if err := metricsHTTP.Stop(); err != nil {
			resultErr = errors.Join(resultErr, cleanupError("stop metrics server", err))
		}
	}()
	stopStorageMaintenance := startStorageMaintenance(ctx, store, cfg.Storage.FlushInterval.Duration, func() error {
		if !cfg.Storage.IsEnabled() {
			return nil
		}
		return store.StoreRoutingNodes(server.RoutingNodes())
	})
	defer func() {
		if err := stopStorageMaintenance(); err != nil {
			resultErr = errors.Join(resultErr, cleanupError("stop storage maintenance", err))
		}
	}()
	if opts.ConsoleInput != nil && opts.ConsoleOutput != nil {
		go runConsole(ctx, opts.ConsoleInput, opts.ConsoleOutput, func() consoleStatus {
			routing := server.RoutingTableStats()
			return consoleStatus{
				Uptime:                  time.Since(startedAt),
				ADNLID:                  hex.EncodeToString(gw.GetID()),
				ListenAddr:              cfg.ListenAddr,
				PublicAddr:              cfg.PublicAddr,
				StoredKeys:              store.Len(),
				MaxKeys:                 cfg.MaxKeys,
				ActivePeers:             routing.ActiveNodes,
				BackupPeers:             routing.BackupNodes,
				FilledBuckets:           routing.FilledBuckets,
				TotalBuckets:            routing.TotalBuckets,
				StoreRateLimitEnabled:   cfg.StoreRateLimit.IsEnabled(),
				StoreRateLimitPerSecond: cfg.StoreRateLimit.PerSecond,
				StoreRateLimitBurst:     cfg.StoreRateLimit.Burst,
				StorageEnabled:          cfg.Storage.IsEnabled(),
			}
		})
	}

	pub := key.Public().(ed25519.PublicKey)
	log.Info().
		Str("listen", cfg.ListenAddr).
		Str("public", cfg.PublicAddr).
		Str("adnl_id", hex.EncodeToString(gw.GetID())).
		Int("values", store.Len()).
		Bool("storage", cfg.Storage.IsEnabled()).
		Dur("storage_flush_interval", cfg.Storage.FlushInterval.Duration).
		Msg("dht server started")
	log.Info().Hex("public_key", pub).Msg("dht public key")

	routingFillDone := startDHTRoutingFill(ctx, server, gw.GetID(), cfg.DHT)
	selfPublishDone := startSelfPublishLoop(ctx, server, gatewayAddresses, key, cfg.SelfPublishTTL.Duration, cfg.SelfPublishInterval.Duration, metrics)

	if metricsHTTP == nil {
		<-ctx.Done()
	} else {
		select {
		case <-ctx.Done():
		case <-metricsHTTP.Done():
			// A metrics listener failure is fatal: cancel the sibling loops and
			// return the Serve error after all goroutines have been joined.
			stop()
		}
	}
	<-routingFillDone
	<-selfPublishDone
	if metricsHTTP != nil {
		metricsStopped = true
		if err = metricsHTTP.Stop(); err != nil {
			resultErr = errors.Join(resultErr, cleanupError("stop metrics server", err))
		}
	}
	log.Info().Msg("stopping dht server")
	return
}

func createDHTServer(ctx context.Context, gw *adnl.Gateway, key ed25519.PrivateKey, cfg *config.Config, globalConfigURL string, replaceGlobalConfig bool, storedRoutingNodes []*dht.Node, store dht.ValueStore) (*dht.Server, error) {
	globalCfg, err := loadGlobalConfig(ctx, cfg, globalConfigURL, replaceGlobalConfig)
	if err != nil {
		return nil, err
	}
	if len(storedRoutingNodes) > 0 {
		added := mergeStoredRoutingNodes(globalCfg, storedRoutingNodes)
		if added > 0 {
			log.Info().Int("peers", added).Msg("loaded cached active dht peers")
		}
	}
	return dht.NewServerFromConfig(gw, key, globalCfg, store)
}

func loadGlobalConfig(ctx context.Context, cfg *config.Config, globalConfigURL string, replaceGlobalConfig bool) (*liteclient.GlobalConfig, error) {
	result, err := config.EnsureGlobalConfig(ctx, cfg.GlobalConfigPath, globalConfigURL, replaceGlobalConfig)
	if err != nil {
		return nil, fmt.Errorf("prepare global config: %w", err)
	}
	if result.Downloaded {
		log.Info().
			Str("path", cfg.GlobalConfigPath).
			Str("url", globalConfigURL).
			Bool("replace", replaceGlobalConfig).
			Msg("downloaded global config")
	}

	globalCfg, err := liteclient.GetConfigFromFile(cfg.GlobalConfigPath)
	if err != nil {
		return nil, fmt.Errorf("load global config file: %w", err)
	}
	return globalCfg, nil
}

func makePublicAddress(publicAddr string) (address.Address, error) {
	host, portText, err := net.SplitHostPort(publicAddr)
	if err != nil {
		return nil, fmt.Errorf("bad public_addr: %w", err)
	}
	port, err := net.LookupPort("udp", portText)
	if err != nil {
		return nil, fmt.Errorf("bad public_addr port: %w", err)
	}

	ip := net.ParseIP(host)
	if ip == nil {
		addrs, err := net.LookupIP(host)
		if err != nil {
			return nil, fmt.Errorf("resolve public_addr host: %w", err)
		}
		for _, candidate := range addrs {
			if candidate.To4() != nil || candidate.To16() != nil {
				ip = candidate
				break
			}
		}
	}
	if ip == nil {
		return nil, fmt.Errorf("public_addr host has no ip")
	}

	addr, err := address.NewAddress(ip, int32(port))
	if err != nil {
		return nil, fmt.Errorf("build public dht address: %w", err)
	}
	if address.IsZero(addr) {
		return nil, fmt.Errorf("public_addr must not be unspecified")
	}
	return addr, nil
}

type selfPublishServer interface {
	StoreAddress(context.Context, address.List, time.Duration, ed25519.PrivateKey) (int, []byte, error)
}

func startSelfPublishLoop(ctx context.Context, server selfPublishServer, list address.List, key ed25519.PrivateKey, ttl, interval time.Duration, metrics *serverMetrics) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		publishSelfLoop(ctx, server, list, key, ttl, interval, metrics)
	}()
	return done
}

func publishSelfLoop(ctx context.Context, server selfPublishServer, list address.List, key ed25519.PrivateKey, ttl, interval time.Duration, metrics *serverMetrics) {
	publish := func() {
		ctxPublish, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()

		stored, id, err := server.StoreAddress(ctxPublish, list, ttl, key)
		if metrics != nil {
			metrics.ObserveSelfPublish(stored, err)
		}
		if err != nil {
			log.Error().Err(err).Msg("self address publish failed")
			return
		}
		log.Info().
			Str("adnl_id", hex.EncodeToString(id)).
			Int("stored", stored).
			Msg("self address published")
	}

	publish()
	timer := time.NewTimer(nextSelfPublishDelay(interval))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			publish()
			timer.Reset(nextSelfPublishDelay(interval))
		}
	}
}

func nextSelfPublishDelay(interval time.Duration) time.Duration {
	return interval + time.Duration(rand.Int64N(int64(interval)))
}

type storageFlusher interface {
	Flush() error
}

func startStorageMaintenance(ctx context.Context, store storageFlusher, interval time.Duration, saveRoutingNodes func() error) func() error {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var shutdownErr error

	go func() {
		defer close(done)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		run := func(logErrors bool) error {
			var result error
			if saveRoutingNodes != nil {
				if err := saveRoutingNodes(); err != nil {
					if logErrors {
						log.Error().Err(err).Msg("dht peers save failed")
					}
					result = errors.Join(result, fmt.Errorf("save dht peers: %w", err))
				}
			}
			if err := store.Flush(); err != nil {
				if logErrors {
					log.Error().Err(err).Msg("storage flush failed")
				}
				result = errors.Join(result, fmt.Errorf("flush storage: %w", err))
			}
			return result
		}

		for {
			if ctx.Err() != nil {
				shutdownErr = run(false)
				return
			}

			select {
			case <-ctx.Done():
				shutdownErr = run(false)
				return
			case <-ticker.C:
				_ = run(true)
			}
		}
	}()

	return func() error {
		cancel()
		<-done
		return shutdownErr
	}
}

func displayConfigPath(path string) string {
	path = strings.TrimSpace(path)
	if path == "" {
		path = "config.json"
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return path
	}
	return abs
}

func cleanupError(action string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", action, err)
}

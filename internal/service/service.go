package service

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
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

func Run(opts Options) error {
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
		_ = gw.Close()
		return err
	}
	gw.SetAddressList([]address.Address{addr})

	baseStore, err := valuestore.Open(cfg.Storage.Path, cfg.MaxKeys, cfg.Storage.IsEnabled())
	if err != nil {
		_ = gw.Close()
		return err
	}

	var activePeersLen func() int
	metrics, err := newServerMetrics(cfg.Metrics, baseStore.Len, func() int {
		if activePeersLen == nil {
			return 0
		}
		return activePeersLen()
	})
	if err != nil {
		_ = baseStore.Close()
		_ = gw.Close()
		return err
	}
	store := newObservedStore(baseStore, metrics)

	storedRoutingNodes, err := loadStoredRoutingNodes(baseStore, cfg.Storage.IsEnabled())
	if err != nil {
		_ = store.Close()
		_ = gw.Close()
		return err
	}

	server, err := createDHTServer(ctx, gw, key, cfg, opts.GlobalConfigURL, opts.ReplaceGlobalConfig, storedRoutingNodes, store)
	if err != nil {
		_ = store.Close()
		_ = gw.Close()
		return err
	}

	activePeersLen = server.ActiveNodesCount
	if metrics != nil {
		server.SetQueryHook(metrics.ObserveDHTQuery)
		if err = startMetricsServer(ctx, cfg.Metrics.ListenAddr, metrics.Registry()); err != nil {
			_ = server.Close()
			return fmt.Errorf("start metrics server: %w", err)
		}
	}

	storeLimiter := newStoreRateLimiter(cfg.StoreRateLimit)
	if hook := storeAdmissionHook(storeLimiter, metrics); hook != nil {
		server.SetQueryAdmissionHook(hook)
	}
	if hook := storeHook(metrics); hook != nil {
		server.SetStoreHook(hook)
	}
	if storeLimiter != nil {
		defer storeLimiter.Close()
		log.Info().
			Float64("per_sec", cfg.StoreRateLimit.PerSecond).
			Int64("burst", cfg.StoreRateLimit.Burst).
			Msg("store rate limiter enabled")
	}
	defer server.Close()
	stopStorageMaintenance := startStorageMaintenance(ctx, store, cfg.Storage.FlushInterval.Duration, func() error {
		if !cfg.Storage.IsEnabled() {
			return nil
		}
		return store.StoreRoutingNodes(server.RoutingNodes())
	})
	defer stopStorageMaintenance()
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

	startDHTRoutingFill(ctx, server, gw.GetID(), cfg.DHT)
	go publishSelfLoop(ctx, server, gw.GetAddressList(), key, cfg.SelfPublishTTL.Duration, cfg.SelfPublishInterval.Duration)

	<-ctx.Done()
	log.Info().Msg("stopping dht server")
	return nil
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

func publishSelfLoop(ctx context.Context, server *dht.Server, list address.List, key ed25519.PrivateKey, ttl, interval time.Duration) {
	publish := func() {
		ctxPublish, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()

		stored, id, err := server.StoreAddress(ctxPublish, list, ttl, key)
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

func startStorageMaintenance(ctx context.Context, store storageFlusher, interval time.Duration, saveRoutingNodes func() error) func() {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})

	go func() {
		defer close(done)

		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		var flushDone <-chan struct{}
		for {
			select {
			case <-ctx.Done():
				if saveRoutingNodes != nil {
					if err := saveRoutingNodes(); err != nil {
						log.Error().Err(err).Msg("dht peers save failed")
					}
				}
				if flushDone != nil {
					select {
					case <-flushDone:
					default:
						log.Warn().Msg("storage flush still running during shutdown")
					}
				}
				return
			case <-ticker.C:
				if saveRoutingNodes != nil {
					if err := saveRoutingNodes(); err != nil {
						log.Error().Err(err).Msg("dht peers save failed")
					}
				}
				if flushDone != nil {
					select {
					case <-flushDone:
						flushDone = nil
					default:
						log.Warn().Msg("storage flush skipped because previous flush is still running")
						continue
					}
				}

				flushCh := make(chan struct{})
				flushDone = flushCh
				go func() {
					defer close(flushCh)

					err := store.Flush()
					if err != nil {
						log.Error().Err(err).Msg("storage flush failed")
					}
				}()
			}
		}
	}()

	return func() {
		cancel()
		<-done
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

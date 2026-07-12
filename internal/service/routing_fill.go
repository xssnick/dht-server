package service

import (
	"context"
	rand "math/rand/v2"
	"sync"
	"time"

	"dht-server/internal/config"
	"dht-server/internal/dht"

	"github.com/rs/zerolog/log"
)

const (
	dhtRoutingBucketCount       = 256
	dhtRoutingFillLookupTimeout = 10 * time.Second
)

type dhtRoutingFillServer interface {
	CrawlNodes(ctx context.Context, keyID []byte, maxQueries int) []*dht.Node
	RoutingTableStats() dht.RoutingTableStats
}

type dhtRoutingFillSettings struct {
	StartupTargets       int
	StartupWorkers       int
	StartupCrawlQueries  int
	PeriodicTargets      int
	PeriodicWorkers      int
	PeriodicCrawlQueries int
	PeriodicInterval     time.Duration
}

type dhtRoutingFiller struct {
	server   dhtRoutingFillServer
	selfID   []byte
	settings dhtRoutingFillSettings
	cursor   int
}

func startDHTRoutingFill(ctx context.Context, server dhtRoutingFillServer, selfID []byte, cfg config.DHTConfig) <-chan struct{} {
	settings := dhtRoutingFillSettingsFromConfig(cfg)
	filler := &dhtRoutingFiller{
		server:   server,
		selfID:   append([]byte{}, selfID...),
		settings: settings,
	}

	log.Info().
		Int("startup_targets", settings.StartupTargets).
		Int("startup_workers", settings.StartupWorkers).
		Int("startup_crawl_queries", settings.StartupCrawlQueries).
		Int("periodic_targets", settings.PeriodicTargets).
		Int("periodic_workers", settings.PeriodicWorkers).
		Int("periodic_crawl_queries", settings.PeriodicCrawlQueries).
		Dur("periodic_interval", settings.PeriodicInterval).
		Msg("dht routing fill enabled")

	done := make(chan struct{})
	go func() {
		defer close(done)
		filler.run(ctx)
	}()
	return done
}

func dhtRoutingFillSettingsFromConfig(cfg config.DHTConfig) dhtRoutingFillSettings {
	settings := dhtRoutingFillSettings{
		StartupTargets:       cfg.StartupFillTargets,
		StartupWorkers:       cfg.StartupFillWorkers,
		StartupCrawlQueries:  cfg.StartupCrawlQueries,
		PeriodicTargets:      cfg.FillTargets,
		PeriodicWorkers:      cfg.FillWorkers,
		PeriodicCrawlQueries: cfg.FillCrawlQueries,
		PeriodicInterval:     cfg.FillInterval.Duration,
	}
	if settings.StartupTargets <= 0 {
		settings.StartupTargets = config.DefaultDHTStartupFillTargets
	}
	if settings.StartupWorkers <= 0 {
		settings.StartupWorkers = config.DefaultDHTStartupFillWorkers
	}
	if settings.StartupCrawlQueries <= 0 {
		settings.StartupCrawlQueries = config.DefaultDHTStartupCrawlQueries
	}
	if settings.PeriodicTargets <= 0 {
		settings.PeriodicTargets = config.DefaultDHTFillTargets
	}
	if settings.PeriodicWorkers <= 0 {
		settings.PeriodicWorkers = config.DefaultDHTFillWorkers
	}
	if settings.PeriodicCrawlQueries <= 0 {
		settings.PeriodicCrawlQueries = config.DefaultDHTFillCrawlQueries
	}
	if settings.PeriodicInterval <= 0 {
		settings.PeriodicInterval = config.DefaultDHTFillInterval
	}
	return settings
}

func (f *dhtRoutingFiller) run(ctx context.Context) {
	f.fill(ctx, f.startupKeys(), f.settings.StartupWorkers, f.settings.StartupCrawlQueries, "startup")
	if ctx.Err() != nil {
		return
	}

	timer := time.NewTimer(dhtRoutingFillDelay(f.settings.PeriodicInterval))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		f.fill(ctx, f.periodicKeys(f.periodicTargetCount()), f.settings.PeriodicWorkers, f.settings.PeriodicCrawlQueries, "periodic")
		timer.Reset(dhtRoutingFillDelay(f.settings.PeriodicInterval))
	}
}

func (f *dhtRoutingFiller) fill(ctx context.Context, keys [][]byte, workers int, crawlQueries int, phase string) {
	if len(keys) == 0 {
		return
	}

	if workers < 1 {
		workers = 1
	}
	if workers > len(keys) {
		workers = len(keys)
	}

	log.Debug().
		Str("phase", phase).
		Int("targets", len(keys)).
		Int("workers", workers).
		Int("crawl_queries", crawlQueries).
		Msg("dht routing fill lookup")

	jobs := make(chan []byte, workers)
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for keyID := range jobs {
				lookupCtx, cancel := context.WithTimeout(ctx, dhtRoutingFillLookupTimeout)
				f.server.CrawlNodes(lookupCtx, keyID, crawlQueries)
				cancel()
			}
		}()
	}

	for _, keyID := range keys {
		select {
		case <-ctx.Done():
			close(jobs)
			wg.Wait()
			return
		case jobs <- keyID:
		}
	}

	close(jobs)
	wg.Wait()
}

func (f *dhtRoutingFiller) startupKeys() [][]byte {
	targets := f.settings.StartupTargets
	keys := make([][]byte, 0, targets)
	for i := 0; i < targets; i++ {
		keys = append(keys, dhtRoutingFillKey(f.selfID, dhtStartupFillBucketBit(i, targets)))
	}
	return keys
}

func (f *dhtRoutingFiller) periodicTargetCount() int {
	stats := f.server.RoutingTableStats()
	if stats.TotalBuckets > 0 && stats.FilledBuckets >= stats.TotalBuckets {
		return 1
	}
	return f.settings.PeriodicTargets
}

func (f *dhtRoutingFiller) periodicKeys(targets int) [][]byte {
	keys := make([][]byte, 0, targets)
	for i := 0; i < targets; i++ {
		bit := f.cursor % dhtRoutingBucketCount
		f.cursor = (bit + 1) % dhtRoutingBucketCount
		keys = append(keys, dhtRoutingFillKey(f.selfID, bit))
	}
	return keys
}

func dhtRoutingFillDelay(interval time.Duration) time.Duration {
	if interval <= 0 {
		return time.Second
	}
	return interval + time.Duration(rand.Int64N(int64(interval)))
}

func dhtStartupFillBucketBit(idx, total int) int {
	if total <= 1 {
		return 0
	}
	bit := idx * (dhtRoutingBucketCount - 1) / (total - 1)
	if bit < 0 {
		return 0
	}
	if bit >= dhtRoutingBucketCount {
		return dhtRoutingBucketCount - 1
	}
	return bit
}

func dhtRoutingFillKey(selfID []byte, bucketBit int) []byte {
	keyID := make([]byte, 32)
	for i := range keyID {
		keyID[i] = byte(rand.UintN(256))
	}

	maxBits := len(selfID) * 8
	if maxBits > len(keyID)*8 {
		maxBits = len(keyID) * 8
	}
	if maxBits == 0 {
		return keyID
	}
	if bucketBit < 0 {
		bucketBit = 0
	} else if bucketBit >= maxBits {
		bucketBit = maxBits - 1
	}

	for bit := 0; bit < bucketBit; bit++ {
		mask := byte(1 << uint(7-(bit%8)))
		if selfID[bit/8]&mask != 0 {
			keyID[bit/8] |= mask
		} else {
			keyID[bit/8] &^= mask
		}
	}

	mask := byte(1 << uint(7-(bucketBit%8)))
	if selfID[bucketBit/8]&mask != 0 {
		keyID[bucketBit/8] &^= mask
	} else {
		keyID[bucketBit/8] |= mask
	}
	return keyID
}

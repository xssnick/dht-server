package service

import (
	"bytes"
	"context"
	"math/bits"
	"sync/atomic"
	"testing"

	"dht-server/internal/config"
	"dht-server/internal/dht"
)

type fakeDHTRoutingFillServer struct {
	stats      dht.RoutingTableStats
	calls      atomic.Int32
	maxQueries atomic.Int32
}

func (f *fakeDHTRoutingFillServer) CrawlNodes(ctx context.Context, keyID []byte, maxQueries int) []*dht.Node {
	f.calls.Add(1)
	f.maxQueries.Store(int32(maxQueries))
	return nil
}

func (f *fakeDHTRoutingFillServer) RoutingTableStats() dht.RoutingTableStats {
	return f.stats
}

func TestDHTRoutingFillSettingsFromConfigDefaults(t *testing.T) {
	settings := dhtRoutingFillSettingsFromConfig(config.DHTConfig{})
	if settings.StartupTargets != config.DefaultDHTStartupFillTargets {
		t.Fatalf("startup targets = %d, want %d", settings.StartupTargets, config.DefaultDHTStartupFillTargets)
	}
	if settings.StartupWorkers != config.DefaultDHTStartupFillWorkers {
		t.Fatalf("startup workers = %d, want %d", settings.StartupWorkers, config.DefaultDHTStartupFillWorkers)
	}
	if settings.StartupCrawlQueries != config.DefaultDHTStartupCrawlQueries {
		t.Fatalf("startup crawl queries = %d, want %d", settings.StartupCrawlQueries, config.DefaultDHTStartupCrawlQueries)
	}
	if settings.PeriodicTargets != config.DefaultDHTFillTargets {
		t.Fatalf("periodic targets = %d, want %d", settings.PeriodicTargets, config.DefaultDHTFillTargets)
	}
	if settings.PeriodicWorkers != config.DefaultDHTFillWorkers {
		t.Fatalf("periodic workers = %d, want %d", settings.PeriodicWorkers, config.DefaultDHTFillWorkers)
	}
	if settings.PeriodicCrawlQueries != config.DefaultDHTFillCrawlQueries {
		t.Fatalf("periodic crawl queries = %d, want %d", settings.PeriodicCrawlQueries, config.DefaultDHTFillCrawlQueries)
	}
	if settings.PeriodicInterval != config.DefaultDHTFillInterval {
		t.Fatalf("periodic interval = %s, want %s", settings.PeriodicInterval, config.DefaultDHTFillInterval)
	}
}

func TestDHTRoutingFillerPeriodicTargetCount(t *testing.T) {
	filler := &dhtRoutingFiller{
		server: &fakeDHTRoutingFillServer{
			stats: dht.RoutingTableStats{
				FilledBuckets: 255,
				TotalBuckets:  256,
			},
		},
		settings: dhtRoutingFillSettings{
			PeriodicTargets: 16,
		},
	}
	if got := filler.periodicTargetCount(); got != 16 {
		t.Fatalf("periodic target count = %d, want 16", got)
	}

	filler.server = &fakeDHTRoutingFillServer{
		stats: dht.RoutingTableStats{
			FilledBuckets: 256,
			TotalBuckets:  256,
		},
	}
	if got := filler.periodicTargetCount(); got != 1 {
		t.Fatalf("periodic target count saturated = %d, want 1", got)
	}
}

func TestDHTRoutingFillerFillRunsLookups(t *testing.T) {
	server := &fakeDHTRoutingFillServer{}
	filler := &dhtRoutingFiller{
		server: server,
	}
	keys := [][]byte{
		{1},
		{2},
		{3},
		{4},
		{5},
	}

	filler.fill(context.Background(), keys, 2, 7, "test")
	if got := server.calls.Load(); got != int32(len(keys)) {
		t.Fatalf("find nodes calls = %d, want %d", got, len(keys))
	}
	if got := server.maxQueries.Load(); got != 7 {
		t.Fatalf("crawl queries = %d, want 7", got)
	}
}

func TestDHTRoutingFillKeyTargetsBucketBit(t *testing.T) {
	selfID := bytes.Repeat([]byte{0x80}, 32)
	for _, bit := range []int{0, 1, 8, 64, 128, 255} {
		keyID := dhtRoutingFillKey(selfID, bit)
		if got := routingFillAffinity(keyID, selfID); got != bit {
			t.Fatalf("routing fill key bit %d has affinity %d", bit, got)
		}
	}
}

func routingFillAffinity(x, y []byte) int {
	result := 0
	for i := 0; i < 32; i++ {
		k := x[i] ^ y[i]
		result += bits.LeadingZeros8(k)
		if k != 0 {
			break
		}
	}
	return result
}

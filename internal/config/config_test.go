package config

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadOrCreateCreatesDefaultConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")

	result, err := LoadOrCreate(context.Background(), path, func(context.Context) (string, error) {
		return "8.8.8.8", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Created {
		t.Fatal("config should be marked as created")
	}
	cfg := result.Config
	if cfg.MaxKeys != DefaultMaxKeys {
		t.Fatalf("max keys = %d, want %d", cfg.MaxKeys, DefaultMaxKeys)
	}
	if cfg.PublicAddr != "8.8.8.8:6302" {
		t.Fatalf("public addr = %q, want 8.8.8.8:6302", cfg.PublicAddr)
	}
	if !cfg.Storage.IsEnabled() {
		t.Fatal("storage should be enabled by default")
	}
	if cfg.GlobalConfigPath != DefaultGlobalConfigPath {
		t.Fatalf("global config path = %q, want %q", cfg.GlobalConfigPath, DefaultGlobalConfigPath)
	}
	if cfg.SelfPublishTTL.Duration != DefaultSelfPublishTTL {
		t.Fatalf("self publish ttl = %s, want %s", cfg.SelfPublishTTL.Duration, DefaultSelfPublishTTL)
	}
	if cfg.SelfPublishInterval.Duration != DefaultSelfPublishInterval {
		t.Fatalf("self publish interval = %s, want %s", cfg.SelfPublishInterval.Duration, DefaultSelfPublishInterval)
	}
	if cfg.Storage.FlushInterval.Duration != DefaultStorageFlushInterval {
		t.Fatalf("storage flush interval = %s, want %s", cfg.Storage.FlushInterval.Duration, DefaultStorageFlushInterval)
	}
	if cfg.Metrics.Namespace != DefaultMetricsNamespace {
		t.Fatalf("metrics namespace = %q, want %q", cfg.Metrics.Namespace, DefaultMetricsNamespace)
	}
	if cfg.DHT.StartupFillTargets != DefaultDHTStartupFillTargets {
		t.Fatalf("dht startup fill targets = %d, want %d", cfg.DHT.StartupFillTargets, DefaultDHTStartupFillTargets)
	}
	if cfg.DHT.StartupFillWorkers != DefaultDHTStartupFillWorkers {
		t.Fatalf("dht startup fill workers = %d, want %d", cfg.DHT.StartupFillWorkers, DefaultDHTStartupFillWorkers)
	}
	if cfg.DHT.StartupCrawlQueries != DefaultDHTStartupCrawlQueries {
		t.Fatalf("dht startup crawl queries = %d, want %d", cfg.DHT.StartupCrawlQueries, DefaultDHTStartupCrawlQueries)
	}
	if cfg.DHT.FillTargets != DefaultDHTFillTargets {
		t.Fatalf("dht fill targets = %d, want %d", cfg.DHT.FillTargets, DefaultDHTFillTargets)
	}
	if cfg.DHT.FillWorkers != DefaultDHTFillWorkers {
		t.Fatalf("dht fill workers = %d, want %d", cfg.DHT.FillWorkers, DefaultDHTFillWorkers)
	}
	if cfg.DHT.FillCrawlQueries != DefaultDHTFillCrawlQueries {
		t.Fatalf("dht fill crawl queries = %d, want %d", cfg.DHT.FillCrawlQueries, DefaultDHTFillCrawlQueries)
	}
	if cfg.DHT.FillInterval.Duration != DefaultDHTFillInterval {
		t.Fatalf("dht fill interval = %s, want %s", cfg.DHT.FillInterval.Duration, DefaultDHTFillInterval)
	}
	if _, err = cfg.PrivateKey(); err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(path); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"max_keys": 3000000`) {
		t.Fatalf("generated config does not contain max_keys: %s", data)
	}
	if !strings.Contains(string(data), `"global_config_path": "global.config.json"`) {
		t.Fatalf("generated config does not contain global config path: %s", data)
	}
	if !strings.Contains(string(data), `"public_addr": "8.8.8.8:6302"`) {
		t.Fatalf("generated config does not contain detected public addr: %s", data)
	}
	if strings.Contains(string(data), "global_config_url") {
		t.Fatalf("generated config contains global config url: %s", data)
	}
	if strings.Contains(string(data), "pebble") {
		t.Fatalf("generated config contains storage engine name: %s", data)
	}
	if strings.Contains(string(data), "sync_writes") {
		t.Fatalf("generated config contains sync writes setting: %s", data)
	}
	if !strings.Contains(string(data), `"self_publish_ttl": 3600`) {
		t.Fatalf("generated config does not contain self publish ttl seconds: %s", data)
	}
	if !strings.Contains(string(data), `"self_publish_interval": 60`) {
		t.Fatalf("generated config does not contain self publish interval seconds: %s", data)
	}
	if !strings.Contains(string(data), `"flush_interval": 60`) {
		t.Fatalf("generated config does not contain storage flush interval seconds: %s", data)
	}
	if !strings.Contains(string(data), `"per_second": 5`) {
		t.Fatalf("generated config does not contain store rate limit: %s", data)
	}
	if !strings.Contains(string(data), `"burst": 500`) {
		t.Fatalf("generated config does not contain store rate limit burst: %s", data)
	}
	if !strings.Contains(string(data), `"namespace": "dht_server"`) {
		t.Fatalf("generated config does not contain metrics namespace: %s", data)
	}
	if !strings.Contains(string(data), `"startup_fill_targets": 256`) {
		t.Fatalf("generated config does not contain dht startup fill targets: %s", data)
	}
	if !strings.Contains(string(data), `"startup_fill_workers": 8`) {
		t.Fatalf("generated config does not contain dht startup fill workers: %s", data)
	}
	if !strings.Contains(string(data), `"startup_crawl_queries": 64`) {
		t.Fatalf("generated config does not contain dht startup crawl queries: %s", data)
	}
	if !strings.Contains(string(data), `"fill_targets": 16`) {
		t.Fatalf("generated config does not contain dht fill targets: %s", data)
	}
	if !strings.Contains(string(data), `"fill_workers": 4`) {
		t.Fatalf("generated config does not contain dht fill workers: %s", data)
	}
	if !strings.Contains(string(data), `"fill_crawl_queries": 16`) {
		t.Fatalf("generated config does not contain dht fill crawl queries: %s", data)
	}
	if !strings.Contains(string(data), `"fill_interval": 10`) {
		t.Fatalf("generated config does not contain dht fill interval seconds: %s", data)
	}
	if strings.Contains(string(data), "max_values") {
		t.Fatalf("generated config contains old max_values name: %s", data)
	}
}

func TestLoadOrCreateLoadsExistingConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	cfg, err := Default()
	if err != nil {
		t.Fatal(err)
	}
	cfg.PublicAddr = "1.1.1.1:6302"
	if err = Write(path, cfg); err != nil {
		t.Fatal(err)
	}

	result, err := LoadOrCreate(context.Background(), path, func(context.Context) (string, error) {
		t.Fatal("external ip lookup should not be called for existing config")
		return "", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.Created {
		t.Fatal("existing config should not be marked as created")
	}
	if result.Config.PublicAddr != "1.1.1.1:6302" {
		t.Fatalf("public addr = %q, want existing value", result.Config.PublicAddr)
	}
}

func TestConfigValidationRejectsBadSeed(t *testing.T) {
	cfg, err := Default()
	if err != nil {
		t.Fatal(err)
	}
	cfg.PrivateKeySeed = "abcd"

	err = cfg.Validate()
	if err == nil {
		t.Fatal("expected validation error")
	}
}

func TestEnsureGlobalConfigDownloadsMissingFile(t *testing.T) {
	const body = `{"dht":{"static_nodes":{"nodes":[]},"k":6,"a":3,"network_id":-239}}`

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()

	path := filepath.Join(t.TempDir(), "global.config.json")
	result, err := EnsureGlobalConfig(context.Background(), path, server.URL, false)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Downloaded {
		t.Fatal("expected global config to be downloaded")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != body {
		t.Fatalf("global config body = %q, want %q", data, body)
	}
}

func TestEnsureGlobalConfigSkipsExistingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "global.config.json")
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}

	result, err := EnsureGlobalConfig(context.Background(), path, "http://127.0.0.1:1/global.config.json", false)
	if err != nil {
		t.Fatal(err)
	}
	if result.Downloaded {
		t.Fatal("existing global config should not be replaced")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "existing" {
		t.Fatalf("global config body = %q, want existing", data)
	}
}

func TestEnsureGlobalConfigReplacesExistingFile(t *testing.T) {
	const body = `{"dht":{"static_nodes":{"nodes":[]},"k":6,"a":3,"network_id":-239}}`

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()

	path := filepath.Join(t.TempDir(), "global.config.json")
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}

	result, err := EnsureGlobalConfig(context.Background(), path, server.URL, true)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Downloaded {
		t.Fatal("expected global config to be replaced")
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != body {
		t.Fatalf("global config body = %q, want %q", data, body)
	}
}

func TestLookupExternalIP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","query":"9.9.9.9"}`))
	}))
	defer server.Close()

	ip, err := lookupExternalIP(context.Background(), server.Client(), server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if ip != "9.9.9.9" {
		t.Fatalf("external ip = %q, want 9.9.9.9", ip)
	}
}

func TestConfigValidationRejectsBadMetrics(t *testing.T) {
	cfg, err := Default()
	if err != nil {
		t.Fatal(err)
	}
	cfg.Metrics.Enabled = true
	if err = cfg.Validate(); err == nil {
		t.Fatal("expected missing metrics listen addr to fail")
	}

	cfg.Metrics.ListenAddr = "127.0.0.1:9090"
	cfg.Metrics.Namespace = "bad-name"
	if err = cfg.Validate(); err == nil {
		t.Fatal("expected bad metrics namespace to fail")
	}
}

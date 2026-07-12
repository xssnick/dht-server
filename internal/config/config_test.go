package config

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dht-server/internal/dht"

	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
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

func TestWriteAtomicallyReplacesConfig(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "config.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("old config"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg, err := Default()
	if err != nil {
		t.Fatal(err)
	}
	if err = Write(path, cfg); err != nil {
		t.Fatal(err)
	}

	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("config mode = %o, want 600", got)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"listen_addr"`) {
		t.Fatalf("config was not replaced atomically: %s", data)
	}
	tmpFiles, err := filepath.Glob(filepath.Join(filepath.Dir(path), ".config-*.tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if len(tmpFiles) != 0 {
		t.Fatalf("temporary config files remain: %v", tmpFiles)
	}
}

func TestLoadOrCreateRejectsUnknownFields(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "top level",
			mutate: func(document map[string]any) {
				document["max_keyz"] = 1
			},
		},
		{
			name: "nested",
			mutate: func(document map[string]any) {
				document["storage"].(map[string]any)["sync_writes"] = true
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.json")
			document := defaultConfigDocument(t)
			tt.mutate(document)
			writeJSONDocument(t, path, document)

			if _, err := LoadOrCreate(context.Background(), path, nil); err == nil || !strings.Contains(err.Error(), "unknown field") {
				t.Fatalf("LoadOrCreate() error = %v, want unknown field error", err)
			}
		})
	}
}

func TestLoadOrCreateDistinguishesMissingAndZeroMaxKeys(t *testing.T) {
	t.Run("explicit zero is rejected", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.json")
		document := defaultConfigDocument(t)
		document["max_keys"] = 0
		writeJSONDocument(t, path, document)

		if _, err := LoadOrCreate(context.Background(), path, nil); err == nil || !strings.Contains(err.Error(), "max_keys must be > 0") {
			t.Fatalf("LoadOrCreate() error = %v, want max_keys validation error", err)
		}
	})

	t.Run("missing uses default", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "config.json")
		document := defaultConfigDocument(t)
		delete(document, "max_keys")
		writeJSONDocument(t, path, document)

		result, err := LoadOrCreate(context.Background(), path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if result.Config.MaxKeys != DefaultMaxKeys {
			t.Fatalf("max keys = %d, want %d", result.Config.MaxKeys, DefaultMaxKeys)
		}
	})
}

func TestDurationUnmarshalRejectsNumericOverflow(t *testing.T) {
	for _, raw := range []string{"9223372037", "-9223372037"} {
		t.Run(raw, func(t *testing.T) {
			var duration Duration
			if err := json.Unmarshal([]byte(raw), &duration); err == nil || !strings.Contains(err.Error(), "overflow") {
				t.Fatalf("UnmarshalJSON(%s) error = %v, want overflow error", raw, err)
			}
		})
	}
}

func TestConfigValidationChecksSelfPublishWindow(t *testing.T) {
	tests := []struct {
		name     string
		ttl      time.Duration
		interval time.Duration
		wantErr  bool
	}{
		{name: "protocol maximum", ttl: maxSelfPublishTTL, interval: time.Minute},
		{name: "above protocol maximum", ttl: maxSelfPublishTTL + time.Second, interval: time.Minute, wantErr: true},
		{name: "exact safety window", ttl: 29 * time.Second, interval: 7 * time.Second},
		{name: "insufficient safety window", ttl: 28 * time.Second, interval: 7 * time.Second, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := Default()
			if err != nil {
				t.Fatal(err)
			}
			cfg.SelfPublishTTL.Duration = tt.ttl
			cfg.SelfPublishInterval.Duration = tt.interval

			err = cfg.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestConfigValidationBoundsDHTFillWork(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*DHTConfig)
		wantErr bool
	}{
		{name: "startup target bound", mutate: func(c *DHTConfig) { c.StartupFillTargets = maxDHTFillTargets + 1 }, wantErr: true},
		{name: "startup worker bound", mutate: func(c *DHTConfig) { c.StartupFillWorkers = maxDHTFillWorkers + 1 }, wantErr: true},
		{name: "startup crawl bound", mutate: func(c *DHTConfig) { c.StartupCrawlQueries = maxDHTCrawlQueries + 1 }, wantErr: true},
		{name: "startup workers exceed targets", mutate: func(c *DHTConfig) { c.StartupFillTargets, c.StartupFillWorkers = 8, 9 }, wantErr: true},
		{name: "startup total query bound", mutate: func(c *DHTConfig) { c.StartupFillTargets, c.StartupCrawlQueries = 4096, 257 }, wantErr: true},
		{name: "periodic total query bound", mutate: func(c *DHTConfig) { c.FillTargets, c.FillCrawlQueries = 256, 257 }, wantErr: true},
		{
			name: "maximum valid work",
			mutate: func(c *DHTConfig) {
				c.StartupFillTargets, c.StartupFillWorkers, c.StartupCrawlQueries = 4096, 256, 256
				c.FillTargets, c.FillWorkers, c.FillCrawlQueries = 256, 256, 256
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := Default()
			if err != nil {
				t.Fatal(err)
			}
			tt.mutate(&cfg.DHT)

			err = cfg.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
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
	const body = validGlobalConfigJSON

	path := filepath.Join(t.TempDir(), "global.config.json")
	result, err := ensureGlobalConfigWithClient(context.Background(), staticHTTPClient(http.StatusOK, body, -1), path, "https://example.test/global.config.json", false)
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

	client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Fatal("HTTP request should not be made for an existing global config")
		return nil, nil
	})}
	result, err := ensureGlobalConfigWithClient(context.Background(), client, path, "https://example.test/global.config.json", false)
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
	const body = validGlobalConfigJSON

	path := filepath.Join(t.TempDir(), "global.config.json")
	if err := os.WriteFile(path, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}

	result, err := ensureGlobalConfigWithClient(context.Background(), staticHTTPClient(http.StatusOK, body, int64(len(body))), path, "https://example.test/global.config.json", true)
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

func TestEnsureGlobalConfigPreservesExistingFileOnInvalidDownload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "global.config.json")
	const existing = "last known good config"
	if err := os.WriteFile(path, []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}

	result, err := ensureGlobalConfigWithClient(
		context.Background(),
		staticHTTPClient(http.StatusOK, `{"not_dht":true}`, -1),
		path,
		"https://example.test/global.config.json",
		true,
	)
	if err == nil || !strings.Contains(err.Error(), "validate downloaded global config") {
		t.Fatalf("EnsureGlobalConfig() error = %v, want validation error", err)
	}
	if result.Downloaded {
		t.Fatal("invalid global config should not be marked as downloaded")
	}
	assertFileContents(t, path, existing)
}

func TestEnsureGlobalConfigRejectsSemanticallyInvalidDownload(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(map[string]any)
		wantErr string
	}{
		{
			name: "k above protocol maximum",
			mutate: func(document map[string]any) {
				document["dht"].(map[string]any)["k"] = maxDHTProtocolK + 1
			},
			wantErr: "dht.k",
		},
		{
			name: "negative a",
			mutate: func(document map[string]any) {
				document["dht"].(map[string]any)["a"] = -1
			},
			wantErr: "dht.a",
		},
		{
			name: "empty static nodes",
			mutate: func(document map[string]any) {
				document["dht"].(map[string]any)["static_nodes"].(map[string]any)["nodes"] = []any{}
			},
			wantErr: "at least one node",
		},
		{
			name: "bad public key",
			mutate: func(document map[string]any) {
				globalConfigNode(document)["id"].(map[string]any)["key"] = "not-base64"
			},
			wantErr: "no usable bootstrap node",
		},
		{
			name: "bad signature",
			mutate: func(document map[string]any) {
				globalConfigNode(document)["signature"] = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=="
			},
			wantErr: "bad signature",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "global.config.json")
			const existing = "last known good config"
			if err := os.WriteFile(path, []byte(existing), 0o600); err != nil {
				t.Fatal(err)
			}

			document := validGlobalConfigDocument(t)
			tt.mutate(document)
			body, err := json.Marshal(document)
			if err != nil {
				t.Fatal(err)
			}

			result, err := ensureGlobalConfigWithClient(
				context.Background(),
				staticHTTPClient(http.StatusOK, string(body), int64(len(body))),
				path,
				"https://example.test/global.config.json",
				true,
			)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("EnsureGlobalConfig() error = %v, want containing %q", err, tt.wantErr)
			}
			if result.Downloaded {
				t.Fatal("invalid global config should not be marked as downloaded")
			}
			assertFileContents(t, path, existing)
		})
	}
}

func TestValidateGlobalConfigAcceptsLegacyNetworkID(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "missing",
			mutate: func(document map[string]any) {
				delete(document["dht"].(map[string]any), "network_id")
			},
		},
		{
			name: "unknown",
			mutate: func(document map[string]any) {
				document["dht"].(map[string]any)["network_id"] = unknownDHTNetworkID
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			document := validGlobalConfigDocument(t)
			test.mutate(document)
			data, err := json.Marshal(document)
			if err != nil {
				t.Fatal(err)
			}
			if err = validateGlobalConfig(bytes.NewReader(data)); err != nil {
				t.Fatalf("legacy global config rejected: %v", err)
			}
		})
	}
}

func TestValidateGlobalConfigAcceptsDefaultKA(t *testing.T) {
	document := validGlobalConfigDocument(t)
	dhtConfig := document["dht"].(map[string]any)
	dhtConfig["k"] = 0
	dhtConfig["a"] = 0
	body, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err = validateGlobalConfig(strings.NewReader(string(body))); err != nil {
		t.Fatalf("validateGlobalConfig() error = %v", err)
	}
}

func TestValidateGlobalConfigRejectsSignedNodeWithoutDialAddress(t *testing.T) {
	const networkID = int32(-239)
	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	key := ed25519.NewKeyFromSeed(seed)
	pub := key.Public().(ed25519.PublicKey)
	list := &address.List{
		Addresses: []address.Address{
			&address.QUIC{IP: net.IPv4(1, 2, 3, 4).To4(), Port: 22096},
		},
		Version:    1,
		ReinitDate: 1,
	}
	node, err := dht.BuildSignedNode(keys.PublicKeyED25519{Key: pub}, list, 1, networkID, key)
	if err != nil {
		t.Fatal(err)
	}

	body, err := json.Marshal(map[string]any{
		"@type": "config.global",
		"dht": map[string]any{
			"@type":      "dht.config.global",
			"k":          6,
			"a":          3,
			"network_id": networkID,
			"static_nodes": map[string]any{
				"@type": "dht.nodes",
				"nodes": []any{map[string]any{
					"@type": "dht.node",
					"id": map[string]any{
						"@type": "pub.ed25519",
						"key":   base64.StdEncoding.EncodeToString(pub),
					},
					"addr_list": map[string]any{
						"@type":       "adnl.addressList",
						"addrs":       []any{map[string]any{"@type": "adnl.address.quic", "ip": 16909060, "port": 22096}},
						"version":     1,
						"reinit_date": 1,
						"priority":    0,
						"expire_at":   0,
					},
					"version":   1,
					"signature": base64.StdEncoding.EncodeToString(node.Signature),
				}},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	err = validateGlobalConfig(strings.NewReader(string(body)))
	if err == nil || !strings.Contains(err.Error(), "no dialable unicast address") {
		t.Fatalf("validateGlobalConfig() error = %v, want no dialable address", err)
	}
}

func TestEnsureGlobalConfigPreservesExistingFileOnOversizeDownload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "global.config.json")
	const existing = "last known good config"
	if err := os.WriteFile(path, []byte(existing), 0o600); err != nil {
		t.Fatal(err)
	}

	body := strings.Repeat("x", maxGlobalConfigSize+1)
	result, err := ensureGlobalConfigWithClient(
		context.Background(),
		staticHTTPClient(http.StatusOK, body, -1),
		path,
		"https://example.test/global.config.json",
		true,
	)
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("EnsureGlobalConfig() error = %v, want size error", err)
	}
	if result.Downloaded {
		t.Fatal("oversize global config should not be marked as downloaded")
	}
	assertFileContents(t, path, existing)
}

func TestLookupExternalIP(t *testing.T) {
	client := staticHTTPClient(http.StatusOK, `{"status":"success","query":"9.9.9.9"}`, -1)
	ip, err := lookupExternalIP(context.Background(), client, "https://example.test/ip")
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

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func staticHTTPClient(status int, body string, contentLength int64) *http.Client {
	return &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    status,
			Status:        http.StatusText(status),
			Body:          io.NopCloser(strings.NewReader(body)),
			ContentLength: contentLength,
			Header:        make(http.Header),
			Request:       req,
		}, nil
	})}
}

func defaultConfigDocument(t *testing.T) map[string]any {
	t.Helper()
	cfg, err := Default()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err = json.Unmarshal(data, &document); err != nil {
		t.Fatal(err)
	}
	return document
}

func writeJSONDocument(t *testing.T, path string, document map[string]any) {
	t.Helper()
	data, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func assertFileContents(t *testing.T, path string, want string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != want {
		t.Fatalf("file contents = %q, want %q", data, want)
	}
}

func validGlobalConfigDocument(t *testing.T) map[string]any {
	t.Helper()
	var document map[string]any
	if err := json.Unmarshal([]byte(validGlobalConfigJSON), &document); err != nil {
		t.Fatal(err)
	}
	return document
}

func globalConfigNode(document map[string]any) map[string]any {
	return document["dht"].(map[string]any)["static_nodes"].(map[string]any)["nodes"].([]any)[0].(map[string]any)
}

const validGlobalConfigJSON = `{
  "@type": "config.global",
  "dht": {
    "@type": "dht.config.global",
    "k": 6,
    "a": 3,
    "network_id": -239,
    "static_nodes": {
      "@type": "dht.nodes",
      "nodes": [
        {
          "@type": "dht.node",
          "id": {
            "@type": "pub.ed25519",
            "key": "6PGkPQSbyFp12esf1NqmDOaLoFA8i9+Mp5+cAx5wtTU="
          },
          "addr_list": {
            "@type": "adnl.addressList",
            "addrs": [
              {
                "@type": "adnl.address.udp",
                "ip": -1185526007,
                "port": 22096
              }
            ],
            "version": 0,
            "reinit_date": 0,
            "priority": 0,
            "expire_at": 0
          },
          "version": -1,
          "signature": "L4N1+dzXLlkmT5iPnvsmsixzXU0L6kPKApqMdcrGP5d9ssMhn69SzHFK+yIzvG6zQ9oRb4TnqPBaKShjjj2OBg=="
        }
      ]
    }
  }
}`

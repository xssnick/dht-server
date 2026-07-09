package config

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultListenAddr             = "0.0.0.0:6302"
	DefaultPublicAddr             = "127.0.0.1:6302"
	DefaultGlobalConfigPath       = "global.config.json"
	DefaultGlobalConfigURL        = "https://ton-blockchain.github.io/global.config.json"
	DefaultStoragePath            = "data/db"
	DefaultMaxKeys                = 3_000_000
	DefaultSelfPublishTTL         = time.Hour
	DefaultSelfPublishInterval    = time.Minute
	DefaultStoreLimitPerSecond    = 5
	DefaultStoreLimitBurst        = 500
	DefaultStorageFlushInterval   = time.Minute
	DefaultMetricsNamespace       = "dht_server"
	DefaultDHTStartupFillTargets  = 256
	DefaultDHTStartupFillWorkers  = 8
	DefaultDHTStartupCrawlQueries = 64
	DefaultDHTFillTargets         = 16
	DefaultDHTFillWorkers         = 4
	DefaultDHTFillCrawlQueries    = 16
	DefaultDHTFillInterval        = 10 * time.Second

	globalConfigHTTPTimeout = 30 * time.Second
	externalIPHTTPTimeout   = 5 * time.Second
	ipAPILookupURL          = "http://ip-api.com/json/?fields=status,message,query"
)

type Config struct {
	ListenAddr          string        `json:"listen_addr"`
	PublicAddr          string        `json:"public_addr"`
	PrivateKeySeed      string        `json:"private_key_seed"`
	GlobalConfigPath    string        `json:"global_config_path,omitempty"`
	MaxKeys             int           `json:"max_keys"`
	SelfPublishTTL      Duration      `json:"self_publish_ttl"`
	SelfPublishInterval Duration      `json:"self_publish_interval"`
	Storage             StorageConfig `json:"storage"`
	StoreRateLimit      RateLimit     `json:"store_rate_limit"`
	Metrics             MetricsConfig `json:"metrics"`
	DHT                 DHTConfig     `json:"dht"`
}

type StorageConfig struct {
	Enabled       *bool    `json:"enabled"`
	Path          string   `json:"path"`
	FlushInterval Duration `json:"flush_interval"`
}

type RateLimit struct {
	Enabled   *bool   `json:"enabled"`
	PerSecond float64 `json:"per_second"`
	Burst     int64   `json:"burst"`
}

type MetricsConfig struct {
	Enabled    bool   `json:"enabled"`
	ListenAddr string `json:"listen_addr"`
	Namespace  string `json:"namespace"`
}

type DHTConfig struct {
	StartupFillTargets  int      `json:"startup_fill_targets"`
	StartupFillWorkers  int      `json:"startup_fill_workers"`
	StartupCrawlQueries int      `json:"startup_crawl_queries"`
	FillTargets         int      `json:"fill_targets"`
	FillWorkers         int      `json:"fill_workers"`
	FillCrawlQueries    int      `json:"fill_crawl_queries"`
	FillInterval        Duration `json:"fill_interval"`
}

func (s StorageConfig) IsEnabled() bool {
	return s.Enabled == nil || *s.Enabled
}

func (r RateLimit) IsEnabled() bool {
	return r.Enabled == nil || *r.Enabled
}

type Duration struct {
	time.Duration
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(int64(d.Duration / time.Second))
}

func (d *Duration) UnmarshalJSON(data []byte) error {
	var text string
	if err := json.Unmarshal(data, &text); err == nil {
		parsed, err := time.ParseDuration(text)
		if err != nil {
			return err
		}
		d.Duration = parsed
		return nil
	}

	var seconds int64
	if err := json.Unmarshal(data, &seconds); err != nil {
		return err
	}
	d.Duration = time.Duration(seconds) * time.Second
	return nil
}

type LoadOrCreateResult struct {
	Config  *Config
	Created bool
}

func LoadOrCreate(ctx context.Context, path string, externalIPLookup func(context.Context) (string, error)) (LoadOrCreateResult, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		cfg, err := Generate(ctx, externalIPLookup)
		if err != nil {
			return LoadOrCreateResult{}, err
		}
		if err = Write(path, cfg); err != nil {
			return LoadOrCreateResult{}, err
		}
		return LoadOrCreateResult{Config: cfg, Created: true}, nil
	}
	if err != nil {
		return LoadOrCreateResult{}, fmt.Errorf("read config: %w", err)
	}

	var cfg Config
	if err = json.Unmarshal(data, &cfg); err != nil {
		return LoadOrCreateResult{}, fmt.Errorf("parse config: %w", err)
	}
	cfg.ApplyDefaults()
	if err = cfg.Validate(); err != nil {
		return LoadOrCreateResult{}, err
	}
	return LoadOrCreateResult{Config: &cfg}, nil
}

func Default() (*Config, error) {
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		return nil, fmt.Errorf("generate private key seed: %w", err)
	}

	storageEnabled := true
	storeRateLimitEnabled := true
	cfg := &Config{
		ListenAddr:          DefaultListenAddr,
		PublicAddr:          DefaultPublicAddr,
		PrivateKeySeed:      base64.StdEncoding.EncodeToString(seed),
		GlobalConfigPath:    DefaultGlobalConfigPath,
		MaxKeys:             DefaultMaxKeys,
		SelfPublishTTL:      Duration{Duration: DefaultSelfPublishTTL},
		SelfPublishInterval: Duration{Duration: DefaultSelfPublishInterval},
		Storage: StorageConfig{
			Enabled:       &storageEnabled,
			Path:          DefaultStoragePath,
			FlushInterval: Duration{Duration: DefaultStorageFlushInterval},
		},
		StoreRateLimit: RateLimit{
			Enabled:   &storeRateLimitEnabled,
			PerSecond: DefaultStoreLimitPerSecond,
			Burst:     DefaultStoreLimitBurst,
		},
		Metrics: MetricsConfig{
			Namespace: DefaultMetricsNamespace,
		},
		DHT: DHTConfig{
			StartupFillTargets:  DefaultDHTStartupFillTargets,
			StartupFillWorkers:  DefaultDHTStartupFillWorkers,
			StartupCrawlQueries: DefaultDHTStartupCrawlQueries,
			FillTargets:         DefaultDHTFillTargets,
			FillWorkers:         DefaultDHTFillWorkers,
			FillCrawlQueries:    DefaultDHTFillCrawlQueries,
			FillInterval:        Duration{Duration: DefaultDHTFillInterval},
		},
	}
	return cfg, nil
}

func Generate(ctx context.Context, externalIPLookup func(context.Context) (string, error)) (*Config, error) {
	cfg, err := Default()
	if err != nil {
		return nil, err
	}
	if externalIPLookup == nil {
		return cfg, nil
	}

	ip, err := externalIPLookup(ctx)
	if err != nil {
		return nil, fmt.Errorf("detect public_addr: %w", err)
	}
	publicAddr, err := publicAddrFromIPAndListen(ip, cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	cfg.PublicAddr = publicAddr
	return cfg, nil
}

func Write(path string, cfg *Config) error {
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal config: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(path)
	if dir != "." {
		if err = os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create config dir: %w", err)
		}
	}
	if err = os.WriteFile(path, data, 0o600); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	return nil
}

func (c *Config) ApplyDefaults() {
	if c.ListenAddr == "" {
		c.ListenAddr = DefaultListenAddr
	}
	if c.PublicAddr == "" {
		c.PublicAddr = DefaultPublicAddr
	}
	if c.GlobalConfigPath == "" {
		c.GlobalConfigPath = DefaultGlobalConfigPath
	}
	if c.MaxKeys == 0 {
		c.MaxKeys = DefaultMaxKeys
	}
	if c.SelfPublishTTL.Duration == 0 {
		c.SelfPublishTTL.Duration = DefaultSelfPublishTTL
	}
	if c.SelfPublishInterval.Duration == 0 {
		c.SelfPublishInterval.Duration = DefaultSelfPublishInterval
	}
	if c.Storage.Path == "" {
		c.Storage.Path = DefaultStoragePath
	}
	if c.Storage.FlushInterval.Duration == 0 {
		c.Storage.FlushInterval.Duration = DefaultStorageFlushInterval
	}
	if c.StoreRateLimit.PerSecond == 0 {
		c.StoreRateLimit.PerSecond = DefaultStoreLimitPerSecond
	}
	if c.StoreRateLimit.Burst == 0 {
		c.StoreRateLimit.Burst = DefaultStoreLimitBurst
	}
	if c.Metrics.Namespace == "" {
		c.Metrics.Namespace = DefaultMetricsNamespace
	}
	if c.DHT.StartupFillTargets == 0 {
		c.DHT.StartupFillTargets = DefaultDHTStartupFillTargets
	}
	if c.DHT.StartupFillWorkers == 0 {
		c.DHT.StartupFillWorkers = DefaultDHTStartupFillWorkers
	}
	if c.DHT.StartupCrawlQueries == 0 {
		c.DHT.StartupCrawlQueries = DefaultDHTStartupCrawlQueries
	}
	if c.DHT.FillTargets == 0 {
		c.DHT.FillTargets = DefaultDHTFillTargets
	}
	if c.DHT.FillWorkers == 0 {
		c.DHT.FillWorkers = DefaultDHTFillWorkers
	}
	if c.DHT.FillCrawlQueries == 0 {
		c.DHT.FillCrawlQueries = DefaultDHTFillCrawlQueries
	}
	if c.DHT.FillInterval.Duration == 0 {
		c.DHT.FillInterval.Duration = DefaultDHTFillInterval
	}
}

func (c *Config) Validate() error {
	if _, _, err := net.SplitHostPort(c.ListenAddr); err != nil {
		return fmt.Errorf("bad listen_addr: %w", err)
	}
	if _, _, err := net.SplitHostPort(c.PublicAddr); err != nil {
		return fmt.Errorf("bad public_addr: %w", err)
	}
	if c.PrivateKeySeed == "" {
		return fmt.Errorf("private_key_seed is required")
	}
	seed, err := base64.StdEncoding.DecodeString(c.PrivateKeySeed)
	if err != nil {
		return fmt.Errorf("bad private_key_seed: %w", err)
	}
	if len(seed) != ed25519.SeedSize {
		return fmt.Errorf("bad private_key_seed length %d", len(seed))
	}
	if c.MaxKeys < 0 {
		return fmt.Errorf("max_keys must be >= 0")
	}
	if c.SelfPublishTTL.Duration <= 0 {
		return fmt.Errorf("self_publish_ttl must be > 0")
	}
	if c.SelfPublishInterval.Duration <= 0 {
		return fmt.Errorf("self_publish_interval must be > 0")
	}
	if c.Storage.FlushInterval.Duration <= 0 {
		return fmt.Errorf("storage.flush_interval must be > 0")
	}
	if strings.TrimSpace(c.GlobalConfigPath) == "" {
		return fmt.Errorf("global_config_path is required")
	}
	if c.StoreRateLimit.IsEnabled() {
		if c.StoreRateLimit.PerSecond <= 0 {
			return fmt.Errorf("store_rate_limit.per_second must be > 0")
		}
		if c.StoreRateLimit.Burst <= 0 {
			return fmt.Errorf("store_rate_limit.burst must be > 0")
		}
	}
	if c.Metrics.Enabled && strings.TrimSpace(c.Metrics.ListenAddr) == "" {
		return fmt.Errorf("metrics.listen_addr is required when metrics.enabled is true")
	}
	if !validMetricsNamespace(c.Metrics.Namespace) {
		return fmt.Errorf("metrics.namespace must match [A-Za-z_][A-Za-z0-9_]*")
	}
	if c.DHT.StartupFillTargets <= 0 {
		return fmt.Errorf("dht.startup_fill_targets must be > 0")
	}
	if c.DHT.StartupFillWorkers <= 0 {
		return fmt.Errorf("dht.startup_fill_workers must be > 0")
	}
	if c.DHT.StartupCrawlQueries <= 0 {
		return fmt.Errorf("dht.startup_crawl_queries must be > 0")
	}
	if c.DHT.FillTargets <= 0 {
		return fmt.Errorf("dht.fill_targets must be > 0")
	}
	if c.DHT.FillWorkers <= 0 {
		return fmt.Errorf("dht.fill_workers must be > 0")
	}
	if c.DHT.FillCrawlQueries <= 0 {
		return fmt.Errorf("dht.fill_crawl_queries must be > 0")
	}
	if c.DHT.FillInterval.Duration <= 0 {
		return fmt.Errorf("dht.fill_interval must be > 0")
	}
	return nil
}

func (c *Config) PrivateKey() (ed25519.PrivateKey, error) {
	seed, err := base64.StdEncoding.DecodeString(c.PrivateKeySeed)
	if err != nil {
		return nil, fmt.Errorf("bad private_key_seed: %w", err)
	}
	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("bad private_key_seed length %d", len(seed))
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

type EnsureGlobalConfigResult struct {
	Downloaded bool
}

func EnsureGlobalConfig(ctx context.Context, path string, url string, replace bool) (EnsureGlobalConfigResult, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		path = DefaultGlobalConfigPath
	}
	url = strings.TrimSpace(url)
	if url == "" {
		url = DefaultGlobalConfigURL
	}

	if !replace {
		if _, err := os.Stat(path); err == nil {
			return EnsureGlobalConfigResult{}, nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return EnsureGlobalConfigResult{}, err
		}
	}

	client := http.Client{Timeout: globalConfigHTTPTimeout}
	if err := downloadFileWithClient(ctx, &client, path, url); err != nil {
		return EnsureGlobalConfigResult{}, err
	}
	return EnsureGlobalConfigResult{Downloaded: true}, nil
}

func downloadFileWithClient(ctx context.Context, client *http.Client, path string, url string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("download %s: %w", url, err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", url, resp.Status)
	}

	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err = os.MkdirAll(dir, 0o755); err != nil {
			return fmt.Errorf("create global config dir: %w", err)
		}
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), ".global-config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp global config: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = os.Remove(tmpPath)
	}()

	if _, err = io.Copy(tmp, resp.Body); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp global config: %w", err)
	}
	if err = tmp.Close(); err != nil {
		return fmt.Errorf("close temp global config: %w", err)
	}
	if err = os.Chmod(tmpPath, 0o644); err != nil {
		return fmt.Errorf("chmod temp global config: %w", err)
	}
	if err = os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replace global config %s: %w", path, err)
	}
	return nil
}

type ipAPIResponse struct {
	Status  string `json:"status"`
	Message string `json:"message"`
	Query   string `json:"query"`
}

func DetectExternalIP(ctx context.Context) (string, error) {
	client := http.Client{Timeout: externalIPHTTPTimeout}
	return lookupExternalIP(ctx, &client, ipAPILookupURL)
}

func lookupExternalIP(ctx context.Context, client *http.Client, url string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}

	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("lookup external ip: %w", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("external ip lookup returned %s", resp.Status)
	}

	var parsed ipAPIResponse
	if err = json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return "", fmt.Errorf("parse external ip lookup response: %w", err)
	}
	if parsed.Status != "success" {
		if parsed.Message == "" {
			parsed.Message = "unknown error"
		}
		return "", fmt.Errorf("external ip lookup failed: %s", parsed.Message)
	}
	if net.ParseIP(parsed.Query) == nil {
		return "", fmt.Errorf("external ip lookup returned invalid ip %q", parsed.Query)
	}
	return parsed.Query, nil
}

func publicAddrFromIPAndListen(ip string, listenAddr string) (string, error) {
	if net.ParseIP(ip) == nil {
		return "", fmt.Errorf("invalid public ip %q", ip)
	}

	_, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return "", fmt.Errorf("bad listen_addr: %w", err)
	}
	return net.JoinHostPort(ip, port), nil
}

func validMetricsNamespace(namespace string) bool {
	if namespace == "" {
		return false
	}
	for i, r := range namespace {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r == '_' {
			continue
		}
		if i > 0 && r >= '0' && r <= '9' {
			continue
		}
		return false
	}
	return true
}

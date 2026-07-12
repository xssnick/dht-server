package config

import (
	"bytes"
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

	"dht-server/internal/dht"

	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/liteclient"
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

	maxGlobalConfigSize       = 4 << 20
	maxSelfPublishTTL         = 3660 * time.Second
	selfPublishSafetyMargin   = 15 * time.Second
	maxDHTFillTargets         = 4096
	maxDHTFillWorkers         = 256
	maxDHTCrawlQueries        = 4096
	maxDHTStartupTotalQueries = 1 << 20
	maxDHTFillTotalQueries    = 1 << 16
	maxDHTProtocolK           = 10
	maxDHTProtocolA           = 10
	unknownDHTNetworkID       = int32(-1)

	maxDurationSeconds int64 = (1<<63 - 1) / int64(time.Second)
	minDurationSeconds int64 = (-1 << 63) / int64(time.Second)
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
	if seconds < minDurationSeconds || seconds > maxDurationSeconds {
		return fmt.Errorf("duration seconds %d overflow time.Duration", seconds)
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
	maxKeysSet, err := decodeConfig(data, &cfg)
	if err != nil {
		return LoadOrCreateResult{}, fmt.Errorf("parse config: %w", err)
	}
	if maxKeysSet && cfg.MaxKeys == 0 {
		return LoadOrCreateResult{}, fmt.Errorf("max_keys must be > 0")
	}
	cfg.ApplyDefaults()
	if err = cfg.Validate(); err != nil {
		return LoadOrCreateResult{}, err
	}
	return LoadOrCreateResult{Config: &cfg}, nil
}

func decodeConfig(data []byte, cfg *Config) (maxKeysSet bool, err error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(cfg); err != nil {
		return false, err
	}
	if err = ensureJSONEOF(decoder); err != nil {
		return false, err
	}

	var fields map[string]json.RawMessage
	if err = json.Unmarshal(data, &fields); err != nil {
		return false, err
	}
	_, maxKeysSet = fields["max_keys"]
	return maxKeysSet, nil
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var extra json.RawMessage
	err := decoder.Decode(&extra)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err == nil {
		return fmt.Errorf("multiple JSON values")
	}
	return err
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

	if err = writeFileAtomic(path, data, 0o600); err != nil {
		return fmt.Errorf("write config: %w", err)
	}
	return nil
}

func writeFileAtomic(path string, data []byte, mode os.FileMode) (resultErr error) {
	dir := filepath.Dir(path)
	if dir == "" {
		dir = "."
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create parent directory: %w", err)
	}

	tmp, err := os.CreateTemp(dir, ".config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary file: %w", err)
	}
	tmpPath := tmp.Name()
	tmpClosed := false
	defer func() {
		if !tmpClosed {
			if err := tmp.Close(); err != nil && resultErr == nil {
				resultErr = fmt.Errorf("close temporary file: %w", err)
			}
		}
		_ = os.Remove(tmpPath)
	}()

	if err = tmp.Chmod(mode); err != nil {
		return fmt.Errorf("chmod temporary file: %w", err)
	}
	if _, err = io.Copy(tmp, bytes.NewReader(data)); err != nil {
		return fmt.Errorf("write temporary file: %w", err)
	}
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("sync temporary file: %w", err)
	}
	if err = tmp.Close(); err != nil {
		tmpClosed = true
		return fmt.Errorf("close temporary file: %w", err)
	}
	tmpClosed = true
	if err = os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replace destination: %w", err)
	}
	if err = syncDirectory(dir); err != nil {
		return fmt.Errorf("sync parent directory: %w", err)
	}
	return nil
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() {
		_ = dir.Close()
	}()
	return dir.Sync()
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
	if c.MaxKeys <= 0 {
		return fmt.Errorf("max_keys must be > 0")
	}
	if c.SelfPublishTTL.Duration <= 0 {
		return fmt.Errorf("self_publish_ttl must be > 0")
	}
	if c.SelfPublishTTL.Duration > maxSelfPublishTTL {
		return fmt.Errorf("self_publish_ttl must be <= %s", maxSelfPublishTTL)
	}
	if c.SelfPublishInterval.Duration <= 0 {
		return fmt.Errorf("self_publish_interval must be > 0")
	}
	if c.SelfPublishTTL.Duration < selfPublishSafetyMargin ||
		c.SelfPublishInterval.Duration > (c.SelfPublishTTL.Duration-selfPublishSafetyMargin)/2 {
		return fmt.Errorf("self_publish_ttl must cover twice self_publish_interval plus %s", selfPublishSafetyMargin)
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
	if err = validateDHTFill(
		"dht.startup_fill_targets", c.DHT.StartupFillTargets,
		"dht.startup_fill_workers", c.DHT.StartupFillWorkers,
		"dht.startup_crawl_queries", c.DHT.StartupCrawlQueries,
		maxDHTStartupTotalQueries,
	); err != nil {
		return err
	}
	if err = validateDHTFill(
		"dht.fill_targets", c.DHT.FillTargets,
		"dht.fill_workers", c.DHT.FillWorkers,
		"dht.fill_crawl_queries", c.DHT.FillCrawlQueries,
		maxDHTFillTotalQueries,
	); err != nil {
		return err
	}
	if c.DHT.FillInterval.Duration <= 0 {
		return fmt.Errorf("dht.fill_interval must be > 0")
	}
	return nil
}

func validateDHTFill(targetsField string, targets int, workersField string, workers int, crawlField string, crawl int, maxTotalQueries int) error {
	if targets <= 0 {
		return fmt.Errorf("%s must be > 0", targetsField)
	}
	if targets > maxDHTFillTargets {
		return fmt.Errorf("%s must be <= %d", targetsField, maxDHTFillTargets)
	}
	if workers <= 0 {
		return fmt.Errorf("%s must be > 0", workersField)
	}
	if workers > maxDHTFillWorkers {
		return fmt.Errorf("%s must be <= %d", workersField, maxDHTFillWorkers)
	}
	if workers > targets {
		return fmt.Errorf("%s must be <= %s", workersField, targetsField)
	}
	if crawl <= 0 {
		return fmt.Errorf("%s must be > 0", crawlField)
	}
	if crawl > maxDHTCrawlQueries {
		return fmt.Errorf("%s must be <= %d", crawlField, maxDHTCrawlQueries)
	}
	if targets > maxTotalQueries/crawl {
		return fmt.Errorf("%s * %s must be <= %d", targetsField, crawlField, maxTotalQueries)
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
	client := http.Client{Timeout: globalConfigHTTPTimeout}
	return ensureGlobalConfigWithClient(ctx, &client, path, url, replace)
}

func ensureGlobalConfigWithClient(ctx context.Context, client *http.Client, path string, url string, replace bool) (EnsureGlobalConfigResult, error) {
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

	if client == nil {
		return EnsureGlobalConfigResult{}, fmt.Errorf("http client is required")
	}
	if err := downloadFileWithClient(ctx, client, path, url); err != nil {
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
	if resp.ContentLength > maxGlobalConfigSize {
		return fmt.Errorf("global config exceeds %d bytes", maxGlobalConfigSize)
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
	tmpClosed := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpPath)
	}()

	written, err := io.Copy(tmp, io.LimitReader(resp.Body, maxGlobalConfigSize+1))
	if err != nil {
		return fmt.Errorf("write temp global config: %w", err)
	}
	if written > maxGlobalConfigSize {
		return fmt.Errorf("global config exceeds %d bytes", maxGlobalConfigSize)
	}
	if _, err = tmp.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind temp global config: %w", err)
	}
	if err = validateGlobalConfig(tmp); err != nil {
		return fmt.Errorf("validate downloaded global config: %w", err)
	}
	if err = tmp.Chmod(0o644); err != nil {
		return fmt.Errorf("chmod temp global config: %w", err)
	}
	if err = tmp.Sync(); err != nil {
		return fmt.Errorf("sync temp global config: %w", err)
	}
	if err = tmp.Close(); err != nil {
		tmpClosed = true
		return fmt.Errorf("close temp global config: %w", err)
	}
	tmpClosed = true
	if err = os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replace global config %s: %w", path, err)
	}
	if err = syncDirectory(filepath.Dir(path)); err != nil {
		return fmt.Errorf("sync global config directory: %w", err)
	}
	return nil
}

func validateGlobalConfig(r io.Reader) error {
	var cfg liteclient.GlobalConfig
	decoder := json.NewDecoder(r)
	if err := decoder.Decode(&cfg); err != nil {
		return err
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return err
	}
	if cfg.Type != "config.global" {
		return fmt.Errorf("@type must be config.global")
	}
	if cfg.DHT.Type != "dht.config.global" {
		return fmt.Errorf("dht.@type must be dht.config.global")
	}
	if cfg.DHT.K < 0 || cfg.DHT.K > maxDHTProtocolK {
		return fmt.Errorf("dht.k must be 0..%d", maxDHTProtocolK)
	}
	if cfg.DHT.A < 0 || cfg.DHT.A > maxDHTProtocolA {
		return fmt.Errorf("dht.a must be 0..%d", maxDHTProtocolA)
	}
	networkID := unknownDHTNetworkID
	if cfg.DHT.NetworkID != nil {
		networkID = *cfg.DHT.NetworkID
	}
	if cfg.DHT.StaticNodes.Type != "dht.nodes" {
		return fmt.Errorf("dht.static_nodes.@type must be dht.nodes")
	}
	if len(cfg.DHT.StaticNodes.Nodes) == 0 {
		return fmt.Errorf("dht.static_nodes.nodes must contain at least one node")
	}

	var lastErr error
	for i := range cfg.DHT.StaticNodes.Nodes {
		if err := validateBootstrapNode(&cfg, i, networkID); err != nil {
			lastErr = err
			continue
		}
		return nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no nodes")
	}
	return fmt.Errorf("dht.static_nodes has no usable bootstrap node: %w", lastErr)
}

func validateBootstrapNode(cfg *liteclient.GlobalConfig, index int, networkID int32) error {
	raw := cfg.DHT.StaticNodes.Nodes[index]
	if raw.Type != "dht.node" {
		return fmt.Errorf("node %d: @type must be dht.node", index)
	}
	if raw.ID.Type != "pub.ed25519" {
		return fmt.Errorf("node %d: id.@type must be pub.ed25519", index)
	}
	if raw.AddrList.Type != "adnl.addressList" {
		return fmt.Errorf("node %d: addr_list.@type must be adnl.addressList", index)
	}

	one := &liteclient.GlobalConfig{
		DHT: liteclient.DHTConfig{
			NetworkID: cfg.DHT.NetworkID,
			StaticNodes: liteclient.DHTNodes{
				Nodes: []liteclient.DHTNode{raw},
			},
		},
	}
	nodes, err := dht.BootstrapNodesFromConfig(one)
	if err != nil {
		return fmt.Errorf("node %d: convert: %w", index, err)
	}
	if len(nodes) != 1 || nodes[0] == nil {
		return fmt.Errorf("node %d: invalid public key or signature encoding", index)
	}
	node := nodes[0]
	if err = node.CheckSignatureWithNetworkID(networkID); err != nil {
		return fmt.Errorf("node %d: %w", index, err)
	}

	for _, addr := range node.AddrList.Addresses {
		ip := address.IPValue(addr)
		if ip == nil || ip.IsUnspecified() || ip.IsMulticast() {
			continue
		}
		if _, err = address.DialString(addr); err == nil {
			return nil
		}
	}
	return fmt.Errorf("node %d: no dialable unicast address", index)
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

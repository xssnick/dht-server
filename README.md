# TON DHT Server

Standalone TON DHT server written in Go. It runs an ADNL UDP listener, joins the TON DHT from `global.config.json`, stores DHT values in memory with optional persistent storage, republishes its own DHT node address, and can print a signed global-config node entry for operators.

The server is intended to be run as a long-lived infrastructure process.

## Build

```bash
make build
```

The binary is written to:

```bash
./build/dht-server
```

You can also build directly:

```bash
go build -o dht-server ./cmd/dht-server
```

## First Run

Run the binary once:

```bash
./build/dht-server
```

If `config.json` does not exist, the server creates it and exits. Review the generated file before starting the server for real. The first-run generator tries to detect your public IP and writes it to `public_addr`, but you should still verify it.

Important checks:

- `listen_addr` is the local UDP bind address.
- `public_addr` is the public UDP address announced to other DHT peers.
- Open the UDP port from `public_addr` on your firewall.
- Keep `private_key_seed` private.

Start after review:

```bash
./build/dht-server
```

For automated deployments that already template the config:

```bash
./build/dht-server --skip-cfg-check
```

## Global Config

The DHT server needs TON global config to find bootstrap DHT nodes.

By default, `global_config_path` is `global.config.json`. If the file is missing, the server downloads the standard mainnet config from:

```text
https://ton-blockchain.github.io/global.config.json
```

To force-refresh the file before startup:

```bash
./build/dht-server --global-config https://ton-blockchain.github.io/global.config.json
```

To use another URL only when the file is missing:

```bash
./build/dht-server --global-config-url https://example.com/global.config.json
```

Downloaded global configs are limited to 4 MiB and parsed before they replace the file on disk. A failed, invalid, or oversized refresh leaves the last known good file unchanged.

## Adding Your Node To Global Config

Print this node as a signed `dht.static_nodes.nodes` array element:

```bash
./build/dht-server --print-signed
```

The command reads `config.json`, loads or downloads `global.config.json`, prints JSON to stdout, and exits. With persistent storage enabled, it uses the last ADNL startup epoch saved in the Pebble database for the node and address-list versions. Stop the node before running this command because Pebble allows only one process to open the database. When storage is disabled or has no saved startup epoch yet, the command uses the current time.

Example usage:

```bash
./build/dht-server --config /etc/dht-server/config.json --print-signed
```

## Configuration

Config is strict JSON: unknown fields are rejected so misspelled settings cannot silently fall back to defaults. Time values in the generated config are stored as seconds.

Example:

```json
{
  "listen_addr": "0.0.0.0:6302",
  "public_addr": "203.0.113.10:6302",
  "private_key_seed": "<base64 32-byte ed25519 seed>",
  "global_config_path": "global.config.json",
  "max_keys": 3000000,
  "self_publish_ttl": 3600,
  "self_publish_interval": 60,
  "storage": {
    "enabled": true,
    "path": "data/db",
    "flush_interval": 60
  },
  "store_rate_limit": {
    "enabled": true,
    "per_second": 5,
    "burst": 500
  },
  "dht": {
    "startup_fill_targets": 256,
    "startup_fill_workers": 8,
    "startup_crawl_queries": 64,
    "fill_targets": 16,
    "fill_workers": 4,
    "fill_crawl_queries": 16,
    "fill_interval": 10
  },
  "metrics": {
    "enabled": false,
    "listen_addr": "",
    "namespace": "dht_server"
  }
}
```

### Top-Level Fields

| Field | Default | Description |
| --- | --- | --- |
| `listen_addr` | `0.0.0.0:6302` | Local UDP address for the ADNL/DHT listener. |
| `public_addr` | detected on first run | Public UDP address announced to DHT peers. Must be reachable from the internet for a public node. |
| `private_key_seed` | generated | Base64-encoded 32-byte Ed25519 seed. This is the node identity. Keep it secret and back it up. |
| `global_config_path` | `global.config.json` | Path to TON global config. Downloaded on startup if missing. |
| `max_keys` | `3000000` | Maximum number of DHT values kept in memory and served. Must be greater than zero; old values are evicted when the limit is exceeded. |
| `self_publish_ttl` | `3600` | TTL, in seconds, for the server's own DHT address record. Must not exceed the protocol limit of 3660 seconds and must cover twice `self_publish_interval` plus a 15-second safety margin. |
| `self_publish_interval` | `60` | Base interval, in seconds, for republishing the server's own address. The actual delay is jittered between this value and just under twice this value. |

### `dht`

| Field | Default | Description |
| --- | --- | --- |
| `startup_fill_targets` | `256` | Number of distance-targeted `findNode` lookups used to fill routing buckets at startup. Higher values improve initial network connectivity and increase startup DHT traffic. |
| `startup_fill_workers` | `8` | Startup routing-fill lookup concurrency. |
| `startup_crawl_queries` | `64` | Maximum DHT node queries per startup target. This turns startup fill into a bounded crawl through discovered peers. |
| `fill_targets` | `16` | Number of bucket-targeted lookups per periodic fill tick while the routing table is not fully covered. |
| `fill_workers` | `4` | Periodic routing-fill lookup concurrency. |
| `fill_crawl_queries` | `16` | Maximum DHT node queries per periodic target. |
| `fill_interval` | `10` | Base periodic routing-fill interval in seconds. The actual delay is jittered. |

Routing-fill limits are validated at startup: targets are capped at 4096, workers at 256, and crawl queries per target at 4096. Workers cannot exceed targets. The total query budgets are capped at 1,048,576 for startup fill and 65,536 for each periodic fill.

### `storage`

All keys are kept in memory. Storage is used to reload values and cached active DHT peers after restart.

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `true` | Enables persistent storage. If disabled, values and cached active peers are lost on restart. |
| `path` | `data/db` | Storage directory. |
| `flush_interval` | `60` | Background flush interval in seconds. Lower values reduce possible data loss after a crash and increase disk activity. |

### `store_rate_limit`

Limits incoming `dht.store` requests per remote IP address.

| Field | Default | Description |
| --- | --- | --- |
| `enabled` | `true` | Enables store rate limiting. |
| `per_second` | `5` | Leak rate per IP address. |
| `burst` | `500` | Maximum burst capacity per IP address. |

### `metrics`

Prometheus metrics are disabled by default.

```json
"metrics": {
  "enabled": true,
  "listen_addr": "127.0.0.1:9090",
  "namespace": "dht_server"
}
```

Scrape:

```text
http://127.0.0.1:9090/metrics
```

Exported application metrics include:

| Metric | Description |
| --- | --- |
| `dht_server_stored_values` | Current number of DHT values in memory. |
| `dht_server_active_peers` | Current number of active DHT peers in routing buckets. |
| `dht_server_dht_queries_total` | Incoming DHT queries by `method` and `result`. Use `rate()` to calculate RPS. |
| `dht_server_incoming_store_total` | Incoming `dht.store` admissions by result: `accepted`, `rate_limited`, `rejected`. |
| `dht_server_local_store_total` | Local storage writes by result. |
| `dht_server_storage_flush_total` | Persistent storage flush attempts by `result`. |
| `dht_server_storage_flush_duration_seconds` | Histogram of persistent storage flush latency. |
| `dht_server_self_publish_total` | Self-address publication attempts by `result`. |
| `dht_server_self_publish_stored_nodes` | Histogram of nodes accepting each self-address publication. |

RPS by DHT method:

```promql
sum by (method) (rate(dht_server_dht_queries_total[1m]))
```

Go runtime and process metrics are also exported.

## Console Commands

With `--interactive`, the process reads commands from stdin after startup.

| Command | Description |
| --- | --- |
| `status` | Prints the current number of stored DHT keys and active peers. |

Example:

```bash
./build/dht-server --interactive
```

Then type:

```text
status
```

Output:

```text
uptime: 2h14m
adnl_id: 3d1c...
listen: 0.0.0.0:6302
public: 1.2.3.4:6302

stored_keys: 12345 / 3000000
active_peers: 678
backup_peers: 120
filled_buckets: 87 / 256

store_rate_limit: enabled, 5/s, burst 500
storage: enabled
```

## CLI Flags

```bash
./build/dht-server [flags]
```

| Flag | Description |
| --- | --- |
| `--config <path>` | Path to config JSON. Defaults to `config.json`. |
| `--skip-cfg-check` | Continue startup after creating a missing config file. |
| `--print-signed` | Print this node as a signed global-config DHT node entry and exit. |
| `--version` | Print build version and exit. |
| `--interactive` | Read console commands from stdin. Disabled by default. |
| `--global-config <url>` | Download global config from URL and replace `global_config_path` before startup. |
| `--global-config-url <url>` | URL used only when `global_config_path` does not exist. |
| `--pprof-addr <addr>` | Enable `net/http/pprof`, for example `127.0.0.1:6060`. Disabled by default. |
| `--verbosity <level>` | Log verbosity: `trace`, `debug`, `info`, `warn`, `error`. Defaults to `info`. |
| `--log-types <list>` | Component log overrides, for example `dht=debug,server=warn`. |
| `--log-json` | Write logs as JSON instead of console text. |
| `--log-file <path>` | Also write logs to a rotating file. Disabled by default. |
| `--log-file-max-size <mb>` | Rotate log file after this size. Defaults to `100`. |
| `--log-file-max-backups <n>` | Maximum rotated log files to keep. Defaults to `10`, `0` keeps all. |
| `--log-file-max-age <days>` | Maximum days to keep rotated log files. Defaults to `30`, `0` keeps all. |
| `--log-file-compress` | Compress rotated log files. |

## pprof

Enable local profiling only on a trusted interface:

```bash
./build/dht-server --pprof-addr 127.0.0.1:6060
```

Useful URLs:

```text
http://127.0.0.1:6060/debug/pprof/heap
http://127.0.0.1:6060/debug/pprof/profile
http://127.0.0.1:6060/debug/pprof/goroutine
```

Do not expose pprof directly to the internet.

## systemd Example

Create `/etc/systemd/system/dht-server.service`:

```ini
[Unit]
Description=TON DHT Server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=dht
Group=dht
WorkingDirectory=/var/lib/dht-server
ExecStart=/usr/local/bin/dht-server --config /etc/dht-server/config.json
Restart=on-failure
RestartSec=5
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
```

Start:

```bash
systemctl daemon-reload
systemctl enable --now dht-server
journalctl -u dht-server -f
```

## Operational Notes

- The DHT listener uses UDP.
- `public_addr` must match the externally reachable address and port.
- If the server starts but does not get traffic, check NAT, firewall, and provider UDP filtering.
- Keep a backup of `private_key_seed`; changing it creates a different DHT identity.
- Keep enough memory for `max_keys`; persistent storage does not replace the in-memory value set.
- To reduce crash-loss window for recently written values, lower `storage.flush_interval`.

## Development

Run tests:

```bash
go test ./...
```

Build all release targets supported by the Makefile:

```bash
make all
```

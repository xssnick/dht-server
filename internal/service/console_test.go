package service

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestRunConsoleStatus(t *testing.T) {
	var out bytes.Buffer

	runConsole(
		context.Background(),
		strings.NewReader("status\n"),
		&out,
		func() consoleStatus {
			return consoleStatus{
				Uptime:                  2*time.Hour + 14*time.Minute,
				ADNLID:                  "abcd",
				ListenAddr:              "0.0.0.0:6302",
				PublicAddr:              "1.2.3.4:6302",
				StoredKeys:              12,
				MaxKeys:                 3000000,
				ActivePeers:             34,
				BackupPeers:             5,
				FilledBuckets:           6,
				TotalBuckets:            256,
				StoreRateLimitEnabled:   true,
				StoreRateLimitPerSecond: 5,
				StoreRateLimitBurst:     500,
				StorageEnabled:          true,
			}
		},
	)

	want := "uptime: 2h14m\n" +
		"adnl_id: abcd\n" +
		"listen: 0.0.0.0:6302\n" +
		"public: 1.2.3.4:6302\n\n" +
		"stored_keys: 12 / 3000000\n" +
		"active_peers: 34\n" +
		"backup_peers: 5\n" +
		"filled_buckets: 6 / 256\n\n" +
		"store_rate_limit: enabled, 5/s, burst 500\n" +
		"storage: enabled\n"
	if out.String() != want {
		t.Fatalf("console output = %q, want %q", out.String(), want)
	}
}

func TestFormatConsoleStatus(t *testing.T) {
	got := formatConsoleStatus(consoleStatus{
		Uptime:        45 * time.Second,
		ADNLID:        "id",
		ListenAddr:    "listen",
		PublicAddr:    "public",
		StoredKeys:    1,
		MaxKeys:       10,
		ActivePeers:   2,
		BackupPeers:   3,
		FilledBuckets: 4,
		TotalBuckets:  256,
	})
	want := "uptime: 45s\n" +
		"adnl_id: id\n" +
		"listen: listen\n" +
		"public: public\n\n" +
		"stored_keys: 1 / 10\n" +
		"active_peers: 2\n" +
		"backup_peers: 3\n" +
		"filled_buckets: 4 / 256\n\n" +
		"store_rate_limit: disabled\n" +
		"storage: disabled"
	if got != want {
		t.Fatalf("formatConsoleStatus() = %q, want %q", got, want)
	}
}

func TestFormatUptime(t *testing.T) {
	tests := []struct {
		name   string
		uptime time.Duration
		want   string
	}{
		{name: "seconds", uptime: 42 * time.Second, want: "42s"},
		{name: "minutes", uptime: 3*time.Minute + 4*time.Second, want: "3m4s"},
		{name: "hours", uptime: 2*time.Hour + 14*time.Minute + 9*time.Second, want: "2h14m"},
		{name: "days", uptime: 25 * time.Hour, want: "1d1h"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := formatUptime(tt.uptime)
			if got != tt.want {
				t.Fatalf("formatUptime() = %q, want %q", got, tt.want)
			}
		})
	}
}

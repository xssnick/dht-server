package service

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
)

type consoleStatus struct {
	Uptime                  time.Duration
	ADNLID                  string
	ListenAddr              string
	PublicAddr              string
	StoredKeys              int
	MaxKeys                 int
	ActivePeers             int
	BackupPeers             int
	FilledBuckets           int
	TotalBuckets            int
	StoreRateLimitEnabled   bool
	StoreRateLimitPerSecond float64
	StoreRateLimitBurst     int64
	StorageEnabled          bool
}

func runConsole(ctx context.Context, in io.Reader, out io.Writer, status func() consoleStatus) {
	scanner := bufio.NewScanner(in)
	for {
		if !scanner.Scan() {
			if err := scanner.Err(); err != nil {
				log.Warn().Err(err).Msg("console input failed")
			}
			return
		}

		select {
		case <-ctx.Done():
			return
		default:
		}

		cmd := strings.Fields(strings.ToLower(strings.TrimSpace(scanner.Text())))
		if len(cmd) == 0 {
			continue
		}

		switch cmd[0] {
		case "status":
			if len(cmd) != 1 {
				log.Warn().Str("command", strings.Join(cmd, " ")).Msg("unknown console command")
				continue
			}
			_, _ = fmt.Fprintln(out, formatConsoleStatus(status()))
		default:
			log.Warn().Str("command", strings.Join(cmd, " ")).Msg("unknown console command")
		}
	}
}

func formatConsoleStatus(status consoleStatus) string {
	return fmt.Sprintf(
		"uptime: %s\n"+
			"adnl_id: %s\n"+
			"listen: %s\n"+
			"public: %s\n\n"+
			"stored_keys: %d / %d\n"+
			"active_peers: %d\n"+
			"backup_peers: %d\n"+
			"filled_buckets: %d / %d\n\n"+
			"store_rate_limit: %s\n"+
			"storage: %s",
		formatUptime(status.Uptime),
		status.ADNLID,
		status.ListenAddr,
		status.PublicAddr,
		status.StoredKeys,
		status.MaxKeys,
		status.ActivePeers,
		status.BackupPeers,
		status.FilledBuckets,
		status.TotalBuckets,
		formatStoreRateLimit(status),
		formatEnabled(status.StorageEnabled),
	)
}

func formatStoreRateLimit(status consoleStatus) string {
	if !status.StoreRateLimitEnabled {
		return "disabled"
	}

	perSecond := strconv.FormatFloat(status.StoreRateLimitPerSecond, 'f', -1, 64)
	burst := strconv.FormatInt(status.StoreRateLimitBurst, 10)
	return "enabled, " + perSecond + "/s, burst " + burst
}

func formatEnabled(enabled bool) string {
	if enabled {
		return "enabled"
	}
	return "disabled"
}

func formatUptime(d time.Duration) string {
	if d < 0 {
		d = 0
	}

	d = d.Truncate(time.Second)
	day := 24 * time.Hour
	if d >= day {
		days := int(d / day)
		hours := int((d % day) / time.Hour)
		if hours > 0 {
			return fmt.Sprintf("%dd%dh", days, hours)
		}
		return fmt.Sprintf("%dd", days)
	}

	if d >= time.Hour {
		hours := int(d / time.Hour)
		minutes := int((d % time.Hour) / time.Minute)
		if minutes > 0 {
			return fmt.Sprintf("%dh%dm", hours, minutes)
		}
		return fmt.Sprintf("%dh", hours)
	}

	if d >= time.Minute {
		minutes := int(d / time.Minute)
		seconds := int((d % time.Minute) / time.Second)
		if seconds > 0 {
			return fmt.Sprintf("%dm%ds", minutes, seconds)
		}
		return fmt.Sprintf("%dm", minutes)
	}

	return fmt.Sprintf("%ds", int(d/time.Second))
}

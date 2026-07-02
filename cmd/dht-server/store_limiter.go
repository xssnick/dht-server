package main

import (
	"errors"
	"fmt"
	"net"
	"net/netip"

	"dht-server/internal/config"

	"github.com/kevinms/leakybucket-go"
	"github.com/rs/zerolog/log"
	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/dht"
)

var errStoreRateLimited = errors.New("store rate limit exceeded")

type storeRateLimiter struct {
	buckets *leakybucket.Collector
}

func newStoreRateLimiter(cfg config.RateLimit) *storeRateLimiter {
	if !cfg.IsEnabled() {
		return nil
	}
	return &storeRateLimiter{
		buckets: leakybucket.NewCollector(cfg.PerSecond, cfg.Burst, true),
	}
}

func storeAdmissionHook(limiter *storeRateLimiter, metrics *serverMetrics) dht.QueryAdmissionHook {
	if limiter == nil {
		return nil
	}

	return func(peer adnl.Peer, method string) error {
		if method != "store" {
			return nil
		}

		if err := limiter.AllowRemoteAddr(peer.RemoteAddr()); err != nil {
			if metrics != nil {
				result := "rejected"
				if errors.Is(err, errStoreRateLimited) {
					result = "rate_limited"
				}
				metrics.ObserveIncomingStore(result)
			}
			return err
		}
		return nil
	}
}

func storeHook(metrics *serverMetrics) dht.StoreHook {
	if metrics == nil {
		return nil
	}

	return func(peer adnl.Peer, keyID []byte, value *dht.Value) error {
		metrics.ObserveIncomingStore("accepted")
		return nil
	}
}

func (l *storeRateLimiter) Close() {
	l.buckets.Free()
}

func (l *storeRateLimiter) AllowRemoteAddr(remoteAddr string) error {
	ip, err := peerIP(remoteAddr)
	if err != nil {
		return err
	}
	if l.buckets.Add(ip, 1) != 1 {
		log.Debug().Str("ip", ip).Msg("incoming dht store rate limited")
		return errStoreRateLimited
	}
	return nil
}

func peerIP(remoteAddr string) (string, error) {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		host = remoteAddr
	}

	ip, err := netip.ParseAddr(host)
	if err != nil {
		return "", fmt.Errorf("bad peer remote address %q: %w", remoteAddr, err)
	}
	return ip.Unmap().String(), nil
}

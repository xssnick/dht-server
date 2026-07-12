package service

import (
	"context"
	"crypto/ed25519"
	"errors"
	"testing"
	"time"

	"dht-server/internal/config"

	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/tl"
)

type limiterTestPeer struct {
	remoteAddr string
}

func (p *limiterTestPeer) SetCustomMessageHandler(handler func(msg *adnl.MessageCustom) error) {}
func (p *limiterTestPeer) SetQueryHandler(handler func(msg *adnl.MessageQuery) error)          {}
func (p *limiterTestPeer) GetDisconnectHandler() func(addr string, key ed25519.PublicKey) {
	return nil
}
func (p *limiterTestPeer) SetDisconnectHandler(handler func(addr string, key ed25519.PublicKey)) {}
func (p *limiterTestPeer) SendCustomMessage(ctx context.Context, req tl.Serializable) error {
	return nil
}
func (p *limiterTestPeer) SendNop(ctx context.Context) error                            { return nil }
func (p *limiterTestPeer) Query(ctx context.Context, req, result tl.Serializable) error { return nil }
func (p *limiterTestPeer) Answer(ctx context.Context, queryID []byte, result tl.Serializable) error {
	return nil
}
func (p *limiterTestPeer) Ping(ctx context.Context) (time.Duration, error) { return 0, nil }
func (p *limiterTestPeer) GetQueryHandler() func(msg *adnl.MessageQuery) error {
	return nil
}
func (p *limiterTestPeer) GetCloserCtx() context.Context       { return context.Background() }
func (p *limiterTestPeer) SetAddresses(addresses address.List) {}
func (p *limiterTestPeer) RemoteAddr() string                  { return p.remoteAddr }
func (p *limiterTestPeer) GetID() []byte                       { return nil }
func (p *limiterTestPeer) GetPubKey() ed25519.PublicKey        { return nil }
func (p *limiterTestPeer) Stats() adnl.PeerStats               { return adnl.PeerStats{} }
func (p *limiterTestPeer) Reinit()                             {}
func (p *limiterTestPeer) Close()                              {}

func TestStoreRateLimiterAllowsBurstAndRejectsAfterCapacity(t *testing.T) {
	limiter := newStoreRateLimiter(config.RateLimit{
		PerSecond: 1,
		Burst:     2,
	})
	defer limiter.Close()

	if err := limiter.AllowRemoteAddr("1.2.3.4:1000"); err != nil {
		t.Fatal(err)
	}
	if err := limiter.AllowRemoteAddr("1.2.3.4:1000"); err != nil {
		t.Fatal(err)
	}
	if err := limiter.AllowRemoteAddr("1.2.3.4:1000"); !errors.Is(err, errStoreRateLimited) {
		t.Fatalf("third store error = %v, want %v", err, errStoreRateLimited)
	}
}

func TestStoreRateLimiterGroupsPortsByIP(t *testing.T) {
	limiter := newStoreRateLimiter(config.RateLimit{
		PerSecond: 1,
		Burst:     1,
	})
	defer limiter.Close()

	if err := limiter.AllowRemoteAddr("1.2.3.4:1000"); err != nil {
		t.Fatal(err)
	}
	if err := limiter.AllowRemoteAddr("1.2.3.4:1001"); !errors.Is(err, errStoreRateLimited) {
		t.Fatalf("same ip different port error = %v, want %v", err, errStoreRateLimited)
	}
	if err := limiter.AllowRemoteAddr("1.2.3.5:1000"); err != nil {
		t.Fatal(err)
	}
}

func TestStoreAdmissionHookLimitsOnlyStore(t *testing.T) {
	limiter := newStoreRateLimiter(config.RateLimit{
		PerSecond: 1,
		Burst:     1,
	})
	defer limiter.Close()

	hook := storeAdmissionHook(limiter, nil)
	peer := &limiterTestPeer{remoteAddr: "1.2.3.4:1000"}

	if err := hook(peer, "findValue"); err != nil {
		t.Fatal(err)
	}
	if err := hook(peer, "store"); err != nil {
		t.Fatal(err)
	}
	if err := hook(peer, "store"); !errors.Is(err, errStoreRateLimited) {
		t.Fatalf("second store error = %v, want %v", err, errStoreRateLimited)
	}
}

func TestStoreAdmissionHookObservesWithoutLimiter(t *testing.T) {
	metrics, err := newServerMetrics(config.MetricsConfig{
		Enabled:   true,
		Namespace: "test_dht",
	}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	hook := storeAdmissionHook(nil, metrics)
	if hook == nil {
		t.Fatal("metrics-only admission hook is nil")
	}
	peer := &limiterTestPeer{remoteAddr: "1.2.3.4:1000"}
	if err = hook(peer, "findValue"); err != nil {
		t.Fatal(err)
	}
	if err = hook(peer, "store"); err != nil {
		t.Fatal(err)
	}
	if got := gatheredCounterValue(t, metrics, "test_dht_incoming_store_total", "result", "accepted"); got != 1 {
		t.Fatalf("accepted stores = %v, want 1", got)
	}
}

func TestStoreRateLimiterNormalizesIP(t *testing.T) {
	v4, err := peerIP("::ffff:1.2.3.4")
	if err != nil {
		t.Fatal(err)
	}
	if v4 != "1.2.3.4" {
		t.Fatalf("mapped ipv4 = %q, want 1.2.3.4", v4)
	}

	v6, err := peerIP("[2001:db8::1]:1000")
	if err != nil {
		t.Fatal(err)
	}
	if v6 != "2001:db8::1" {
		t.Fatalf("ipv6 = %q, want 2001:db8::1", v6)
	}
}

func TestNewStoreRateLimiterDisabled(t *testing.T) {
	enabled := false
	limiter := newStoreRateLimiter(config.RateLimit{
		Enabled:   &enabled,
		PerSecond: 1,
		Burst:     1,
	})
	if limiter != nil {
		t.Fatal("disabled limiter should be nil")
	}
}

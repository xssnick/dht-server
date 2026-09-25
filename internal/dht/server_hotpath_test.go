package dht

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
)

func TestUnwrapPrefixedPayloadBorrowsSenderNode(t *testing.T) {
	node := &Node{Version: 1}
	payload := Ping{ID: 7}

	tests := []struct {
		name string
		data any
	}{
		{name: "serializable slice", data: []tl.Serializable{Query{Node: node}, payload}},
		{name: "any slice", data: []any{Message{Node: node}, payload}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			sender, unwrapped := unwrapPrefixedPayload(test.data)
			if sender != node {
				t.Fatal("sender descriptor was cloned while unwrapping")
			}
			if unwrapped != payload {
				t.Fatalf("payload = %#v, want %#v", unwrapped, payload)
			}
		})
	}
}

func TestAbsorbSenderNodeUsesTrustedMatchingDescriptor(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	list := &address.List{Addresses: []address.Address{
		&address.UDP{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 30303},
	}}
	trusted, err := BuildSignedNode(
		keys.PublicKeyED25519{Key: publicKey},
		list,
		1,
		_UnknownNetworkID,
		privateKey,
	)
	if err != nil {
		t.Fatal(err)
	}
	id, err := tl.Hash(trusted.ID)
	if err != nil {
		t.Fatal(err)
	}

	client := newHotPathTestClient()
	stored, err := client.addNodeChecked(trusted, false, false)
	if err != nil {
		t.Fatalf("add trusted node: %v", err)
	}
	affinity := affinity(id, client.selfID)
	if active, _ := client.buckets[affinity].nodeCounts(); active != 0 {
		t.Fatalf("trusted node started active: %d", active)
	}

	// The first address, authenticated peer ID, and version match the trusted
	// descriptor. Invalid signature and extra wire fields must neither trigger
	// crypto validation nor replace any trusted descriptor data.
	incoming := cloneNode(trusted)
	incoming.Signature[0] ^= 0xff
	incoming.AddrList.Addresses = append(incoming.AddrList.Addresses, nil)
	server := &Server{Client: client}
	peer := &hotPathPeer{id: id, remoteAddr: "127.0.0.1:30303"}
	server.absorbSenderNode(peer, incoming)

	if active, backup := client.buckets[affinity].nodeCounts(); active != 0 || backup != 1 {
		t.Fatalf("inbound node became active without an outbound query: active=%d backup=%d", active, backup)
	}
	if stored.isReady() || atomic.LoadInt64(&stored.lastPingAt) != 0 {
		t.Fatal("inbound packet reset outbound reachability state")
	}
	descriptor := stored.descriptorSnapshot()
	if descriptor.version != trusted.Version || len(descriptor.node.AddrList.Addresses) != 1 {
		t.Fatalf("unverified wire fields replaced trusted descriptor: %+v", descriptor)
	}
	if err := descriptor.node.CheckSignature(); err != nil {
		t.Fatalf("trusted descriptor signature was replaced: %v", err)
	}

	newer := cloneNode(trusted)
	newer.Version++
	newer.Signature[0] ^= 0xff
	server.absorbSenderNode(peer, newer)
	if got := stored.descriptorVersion(); got != trusted.Version {
		t.Fatalf("unverified newer descriptor was absorbed: version=%d", got)
	}

	client.markNodeReady(stored)
	verifiedAt := atomic.LoadInt64(&stored.lastPingAt)
	server.absorbSenderNode(peer, incoming)
	if got := atomic.LoadInt64(&stored.lastPingAt); got != verifiedAt {
		t.Fatal("inbound packet postponed the next outbound reachability check")
	}
}

func TestSelfNodeCacheIsSharedAndAppendSafe(t *testing.T) {
	_, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	gateway := &selfNodeCacheGateway{list: address.List{Addresses: []address.Address{
		&address.UDP{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 30303},
	}}}
	server := &Server{
		Client: &Client{gateway: gateway, networkID: _UnknownNetworkID},
		key:    privateKey,
	}

	prefix, err := server.queryPrefix()
	if err != nil {
		t.Fatal(err)
	}
	if cap(prefix) != len(prefix) {
		t.Fatalf("cached prefix cap=%d, len=%d; append could mutate it", cap(prefix), len(prefix))
	}
	prefixSnapshot := bytes.Clone(prefix)
	appended := append(prefix, 0xff)
	if len(appended) != len(prefix)+1 || !bytes.Equal(prefix, prefixSnapshot) {
		t.Fatal("append mutated cached prefix")
	}

	cache := server.selfNodeCache.Load()
	if cache == nil {
		t.Fatal("self node was not cached")
	}
	startUnix := cache.unix
	startCalls := gateway.calls.Load()

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for range 32 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, err := server.queryPrefix(); err != nil {
				errs <- err
			}
		}()
		go func() {
			defer wg.Done()
			if _, err := server.selfNode(); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	// Avoid a flaky assertion if this short test happened to straddle a Unix
	// second, when one intentional refresh is allowed.
	if time.Now().Unix() == startUnix {
		if got := gateway.calls.Load(); got != startCalls {
			t.Fatalf("cache miss in the same second: address calls %d -> %d", startCalls, got)
		}
	}
}

func TestAnswerContextIsBoundedAndCancelledByClose(t *testing.T) {
	oldLogger := Logger
	Logger = nil
	t.Cleanup(func() { Logger = oldLogger })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	close(done)
	server := &Server{
		Client: &Client{
			gateway:         &serverTestGateway{},
			globalCtx:       ctx,
			globalCtxCancel: cancel,
		},
		store:      NewMemoryValueStore(1),
		done:       done,
		activeDone: make(chan struct{}),
		closeDone:  make(chan struct{}),
	}
	peer := &hotPathPeer{
		answerStarted: make(chan struct{}),
		blockAnswer:   true,
		panicRemote:   true,
	}
	if err := server.handlePeer(peer); err != nil {
		t.Fatal(err)
	}

	queryDone := make(chan error, 1)
	go func() {
		queryDone <- peer.queryHandler(&adnl.MessageQuery{
			ID:   make([]byte, 32),
			Data: Ping{ID: 42},
		})
	}()
	<-peer.answerStarted

	deadlineUnixNano := peer.answerDeadline.Load()
	if deadlineUnixNano == 0 {
		t.Fatal("Answer context has no deadline")
	}
	remaining := time.Until(time.Unix(0, deadlineUnixNano))
	if remaining <= 0 || remaining > queryTimeout {
		t.Fatalf("Answer deadline remaining=%v, want (0,%v]", remaining, queryTimeout)
	}

	closeResult := make(chan error, 1)
	go func() { closeResult <- server.Close() }()
	select {
	case err := <-queryDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("query error=%v, want context cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("query Answer did not stop when server closed")
	}
	select {
	case err := <-closeResult:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close waited on an Answer using an unrelated context")
	}
	if got := peer.remoteCalls.Load(); got != 0 {
		t.Fatalf("RemoteAddr called %d times with logging disabled", got)
	}
}

func BenchmarkServerQueryPrefixCached(b *testing.B) {
	_, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		b.Fatal(err)
	}
	gateway := &selfNodeCacheGateway{list: address.List{Addresses: []address.Address{
		&address.UDP{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 30303},
	}}}
	server := &Server{
		Client: &Client{gateway: gateway, networkID: _UnknownNetworkID},
		key:    privateKey,
	}
	if _, err := server.queryPrefix(); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	for b.Loop() {
		if _, err := server.queryPrefix(); err != nil {
			b.Fatal(err)
		}
	}
}

func newHotPathTestClient() *Client {
	client := &Client{
		selfID:    make([]byte, 32),
		networkID: _UnknownNetworkID,
		k:         _defaultK,
		a:         _defaultA,
	}
	for i := range client.buckets {
		client.buckets[i] = newBucket(client.k)
	}
	return client
}

type selfNodeCacheGateway struct {
	serverTestGateway
	list  address.List
	calls atomic.Int32
}

func (g *selfNodeCacheGateway) GetAddressList() address.List {
	g.calls.Add(1)
	return g.list
}

type hotPathPeer struct {
	adnl.Peer

	id         []byte
	remoteAddr string

	queryHandler func(*adnl.MessageQuery) error

	answerStarted   chan struct{}
	answerStartOnce sync.Once
	answerDeadline  atomic.Int64
	blockAnswer     bool
	panicRemote     bool
	remoteCalls     atomic.Int32
}

func (p *hotPathPeer) SetQueryHandler(handler func(*adnl.MessageQuery) error) {
	p.queryHandler = handler
}

func (p *hotPathPeer) SetCustomMessageHandler(func(*adnl.MessageCustom) error) {}

func (p *hotPathPeer) GetID() []byte { return p.id }

func (p *hotPathPeer) RemoteAddr() string {
	p.remoteCalls.Add(1)
	if p.panicRemote {
		panic("RemoteAddr called with logging disabled")
	}
	return p.remoteAddr
}

func (p *hotPathPeer) Answer(ctx context.Context, _ []byte, _ tl.Serializable) error {
	if deadline, ok := ctx.Deadline(); ok {
		p.answerDeadline.Store(deadline.UnixNano())
	}
	if p.answerStarted != nil {
		p.answerStartOnce.Do(func() { close(p.answerStarted) })
	}
	if !p.blockAnswer {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

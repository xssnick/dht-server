package dht

import (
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

func TestFindValueCancellationJoinsWorkers(t *testing.T) {
	peer := &blockingFindValuePeer{
		started:        make(chan struct{}),
		cancelObserved: make(chan struct{}),
		release:        make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(peer.release) }) }
	defer release()

	client := newFindValueWorkerTestClient(&findValueTestGateway{peer: peer})
	nodeID := make([]byte, len(nearestNodeID{}))
	nodeID[len(nodeID)-1] = 1
	node := &dhtNode{
		adnlId: nodeID,
		client: client,
		descriptor: dhtNodeDescriptor{
			addr:      "127.0.0.1:1",
			serverKey: make(ed25519.PublicKey, ed25519.PublicKeySize),
		},
	}
	client.buckets[0].active = append(client.buckets[0].active, node)

	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan error, 1)
	go func() {
		_, _, err := client.FindValue(ctx, &Key{
			ID:    make([]byte, len(nearestNodeID{})),
			Name:  []byte("worker-join"),
			Index: 0,
		})
		returned <- err
	}()

	select {
	case <-peer.started:
	case <-time.After(time.Second):
		t.Fatal("FindValue worker did not start")
	}
	cancel()
	select {
	case <-peer.cancelObserved:
	case <-time.After(time.Second):
		t.Fatal("worker did not observe cancellation")
	}

	select {
	case err := <-returned:
		t.Fatalf("FindValue returned before its worker exited: %v", err)
	default:
	}
	if active := peer.active.Load(); active != 1 {
		t.Fatalf("active queries before release = %d, want 1", active)
	}

	release()
	select {
	case err := <-returned:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("FindValue error = %v, want context cancellation", err)
		}
	case <-time.After(time.Second):
		t.Fatal("FindValue did not return after its worker exited")
	}
	if active := peer.active.Load(); active != 0 {
		t.Fatalf("active queries after FindValue returned = %d, want 0", active)
	}
}

func TestNearestNodeCancellationJoinsQueryWorkers(t *testing.T) {
	peer := &blockingFindValuePeer{
		started:        make(chan struct{}),
		cancelObserved: make(chan struct{}),
		release:        make(chan struct{}),
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(peer.release) }) }
	defer release()

	client := newFindValueWorkerTestClient(&findValueTestGateway{peer: peer})
	nodeID := make([]byte, len(nearestNodeID{}))
	nodeID[len(nodeID)-1] = 1
	client.buckets[0].active = append(client.buckets[0].active, &dhtNode{
		adnlId: nodeID,
		client: client,
		descriptor: dhtNodeDescriptor{
			addr:      "127.0.0.1:1",
			serverKey: make(ed25519.PublicKey, ed25519.PublicKeySize),
		},
	})

	ctx, cancel := context.WithCancel(context.Background())
	returned := make(chan []*dhtNode, 1)
	go func() {
		returned <- client.collectNearestNodes(ctx, make([]byte, len(nearestNodeID{})))
	}()

	select {
	case <-peer.started:
	case <-time.After(time.Second):
		t.Fatal("nearest-node query worker did not start")
	}
	cancel()
	select {
	case <-peer.cancelObserved:
	case <-time.After(time.Second):
		t.Fatal("nearest-node query worker did not observe cancellation")
	}

	select {
	case <-returned:
		t.Fatal("nearest-node search returned before its query worker exited")
	default:
	}

	release()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("nearest-node search did not return after its query worker exited")
	}
	if active := peer.active.Load(); active != 0 {
		t.Fatalf("active nearest-node queries after return = %d, want 0", active)
	}
}

func TestStoreLookupReservesTimeForStoreQueries(t *testing.T) {
	peer := &blockingFindValuePeer{
		started:        make(chan struct{}),
		cancelObserved: make(chan struct{}),
		release:        make(chan struct{}),
	}
	close(peer.release)
	client := newFindValueWorkerTestClient(&findValueTestGateway{peer: peer})
	id := make([]byte, len(nearestNodeID{}))
	id[len(id)-1] = 1
	client.buckets[0].active = append(client.buckets[0].active, &dhtNode{
		adnlId: id,
		client: client,
		descriptor: dhtNodeDescriptor{
			addr:      "127.0.0.1:1",
			serverKey: make(ed25519.PublicKey, ed25519.PublicKeySize),
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout+time.Second)
	defer cancel()
	client.collectNearestNodesForStore(ctx, make([]byte, len(nearestNodeID{})))
	select {
	case <-peer.cancelObserved:
	default:
		t.Fatal("nearest-node query was not stopped at the reserved store deadline")
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("store context expired with lookup: %v", err)
	}
}

func TestAddValidatedNodeStillEnforcesVersion(t *testing.T) {
	client := newFindValueWorkerTestClient(nil)
	for i := range client.selfID {
		client.selfID[i] = 0xff
	}

	publicKey := make(ed25519.PublicKey, ed25519.PublicKeySize)
	for i := range publicKey {
		publicKey[i] = byte(i + 1)
	}
	makeNode := func(version int32) *Node {
		return &Node{
			ID: keys.PublicKeyED25519{Key: publicKey},
			AddrList: &address.List{
				Addresses: []address.Address{
					&address.UDP{IP: net.IPv4(127, 0, 0, 1).To4(), Port: 30303},
				},
			},
			Version: version,
		}
	}

	stored, err := client.addValidatedNode(makeNode(10))
	if err != nil {
		t.Fatalf("add initial validated node: %v", err)
	}
	if _, err = client.addValidatedNode(makeNode(9)); err == nil || err.Error() != "too old version" {
		t.Fatalf("older validated node error = %v, want too old version", err)
	}
	if _, err = client.addValidatedNode(makeNode(11)); err != nil {
		t.Fatalf("add newer validated node: %v", err)
	}
	if version := stored.descriptorVersion(); version != 11 {
		t.Fatalf("stored descriptor version = %d, want 11", version)
	}
}

type findValueTestGateway struct {
	Gateway
	peer adnl.Peer
}

func (g *findValueTestGateway) RegisterClient(string, ed25519.PublicKey) (adnl.Peer, error) {
	return g.peer, nil
}

type blockingFindValuePeer struct {
	adnl.Peer
	started        chan struct{}
	cancelObserved chan struct{}
	release        chan struct{}
	startOnce      sync.Once
	cancelOnce     sync.Once
	active         atomic.Int32
}

func (p *blockingFindValuePeer) Query(ctx context.Context, _, _ tl.Serializable) error {
	p.active.Add(1)
	defer p.active.Add(-1)
	p.startOnce.Do(func() { close(p.started) })
	<-ctx.Done()
	p.cancelOnce.Do(func() { close(p.cancelObserved) })
	<-p.release
	return ctx.Err()
}

func (p *blockingFindValuePeer) Reinit() {}

func newFindValueWorkerTestClient(gateway Gateway) *Client {
	client := &Client{
		gateway:   gateway,
		selfID:    make([]byte, len(nearestNodeID{})),
		networkID: _UnknownNetworkID,
		k:         _defaultK,
		a:         _defaultA,
	}
	for i := range client.buckets {
		client.buckets[i] = newBucket(client.k)
	}
	return client
}

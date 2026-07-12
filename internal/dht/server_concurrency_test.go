package dht

import (
	"context"
	"crypto/ed25519"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
)

func TestStoreValidatedInSerializesSameKeyMerge(t *testing.T) {
	keyID := make([]byte, 32)
	store := newServerBarrierStore()
	store.values[string(keyID)] = serverTestValue(time.Now().Unix() + 60)
	store.blockPutKey = string(keyID)
	store.putEntered = make(chan struct{})
	store.releasePut = make(chan struct{})

	server := newServerStoreTestInstance(store, keyID)
	high := serverTestValue(time.Now().Unix() + 300)
	low := serverTestValue(time.Now().Unix() + 120)

	highDone := make(chan error, 1)
	go func() {
		highDone <- server.storeValidatedIn(keyID, high)
	}()
	<-store.putEntered

	lowDone := make(chan error, 1)
	go func() {
		lowDone <- server.storeValidatedIn(keyID, low)
	}()

	select {
	case err := <-lowDone:
		t.Fatalf("same-key update passed the in-flight merge: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(store.releasePut)
	if err := <-highDone; err != nil {
		t.Fatalf("store high-TTL value: %v", err)
	}
	if err := <-lowDone; err != nil {
		t.Fatalf("store low-TTL value: %v", err)
	}

	stored := store.snapshot(keyID)
	if stored == nil || stored.TTL != high.TTL {
		t.Fatalf("TTL regressed after concurrent merge: got %v, want %d", stored, high.TTL)
	}
}

func TestGetStoredValueDoesNotDeleteConcurrentRenewal(t *testing.T) {
	keyID := make([]byte, 32)
	store := newServerBarrierStore()
	store.values[string(keyID)] = serverTestValue(time.Now().Unix() - 1)
	store.blockFirstGet.Store(true)
	store.getEntered = make(chan struct{})
	store.releaseGet = make(chan struct{})

	server := newServerStoreTestInstance(store, keyID)
	getDone := make(chan error, 1)
	go func() {
		value, err := server.getStoredValue(keyID)
		if value != nil && err == nil {
			err = errors.New("expired value was returned")
		}
		getDone <- err
	}()
	<-store.getEntered

	renewed := serverTestValue(time.Now().Unix() + 300)
	renewDone := make(chan error, 1)
	go func() {
		renewDone <- server.storeValidatedIn(keyID, renewed)
	}()

	select {
	case err := <-renewDone:
		t.Fatalf("renewal passed the in-flight expiry check: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(store.releaseGet)
	if err := <-getDone; err != nil {
		t.Fatalf("read expired value: %v", err)
	}
	if err := <-renewDone; err != nil {
		t.Fatalf("renew value: %v", err)
	}

	stored := store.snapshot(keyID)
	if stored == nil || stored.TTL != renewed.TTL {
		t.Fatalf("renewed value was deleted: got %v, want TTL %d", stored, renewed.TTL)
	}
}

func TestStoreValidatedInDoesNotSerializeDifferentKeys(t *testing.T) {
	firstKey := make([]byte, 32)
	secondKey := make([]byte, 32)
	secondKey[0] = 1

	store := newServerBarrierStore()
	store.blockPutKey = string(firstKey)
	store.putEntered = make(chan struct{})
	store.releasePut = make(chan struct{})
	server := newServerStoreTestInstance(store, firstKey)

	firstDone := make(chan error, 1)
	go func() {
		firstDone <- server.storeValidatedIn(firstKey, serverTestValue(time.Now().Unix()+120))
	}()
	<-store.putEntered

	secondDone := make(chan error, 1)
	go func() {
		secondDone <- server.storeValidatedIn(secondKey, serverTestValue(time.Now().Unix()+120))
	}()

	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("store second key: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("different-key update was serialized behind a blocked key")
	}

	close(store.releasePut)
	if err := <-firstDone; err != nil {
		t.Fatalf("store first key: %v", err)
	}
}

func TestServerCloseWaitsForActiveAndReturnsStoreError(t *testing.T) {
	closeErr := errors.New("close store")
	store := newServerBarrierStore()
	store.closeErr = closeErr
	store.closeCalled = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	close(done)

	server := &Server{
		Client: &Client{
			gateway:         &serverTestGateway{},
			globalCtx:       ctx,
			globalCtxCancel: cancel,
		},
		store:      store,
		done:       done,
		activeDone: make(chan struct{}),
		closeDone:  make(chan struct{}),
	}
	if !server.beginOperation() {
		t.Fatal("server rejected operation before close")
	}

	result := make(chan error, 1)
	go func() {
		result <- server.Close()
	}()

	select {
	case <-store.closeCalled:
		t.Fatal("store closed while an operation was active")
	case <-time.After(20 * time.Millisecond):
	}

	server.endOperation()
	if err := <-result; !errors.Is(err, closeErr) {
		t.Fatalf("Close error = %v, want %v", err, closeErr)
	}
	if server.beginOperation() {
		server.endOperation()
		t.Fatal("server admitted operation after close")
	}
	if err := server.Close(); !errors.Is(err, closeErr) {
		t.Fatalf("second Close error = %v, want %v", err, closeErr)
	}
}

func newServerStoreTestInstance(store ValueStore, selfID []byte) *Server {
	client := &Client{k: _defaultK, selfID: selfID}
	for i := range client.buckets {
		client.buckets[i] = newBucket(_defaultK)
	}
	return &Server{Client: client, store: store}
}

func serverTestValue(ttl int64) *Value {
	return &Value{
		KeyDescription: KeyDescription{UpdateRule: UpdateRuleSignature{}},
		TTL:            int32(ttl),
	}
}

type serverBarrierStore struct {
	mx     sync.Mutex
	values map[string]*Value

	blockPutKey string
	putBlocked  atomic.Bool
	putEntered  chan struct{}
	releasePut  chan struct{}

	blockFirstGet atomic.Bool
	getEntered    chan struct{}
	releaseGet    chan struct{}

	closeErr    error
	closeCalled chan struct{}
}

func newServerBarrierStore() *serverBarrierStore {
	return &serverBarrierStore{values: make(map[string]*Value)}
}

func (s *serverBarrierStore) Get(keyID []byte) (*Value, error) {
	s.mx.Lock()
	value := cloneValue(s.values[string(keyID)])
	s.mx.Unlock()

	if s.blockFirstGet.CompareAndSwap(true, false) {
		close(s.getEntered)
		<-s.releaseGet
	}
	return value, nil
}

func (s *serverBarrierStore) Put(keyID []byte, value *Value) error {
	key := string(keyID)
	if key == s.blockPutKey && s.putBlocked.CompareAndSwap(false, true) {
		close(s.putEntered)
		<-s.releasePut
	}

	s.mx.Lock()
	s.values[key] = cloneValue(value)
	s.mx.Unlock()
	return nil
}

func (s *serverBarrierStore) Delete(keyID []byte) error {
	s.mx.Lock()
	delete(s.values, string(keyID))
	s.mx.Unlock()
	return nil
}

func (s *serverBarrierStore) ForEach(func([]byte, *Value) error) error { return nil }

func (s *serverBarrierStore) Close() error {
	if s.closeCalled != nil {
		close(s.closeCalled)
	}
	return s.closeErr
}

func (s *serverBarrierStore) snapshot(keyID []byte) *Value {
	s.mx.Lock()
	defer s.mx.Unlock()
	return cloneValue(s.values[string(keyID)])
}

type serverTestGateway struct{}

func (g *serverTestGateway) Close() error { return nil }

func (g *serverTestGateway) GetID() []byte { return make([]byte, 32) }

func (g *serverTestGateway) GetPublicKey() ed25519.PublicKey { return nil }

func (g *serverTestGateway) GetAddressList() address.List { return address.List{} }

func (g *serverTestGateway) RegisterClient(string, ed25519.PublicKey) (adnl.Peer, error) {
	return nil, errors.New("not implemented")
}

func (g *serverTestGateway) SetConnectionHandler(func(adnl.Peer) error) {}

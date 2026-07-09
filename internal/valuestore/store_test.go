package valuestore

import (
	"bytes"
	"crypto/ed25519"
	"errors"
	"net"
	"testing"
	"time"

	"dht-server/internal/dht"
	storage "github.com/cockroachdb/pebble/v2"
	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
)

func TestStorePersistsValues(t *testing.T) {
	dir := t.TempDir()
	keyID := bytes.Repeat([]byte{1}, 32)
	value := testValue([]byte("value"))

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(keyID, value); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	got, err := reopened.Get(keyID)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || string(got.Data) != "value" {
		t.Fatalf("unexpected value %#v", got)
	}
}

func TestStoreFlushPersistsDirtyValues(t *testing.T) {
	dir := t.TempDir()
	keyID := bytes.Repeat([]byte{1}, 32)
	key, err := makeStoreKey(keyID)
	if err != nil {
		t.Fatal(err)
	}

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err = store.Put(keyID, testValue([]byte("value"))); err != nil {
		t.Fatal(err)
	}
	if _, closer, err := store.db.Get(dbKey(key)); err == nil {
		_ = closer.Close()
		t.Fatal("value was written before flush")
	} else if !errors.Is(err, storage.ErrNotFound) {
		t.Fatal(err)
	}

	if err = store.Flush(); err != nil {
		t.Fatal(err)
	}
	_, closer, err := store.db.Get(dbKey(key))
	if err != nil {
		t.Fatal(err)
	}
	_ = closer.Close()
}

func TestStoreFlushPersistsDirtyDeletes(t *testing.T) {
	dir := t.TempDir()
	keyID := bytes.Repeat([]byte{1}, 32)
	key, err := makeStoreKey(keyID)
	if err != nil {
		t.Fatal(err)
	}

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err = store.Put(keyID, testValue([]byte("value"))); err != nil {
		t.Fatal(err)
	}
	if err = store.Flush(); err != nil {
		t.Fatal(err)
	}
	if err = store.Delete(keyID); err != nil {
		t.Fatal(err)
	}
	if _, closer, err := store.db.Get(dbKey(key)); err != nil {
		t.Fatal(err)
	} else {
		_ = closer.Close()
	}

	if err = store.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, closer, err := store.db.Get(dbKey(key)); err == nil {
		_ = closer.Close()
		t.Fatal("deleted value remained after flush")
	} else if !errors.Is(err, storage.ErrNotFound) {
		t.Fatal(err)
	}
}

func TestStorePersistsRoutingNodesWhenStorageEnabled(t *testing.T) {
	dir := t.TempDir()
	node := testDHTNode(t, 1)

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.StoreRoutingNodes([]*dht.Node{node}); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	nodes, err := reopened.LoadRoutingNodes()
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 {
		t.Fatalf("routing nodes = %d, want 1", len(nodes))
	}
	if nodes[0].Version != node.Version {
		t.Fatalf("routing node version = %d, want %d", nodes[0].Version, node.Version)
	}
}

func TestStoreRoutingNodesNoopWhenStorageDisabled(t *testing.T) {
	store, err := Open("", 3, false)
	if err != nil {
		t.Fatal(err)
	}

	if err = store.StoreRoutingNodes([]*dht.Node{testDHTNode(t, 1)}); err != nil {
		t.Fatal(err)
	}
	nodes, err := store.LoadRoutingNodes()
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 0 {
		t.Fatalf("routing nodes = %d, want 0", len(nodes))
	}
}

func TestStoreCloseDoesNotWaitForRunningFlush(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}

	store.flushMx.Lock()
	done := make(chan struct{})
	go func() {
		_ = store.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		store.flushMx.Unlock()
		t.Fatal("store close waited for running flush")
	}

	store.flushMx.Unlock()
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStoreEvictsOldestMemoryValue(t *testing.T) {
	store, err := Open("", 1, false)
	if err != nil {
		t.Fatal(err)
	}

	first := bytes.Repeat([]byte{1}, 32)
	second := bytes.Repeat([]byte{2}, 32)
	value := testValue(nil)

	if err = store.Put(first, value); err != nil {
		t.Fatal(err)
	}
	if err = store.Put(second, value); err != nil {
		t.Fatal(err)
	}

	got, err := store.Get(first)
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatal("oldest value was not evicted")
	}
}

func TestStoreEvictsOldestPersistentValue(t *testing.T) {
	dir := t.TempDir()
	first := bytes.Repeat([]byte{1}, 32)
	second := bytes.Repeat([]byte{2}, 32)

	store, err := Open(dir, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(first, testValue([]byte("first"))); err != nil {
		t.Fatal(err)
	}
	if err = store.Put(second, testValue([]byte("second"))); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	got, err := reopened.Get(first)
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatal("oldest persistent value was not evicted")
	}

	got, err = reopened.Get(second)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || string(got.Data) != "second" {
		t.Fatalf("unexpected value %#v", got)
	}
}

func TestStoreDeleteExpired(t *testing.T) {
	now := time.Now().Unix()
	store, err := Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}

	expired := bytes.Repeat([]byte{1}, 32)
	live := bytes.Repeat([]byte{2}, 32)
	if err = store.Put(expired, testValueWithTTL(nil, now-1)); err != nil {
		t.Fatal(err)
	}
	if err = store.Put(live, testValueWithTTL(nil, now+60)); err != nil {
		t.Fatal(err)
	}

	if err = store.DeleteExpired(now); err != nil {
		t.Fatal(err)
	}

	got, err := store.Get(expired)
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatal("expired value was not deleted")
	}

	got, err = store.Get(live)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("live value was deleted")
	}
}

func testValue(data []byte) *dht.Value {
	return testValueWithTTL(data, time.Now().Add(time.Hour).Unix())
}

func testValueWithTTL(data []byte, ttl int64) *dht.Value {
	return &dht.Value{
		KeyDescription: dht.KeyDescription{
			Key: dht.Key{
				ID:    bytes.Repeat([]byte{3}, 32),
				Name:  []byte("test"),
				Index: 1,
			},
			ID:         keys.PublicKeyED25519{Key: bytes.Repeat([]byte{4}, 32)},
			UpdateRule: dht.UpdateRuleAnybody{},
		},
		Data: data,
		TTL:  int32(ttl),
	}
}

func testDHTNode(t *testing.T, version int32) *dht.Node {
	t.Helper()

	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	node, err := dht.BuildSignedNode(
		keys.PublicKeyED25519{Key: pub},
		&address.List{
			Addresses: []address.Address{
				&address.UDP{
					IP:   net.IPv4(127, 0, 0, 10).To4(),
					Port: 17701,
				},
			},
			Version:    1,
			ReinitDate: 1,
		},
		version,
		-1,
		key,
	)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

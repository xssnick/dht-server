package valuestore

import (
	"bytes"
	"container/heap"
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

func TestStorePersistsADNLStartTime(t *testing.T) {
	dir := t.TempDir()
	const startedAt = int32(1_783_864_226)

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.StoreADNLStartTime(startedAt); err != nil {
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

	got, found, err := reopened.LoadADNLStartTime()
	if err != nil {
		t.Fatal(err)
	}
	if !found {
		t.Fatal("stored ADNL start time was not found")
	}
	if got != startedAt {
		t.Fatalf("ADNL start time = %d, want %d", got, startedAt)
	}
}

func TestStoreADNLStartTimeNoopWhenStorageDisabled(t *testing.T) {
	store, err := Open("", 3, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.StoreADNLStartTime(1_783_864_226); err != nil {
		t.Fatal(err)
	}
	_, found, err := store.LoadADNLStartTime()
	if err != nil {
		t.Fatal(err)
	}
	if found {
		t.Fatal("ADNL start time was found with storage disabled")
	}
}

func TestStoreRejectsCorruptADNLStartTime(t *testing.T) {
	store, err := Open(t.TempDir(), 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err = store.db.Set(adnlStartTimeKey, []byte{1}, storage.NoSync); err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.LoadADNLStartTime(); err == nil {
		t.Fatal("expected corrupt ADNL start time to fail")
	}
}

func TestStoreSkipsAndDeletesCorruptPersistedValue(t *testing.T) {
	dir := t.TempDir()
	keyID := bytes.Repeat([]byte{9}, storeKeySize)
	key, err := makeStoreKey(keyID)
	if err != nil {
		t.Fatal(err)
	}

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.db.Set(dbKey(key), []byte{0xff}, storage.NoSync); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 3, true)
	if err != nil {
		t.Fatalf("open with corrupt optional cache entry: %v", err)
	}
	defer reopened.Close()

	value, err := reopened.Get(keyID)
	if err != nil {
		t.Fatal(err)
	}
	if value != nil {
		t.Fatalf("corrupt cached value was loaded: %#v", value)
	}
	if _, closer, err := reopened.db.Get(dbKey(key)); err == nil {
		_ = closer.Close()
		t.Fatal("corrupt cached value was not deleted")
	} else if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("read deleted corrupt value: %v", err)
	}
}

func TestStoreSkipsAndDeletesCorruptRoutingNodes(t *testing.T) {
	store, err := Open(t.TempDir(), 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	if err = store.db.Set(routingNodesKey, []byte{0xff}, storage.NoSync); err != nil {
		t.Fatal(err)
	}
	nodes, err := store.LoadRoutingNodes()
	if err != nil {
		t.Fatalf("load corrupt optional routing cache: %v", err)
	}
	if len(nodes) != 0 {
		t.Fatalf("loaded %d nodes from corrupt cache", len(nodes))
	}
	if _, closer, err := store.db.Get(routingNodesKey); err == nil {
		_ = closer.Close()
		t.Fatal("corrupt routing cache was not deleted")
	} else if !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("read deleted corrupt routing cache: %v", err)
	}
}

func TestStorePageKeys(t *testing.T) {
	store, err := Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}

	keys := [][]byte{
		bytes.Repeat([]byte{1}, storeKeySize),
		bytes.Repeat([]byte{2}, storeKeySize),
		bytes.Repeat([]byte{3}, storeKeySize),
	}
	for _, key := range keys {
		if err = store.Put(key, testValue(nil)); err != nil {
			t.Fatal(err)
		}
	}

	first, done, err := store.PageKeys(nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	if done {
		t.Fatal("first page unexpectedly completed traversal")
	}
	assertStoredPageKeys(t, first, keys[:2])

	second, done, err := store.PageKeys(first[len(first)-1], 2)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("last page did not complete traversal")
	}
	assertStoredPageKeys(t, second, keys[2:])
}

func TestStorePageKeysRestartsAfterDeletedCursor(t *testing.T) {
	store, err := Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	first := bytes.Repeat([]byte{1}, storeKeySize)
	second := bytes.Repeat([]byte{2}, storeKeySize)
	for _, key := range [][]byte{first, second} {
		if err = store.Put(key, testValue(nil)); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.Delete(first); err != nil {
		t.Fatal(err)
	}

	page, done, err := store.PageKeys(first, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("restarted page did not complete traversal")
	}
	assertStoredPageKeys(t, page, [][]byte{second})
}

func TestStorePageKeysRejectsInvalidArguments(t *testing.T) {
	store, err := Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err = store.PageKeys(nil, 0); err == nil {
		t.Fatal("zero page limit was accepted")
	}
	if _, _, err = store.PageKeys([]byte{1}, 1); err == nil {
		t.Fatal("invalid cursor was accepted")
	}
}

func TestStoreKeyIteratorCompletesWhenCurrentKeyIsEvicted(t *testing.T) {
	store, err := Open("", 3, false)
	if err != nil {
		t.Fatal(err)
	}
	keys := [][]byte{
		bytes.Repeat([]byte{1}, storeKeySize),
		bytes.Repeat([]byte{2}, storeKeySize),
		bytes.Repeat([]byte{3}, storeKeySize),
		bytes.Repeat([]byte{4}, storeKeySize),
	}
	for _, key := range keys[:3] {
		if err = store.Put(key, testValue(nil)); err != nil {
			t.Fatal(err)
		}
	}

	it := store.NewKeyIterator()
	// The eviction removes the iterator's exact next element. The iterator
	// must advance before list.Remove and finish its bounded initial walk.
	if err = store.Put(keys[3], testValue(nil)); err != nil {
		t.Fatal(err)
	}
	got, done, err := it.Next(8)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("iterator did not complete after cursor eviction")
	}
	assertStoredPageKeys(t, got, keys[1:3])

	// Updating the exact cursor moves it to the LRU tail. It must still be
	// visited once without restarting the traversal.
	it = store.NewKeyIterator()
	if err = store.Put(keys[1], testValue(nil)); err != nil {
		t.Fatal(err)
	}
	got, done, err = it.Next(8)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("iterator did not complete after cursor move")
	}
	assertStoredPageKeys(t, got, [][]byte{keys[2], keys[3], keys[1]})
}

func TestStoreKeyIteratorInvalidatesPrevious(t *testing.T) {
	store, err := Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(bytes.Repeat([]byte{1}, storeKeySize), testValue(nil)); err != nil {
		t.Fatal(err)
	}

	first := store.NewKeyIterator()
	second := store.NewKeyIterator()
	if _, _, err = first.Next(1); !errors.Is(err, dht.ErrValueStoreKeyIteratorClosed) {
		t.Fatalf("old iterator error = %v, want %v", err, dht.ErrValueStoreKeyIteratorClosed)
	}
	if err = second.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err = second.Next(1); !errors.Is(err, dht.ErrValueStoreKeyIteratorClosed) {
		t.Fatalf("closed iterator error = %v, want %v", err, dht.ErrValueStoreKeyIteratorClosed)
	}
}

func TestMergeDirtyValuesDoesNotOverwriteNewerSequence(t *testing.T) {
	store, err := Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	key, err := makeStoreKey(bytes.Repeat([]byte{1}, storeKeySize))
	if err != nil {
		t.Fatal(err)
	}
	newer := dirtyValue{deleted: true, seq: 2}
	store.dirtyValues[key] = newer
	store.mergeDirtyValues(map[storeKey]dirtyValue{
		key: {value: testValue([]byte("old")), seq: 1},
	})
	if got := store.dirtyValues[key]; got.seq != newer.seq || !got.deleted {
		t.Fatalf("dirty value = %#v, want newer %#v", got, newer)
	}
}

func TestStoreFlushFailureRequeuesDirtyValue(t *testing.T) {
	dir := t.TempDir()
	keyID := bytes.Repeat([]byte{8}, storeKeySize)
	key, err := makeStoreKey(keyID)
	if err != nil {
		t.Fatal(err)
	}
	store, err := Open(dir, 0, true)
	if err != nil {
		t.Fatal(err)
	}

	bad := testValue([]byte("bad"))
	bad.KeyDescription.ID = struct{}{}
	if err = store.Put(keyID, bad); err != nil {
		t.Fatal(err)
	}
	if err = store.Flush(); err == nil {
		t.Fatal("flush unexpectedly serialized an unsupported public key")
	}
	store.mx.RLock()
	_, retained := store.dirtyValues[key]
	store.mx.RUnlock()
	if !retained {
		t.Fatal("failed dirty record was not requeued")
	}

	if err = store.Put(keyID, testValue([]byte("good"))); err != nil {
		t.Fatal(err)
	}
	if err = store.Flush(); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got, err := reopened.Get(keyID)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || string(got.Data) != "good" {
		t.Fatalf("persisted replacement = %#v", got)
	}
}

func TestStoreUpdateOwnsAndPersistsReplacement(t *testing.T) {
	dir := t.TempDir()
	keyID := bytes.Repeat([]byte{7}, storeKeySize)
	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(keyID, testValue([]byte("old"))); err != nil {
		t.Fatal(err)
	}

	replacement := testValue([]byte("new"))
	changed, err := store.Update(keyID, func(current *dht.Value) (*dht.Value, bool, error) {
		if current == nil || string(current.Data) != "old" {
			t.Fatalf("unexpected current value %#v", current)
		}
		return replacement, true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !changed {
		t.Fatal("replacement was not committed")
	}
	replacement.Data[0] = 'X'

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
	if got == nil || string(got.Data) != "new" {
		t.Fatalf("persisted replacement = %#v", got)
	}
}

func TestStoreCloseWaitsForRunningFlush(t *testing.T) {
	dir := t.TempDir()

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}

	store.flushMx.Lock()
	done := make(chan error, 1)
	go func() {
		done <- store.Close()
	}()

	select {
	case err = <-done:
		store.flushMx.Unlock()
		t.Fatalf("store close returned before running flush completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	store.flushMx.Unlock()
	select {
	case err = <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("store close did not join running flush")
	}
}

func TestStoreCloseTimeoutIsReportedAndCanFinish(t *testing.T) {
	dir := t.TempDir()
	keyID := bytes.Repeat([]byte{1}, 32)

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(keyID, testValue([]byte("value"))); err != nil {
		t.Fatal(err)
	}

	store.closeWait = 20 * time.Millisecond
	store.flushMx.Lock()
	err = store.Close()
	if !errors.Is(err, ErrCloseTimedOut) {
		store.flushMx.Unlock()
		t.Fatalf("close error = %v, want %v", err, ErrCloseTimedOut)
	}
	if store.db == nil {
		store.flushMx.Unlock()
		t.Fatal("database was marked closed while close worker was blocked")
	}
	store.flushMx.Unlock()

	store.closeWait = time.Second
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
		t.Fatalf("unexpected value after timed-out close: %#v", got)
	}
}

func TestStoreClosePersistsWritesDuringAsyncFlush(t *testing.T) {
	dir := t.TempDir()
	first := bytes.Repeat([]byte{1}, 32)
	second := bytes.Repeat([]byte{2}, 32)

	store, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Put(first, testValue([]byte("first"))); err != nil {
		t.Fatal(err)
	}
	if err = store.Flush(); err != nil {
		t.Fatal(err)
	}
	if err = store.Put(second, testValue([]byte("second"))); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatal(err)
	}
	if err = store.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if err = store.Put(first, testValue(nil)); !errors.Is(err, ErrStoreClosed) {
		t.Fatalf("put after close error = %v, want %v", err, ErrStoreClosed)
	}

	reopened, err := Open(dir, 3, true)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	for _, tc := range []struct {
		key  []byte
		want string
	}{
		{key: first, want: "first"},
		{key: second, want: "second"},
	} {
		got, err := reopened.Get(tc.key)
		if err != nil {
			t.Fatal(err)
		}
		if got == nil || string(got.Data) != tc.want {
			t.Fatalf("value = %#v, want %q", got, tc.want)
		}
	}
}

func TestExpiryHeapPopClearsTail(t *testing.T) {
	it := &item{ttl: 1, heapIdx: -1}
	expires := expiryHeap{it}
	backing := expires[:cap(expires)]
	heap.Init(&expires)

	if got := heap.Pop(&expires); got != it {
		t.Fatalf("popped item = %p, want %p", got, it)
	}
	if backing[0] != nil {
		t.Fatal("expiry heap retained popped item")
	}
}

func assertStoredPageKeys(t *testing.T, got, want [][]byte) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("page length = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("page key %d = %x, want %x", i, got[i], want[i])
		}
		if cap(got[i]) != len(got[i]) {
			t.Fatalf("page key %d capacity = %d, want %d", i, cap(got[i]), len(got[i]))
		}
	}
	if len(got) > 1 {
		before := append([]byte(nil), got[1]...)
		_ = append(got[0], 0xff)
		if !bytes.Equal(got[1], before) {
			t.Fatal("appending to one page key changed another key")
		}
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

func TestStoreDeleteExpiredAcrossBatches(t *testing.T) {
	now := time.Now().Unix()
	store, err := Open("", 0, false)
	if err != nil {
		t.Fatal(err)
	}
	expiredValue := testValueWithTTL(nil, now-1)
	for i := 0; i < expiredDeleteBatchSize+17; i++ {
		key := make([]byte, storeKeySize)
		key[0] = byte(i >> 8)
		key[1] = byte(i)
		if err = store.Put(key, expiredValue); err != nil {
			t.Fatal(err)
		}
	}
	if err = store.DeleteExpired(now); err != nil {
		t.Fatal(err)
	}
	if got := store.Len(); got != 0 {
		t.Fatalf("store length = %d after batched expiry, want 0", got)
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

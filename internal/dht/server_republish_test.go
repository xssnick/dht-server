package dht

import (
	"container/list"
	"encoding/binary"
	"testing"
	"time"
)

func TestStoredRepublishUsesBoundedPages(t *testing.T) {
	const total = serverRepublishScanLimit*2 + 7
	store := NewMemoryValueStore(0)
	for i := 0; i < total; i++ {
		keyID := republishTestKey(i)
		if err := store.Put(keyID[:], &Value{TTL: int32(time.Now().Add(time.Hour).Unix())}); err != nil {
			t.Fatal(err)
		}
	}

	server := &Server{store: store}
	seen := make(map[[32]byte]struct{}, total)
	for page := 0; page < 10; page++ {
		if !server.ensureStoredRepublishKeys() {
			t.Fatal("republish pager stopped before completing a cycle")
		}
		if got := len(server.republishStoreKeys); got > serverRepublishScanLimit {
			t.Fatalf("retained page has %d keys, limit is %d", got, serverRepublishScanLimit)
		}
		for server.republishStoreIndex < len(server.republishStoreKeys) {
			keyID, value := server.nextStoredRepublishValue(0)
			if keyID == nil || value == nil {
				t.Fatalf("missing paged value for key %x", keyID)
			}
			var key [32]byte
			copy(key[:], keyID)
			if _, duplicate := seen[key]; duplicate {
				t.Fatalf("key %x appeared twice in an unchanged traversal", key)
			}
			seen[key] = struct{}{}
		}
		if len(seen) == total {
			if server.republishStoreIterator != nil {
				t.Fatal("completed iterator cycle remained open")
			}
			break
		}
		if !server.republishStoreCursorSet {
			break
		}
	}
	if len(seen) != total {
		t.Fatalf("visited %d stored keys, want %d", len(seen), total)
	}
}

func TestOwnedRepublishWalkIsBoundedAndStable(t *testing.T) {
	const total = serverRepublishScanLimit*2 + 7
	server := &Server{
		ourValues:     make(map[string]*ownedValueItem, total),
		ourValueOrder: list.New(),
	}
	for i := 0; i < total; i++ {
		keyID := republishTestKey(i)
		server.setOwnedValue(string(keyID[:]), keyID[:], &Value{TTL: int32(time.Now().Add(time.Hour).Unix())})
	}

	seen := make(map[[32]byte]struct{}, total)
	for i := 0; i < total; i++ {
		keyID, value, done := server.nextOwnedRepublishValue(0)
		if keyID == nil || value == nil {
			t.Fatalf("missing owned value at position %d", i)
		}
		var key [32]byte
		copy(key[:], keyID)
		if _, duplicate := seen[key]; duplicate {
			t.Fatalf("owned key %x appeared twice in one cycle", key)
		}
		seen[key] = struct{}{}
		if done != (i == total-1) {
			t.Fatalf("done at position %d = %v", i, done)
		}
	}
}

func TestOwnedValueFailureDoesNotDeleteConcurrentReplacement(t *testing.T) {
	server := &Server{
		ourValues:     map[string]*ownedValueItem{},
		ourValueOrder: list.New(),
	}
	keyID := republishTestKey(1)
	mapKey := string(keyID[:])
	failed := server.setOwnedValue(mapKey, keyID[:], &Value{TTL: 1})
	replacement := server.setOwnedValue(mapKey, keyID[:], &Value{TTL: 2})

	server.removeOwnedValueIfCurrent(mapKey, failed)
	if item := server.ourValues[mapKey]; item == nil || item.value != replacement {
		t.Fatal("failed older publish removed its concurrent replacement")
	}
	server.removeOwnedValueIfCurrent(mapKey, replacement)
	if _, ok := server.ourValues[mapKey]; ok {
		t.Fatal("current failed publish remained in owned values")
	}
}

func republishTestKey(index int) [32]byte {
	var key [32]byte
	binary.BigEndian.PutUint64(key[len(key)-8:], uint64(index+1))
	return key
}

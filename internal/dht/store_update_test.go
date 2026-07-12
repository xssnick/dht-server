package dht

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryValueStoreUpdateRetriesConcurrentReplacement(t *testing.T) {
	store := NewMemoryValueStore(0)
	keyID := bytes.Repeat([]byte{4}, 32)
	if err := store.Put(keyID, &Value{TTL: 1}); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	var calls atomic.Int32
	go func() {
		_, err := store.Update(keyID, func(current *Value) (*Value, bool, error) {
			if calls.Add(1) == 1 {
				close(started)
				<-release
			}
			next := *current
			next.TTL++
			return &next, true, nil
		})
		done <- err
	}()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("update callback did not start")
	}
	if err := store.Put(keyID, &Value{TTL: 10}); err != nil {
		t.Fatal(err)
	}
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("update did not finish")
	}

	if calls.Load() < 2 {
		t.Fatal("update did not retry after the concurrent replacement")
	}
	value, err := store.Get(keyID)
	if err != nil {
		t.Fatal(err)
	}
	if value == nil || value.TTL != 11 {
		t.Fatalf("updated value = %#v, want TTL 11", value)
	}
}

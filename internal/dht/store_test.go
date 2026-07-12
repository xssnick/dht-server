package dht

import (
	"bytes"
	"errors"
	"testing"
)

func TestMemoryValueStorePageKeys(t *testing.T) {
	store := NewMemoryValueStore(0)
	keys := [][]byte{
		bytes.Repeat([]byte{1}, 32),
		bytes.Repeat([]byte{2}, 32),
		bytes.Repeat([]byte{3}, 32),
	}
	for _, key := range keys {
		if err := store.Put(key, &Value{}); err != nil {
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
	assertPageKeys(t, first, keys[:2])

	second, done, err := store.PageKeys(first[len(first)-1], 2)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("last page did not complete traversal")
	}
	assertPageKeys(t, second, keys[2:])
}

func TestMemoryValueStorePageKeysRestartsAfterDeletedCursor(t *testing.T) {
	store := NewMemoryValueStore(0)
	first := bytes.Repeat([]byte{1}, 32)
	second := bytes.Repeat([]byte{2}, 32)
	for _, key := range [][]byte{first, second} {
		if err := store.Put(key, &Value{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Delete(first); err != nil {
		t.Fatal(err)
	}

	page, done, err := store.PageKeys(first, 1)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("restarted page did not complete traversal")
	}
	assertPageKeys(t, page, [][]byte{second})
}

func TestMemoryValueStorePageKeysRejectsNonPositiveLimit(t *testing.T) {
	store := NewMemoryValueStore(0)
	if _, _, err := store.PageKeys(nil, 0); err == nil {
		t.Fatal("zero page limit was accepted")
	}
}

func TestMemoryValueStoreKeyIteratorFollowsMoveAndDeletion(t *testing.T) {
	store := NewMemoryValueStore(3)
	keys := [][]byte{
		bytes.Repeat([]byte{1}, 32),
		bytes.Repeat([]byte{2}, 32),
		bytes.Repeat([]byte{3}, 32),
	}
	for _, key := range keys {
		if err := store.Put(key, &Value{}); err != nil {
			t.Fatal(err)
		}
	}

	it := store.NewKeyIterator()
	// Moving the exact next element must advance the cursor before the list
	// mutation; the moved item is still visited once at the new tail.
	if err := store.Put(keys[0], &Value{}); err != nil {
		t.Fatal(err)
	}
	got, done, err := it.Next(3)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("iterator did not complete bounded initial walk")
	}
	assertPageKeys(t, got, [][]byte{keys[1], keys[2], keys[0]})

	it = store.NewKeyIterator()
	if err = store.Delete(keys[1]); err != nil {
		t.Fatal(err)
	}
	got, done, err = it.Next(3)
	if err != nil {
		t.Fatal(err)
	}
	if !done {
		t.Fatal("iterator did not complete after deleting its cursor")
	}
	assertPageKeys(t, got, [][]byte{keys[2], keys[0]})
}

func TestMemoryValueStoreKeyIteratorInvalidatesPrevious(t *testing.T) {
	store := NewMemoryValueStore(0)
	if err := store.Put(bytes.Repeat([]byte{1}, 32), &Value{}); err != nil {
		t.Fatal(err)
	}

	first := store.NewKeyIterator()
	second := store.NewKeyIterator()
	if _, _, err := first.Next(1); !errors.Is(err, ErrValueStoreKeyIteratorClosed) {
		t.Fatalf("old iterator error = %v, want %v", err, ErrValueStoreKeyIteratorClosed)
	}
	if _, _, err := second.Next(0); err == nil {
		t.Fatal("zero iterator limit was accepted")
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := second.Next(1); !errors.Is(err, ErrValueStoreKeyIteratorClosed) {
		t.Fatalf("closed iterator error = %v, want %v", err, ErrValueStoreKeyIteratorClosed)
	}
}

func assertPageKeys(t *testing.T, got, want [][]byte) {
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

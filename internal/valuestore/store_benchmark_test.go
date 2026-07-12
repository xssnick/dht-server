package valuestore

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"

	"dht-server/internal/dht"
)

func BenchmarkStoreGetMemory(b *testing.B) {
	store, err := Open("", 0, false)
	if err != nil {
		b.Fatal(err)
	}

	keyID := benchmarkKey(1)
	if err = store.Put(keyID, testValue(bytes.Repeat([]byte{1}, 128))); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		value, err := store.Get(keyID)
		if err != nil {
			b.Fatal(err)
		}
		if value == nil {
			b.Fatal("missing value")
		}
	}
}

func BenchmarkStorePutMemoryExisting(b *testing.B) {
	store, err := Open("", 0, false)
	if err != nil {
		b.Fatal(err)
	}

	keyID := benchmarkKey(1)
	value := testValue(bytes.Repeat([]byte{1}, 128))
	if err = store.Put(keyID, value); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err = store.Put(keyID, value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreUpdateMemoryExisting(b *testing.B) {
	store, err := Open("", 0, false)
	if err != nil {
		b.Fatal(err)
	}

	keyID := benchmarkKey(1)
	value := testValue(bytes.Repeat([]byte{1}, 128))
	if err = store.Put(keyID, value); err != nil {
		b.Fatal(err)
	}
	update := func(current *dht.Value) (*dht.Value, bool, error) {
		return value, true, nil
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err = store.Update(keyID, update); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStorePageKeysMemory10K(b *testing.B) {
	store, err := Open("", 0, false)
	if err != nil {
		b.Fatal(err)
	}

	value := testValue(bytes.Repeat([]byte{1}, 32))
	for i := 0; i < 10_000; i++ {
		if err = store.Put(benchmarkKey(i), value); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		keys, _, err := store.PageKeys(nil, 64)
		if err != nil {
			b.Fatal(err)
		}
		if len(keys) != 64 {
			b.Fatalf("page len = %d", len(keys))
		}
	}
}

func BenchmarkStoreKeyIteratorPageMemory10K(b *testing.B) {
	store, err := Open("", 0, false)
	if err != nil {
		b.Fatal(err)
	}

	value := testValue(bytes.Repeat([]byte{1}, 32))
	for i := 0; i < 10_000; i++ {
		if err = store.Put(benchmarkKey(i), value); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	it := store.NewKeyIterator()
	for b.Loop() {
		keys, done, err := it.Next(64)
		if err != nil {
			b.Fatal(err)
		}
		if len(keys) == 0 {
			b.Fatalf("page len = %d", len(keys))
		}
		if done {
			if err = it.Close(); err != nil {
				b.Fatal(err)
			}
			it = store.NewKeyIterator()
		}
	}
}

func BenchmarkStorePutMemoryEvicting(b *testing.B) {
	store, err := Open("", 10_000, false)
	if err != nil {
		b.Fatal(err)
	}

	value := testValue(bytes.Repeat([]byte{1}, 128))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var keyID [32]byte
		binary.BigEndian.PutUint64(keyID[24:], uint64(i))
		if err = store.Put(keyID[:], value); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreKeysMemory10K(b *testing.B) {
	store, err := Open("", 0, false)
	if err != nil {
		b.Fatal(err)
	}

	value := testValue(bytes.Repeat([]byte{1}, 32))
	for i := 0; i < 10_000; i++ {
		if err = store.Put(benchmarkKey(i), value); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		keys, err := store.Keys()
		if err != nil {
			b.Fatal(err)
		}
		if len(keys) != 10_000 {
			b.Fatalf("keys len = %d", len(keys))
		}
	}
}

func BenchmarkStoreDeleteExpiredNoExpired10K(b *testing.B) {
	store, err := Open("", 0, false)
	if err != nil {
		b.Fatal(err)
	}

	now := time.Now().Unix()
	value := testValueWithTTL(bytes.Repeat([]byte{1}, 32), now+3600)
	for i := 0; i < 10_000; i++ {
		if err = store.Put(benchmarkKey(i), value); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err = store.DeleteExpired(now); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreDeleteExpiredBatch(b *testing.B) {
	now := time.Now().Unix()
	value := testValueWithTTL(nil, now-1)
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		store, err := Open("", 0, false)
		if err != nil {
			b.Fatal(err)
		}
		for i := 0; i < expiredDeleteBatchSize; i++ {
			if err = store.Put(benchmarkKey(i), value); err != nil {
				b.Fatal(err)
			}
		}
		b.StartTimer()
		if err = store.DeleteExpired(now); err != nil {
			b.Fatal(err)
		}
	}
}

func benchmarkKey(n int) []byte {
	keyID := make([]byte, 32)
	keyID[28] = byte(n >> 24)
	keyID[29] = byte(n >> 16)
	keyID[30] = byte(n >> 8)
	keyID[31] = byte(n)
	return keyID
}

package dht

import (
	"container/list"
	"errors"
	"fmt"
	"sync"
)

var ErrValueStoreKeyIteratorClosed = errors.New("value store key iterator is closed")

type ValueStore interface {
	// Get returns a value owned by the caller. Put must take ownership of keyID
	// and value before returning; callers may reuse or mutate their inputs after
	// the call. This keeps cloning at the storage boundary rather than in every
	// merge layer above it.
	Get(keyID []byte) (*Value, error)
	Put(keyID []byte, value *Value) error
	Delete(keyID []byte) error
	ForEach(fn func(keyID []byte, value *Value) error) error
	Close() error
}

type valueStoreKeyLister interface {
	Keys() ([][]byte, error)
}

// valueStoreKeyPager is an optional capability for walking stored keys without
// materializing the complete key set. after is the last key returned by the
// previous page; a nil cursor starts at the oldest key. If that key was deleted,
// the walk safely restarts from the oldest key. Concurrent LRU changes may make
// a best-effort walk repeat or skip keys, so callers must restart completed
// cycles and tolerate duplicates.
type valueStoreKeyPager interface {
	PageKeys(after []byte, limit int) (keys [][]byte, done bool, err error)
}

// ValueStoreKeyIterator walks a bounded, store-owned view of keys without
// materializing the complete key set. Returned keys are owned by the caller.
// Implementations may invalidate an older iterator when a new one is created.
type ValueStoreKeyIterator interface {
	Next(limit int) (keys [][]byte, done bool, err error)
	Close() error
}

// valueStoreKeyIteratorProvider is optional. NewKeyIterator is exported so
// ValueStore implementations from another package can provide it.
type valueStoreKeyIteratorProvider interface {
	NewKeyIterator() ValueStoreKeyIterator
}

// valueStoreUpdater is an optional optimistic update capability. current is a
// read-only store-owned snapshot. The implementation retries update if that
// pointer changes before commit and takes one ownership copy of next.
type valueStoreUpdater interface {
	Update(keyID []byte, update func(current *Value) (next *Value, changed bool, err error)) (changed bool, err error)
}

type valueStoreExpiredCleaner interface {
	DeleteExpired(now int64) error
}

type MemoryValueStore struct {
	mx          sync.RWMutex
	maxKeys     int
	values      map[string]*memoryValueStoreItem
	order       *list.List
	keyIterator *memoryValueStoreKeyIterator
}

type memoryValueStoreItem struct {
	value *Value
	elem  *list.Element
}

type memoryValueStoreKeyIterator struct {
	store     *MemoryValueStore
	next      *list.Element
	remaining int
	closed    bool
}

func NewMemoryValueStore(maxKeys int) *MemoryValueStore {
	return &MemoryValueStore{
		maxKeys: maxKeys,
		values:  map[string]*memoryValueStoreItem{},
		order:   list.New(),
	}
}

func (m *MemoryValueStore) Get(keyID []byte) (*Value, error) {
	m.mx.RLock()
	defer m.mx.RUnlock()

	item := m.values[string(keyID)]
	if item == nil {
		return nil, nil
	}
	return cloneValue(item.value), nil
}

func (m *MemoryValueStore) Put(keyID []byte, value *Value) error {
	key := string(keyID)
	cloned := cloneValue(value)

	m.mx.Lock()
	defer m.mx.Unlock()
	m.putOwnedLocked(key, cloned)
	return nil
}

func (m *MemoryValueStore) putOwnedLocked(key string, owned *Value) {
	if item := m.values[key]; item != nil {
		item.value = owned
		movedNext := m.advanceIteratorBeforeMoveLocked(item.elem)
		m.order.MoveToBack(item.elem)
		m.restoreIteratorAfterMoveLocked(item.elem, movedNext)
		return
	}

	elem := m.order.PushBack(key)
	m.values[key] = &memoryValueStoreItem{
		value: owned,
		elem:  elem,
	}

	if m.maxKeys > 0 {
		for len(m.values) > m.maxKeys {
			oldest := m.order.Front()
			if oldest == nil {
				break
			}

			oldestKey := oldest.Value.(string)
			m.deleteLocked(oldestKey)
		}
	}
}

func (m *MemoryValueStore) Update(keyID []byte, update func(current *Value) (*Value, bool, error)) (bool, error) {
	if update == nil {
		return false, fmt.Errorf("nil value update")
	}
	key := string(keyID)
	for {
		m.mx.RLock()
		item := m.values[key]
		var current *Value
		if item != nil {
			current = item.value
		}
		m.mx.RUnlock()

		next, changed, err := update(current)
		if err != nil {
			return false, err
		}
		var owned *Value
		if changed {
			if next == nil {
				return false, fmt.Errorf("value update returned nil")
			}
			owned = cloneValue(next)
		}

		m.mx.Lock()
		latest := m.values[key]
		if (latest == nil) != (item == nil) || latest != nil && latest.value != current {
			m.mx.Unlock()
			continue
		}
		if changed {
			m.putOwnedLocked(key, owned)
		}
		m.mx.Unlock()
		return changed, nil
	}
}

func (m *MemoryValueStore) Delete(keyID []byte) error {
	m.mx.Lock()
	defer m.mx.Unlock()

	key := string(keyID)
	item := m.values[key]
	if item == nil {
		return nil
	}

	m.deleteLocked(key)
	return nil
}

func (m *MemoryValueStore) NewKeyIterator() ValueStoreKeyIterator {
	m.mx.Lock()
	defer m.mx.Unlock()

	if m.keyIterator != nil {
		m.keyIterator.closed = true
	}
	it := &memoryValueStoreKeyIterator{
		store:     m,
		next:      m.order.Front(),
		remaining: len(m.values),
	}
	m.keyIterator = it
	return it
}

func (it *memoryValueStoreKeyIterator) Next(limit int) ([][]byte, bool, error) {
	if limit <= 0 {
		return nil, false, fmt.Errorf("iterator key limit must be positive")
	}

	m := it.store
	m.mx.Lock()
	defer m.mx.Unlock()
	if it.closed || m.keyIterator != it {
		return nil, false, ErrValueStoreKeyIteratorClosed
	}
	if it.remaining == 0 || it.next == nil {
		it.remaining = 0
		it.next = nil
		return nil, true, nil
	}

	count := min(limit, it.remaining)
	totalBytes := 0
	elem := it.next
	for i := 0; elem != nil && i < count; i++ {
		totalBytes += len(elem.Value.(string))
		elem = elem.Next()
	}

	keys := make([][]byte, 0, count)
	raw := make([]byte, totalBytes)
	offset := 0
	elem = it.next
	for elem != nil && len(keys) < count {
		key := elem.Value.(string)
		end := offset + len(key)
		copy(raw[offset:end], key)
		keys = append(keys, raw[offset:end:end])
		offset = end
		elem = elem.Next()
	}
	it.next = elem
	it.remaining -= len(keys)
	if it.remaining == 0 || it.next == nil {
		it.remaining = 0
		it.next = nil
		return keys, true, nil
	}
	return keys, false, nil
}

func (it *memoryValueStoreKeyIterator) Close() error {
	m := it.store
	m.mx.Lock()
	defer m.mx.Unlock()
	if m.keyIterator == it {
		m.keyIterator = nil
	}
	it.closed = true
	it.next = nil
	it.remaining = 0
	return nil
}

func (m *MemoryValueStore) ForEach(fn func(keyID []byte, value *Value) error) error {
	m.mx.RLock()
	keys := make([]string, 0, len(m.values))
	for keyID := range m.values {
		keys = append(keys, keyID)
	}
	m.mx.RUnlock()

	for _, keyID := range keys {
		m.mx.RLock()
		item := m.values[keyID]
		var value *Value
		if item != nil {
			value = cloneValue(item.value)
		}
		m.mx.RUnlock()
		if item == nil {
			continue
		}
		if err := fn([]byte(keyID), value); err != nil {
			return err
		}
	}
	return nil
}

func (m *MemoryValueStore) Keys() ([][]byte, error) {
	m.mx.RLock()
	defer m.mx.RUnlock()

	totalBytes := 0
	for keyID := range m.values {
		totalBytes += len(keyID)
	}
	raw := make([]byte, totalBytes)
	keys := make([][]byte, 0, len(m.values))
	offset := 0
	for keyID := range m.values {
		end := offset + len(keyID)
		copy(raw[offset:end], keyID)
		keys = append(keys, raw[offset:end:end])
		offset = end
	}
	return keys, nil
}

func (m *MemoryValueStore) PageKeys(after []byte, limit int) ([][]byte, bool, error) {
	if limit <= 0 {
		return nil, false, fmt.Errorf("page key limit must be positive")
	}

	m.mx.RLock()
	defer m.mx.RUnlock()

	elem := m.order.Front()
	if len(after) > 0 {
		if item := m.values[string(after)]; item != nil {
			elem = item.elem.Next()
		}
	}

	start := elem
	count := 0
	totalBytes := 0
	for elem != nil && count < limit {
		key := elem.Value.(string)
		totalBytes += len(key)
		count++
		elem = elem.Next()
	}
	done := elem == nil
	keys := make([][]byte, 0, count)
	raw := make([]byte, totalBytes)
	offset := 0
	for elem = start; elem != nil && len(keys) < count; elem = elem.Next() {
		key := elem.Value.(string)
		end := offset + len(key)
		copy(raw[offset:end], key)
		keys = append(keys, raw[offset:end:end])
		offset = end
	}
	return keys, done, nil
}

func (m *MemoryValueStore) DeleteExpired(now int64) error {
	m.mx.Lock()
	defer m.mx.Unlock()

	for keyID, item := range m.values {
		if item == nil || item.value == nil || int64(item.value.TTL) <= now {
			m.deleteLocked(keyID)
		}
	}
	return nil
}

func (m *MemoryValueStore) Close() error {
	m.mx.Lock()
	defer m.mx.Unlock()
	if m.keyIterator != nil {
		m.keyIterator.closed = true
		m.keyIterator.next = nil
		m.keyIterator.remaining = 0
		m.keyIterator = nil
	}
	return nil
}

func (m *MemoryValueStore) deleteLocked(key string) bool {
	item := m.values[key]
	if item == nil {
		return false
	}
	if it := m.keyIterator; it != nil && !it.closed && it.next == item.elem {
		it.next = item.elem.Next()
		if it.remaining > 0 {
			it.remaining--
		}
	}
	delete(m.values, key)
	m.order.Remove(item.elem)
	return true
}

func (m *MemoryValueStore) advanceIteratorBeforeMoveLocked(elem *list.Element) bool {
	it := m.keyIterator
	if it == nil || it.closed || it.next != elem {
		return false
	}
	it.next = elem.Next()
	return true
}

func (m *MemoryValueStore) restoreIteratorAfterMoveLocked(elem *list.Element, movedNext bool) {
	it := m.keyIterator
	if !movedNext || it == nil || it.closed || it.remaining == 0 || it.next != nil {
		return
	}
	it.next = elem
}

func cloneValue(value *Value) *Value {
	if value == nil {
		return nil
	}

	return &Value{
		KeyDescription: KeyDescription{
			Key: Key{
				ID:    append([]byte(nil), value.KeyDescription.Key.ID...),
				Name:  append([]byte(nil), value.KeyDescription.Key.Name...),
				Index: value.KeyDescription.Key.Index,
			},
			ID:         clonePublicKey(value.KeyDescription.ID),
			UpdateRule: value.KeyDescription.UpdateRule,
			Signature:  append([]byte(nil), value.KeyDescription.Signature...),
		},
		Data:      append([]byte(nil), value.Data...),
		TTL:       value.TTL,
		Signature: append([]byte(nil), value.Signature...),
	}
}

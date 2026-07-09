package valuestore

import (
	"container/heap"
	"container/list"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"dht-server/internal/dht"
	storage "github.com/cockroachdb/pebble/v2"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
)

const (
	storeKeySize        = 32
	closeAsyncFlushWait = 5 * time.Second
)

var valuePrefix = []byte("value:")
var routingNodesKey = []byte("routing:nodes")

type storeKey [storeKeySize]byte

type Store struct {
	mx           sync.RWMutex
	flushMx      sync.Mutex
	maxKeys      int
	values       map[storeKey]*item
	order        *list.List
	expires      expiryHeap
	dirtySeq     uint64
	dirtyValues  map[storeKey]dirtyValue
	writeOptions *storage.WriteOptions
	dbDirty      atomic.Bool
	asyncFlush   <-chan struct{}

	db *storage.DB
}

type storageLogger struct{}

func (storageLogger) Infof(format string, args ...any) {}

func (storageLogger) Errorf(format string, args ...any) {}

func (storageLogger) Fatalf(format string, args ...any) {
	panic(fmt.Sprintf(format, args...))
}

type item struct {
	key     storeKey
	value   *dht.Value
	elem    *list.Element
	ttl     int64
	heapIdx int
}

type dirtyValue struct {
	value   *dht.Value
	deleted bool
	seq     uint64
}

type dirtyRecord struct {
	key     storeKey
	value   *dht.Value
	deleted bool
	seq     uint64
}

type expiryHeap []*item

func (h expiryHeap) Len() int {
	return len(h)
}

func (h expiryHeap) Less(i, j int) bool {
	return h[i].ttl < h[j].ttl
}

func (h expiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx = i
	h[j].heapIdx = j
}

func (h *expiryHeap) Push(x any) {
	it := x.(*item)
	it.heapIdx = len(*h)
	*h = append(*h, it)
}

func (h *expiryHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	x.heapIdx = -1
	*h = old[:n-1]
	return x
}

func Open(path string, maxKeys int, enableStorage bool) (*Store, error) {
	st := &Store{
		maxKeys:      maxKeys,
		values:       map[storeKey]*item{},
		order:        list.New(),
		dirtyValues:  map[storeKey]dirtyValue{},
		writeOptions: storage.NoSync,
	}

	if !enableStorage {
		return st, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create storage parent dir: %w", err)
	}

	db, err := storage.Open(path, &storage.Options{
		DisableWAL: true,
		Logger:     storageLogger{},
	})
	if err != nil {
		return nil, fmt.Errorf("open storage: %w", err)
	}
	st.db = db

	if err = st.loadFromDB(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return st, nil
}

func (s *Store) Get(keyID []byte) (*dht.Value, error) {
	key, err := makeStoreKey(keyID)
	if err != nil {
		return nil, err
	}

	s.mx.RLock()
	defer s.mx.RUnlock()

	it := s.values[key]
	if it == nil {
		return nil, nil
	}
	return cloneValue(it.value), nil
}

func (s *Store) Put(keyID []byte, value *dht.Value) error {
	key, err := makeStoreKey(keyID)
	if err != nil {
		return err
	}

	cloned := cloneValue(value)

	s.mx.Lock()
	defer s.mx.Unlock()

	evicted := s.putMemoryLocked(key, cloned)
	s.markDirtyPutLocked(key, cloned)
	for _, evictedKey := range evicted {
		s.markDirtyDeleteLocked(evictedKey)
	}
	return nil
}

func (s *Store) Delete(keyID []byte) error {
	key, err := makeStoreKey(keyID)
	if err != nil {
		return err
	}

	s.mx.Lock()
	defer s.mx.Unlock()

	if s.deleteMemoryLocked(key) {
		s.markDirtyDeleteLocked(key)
	}
	return nil
}

func (s *Store) ForEach(fn func(keyID []byte, value *dht.Value) error) error {
	s.mx.RLock()
	keys := make([]storeKey, 0, len(s.values))
	for keyID := range s.values {
		keys = append(keys, keyID)
	}
	s.mx.RUnlock()

	for _, keyID := range keys {
		s.mx.RLock()
		it := s.values[keyID]
		var value *dht.Value
		if it != nil {
			value = cloneValue(it.value)
		}
		s.mx.RUnlock()
		if it == nil {
			continue
		}
		if err := fn(keyBytes(keyID), value); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Keys() ([][]byte, error) {
	s.mx.RLock()
	defer s.mx.RUnlock()

	if len(s.values) == 0 {
		return nil, nil
	}

	raw := make([]byte, len(s.values)*storeKeySize)
	keys := make([][]byte, 0, len(s.values))
	offset := 0
	for keyID := range s.values {
		copy(raw[offset:offset+len(keyID)], keyID[:])
		keys = append(keys, raw[offset:offset+len(keyID)])
		offset += len(keyID)
	}
	return keys, nil
}

func (s *Store) DeleteExpired(now int64) error {
	s.mx.Lock()
	defer s.mx.Unlock()

	expired := make([]storeKey, 0)
	for len(s.expires) > 0 {
		it := s.expires[0]
		if it.ttl > now {
			break
		}

		heap.Pop(&s.expires)
		expired = append(expired, it.key)
	}
	if len(expired) == 0 {
		return nil
	}
	for _, keyID := range expired {
		if s.deleteMemoryLocked(keyID) {
			s.markDirtyDeleteLocked(keyID)
		}
	}
	return nil
}

func (s *Store) Close() error {
	if s.db != nil {
		if !s.flushMx.TryLock() {
			return nil
		}
		defer s.flushMx.Unlock()

		dirty := s.dirtySnapshot()
		if len(dirty) > 0 {
			if err := s.writeDirty(dirty); err != nil {
				_ = s.db.Close()
				return err
			}
			s.clearFlushedDirty(dirty)
		}
		s.dbDirty.Store(false)

		if s.asyncFlush != nil {
			timer := time.NewTimer(closeAsyncFlushWait)
			select {
			case <-s.asyncFlush:
				s.asyncFlush = nil
				timer.Stop()
			case <-timer.C:
				return nil
			}
		}
		if err := s.db.Flush(); err != nil {
			_ = s.db.Close()
			return fmt.Errorf("flush storage: %w", err)
		}
		if err := s.db.Close(); err != nil {
			return fmt.Errorf("close storage: %w", err)
		}
	}
	return nil
}

func (s *Store) Flush() error {
	if s.db == nil {
		return nil
	}

	s.flushMx.Lock()
	defer s.flushMx.Unlock()

	return s.flushDirtyLocked()
}

func (s *Store) flushDirtyLocked() error {
	dirty := s.dirtySnapshot()
	hasWrites := s.dbDirty.Swap(false)
	if len(dirty) > 0 {
		if err := s.writeDirty(dirty); err != nil {
			return err
		}
		s.clearFlushedDirty(dirty)
		hasWrites = true
	}

	if !hasWrites {
		return nil
	}
	if err := s.startAsyncFlushLocked(); err != nil {
		s.dbDirty.Store(true)
		return err
	}
	return nil
}

func (s *Store) startAsyncFlushLocked() error {
	if s.asyncFlushInProgressLocked() {
		s.dbDirty.Store(true)
		return nil
	}

	done, err := s.db.AsyncFlush()
	if err != nil {
		return fmt.Errorf("flush storage: %w", err)
	}
	s.asyncFlush = done
	return nil
}

func (s *Store) asyncFlushInProgressLocked() bool {
	if s.asyncFlush == nil {
		return false
	}

	select {
	case <-s.asyncFlush:
		s.asyncFlush = nil
		return false
	default:
		return true
	}
}

func (s *Store) LoadRoutingNodes() ([]*dht.Node, error) {
	if s.db == nil {
		return nil, nil
	}

	data, closer, err := s.db.Get(routingNodesKey)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read stored dht peers: %w", err)
	}
	defer closer.Close()

	var nodes dht.NodesList
	if _, err = tl.Parse(&nodes, data, true); err != nil {
		return nil, fmt.Errorf("parse stored dht peers: %w", err)
	}
	return nodes.List, nil
}

func (s *Store) StoreRoutingNodes(nodes []*dht.Node) error {
	if s.db == nil {
		return nil
	}

	data, err := tl.Serialize(dht.NodesList{List: nodes}, true)
	if err != nil {
		return fmt.Errorf("serialize dht peers: %w", err)
	}
	if err = s.db.Set(routingNodesKey, data, s.writeOptions); err != nil {
		return fmt.Errorf("write dht peers: %w", err)
	}
	s.dbDirty.Store(true)
	return nil
}

func (s *Store) Len() int {
	s.mx.RLock()
	defer s.mx.RUnlock()
	return len(s.values)
}

func (s *Store) dirtySnapshot() []dirtyRecord {
	s.mx.RLock()
	defer s.mx.RUnlock()

	if len(s.dirtyValues) == 0 {
		return nil
	}

	dirty := make([]dirtyRecord, 0, len(s.dirtyValues))
	for key, value := range s.dirtyValues {
		dirty = append(dirty, dirtyRecord{
			key:     key,
			value:   value.value,
			deleted: value.deleted,
			seq:     value.seq,
		})
	}
	return dirty
}

func (s *Store) writeDirty(dirty []dirtyRecord) error {
	batch := s.db.NewBatch()
	defer batch.Close()

	for _, item := range dirty {
		key := dbKey(item.key)
		if item.deleted {
			if err := batch.Delete(key, nil); err != nil {
				return fmt.Errorf("stage stored value delete: %w", err)
			}
			continue
		}

		data, err := tl.Serialize(item.value, true)
		if err != nil {
			return fmt.Errorf("serialize dht value: %w", err)
		}
		if err = batch.Set(key, data, nil); err != nil {
			return fmt.Errorf("stage stored value: %w", err)
		}
	}

	if err := batch.Commit(s.writeOptions); err != nil {
		return fmt.Errorf("write storage batch: %w", err)
	}
	return nil
}

func (s *Store) clearFlushedDirty(dirty []dirtyRecord) {
	s.mx.Lock()
	defer s.mx.Unlock()

	for _, item := range dirty {
		current, ok := s.dirtyValues[item.key]
		if ok && current.seq == item.seq {
			delete(s.dirtyValues, item.key)
		}
	}
}

func (s *Store) loadFromDB() error {
	iter, err := s.db.NewIter(&storage.IterOptions{
		LowerBound: valuePrefix,
		UpperBound: []byte("value;"),
	})
	if err != nil {
		return fmt.Errorf("create storage iterator: %w", err)
	}
	defer iter.Close()

	now := time.Now().Unix()
	for iter.First(); iter.Valid(); iter.Next() {
		keyID, err := parseDBKey(iter.Key())
		if err != nil {
			continue
		}

		var value dht.Value
		if _, err = tl.Parse(&value, iter.Value(), true); err != nil {
			return fmt.Errorf("parse stored value %s: %w", hex.EncodeToString(keyID[:]), err)
		}
		if int64(value.TTL) <= now {
			_ = s.db.Delete(dbKey(keyID), storage.NoSync)
			continue
		}
		evicted := s.putMemoryLocked(keyID, &value)
		for _, key := range evicted {
			_ = s.db.Delete(dbKey(key), storage.NoSync)
		}
	}
	if err = iter.Error(); err != nil {
		return fmt.Errorf("iterate stored values: %w", err)
	}
	return nil
}

func (s *Store) putMemoryLocked(key storeKey, value *dht.Value) []storeKey {
	if it := s.values[key]; it != nil {
		it.value = value
		it.ttl = int64(value.TTL)
		heap.Fix(&s.expires, it.heapIdx)
		s.order.MoveToBack(it.elem)
		return nil
	}

	it := &item{
		key:     key,
		value:   value,
		ttl:     int64(value.TTL),
		heapIdx: -1,
	}
	it.elem = s.order.PushBack(it)
	s.values[key] = it
	heap.Push(&s.expires, it)

	var evicted []storeKey
	if s.maxKeys > 0 {
		for len(s.values) > s.maxKeys {
			oldest := s.order.Front()
			if oldest == nil {
				break
			}
			oldestKey := oldest.Value.(*item).key
			s.deleteMemoryLocked(oldestKey)
			evicted = append(evicted, oldestKey)
		}
	}
	return evicted
}

func (s *Store) deleteMemoryLocked(key storeKey) bool {
	it := s.values[key]
	if it == nil {
		return false
	}
	delete(s.values, key)
	if it.heapIdx >= 0 {
		heap.Remove(&s.expires, it.heapIdx)
	}
	s.order.Remove(it.elem)
	return true
}

func (s *Store) markDirtyPutLocked(key storeKey, value *dht.Value) {
	if s.db == nil {
		return
	}

	s.dirtySeq++
	s.dirtyValues[key] = dirtyValue{
		value: value,
		seq:   s.dirtySeq,
	}
}

func (s *Store) markDirtyDeleteLocked(key storeKey) {
	if s.db == nil {
		return
	}

	s.dirtySeq++
	s.dirtyValues[key] = dirtyValue{
		deleted: true,
		seq:     s.dirtySeq,
	}
}

func makeStoreKey(keyID []byte) (storeKey, error) {
	var key storeKey
	if len(keyID) != len(key) {
		return key, fmt.Errorf("bad key id length %d", len(keyID))
	}
	copy(key[:], keyID)
	return key, nil
}

func keyBytes(key storeKey) []byte {
	keyID := make([]byte, len(key))
	copy(keyID, key[:])
	return keyID
}

func dbKey(key storeKey) []byte {
	keyID := make([]byte, 0, len(valuePrefix)+len(key))
	keyID = append(keyID, valuePrefix...)
	keyID = append(keyID, key[:]...)
	return keyID
}

func parseDBKey(raw []byte) (storeKey, error) {
	var key storeKey
	if len(raw) != len(valuePrefix)+len(key) {
		return key, fmt.Errorf("bad storage key")
	}
	for i := range valuePrefix {
		if raw[i] != valuePrefix[i] {
			return key, fmt.Errorf("bad storage key")
		}
	}
	copy(key[:], raw[len(valuePrefix):])
	return key, nil
}

func cloneValue(value *dht.Value) *dht.Value {
	if value == nil {
		return nil
	}
	return &dht.Value{
		KeyDescription: dht.KeyDescription{
			Key: dht.Key{
				ID:    append([]byte{}, value.KeyDescription.Key.ID...),
				Name:  append([]byte{}, value.KeyDescription.Key.Name...),
				Index: value.KeyDescription.Key.Index,
			},
			ID:         clonePublicKey(value.KeyDescription.ID),
			UpdateRule: value.KeyDescription.UpdateRule,
			Signature:  append([]byte{}, value.KeyDescription.Signature...),
		},
		Data:      append([]byte{}, value.Data...),
		TTL:       value.TTL,
		Signature: append([]byte{}, value.Signature...),
	}
}

func clonePublicKey(id any) any {
	switch v := id.(type) {
	case keys.PublicKeyED25519:
		return keys.PublicKeyED25519{Key: append([]byte{}, v.Key...)}
	case keys.PublicKeyAES:
		return keys.PublicKeyAES{Key: append([]byte{}, v.Key...)}
	case keys.PublicKeyUnEnc:
		return keys.PublicKeyUnEnc{Key: append([]byte{}, v.Key...)}
	case keys.PublicKeyOverlay:
		return keys.PublicKeyOverlay{Key: append([]byte{}, v.Key...)}
	default:
		return id
	}
}

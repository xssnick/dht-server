package valuestore

import (
	"container/heap"
	"container/list"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"dht-server/internal/dht"
	storage "github.com/cockroachdb/pebble/v2"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/tl"
)

const (
	storeKeySize           = 32
	dirtyFlushBatchSize    = 4096
	expiredDeleteBatchSize = 4096
	defaultCloseWait       = 5 * time.Second
	valuePrefixText        = "value:"
)

var (
	valuePrefix      = []byte(valuePrefixText)
	routingNodesKey  = []byte("routing:nodes")
	adnlStartTimeKey = []byte("adnl:start-time")
	ErrStoreClosed   = errors.New("value store is closing")
	ErrCloseTimedOut = errors.New("value store close timed out")
)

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
	keyIterator  *storeKeyIterator
	writeOptions *storage.WriteOptions
	dbDirty      atomic.Bool
	closing      atomic.Bool
	closeStarted atomic.Bool
	asyncFlush   <-chan struct{}
	closeDone    chan struct{}
	closeErr     error
	closeWait    time.Duration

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
}

type storeKeyIterator struct {
	store     *Store
	next      *list.Element
	remaining int
	closed    bool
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
	old[n-1] = nil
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
		closeDone:    make(chan struct{}),
		closeWait:    defaultCloseWait,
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
	if s.closing.Load() {
		return ErrStoreClosed
	}

	evicted, wasEvicted := s.putMemoryLocked(key, cloned)
	s.markDirtyPutLocked(key, cloned)
	if wasEvicted {
		s.markDirtyDeleteLocked(evicted)
	}
	return nil
}

// Update applies an optimistic per-key transformation without cloning the
// current value. The callback must treat current as read-only. If the value is
// replaced before commit, Update retries the callback with the newer pointer.
func (s *Store) Update(keyID []byte, update func(current *dht.Value) (*dht.Value, bool, error)) (bool, error) {
	if update == nil {
		return false, fmt.Errorf("nil value update")
	}
	key, err := makeStoreKey(keyID)
	if err != nil {
		return false, err
	}

	for {
		s.mx.RLock()
		it := s.values[key]
		var current *dht.Value
		if it != nil {
			current = it.value
		}
		s.mx.RUnlock()

		next, changed, err := update(current)
		if err != nil {
			return false, err
		}
		var owned *dht.Value
		if changed {
			if next == nil {
				return false, fmt.Errorf("value update returned nil")
			}
			owned = cloneValue(next)
		}

		s.mx.Lock()
		if s.closing.Load() {
			s.mx.Unlock()
			return false, ErrStoreClosed
		}
		latest := s.values[key]
		if (latest == nil) != (it == nil) || latest != nil && latest.value != current {
			s.mx.Unlock()
			continue
		}
		if changed {
			evicted, wasEvicted := s.putMemoryLocked(key, owned)
			s.markDirtyPutLocked(key, owned)
			if wasEvicted {
				s.markDirtyDeleteLocked(evicted)
			}
		}
		s.mx.Unlock()
		return changed, nil
	}
}

func (s *Store) Delete(keyID []byte) error {
	key, err := makeStoreKey(keyID)
	if err != nil {
		return err
	}

	s.mx.Lock()
	defer s.mx.Unlock()
	if s.closing.Load() {
		return ErrStoreClosed
	}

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
		keys = append(keys, raw[offset:offset+len(keyID):offset+len(keyID)])
		offset += len(keyID)
	}
	return keys, nil
}

// PageKeys returns a bounded page in current LRU order. after is the last key
// returned by the previous page. If that key was deleted, pagination safely
// restarts at the oldest key; concurrent LRU changes may therefore make a
// best-effort traversal repeat or skip keys. Callers should restart completed
// cycles and tolerate duplicates.
func (s *Store) PageKeys(after []byte, limit int) ([][]byte, bool, error) {
	if limit <= 0 {
		return nil, false, fmt.Errorf("page key limit must be positive")
	}

	s.mx.RLock()
	defer s.mx.RUnlock()

	elem := s.order.Front()
	if len(after) > 0 {
		key, err := makeStoreKey(after)
		if err != nil {
			return nil, false, err
		}
		if it := s.values[key]; it != nil {
			elem = it.elem.Next()
		}
	}

	capacity := limit
	if len(s.values) < capacity {
		capacity = len(s.values)
	}
	keys := make([][]byte, 0, capacity)
	raw := make([]byte, capacity*storeKeySize)
	offset := 0
	for elem != nil && len(keys) < limit {
		it := elem.Value.(*item)
		end := offset + storeKeySize
		copy(raw[offset:end], it.key[:])
		// Full slice capacity prevents append on one returned key from
		// overwriting bytes belonging to the next key in the page.
		keys = append(keys, raw[offset:end:end])
		offset = end
		elem = elem.Next()
	}
	return keys, elem == nil, nil
}

// NewKeyIterator starts a bounded walk over the current LRU. Only one iterator
// is active at a time; creating another invalidates the previous one.
func (s *Store) NewKeyIterator() dht.ValueStoreKeyIterator {
	s.mx.Lock()
	defer s.mx.Unlock()

	if s.keyIterator != nil {
		s.keyIterator.closed = true
	}
	it := &storeKeyIterator{
		store:     s,
		next:      s.order.Front(),
		remaining: len(s.values),
	}
	s.keyIterator = it
	return it
}

func (it *storeKeyIterator) Next(limit int) ([][]byte, bool, error) {
	if limit <= 0 {
		return nil, false, fmt.Errorf("iterator key limit must be positive")
	}

	s := it.store
	s.mx.Lock()
	defer s.mx.Unlock()
	if it.closed || s.keyIterator != it {
		return nil, false, dht.ErrValueStoreKeyIteratorClosed
	}
	if s.closing.Load() {
		return nil, false, ErrStoreClosed
	}
	if it.remaining == 0 || it.next == nil {
		it.remaining = 0
		it.next = nil
		return nil, true, nil
	}

	count := min(limit, it.remaining)
	keys := make([][]byte, 0, count)
	raw := make([]byte, count*storeKeySize)
	offset := 0
	for it.next != nil && len(keys) < count {
		item := it.next.Value.(*item)
		end := offset + storeKeySize
		copy(raw[offset:end], item.key[:])
		keys = append(keys, raw[offset:end:end])
		offset = end
		it.next = it.next.Next()
	}
	it.remaining -= len(keys)
	if it.remaining == 0 || it.next == nil {
		it.remaining = 0
		it.next = nil
		return keys, true, nil
	}
	return keys, false, nil
}

func (it *storeKeyIterator) Close() error {
	s := it.store
	s.mx.Lock()
	defer s.mx.Unlock()
	if s.keyIterator == it {
		s.keyIterator = nil
	}
	it.closed = true
	it.next = nil
	it.remaining = 0
	return nil
}

func (s *Store) DeleteExpired(now int64) error {
	for {
		s.mx.Lock()
		if s.closing.Load() {
			s.mx.Unlock()
			return ErrStoreClosed
		}

		deleted := 0
		for deleted < expiredDeleteBatchSize && len(s.expires) > 0 {
			it := s.expires[0]
			if it.ttl > now {
				break
			}

			heap.Pop(&s.expires)
			s.advanceIteratorBeforeDeleteLocked(it.elem)
			delete(s.values, it.key)
			s.order.Remove(it.elem)
			s.markDirtyDeleteLocked(it.key)
			deleted++
		}
		moreExpired := len(s.expires) > 0 && s.expires[0].ttl <= now
		s.mx.Unlock()

		if !moreExpired {
			return nil
		}
		// Give request goroutines a scheduling point before the next bounded
		// maintenance batch tries to reacquire the store lock.
		runtime.Gosched()
	}
}

func (s *Store) Close() error {
	wait := s.closeWait
	if wait <= 0 {
		wait = defaultCloseWait
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()

	if s.closeStarted.CompareAndSwap(false, true) {
		s.closing.Store(true)
		if s.db == nil {
			close(s.closeDone)
		} else {
			go func() {
				s.closeErr = s.closeDB()
				close(s.closeDone)
			}()
		}
	}

	select {
	case <-s.closeDone:
		return s.closeErr
	case <-timer.C:
		return fmt.Errorf("%w after %s", ErrCloseTimedOut, wait)
	}
}

func (s *Store) closeDB() error {
	s.flushMx.Lock()
	defer s.flushMx.Unlock()

	db := s.db
	if db == nil {
		return nil
	}

	var result error
	dirty := s.detachDirtyValues()
	if len(dirty) > 0 {
		if _, err := s.writeDetachedDirty(dirty); err != nil {
			s.mergeDirtyValues(dirty)
			result = errors.Join(result, err)
		}
	}
	s.dbDirty.Store(false)

	// WAL is disabled, so a committed batch is not durable until Pebble flushes
	// its memtable. Flush also joins any AsyncFlush already in progress.
	if err := db.Flush(); err != nil {
		result = errors.Join(result, fmt.Errorf("flush storage: %w", err))
	}
	s.asyncFlush = nil

	if err := db.Close(); err != nil {
		result = errors.Join(result, fmt.Errorf("close storage: %w", err))
	}
	s.db = nil
	return result
}

func (s *Store) Flush() error {
	s.flushMx.Lock()
	defer s.flushMx.Unlock()
	if s.db == nil {
		return nil
	}
	if s.isClosing() {
		return ErrStoreClosed
	}

	return s.flushDirtyLocked()
}

func (s *Store) flushDirtyLocked() error {
	hasWrites := s.dbDirty.Swap(false)
	dirty := s.detachDirtyValues()
	if len(dirty) > 0 {
		wrote, err := s.writeDetachedDirty(dirty)
		if err != nil {
			s.mergeDirtyValues(dirty)
			if hasWrites || wrote {
				s.dbDirty.Store(true)
			}
			return err
		}
		hasWrites = hasWrites || wrote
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
	s.flushMx.Lock()
	defer s.flushMx.Unlock()

	if s.db == nil {
		return nil, nil
	}
	if s.isClosing() {
		return nil, ErrStoreClosed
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
		// Routing peers are a rebuildable cache. A corrupt payload must not
		// prevent the service from starting; remove it so the next startup does
		// not parse the same bad data again. Actual Pebble write failures still
		// surface to the caller.
		if deleteErr := s.deleteCacheKey(routingNodesKey); deleteErr != nil {
			return nil, fmt.Errorf("delete corrupt stored dht peers after parse error %v: %w", err, deleteErr)
		}
		return nil, nil
	}
	return nodes.List, nil
}

func (s *Store) StoreRoutingNodes(nodes []*dht.Node) error {
	s.flushMx.Lock()
	defer s.flushMx.Unlock()
	if s.db == nil {
		return nil
	}
	if s.isClosing() {
		return ErrStoreClosed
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

func (s *Store) LoadADNLStartTime() (int32, bool, error) {
	s.flushMx.Lock()
	defer s.flushMx.Unlock()

	if s.db == nil {
		return 0, false, nil
	}
	if s.isClosing() {
		return 0, false, ErrStoreClosed
	}

	data, closer, err := s.db.Get(adnlStartTimeKey)
	if errors.Is(err, storage.ErrNotFound) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("read ADNL start time: %w", err)
	}
	defer closer.Close()

	if len(data) != 4 {
		return 0, false, fmt.Errorf("invalid stored ADNL start time length %d", len(data))
	}
	startedAt := int32(binary.LittleEndian.Uint32(data))
	if startedAt <= 0 {
		return 0, false, fmt.Errorf("invalid stored ADNL start time %d", startedAt)
	}
	return startedAt, true, nil
}

func (s *Store) StoreADNLStartTime(startedAt int32) error {
	if startedAt <= 0 {
		return fmt.Errorf("invalid ADNL start time %d", startedAt)
	}

	s.flushMx.Lock()
	defer s.flushMx.Unlock()
	if s.db == nil {
		return nil
	}
	if s.isClosing() {
		return ErrStoreClosed
	}

	var data [4]byte
	binary.LittleEndian.PutUint32(data[:], uint32(startedAt))
	if err := s.db.Set(adnlStartTimeKey, data[:], s.writeOptions); err != nil {
		return fmt.Errorf("write ADNL start time: %w", err)
	}
	s.dbDirty.Store(true)
	// WAL is disabled, so flush the startup marker synchronously. This keeps it
	// available after an ungraceful shutdown, before regular maintenance runs.
	if err := s.db.Flush(); err != nil {
		return fmt.Errorf("flush ADNL start time: %w", err)
	}
	s.dbDirty.Store(false)
	return nil
}

func (s *Store) Len() int {
	s.mx.RLock()
	defer s.mx.RUnlock()
	return len(s.values)
}

func (s *Store) isClosing() bool {
	return s.closing.Load()
}

func (s *Store) detachDirtyValues() map[storeKey]dirtyValue {
	s.mx.Lock()
	defer s.mx.Unlock()
	if len(s.dirtyValues) == 0 {
		return nil
	}
	dirty := s.dirtyValues
	s.dirtyValues = make(map[storeKey]dirtyValue)
	return dirty
}

func (s *Store) writeDetachedDirty(dirty map[storeKey]dirtyValue) (bool, error) {
	if len(dirty) == 0 {
		return false, nil
	}

	records := make([]dirtyRecord, 0, min(len(dirty), dirtyFlushBatchSize))
	wrote := false
	for len(dirty) > 0 {
		records = records[:0]
		for key, value := range dirty {
			records = append(records, dirtyRecord{
				key:     key,
				value:   value.value,
				deleted: value.deleted,
			})
			if len(records) == dirtyFlushBatchSize {
				break
			}
		}

		if err := s.writeDirtyBatch(records); err != nil {
			return wrote, err
		}
		wrote = true
		for _, record := range records {
			delete(dirty, record.key)
		}
	}
	return wrote, nil
}

func (s *Store) writeDirtyBatch(dirty []dirtyRecord) error {
	batch := s.db.NewBatch()
	defer batch.Close()

	var key [len(valuePrefixText) + storeKeySize]byte
	copy(key[:], valuePrefixText)
	for _, item := range dirty {
		copy(key[len(valuePrefixText):], item.key[:])
		if item.deleted {
			if err := batch.Delete(key[:], nil); err != nil {
				return fmt.Errorf("stage stored value delete: %w", err)
			}
			continue
		}

		data, err := tl.Serialize(item.value, true)
		if err != nil {
			return fmt.Errorf("serialize dht value: %w", err)
		}
		if err = batch.Set(key[:], data, nil); err != nil {
			return fmt.Errorf("stage stored value: %w", err)
		}
	}

	if err := batch.Commit(s.writeOptions); err != nil {
		return fmt.Errorf("write storage batch: %w", err)
	}
	return nil
}

func (s *Store) mergeDirtyValues(dirty map[storeKey]dirtyValue) {
	if len(dirty) == 0 {
		return
	}
	s.mx.Lock()
	defer s.mx.Unlock()

	for key, value := range dirty {
		current, ok := s.dirtyValues[key]
		if !ok || current.seq < value.seq {
			s.dirtyValues[key] = value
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
		rawKey := iter.Key()
		keyID, err := parseDBKey(rawKey)
		if err != nil {
			if deleteErr := s.deleteCacheKey(rawKey); deleteErr != nil {
				return fmt.Errorf("delete corrupt stored value key: %w", deleteErr)
			}
			continue
		}

		var value dht.Value
		if _, err = tl.Parse(&value, iter.Value(), true); err != nil {
			if deleteErr := s.deleteCacheKey(rawKey); deleteErr != nil {
				return fmt.Errorf("delete corrupt stored value %s after parse error %v: %w", hex.EncodeToString(keyID[:]), err, deleteErr)
			}
			continue
		}
		if int64(value.TTL) <= now {
			if err = s.deleteCacheKey(rawKey); err != nil {
				return fmt.Errorf("delete expired stored value %s: %w", hex.EncodeToString(keyID[:]), err)
			}
			continue
		}
		evicted, wasEvicted := s.putMemoryLocked(keyID, &value)
		if wasEvicted {
			if err = s.deleteCacheKey(dbKey(evicted)); err != nil {
				return fmt.Errorf("delete evicted stored value %s: %w", hex.EncodeToString(evicted[:]), err)
			}
		}
	}
	if err = iter.Error(); err != nil {
		return fmt.Errorf("iterate stored values: %w", err)
	}
	return nil
}

func (s *Store) deleteCacheKey(key []byte) error {
	if err := s.db.Delete(key, s.writeOptions); err != nil {
		return err
	}
	s.dbDirty.Store(true)
	return nil
}

func (s *Store) putMemoryLocked(key storeKey, value *dht.Value) (storeKey, bool) {
	if it := s.values[key]; it != nil {
		it.value = value
		it.ttl = int64(value.TTL)
		heap.Fix(&s.expires, it.heapIdx)
		movedNext := s.advanceIteratorBeforeMoveLocked(it.elem)
		s.order.MoveToBack(it.elem)
		s.restoreIteratorAfterMoveLocked(it.elem, movedNext)
		return storeKey{}, false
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

	if s.maxKeys > 0 && len(s.values) > s.maxKeys {
		oldest := s.order.Front()
		if oldest != nil {
			oldestKey := oldest.Value.(*item).key
			s.deleteMemoryLocked(oldestKey)
			return oldestKey, true
		}
	}
	return storeKey{}, false
}

func (s *Store) deleteMemoryLocked(key storeKey) bool {
	it := s.values[key]
	if it == nil {
		return false
	}
	s.advanceIteratorBeforeDeleteLocked(it.elem)
	delete(s.values, key)
	if it.heapIdx >= 0 {
		heap.Remove(&s.expires, it.heapIdx)
	}
	s.order.Remove(it.elem)
	return true
}

func (s *Store) advanceIteratorBeforeDeleteLocked(elem *list.Element) {
	it := s.keyIterator
	if it == nil || it.closed || it.next != elem {
		return
	}
	it.next = elem.Next()
	if it.remaining > 0 {
		it.remaining--
	}
}

func (s *Store) advanceIteratorBeforeMoveLocked(elem *list.Element) bool {
	it := s.keyIterator
	if it == nil || it.closed || it.next != elem {
		return false
	}
	it.next = elem.Next()
	return true
}

func (s *Store) restoreIteratorAfterMoveLocked(elem *list.Element, movedNext bool) {
	it := s.keyIterator
	if !movedNext || it == nil || it.closed || it.remaining == 0 || it.next != nil {
		return
	}
	it.next = elem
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

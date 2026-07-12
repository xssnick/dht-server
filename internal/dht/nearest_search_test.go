package dht

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
)

func TestSeedNearestNodeSearchMatchesFullSort(t *testing.T) {
	const testCases = 32

	for caseIndex := range testCases {
		t.Run(fmt.Sprintf("case_%02d", caseIndex), func(t *testing.T) {
			rng := rand.New(rand.NewSource(0x5eed + int64(caseIndex)))
			nodeCount := 64 + rng.Intn(448)
			maxPending := 1 + rng.Intn(64)
			client := newNearestSearchTestClient(nodeCount)

			target := make([]byte, len(nearestNodeID{}))
			if _, err := rng.Read(target); err != nil {
				t.Fatalf("generate target: %v", err)
			}

			nodes := make([]*dhtNode, 0, nodeCount)
			seen := make(map[nearestNodeID]struct{}, nodeCount)
			for len(nodes) < nodeCount {
				id := make([]byte, len(nearestNodeID{}))
				if _, err := rng.Read(id); err != nil {
					t.Fatalf("generate node ID: %v", err)
				}
				var fixedID nearestNodeID
				copy(fixedID[:], id)
				if _, exists := seen[fixedID]; exists {
					continue
				}
				seen[fixedID] = struct{}{}

				node := &dhtNode{adnlId: id}
				nodes = append(nodes, node)
				bucket := client.buckets[rng.Intn(len(client.buckets))]
				if rng.Intn(2) == 0 {
					bucket.active = append(bucket.active, node)
				} else {
					bucket.backup = append(bucket.backup, node)
				}
			}

			search := newNearestNodeSearch(target, min(10, maxPending), maxPending)
			client.seedNearestNodeSearch(search)

			expected := append([]*dhtNode(nil), nodes...)
			sort.Slice(expected, func(i, j int) bool {
				return nearestNodeLess(target, expected[i], expected[j])
			})
			expected = expected[:min(maxPending, len(expected))]

			if len(search.items) != len(expected) {
				t.Fatalf("retained %d candidates, want %d", len(search.items), len(expected))
			}
			for i, want := range expected {
				if got := search.items[i].node; got != want {
					t.Fatalf("candidate %d has ID %x, want %x", i, got.adnlId, want.adnlId)
				}
			}
			assertNearestSearchIndexes(t, search)
		})
	}
}

func TestNearestNodeSearchDeduplicatesCandidates(t *testing.T) {
	target := make([]byte, len(nearestNodeID{}))
	one := nearestSearchTestNode(1)
	oneDuplicate := &dhtNode{adnlId: bytes.Clone(one.adnlId)}
	two := nearestSearchTestNode(2)

	search := newNearestNodeSearch(target, 2, 4)
	search.addSeed([]*dhtNode{one, oneDuplicate, two, one})
	if len(search.items) != 2 {
		t.Fatalf("seed retained %d candidates, want 2 unique candidates", len(search.items))
	}
	if search.Add(oneDuplicate) {
		t.Fatal("duplicate candidate was accepted")
	}

	search.Finish(one, false)
	if search.Add(oneDuplicate) {
		t.Fatal("completed candidate was accepted again")
	}
	if got := search.Next(); got != two {
		t.Fatalf("Next() = %x, want remaining unique candidate %x", testNodeID(got), two.adnlId)
	}
	assertNearestSearchIndexes(t, search)
}

func TestNearestNodeSearchRetryOrderingAndCaps(t *testing.T) {
	target := make([]byte, len(nearestNodeID{}))
	one := nearestSearchTestNode(1)
	two := nearestSearchTestNode(2)
	three := nearestSearchTestNode(3)
	four := nearestSearchTestNode(4)

	search := newNearestNodeSearch(target, 2, 2)
	for _, node := range []*dhtNode{one, two} {
		if !search.Add(node) {
			t.Fatalf("failed to add candidate %x", node.adnlId)
		}
	}
	if got := search.Next(); got != one {
		t.Fatalf("first Next() = %x, want %x", testNodeID(got), one.adnlId)
	}
	if !search.Add(three) || !search.Add(four) {
		t.Fatal("new unique candidate was not accepted")
	}
	if got := nearestPendingCount(search); got != search.maxPending {
		t.Fatalf("pending candidates = %d, want cap %d", got, search.maxPending)
	}

	search.Retry(one)
	if got := nearestPendingCount(search); got != search.maxPending {
		t.Fatalf("pending candidates after retry = %d, want cap %d", got, search.maxPending)
	}
	if got := search.Next(); got != two {
		t.Fatalf("fresh candidate = %x, want %x before retry", testNodeID(got), two.adnlId)
	}
	search.Finish(two, true)
	if got := search.Next(); got != one {
		t.Fatalf("retry candidate = %x, want %x", testNodeID(got), one.adnlId)
	}
	search.Finish(one, true)

	results := search.Results()
	if len(results) != 2 || results[0] != one || results[1] != two {
		t.Fatalf("retry results = %x, want [%x %x]", testNodeIDs(results), one.adnlId, two.adnlId)
	}

	resultCap := newNearestNodeSearch(target, 2, 4)
	for _, node := range []*dhtNode{two, three, four} {
		if !resultCap.Add(node) {
			t.Fatalf("failed to add result candidate %x", node.adnlId)
		}
		resultCap.Finish(node, true)
	}
	if !resultCap.Add(one) {
		t.Fatal("failed to add closer replacement candidate")
	}
	resultCap.Finish(one, true)
	results = resultCap.Results()
	if len(results) != 2 || results[0] != one || results[1] != two {
		t.Fatalf("capped results = %x, want closest [%x %x]", testNodeIDs(results), one.adnlId, two.adnlId)
	}
}

func TestNearestNodeSearchInFlightCandidatePreventsEarlyReturn(t *testing.T) {
	target := make([]byte, len(nearestNodeID{}))
	one := nearestSearchTestNode(1)
	two := nearestSearchTestNode(2)
	three := nearestSearchTestNode(3)
	four := nearestSearchTestNode(4)

	search := newNearestNodeSearch(target, 2, 4)
	for _, node := range []*dhtNode{one, two, three, four} {
		search.Add(node)
	}
	if got := search.Next(); got != one {
		t.Fatalf("in-flight candidate = %x, want closest %x", testNodeID(got), one.adnlId)
	}
	search.Finish(two, true)
	search.Finish(three, true)
	if search.CanReturn() {
		t.Fatal("CanReturn reported completion while a closer candidate was in flight")
	}

	search.Finish(one, true)
	if !search.CanReturn() {
		t.Fatal("CanReturn did not report completion after the closer in-flight candidate completed")
	}
	results := search.Results()
	if len(results) != 2 || results[0] != one || results[1] != two {
		t.Fatalf("results = %x, want [%x %x]", testNodeIDs(results), one.adnlId, two.adnlId)
	}
}

func TestNearestNodeSearchRejectsMalformedIDs(t *testing.T) {
	target := make([]byte, len(nearestNodeID{}))
	search := newNearestNodeSearch(target, 2, 4)
	seed := newNearestNodeSeed(target, 4)

	malformed := []*dhtNode{
		nil,
		{},
		{adnlId: make([]byte, len(nearestNodeID{})-1)},
		{adnlId: make([]byte, len(nearestNodeID{})+1)},
	}
	for i, node := range malformed {
		if search.Add(node) {
			t.Fatalf("malformed candidate %d was accepted by search", i)
		}
		seed.Consider(node)
	}
	search.addSeed(malformed)
	if len(search.items) != 0 || len(search.known) != 0 || len(search.byID) != 0 {
		t.Fatalf("malformed candidates changed search state: items=%d known=%d byID=%d", len(search.items), len(search.known), len(search.byID))
	}
	if got := seed.Sorted(); len(got) != 0 {
		t.Fatalf("seed retained %d malformed candidates", len(got))
	}

	valid := nearestSearchTestNode(1)
	if !search.Add(valid) {
		t.Fatal("valid 32-byte candidate was rejected")
	}
	if _, ok := nearestNodeIDOf(valid); !ok {
		t.Fatal("valid 32-byte candidate ID was not recognized")
	}
}

func TestSeedNearestNodeSearchConcurrentBucketUpdates(t *testing.T) {
	client := newNearestSearchTestClient(16)
	const (
		writerCount = 2
		readerCount = 2
		iterations  = 192
		maxPending  = 20
	)

	start := make(chan struct{})
	errs := make(chan error, readerCount)
	var wg sync.WaitGroup
	for writer := range writerCount {
		writer := writer
		wg.Go(func() {
			<-start
			for i := range iterations {
				id := make([]byte, len(nearestNodeID{}))
				binary.BigEndian.PutUint64(id[:8], uint64(writer+1))
				binary.BigEndian.PutUint64(id[len(id)-8:], uint64(i+1))
				bucket := client.buckets[(writer*iterations+i)%8]
				bucket.addNode(&dhtNode{adnlId: id}, false)
			}
		})
	}
	for reader := range readerCount {
		reader := reader
		wg.Go(func() {
			<-start
			target := make([]byte, len(nearestNodeID{}))
			target[0] = byte(reader + 1)
			for range iterations {
				search := newNearestNodeSearch(target, 10, maxPending)
				client.seedNearestNodeSearch(search)
				if err := validateNearestSearchIndexes(search); err != nil {
					errs <- err
					return
				}
			}
		})
	}

	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func newNearestSearchTestClient(bucketCapacity int) *Client {
	client := &Client{k: min(bucketCapacity, _maxK), a: _defaultA}
	for i := range client.buckets {
		client.buckets[i] = newBucket(bucketCapacity)
	}
	return client
}

func nearestSearchTestNode(distance byte) *dhtNode {
	id := make([]byte, len(nearestNodeID{}))
	id[len(id)-1] = distance
	return &dhtNode{adnlId: id}
}

func nearestPendingCount(search *nearestNodeSearch) int {
	count := 0
	for _, item := range search.items {
		if item.state == nearestNodePending {
			count++
		}
	}
	return count
}

func assertNearestSearchIndexes(t *testing.T, search *nearestNodeSearch) {
	t.Helper()
	if err := validateNearestSearchIndexes(search); err != nil {
		t.Fatal(err)
	}
}

func validateNearestSearchIndexes(search *nearestNodeSearch) error {
	if nearestPendingCount(search) > search.maxPending {
		return fmt.Errorf("pending candidate cap exceeded: %d > %d", nearestPendingCount(search), search.maxPending)
	}
	if len(search.byID) != len(search.items) {
		return fmt.Errorf("byID contains %d entries for %d active items", len(search.byID), len(search.items))
	}
	for i, item := range search.items {
		if item == nil || item.node == nil {
			return fmt.Errorf("nil item at index %d", i)
		}
		id, ok := nearestNodeIDOf(item.node)
		if !ok {
			return fmt.Errorf("malformed item at index %d", i)
		}
		if item.id != id {
			return fmt.Errorf("item ID mismatch at index %d", i)
		}
		if indexed := search.byID[id]; indexed != item {
			return fmt.Errorf("item %x is missing from byID", id)
		}
		if _, known := search.known[id]; !known {
			return fmt.Errorf("item %x is missing from known set", id)
		}
		if i > 0 && nearestNodeItemLess(search.keyID, item, search.items[i-1]) {
			return fmt.Errorf("items are not sorted at index %d", i)
		}
	}
	return nil
}

func testNodeID(node *dhtNode) []byte {
	if node == nil {
		return nil
	}
	return node.adnlId
}

func testNodeIDs(nodes []*dhtNode) [][]byte {
	ids := make([][]byte, 0, len(nodes))
	for _, node := range nodes {
		ids = append(ids, testNodeID(node))
	}
	return ids
}

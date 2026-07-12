package dht

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
)

func TestBuildPriorityListMatchesBoundedReference(t *testing.T) {
	const cases = 32

	for caseIndex := range cases {
		t.Run(fmt.Sprintf("case_%02d", caseIndex), func(t *testing.T) {
			rng := rand.New(rand.NewSource(0x7072696f + int64(caseIndex)))
			client := newPriorityTestClient(10)
			target := make([]byte, len(nearestNodeID{}))
			if _, err := rng.Read(target); err != nil {
				t.Fatal(err)
			}

			good := make([]*dhtNode, 0, 320)
			bad := make([]*dhtNode, 0, 160)
			seen := make(map[nearestNodeID]struct{}, 480)
			for len(good)+len(bad) < 480 {
				id := make([]byte, len(nearestNodeID{}))
				if _, err := rng.Read(id); err != nil {
					t.Fatal(err)
				}
				var fixedID nearestNodeID
				copy(fixedID[:], id)
				if _, exists := seen[fixedID]; exists {
					continue
				}
				seen[fixedID] = struct{}{}

				node := &dhtNode{adnlId: id}
				if rng.Intn(3) == 0 {
					atomic.StoreInt32(&node.badScore, 1)
					bad = append(bad, node)
				} else {
					good = append(good, node)
				}

				bucket := client.buckets[rng.Intn(len(client.buckets))]
				if rng.Intn(2) == 0 {
					bucket.active = append(bucket.active, node)
				} else {
					bucket.backup = append(bucket.backup, node)
				}
			}

			got := client.buildPriorityList(target).Items()
			want := referencePriorityNodes(target, client.k, good, bad)
			if len(got) != len(want) {
				t.Fatalf("priority list length = %d, want %d", len(got), len(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("item %d = %x, want %x", i, got[i].adnlId, want[i].adnlId)
				}
			}
		})
	}
}

func TestPriorityListOrdersCompleteXORDistance(t *testing.T) {
	target := make([]byte, len(nearestNodeID{}))
	farther := &dhtNode{adnlId: make([]byte, len(nearestNodeID{}))}
	closer := &dhtNode{adnlId: make([]byte, len(nearestNodeID{}))}
	farther.adnlId[0] = 0x7f
	closer.adnlId[0] = 0x40

	list := newPriorityList(2, target)
	list.Add(farther)
	list.Add(closer)
	items := list.Items()
	if len(items) != 2 || items[0] != closer || items[1] != farther {
		t.Fatalf("XOR order = %x, want [%x %x]", testNodeIDs(items), closer.adnlId, farther.adnlId)
	}
	if list.GetBestAffinity() != int(affinity(closer.adnlId, target)) {
		t.Fatal("best affinity does not match the nearest node")
	}
}

func TestBuildPriorityListConcurrentBucketUpdates(t *testing.T) {
	client := newPriorityTestClient(10)
	const (
		writers    = 2
		readers    = 2
		iterations = 192
	)

	start := make(chan struct{})
	errs := make(chan error, readers)
	var wg sync.WaitGroup
	for writer := range writers {
		writer := writer
		wg.Go(func() {
			<-start
			for i := range iterations {
				id := make([]byte, len(nearestNodeID{}))
				binary.BigEndian.PutUint64(id[:8], uint64(writer+1))
				binary.BigEndian.PutUint64(id[len(id)-8:], uint64(i+1))
				client.buckets[(writer*iterations+i)%len(client.buckets)].addNode(&dhtNode{adnlId: id}, false)
			}
		})
	}
	for reader := range readers {
		reader := reader
		wg.Go(func() {
			<-start
			target := make([]byte, len(nearestNodeID{}))
			target[0] = byte(reader + 1)
			for range iterations {
				if err := validatePriorityList(client.buildPriorityList(target), target); err != nil {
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

func newPriorityTestClient(k int) *Client {
	client := &Client{k: k, a: _defaultA}
	for i := range client.buckets {
		client.buckets[i] = newBucket(max(k, 32))
	}
	return client
}

func referencePriorityNodes(target []byte, k int, good, bad []*dhtNode) []*dhtNode {
	good = append([]*dhtNode(nil), good...)
	bad = append([]*dhtNode(nil), bad...)
	sort.Slice(good, func(i, j int) bool { return nearestNodeLess(target, good[i], good[j]) })
	sort.Slice(bad, func(i, j int) bool { return nearestNodeLess(target, bad[i], bad[j]) })

	goodLimit := k + k/2
	good = good[:min(len(good), goodLimit)]
	bad = bad[:min(len(bad), k/2)]
	result := append(good, bad...)
	sort.Slice(result, func(i, j int) bool { return nearestNodeLess(target, result[i], result[j]) })
	return result[:min(len(result), goodLimit)]
}

func validatePriorityList(list *priorityList, target []byte) error {
	items := list.Items()
	if len(items) > list.maxLen {
		return fmt.Errorf("priority list cap exceeded: %d > %d", len(items), list.maxLen)
	}
	seen := make(map[nearestNodeID]struct{}, len(items))
	for i, node := range items {
		id, ok := nearestNodeIDOf(node)
		if !ok {
			return fmt.Errorf("malformed node at index %d", i)
		}
		if _, duplicate := seen[id]; duplicate {
			return fmt.Errorf("duplicate node %x", id)
		}
		seen[id] = struct{}{}
		if i > 0 && nearestNodeLess(target, node, items[i-1]) {
			return fmt.Errorf("items are not sorted at index %d", i)
		}
	}
	return nil
}

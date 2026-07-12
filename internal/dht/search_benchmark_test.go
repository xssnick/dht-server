package dht

import (
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"testing"
)

var benchmarkNearestSeedSink int

func BenchmarkSeedNearestNodeSearch(b *testing.B) {
	for _, size := range []int{100, 1000, 5120} {
		b.Run(fmt.Sprintf("nodes=%d", size), func(b *testing.B) {
			client := benchmarkRoutingClient(size)
			target := make([]byte, 32)
			for i := range target {
				target[i] = 0xa5
			}

			b.ReportAllocs()
			for b.Loop() {
				search := newNearestNodeSearch(target, client.k, client.k*2)
				client.seedNearestNodeSearch(search)
				benchmarkNearestSeedSink = len(search.items)
			}
		})
	}
}

func benchmarkRoutingClient(nodeCount int) *Client {
	client := &Client{k: _defaultK, a: _defaultA}
	for i := range client.buckets {
		client.buckets[i] = newBucket(client.k)
	}

	for i := 0; i < nodeCount; i++ {
		id := make([]byte, 32)
		binary.BigEndian.PutUint64(id[len(id)-8:], uint64(i+1))
		node := &dhtNode{adnlId: id}
		if i%3 == 0 {
			atomic.StoreInt32(&node.badScore, 1)
		}

		bucket := client.buckets[(i/(2*client.k))%len(client.buckets)]
		if i%(2*client.k) < client.k {
			bucket.active = append(bucket.active, node)
		} else {
			bucket.backup = append(bucket.backup, node)
		}
	}
	return client
}

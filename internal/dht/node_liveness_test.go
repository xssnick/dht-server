package dht

import (
	"sort"
	"sync/atomic"
	"testing"
	"time"
)

func TestNodeListPrefersMeasuredPing(t *testing.T) {
	unmeasured := &dhtNode{}
	measured := &dhtNode{}
	atomic.StoreInt64(&measured.ping, int64(150*time.Millisecond))

	nodes := dhtNodeList{unmeasured, measured}
	sort.Sort(nodes)
	if nodes[0] != measured {
		t.Fatal("node without an outbound RTT was sorted before a measured node")
	}
}

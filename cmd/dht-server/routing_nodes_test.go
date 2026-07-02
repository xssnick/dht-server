package main

import (
	"crypto/ed25519"
	"net"
	"testing"

	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/dht"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/liteclient"
)

func TestMergeStoredRoutingNodesAppendsAndDeduplicates(t *testing.T) {
	first := testSignedDHTNode(t, 17701)
	second := testSignedDHTNode(t, 17702)
	firstConfig, err := dhtNodeToLiteConfigNode(first)
	if err != nil {
		t.Fatal(err)
	}

	cfg := &liteclient.GlobalConfig{
		DHT: liteclient.DHTConfig{
			StaticNodes: liteclient.DHTNodes{
				Nodes: []liteclient.DHTNode{firstConfig},
			},
		},
	}

	added := mergeStoredRoutingNodes(cfg, []*dht.Node{first, second})
	if added != 1 {
		t.Fatalf("added nodes = %d, want 1", added)
	}
	if len(cfg.DHT.StaticNodes.Nodes) != 2 {
		t.Fatalf("static nodes = %d, want 2", len(cfg.DHT.StaticNodes.Nodes))
	}
	if cfg.DHT.StaticNodes.Nodes[0].ID.Key != firstConfig.ID.Key {
		t.Fatal("global node order changed")
	}
	if cfg.DHT.StaticNodes.Nodes[1].ID.Key == firstConfig.ID.Key {
		t.Fatal("duplicate cached node was appended")
	}
}

func testSignedDHTNode(t *testing.T, port int32) *dht.Node {
	t.Helper()

	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}

	node, err := dht.BuildSignedNode(
		keys.PublicKeyED25519{Key: pub},
		&address.List{
			Addresses: []address.Address{
				&address.UDP{
					IP:   net.IPv4(127, 0, 0, 1).To4(),
					Port: port,
				},
			},
			Version:    1,
			ReinitDate: 1,
		},
		1,
		-1,
		key,
	)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

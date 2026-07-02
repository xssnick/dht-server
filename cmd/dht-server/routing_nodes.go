package main

import (
	"encoding/json"
	"fmt"

	"github.com/xssnick/tonutils-go/adnl/dht"
	"github.com/xssnick/tonutils-go/liteclient"
)

type routingNodeLoader interface {
	LoadRoutingNodes() ([]*dht.Node, error)
}

func loadStoredRoutingNodes(store routingNodeLoader, enabled bool) ([]*dht.Node, error) {
	if !enabled {
		return nil, nil
	}

	nodes, err := store.LoadRoutingNodes()
	if err != nil {
		return nil, fmt.Errorf("load cached dht peers: %w", err)
	}
	return nodes, nil
}

func mergeStoredRoutingNodes(cfg *liteclient.GlobalConfig, nodes []*dht.Node) int {
	if len(nodes) == 0 {
		return 0
	}

	known := make(map[string]struct{}, len(cfg.DHT.StaticNodes.Nodes)+len(nodes))
	for _, node := range cfg.DHT.StaticNodes.Nodes {
		if node.ID.Key != "" {
			known[node.ID.Key] = struct{}{}
		}
	}

	added := 0
	for _, node := range nodes {
		cfgNode, err := dhtNodeToLiteConfigNode(node)
		if err != nil {
			continue
		}
		if _, ok := known[cfgNode.ID.Key]; ok {
			continue
		}
		known[cfgNode.ID.Key] = struct{}{}
		cfg.DHT.StaticNodes.Nodes = append(cfg.DHT.StaticNodes.Nodes, cfgNode)
		added++
	}
	return added
}

func dhtNodeToLiteConfigNode(node *dht.Node) (liteclient.DHTNode, error) {
	jsonNode, err := dhtNodeToGlobalConfigJSON(node)
	if err != nil {
		return liteclient.DHTNode{}, err
	}

	data, err := json.Marshal(jsonNode)
	if err != nil {
		return liteclient.DHTNode{}, fmt.Errorf("marshal cached dht peer: %w", err)
	}

	var cfgNode liteclient.DHTNode
	if err = json.Unmarshal(data, &cfgNode); err != nil {
		return liteclient.DHTNode{}, fmt.Errorf("convert cached dht peer: %w", err)
	}
	return cfgNode, nil
}

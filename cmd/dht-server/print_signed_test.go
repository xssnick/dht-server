package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"dht-server/internal/config"

	"github.com/xssnick/tonutils-go/adnl/dht"
	"github.com/xssnick/tonutils-go/liteclient"
)

func TestPrintSignedNode(t *testing.T) {
	dir := t.TempDir()
	seed := make([]byte, ed25519.SeedSize)
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	key := ed25519.NewKeyFromSeed(seed)
	networkID := int32(-239)

	configPath := filepath.Join(dir, "config.json")
	globalConfigPath := filepath.Join(dir, "global.config.json")
	writeTestConfig(t, configPath, globalConfigPath, base64.StdEncoding.EncodeToString(seed))
	writeTestGlobalConfig(t, globalConfigPath, &networkID)

	var out bytes.Buffer
	if err := printSignedNode(context.Background(), configPath, config.DefaultGlobalConfigURL, false, &out); err != nil {
		t.Fatal(err)
	}

	var node liteclient.DHTNode
	if err := json.Unmarshal(out.Bytes(), &node); err != nil {
		t.Fatalf("parse printed node: %v\n%s", err, out.String())
	}

	if node.Type != "dht.node" {
		t.Fatalf("node type = %q, want dht.node", node.Type)
	}
	if node.ID.Type != "pub.ed25519" {
		t.Fatalf("id type = %q, want pub.ed25519", node.ID.Type)
	}
	wantKey := base64.StdEncoding.EncodeToString(key.Public().(ed25519.PublicKey))
	if node.ID.Key != wantKey {
		t.Fatalf("id key = %q, want %q", node.ID.Key, wantKey)
	}
	if node.AddrList.Type != "adnl.addressList" {
		t.Fatalf("address list type = %q, want adnl.addressList", node.AddrList.Type)
	}
	if len(node.AddrList.Addrs) != 1 {
		t.Fatalf("address count = %d, want 1", len(node.AddrList.Addrs))
	}

	addr := node.AddrList.Addrs[0]
	if addr.Type != "adnl.address.udp" {
		t.Fatalf("address type = %q, want adnl.address.udp", addr.Type)
	}
	wantIP := int(int32(binary.BigEndian.Uint32(net.IPv4(1, 2, 3, 4).To4())))
	if addr.IP != wantIP {
		t.Fatalf("address ip = %d, want %d", addr.IP, wantIP)
	}
	if addr.Port != 30304 {
		t.Fatalf("address port = %d, want 30304", addr.Port)
	}

	signature, err := base64.StdEncoding.DecodeString(node.Signature)
	if err != nil {
		t.Fatal(err)
	}
	if len(signature) != ed25519.SignatureSize+4 {
		t.Fatalf("signature length = %d, want %d", len(signature), ed25519.SignatureSize+4)
	}
	gotNetworkID := int32(binary.LittleEndian.Uint32(signature[:4]))
	if gotNetworkID != networkID {
		t.Fatalf("signature network id = %d, want %d", gotNetworkID, networkID)
	}

	nodes, err := dht.BootstrapNodesFromConfig(&liteclient.GlobalConfig{
		DHT: liteclient.DHTConfig{
			NetworkID: &networkID,
			StaticNodes: liteclient.DHTNodes{
				Nodes: []liteclient.DHTNode{node},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 {
		t.Fatalf("parsed nodes = %d, want 1", len(nodes))
	}
	if err = nodes[0].CheckSignatureWithNetworkID(networkID); err != nil {
		t.Fatalf("printed node signature is invalid: %v", err)
	}
}

func TestPrintSignedNodeDefaultsNetworkID(t *testing.T) {
	dir := t.TempDir()
	seed := strings.Repeat("A", ed25519.SeedSize)

	configPath := filepath.Join(dir, "config.json")
	globalConfigPath := filepath.Join(dir, "global.config.json")
	writeTestConfig(t, configPath, globalConfigPath, base64.StdEncoding.EncodeToString([]byte(seed)))
	writeTestGlobalConfig(t, globalConfigPath, nil)

	var out bytes.Buffer
	if err := printSignedNode(context.Background(), configPath, config.DefaultGlobalConfigURL, false, &out); err != nil {
		t.Fatal(err)
	}

	var node liteclient.DHTNode
	if err := json.Unmarshal(out.Bytes(), &node); err != nil {
		t.Fatalf("parse printed node: %v\n%s", err, out.String())
	}

	signature, err := base64.StdEncoding.DecodeString(node.Signature)
	if err != nil {
		t.Fatal(err)
	}
	if len(signature) != ed25519.SignatureSize {
		t.Fatalf("signature length = %d, want %d", len(signature), ed25519.SignatureSize)
	}

	nodes, err := dht.BootstrapNodesFromConfig(&liteclient.GlobalConfig{
		DHT: liteclient.DHTConfig{
			StaticNodes: liteclient.DHTNodes{
				Nodes: []liteclient.DHTNode{node},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 1 {
		t.Fatalf("parsed nodes = %d, want 1", len(nodes))
	}
	if err = nodes[0].CheckSignature(); err != nil {
		t.Fatalf("printed node signature is invalid: %v", err)
	}
}

func writeTestConfig(t *testing.T, path string, globalConfigPath string, seed string) {
	t.Helper()

	cfg, err := config.Default()
	if err != nil {
		t.Fatal(err)
	}
	cfg.PrivateKeySeed = seed
	cfg.PublicAddr = "1.2.3.4:30304"
	cfg.GlobalConfigPath = globalConfigPath
	if err = config.Write(path, cfg); err != nil {
		t.Fatal(err)
	}
}

func writeTestGlobalConfig(t *testing.T, path string, networkID *int32) {
	t.Helper()

	data, err := json.Marshal(liteclient.GlobalConfig{
		DHT: liteclient.DHTConfig{
			NetworkID: networkID,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

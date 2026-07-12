package dht

import (
	"bytes"
	"crypto/ed25519"
	"fmt"
	"net"
	"sync"
	"testing"

	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
)

var descriptorSnapshotSink dhtNodeDescriptor

func TestDHTNodeDescriptorOwnsInputsAndExportsCopies(t *testing.T) {
	id := bytes.Repeat([]byte{0x11}, ed25519.PublicKeySize)
	publicKey := ed25519.PublicKey(bytes.Repeat([]byte{0x22}, ed25519.PublicKeySize))
	ip := net.IP{127, 0, 0, 1}
	signature := bytes.Repeat([]byte{0x33}, ed25519.SignatureSize)
	node := &Node{
		ID: keys.PublicKeyED25519{Key: publicKey},
		AddrList: &address.List{Addresses: []address.Address{&address.UDP{
			IP:   ip,
			Port: 30303,
		}}},
		Version:   7,
		Signature: signature,
	}

	internal := (&Client{}).initNode(id, "127.0.0.1:30303", node)
	id[0] = 0xff
	publicKey[0] = 0xff
	ip[0] = 0xff
	signature[0] = 0xff

	descriptor := internal.descriptorSnapshot()
	if internal.adnlId[0] != 0x11 {
		t.Fatal("ADNL ID aliases caller-owned memory")
	}
	ownedKey := descriptor.node.ID.(keys.PublicKeyED25519).Key
	if ownedKey[0] != 0x22 || descriptor.serverKey[0] != 0x22 {
		t.Fatal("descriptor public key aliases caller-owned memory")
	}
	if &ownedKey[0] != &descriptor.serverKey[0] {
		t.Fatal("descriptor stores a redundant server-key copy")
	}
	if got := address.IPValue(descriptor.node.AddrList.Addresses[0]); got[0] != 127 {
		t.Fatalf("descriptor address aliases caller-owned memory: %v", got)
	}
	if descriptor.node.Signature[0] != 0x33 {
		t.Fatal("descriptor signature aliases caller-owned memory")
	}

	exported := internal.asNode()
	exported.ID.(keys.PublicKeyED25519).Key[0] = 0xee
	address.IPValue(exported.AddrList.Addresses[0])[0] = 0xee
	exported.Signature[0] = 0xee

	exportedAgain := internal.asNode()
	if exportedAgain.ID.(keys.PublicKeyED25519).Key[0] != 0x22 {
		t.Fatal("exported node can mutate the internal public key")
	}
	if got := address.IPValue(exportedAgain.AddrList.Addresses[0]); got[0] != 127 {
		t.Fatalf("exported node can mutate the internal address: %v", got)
	}
	if exportedAgain.Signature[0] != 0x33 {
		t.Fatal("exported node can mutate the internal signature")
	}
}

func TestDHTNodeDescriptorSnapshotDoesNotAllocate(t *testing.T) {
	node := newDescriptorTestNode(&Client{}, bytes.Repeat([]byte{1}, 32), 1)
	allocs := testing.AllocsPerRun(1000, func() {
		descriptorSnapshotSink = node.descriptorSnapshot()
	})
	if allocs != 0 {
		t.Fatalf("descriptor snapshot allocated %.2f objects per call", allocs)
	}
}

func BenchmarkDHTNodeDescriptorSnapshot(b *testing.B) {
	node := newDescriptorTestNode(&Client{}, bytes.Repeat([]byte{1}, 32), 1)
	b.ReportAllocs()
	for b.Loop() {
		descriptorSnapshotSink = node.descriptorSnapshot()
	}
}

func TestBucketAddNodeDoesNotRollBackDescriptor(t *testing.T) {
	id := bytes.Repeat([]byte{2}, 32)
	client := &Client{}
	bucket := newBucket(4)

	current := bucket.addNode(newDescriptorTestNode(client, id, 10), false)
	bucket.addNode(newDescriptorTestNode(client, id, 9), false)
	if got := current.descriptorVersion(); got != 10 {
		t.Fatalf("version rolled back to %d", got)
	}
	if got := current.descriptorSnapshot().addr; got != descriptorTestAddr(10) {
		t.Fatalf("address rolled back to %q", got)
	}

	bucket.addNode(newDescriptorTestNode(client, id, 11), false)
	if got := current.descriptorVersion(); got != 11 {
		t.Fatalf("newer version was not installed: %d", got)
	}
}

func TestDHTNodeDescriptorConcurrentSnapshotsStayCoherent(t *testing.T) {
	id := bytes.Repeat([]byte{3}, 32)
	client := &Client{}
	current := newDescriptorTestNode(client, id, 1)

	const maxVersion = 64
	updates := make([]*dhtNode, 0, maxVersion-1)
	for version := int32(2); version <= maxVersion; version++ {
		updates = append(updates, newDescriptorTestNode(client, id, version))
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, update := range updates {
		update := update
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			current.absorb(update)
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for range 1000 {
				descriptor := current.descriptorSnapshot()
				if descriptor.node == nil || descriptor.node.Version != descriptor.version {
					t.Errorf("incoherent node/version snapshot: %+v", descriptor)
					return
				}
				if descriptor.addr != descriptorTestAddr(descriptor.version) {
					t.Errorf("incoherent address/version snapshot: %+v", descriptor)
					return
				}
				publicKey := descriptor.node.ID.(keys.PublicKeyED25519).Key
				if !bytes.Equal(descriptor.serverKey, publicKey) {
					t.Error("incoherent public-key snapshot")
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := current.descriptorVersion(); got != maxVersion {
		t.Fatalf("final version = %d, want %d", got, maxVersion)
	}
}

func TestMemoryValueStoreOwnsPublicKey(t *testing.T) {
	store := NewMemoryValueStore(1)
	keyID := bytes.Repeat([]byte{4}, 32)
	publicKey := bytes.Repeat([]byte{5}, 32)
	value := &Value{
		KeyDescription: KeyDescription{
			ID: keys.PublicKeyOverlay{Key: publicKey},
		},
	}

	if err := store.Put(keyID, value); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	publicKey[0] = 0xff

	stored, err := store.Get(keyID)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got := stored.KeyDescription.ID.(keys.PublicKeyOverlay).Key[0]; got != 5 {
		t.Fatalf("stored public key aliases input: %x", got)
	}

	stored.KeyDescription.ID.(keys.PublicKeyOverlay).Key[0] = 0xee
	storedAgain, err := store.Get(keyID)
	if err != nil {
		t.Fatalf("second Get failed: %v", err)
	}
	if got := storedAgain.KeyDescription.ID.(keys.PublicKeyOverlay).Key[0]; got != 5 {
		t.Fatalf("returned public key aliases storage: %x", got)
	}
}

func TestBuildSignedNodeOwnsInputs(t *testing.T) {
	publicKey, privateKey, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatalf("GenerateKey failed: %v", err)
	}
	id := keys.PublicKeyED25519{Key: append(ed25519.PublicKey(nil), publicKey...)}
	ip := net.IP{127, 0, 0, 1}
	list := &address.List{Addresses: []address.Address{&address.UDP{IP: ip, Port: 30303}}}

	node, err := BuildSignedNode(id, list, 1, _UnknownNetworkID, privateKey)
	if err != nil {
		t.Fatalf("BuildSignedNode failed: %v", err)
	}
	id.Key[0] ^= 0xff
	ip[0] ^= 0xff

	if err := node.CheckSignature(); err != nil {
		t.Fatalf("caller mutation invalidated built node: %v", err)
	}
}

func newDescriptorTestNode(client *Client, id []byte, version int32) *dhtNode {
	publicKey := ed25519.PublicKey(bytes.Repeat([]byte{0x42}, ed25519.PublicKeySize))
	node := &Node{
		ID: keys.PublicKeyED25519{Key: publicKey},
		AddrList: &address.List{Addresses: []address.Address{&address.UDP{
			IP:   net.IP{127, 0, 0, 1},
			Port: 30000 + version,
		}}},
		Version:   version,
		Signature: bytes.Repeat([]byte{byte(version)}, ed25519.SignatureSize),
	}
	return client.initNode(id, descriptorTestAddr(version), node)
}

func descriptorTestAddr(version int32) string {
	return fmt.Sprintf("127.0.0.1:%d", 30000+version)
}

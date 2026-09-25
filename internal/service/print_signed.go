package service

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"dht-server/internal/config"
	"dht-server/internal/dht"
	"dht-server/internal/valuestore"

	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/liteclient"
)

type signedDHTNodeJSON struct {
	Type      string                   `json:"@type"`
	ID        liteclient.ServerID      `json:"id"`
	AddrList  signedDHTAddressListJSON `json:"addr_list"`
	Version   int                      `json:"version"`
	Signature string                   `json:"signature"`
}

type signedDHTAddressListJSON struct {
	Type       string                 `json:"@type"`
	Addrs      []signedDHTAddressJSON `json:"addrs"`
	Version    int                    `json:"version"`
	ReinitDate int                    `json:"reinit_date"`
	Priority   int                    `json:"priority"`
	ExpireAt   int                    `json:"expire_at"`
}

type signedDHTAddressJSON struct {
	Type string `json:"@type"`
	IP   any    `json:"ip"`
	Port int    `json:"port"`
}

const unknownDHTNetworkID = int32(-1)

func PrintSignedNode(ctx context.Context, configPath string, globalConfigURL string, replaceGlobalConfig bool, out io.Writer) error {
	result, err := config.LoadOrCreate(ctx, configPath, config.DetectExternalIP)
	if err != nil {
		return err
	}
	cfg := result.Config

	globalCfg, err := loadGlobalConfigForPrint(ctx, cfg, globalConfigURL, replaceGlobalConfig)
	if err != nil {
		return err
	}

	networkID := unknownDHTNetworkID
	if globalCfg.DHT.NetworkID != nil {
		networkID = *globalCfg.DHT.NetworkID
	}

	key, err := cfg.PrivateKey()
	if err != nil {
		return err
	}

	addr, err := makePublicAddress(cfg.PublicAddr)
	if err != nil {
		return err
	}

	version := int32(time.Now().Unix())
	if cfg.Storage.IsEnabled() {
		store, openErr := valuestore.Open(cfg.Storage.Path, cfg.MaxKeys, true)
		if openErr != nil {
			return fmt.Errorf("open storage for print-signed (stop the node first): %w", openErr)
		}
		storedVersion, found, loadErr := store.LoadADNLStartTime()
		closeErr := store.Close()
		if loadErr != nil || closeErr != nil {
			return errors.Join(
				cleanupError("load ADNL start time", loadErr),
				cleanupError("close value store", closeErr),
			)
		}
		if found {
			version = storedVersion
		}
	}
	node, err := buildSignedDHTNodeJSON(key, addr, networkID, version)
	if err != nil {
		return err
	}

	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(node)
}

func loadGlobalConfigForPrint(ctx context.Context, cfg *config.Config, globalConfigURL string, replaceGlobalConfig bool) (*liteclient.GlobalConfig, error) {
	if _, err := config.EnsureGlobalConfig(ctx, cfg.GlobalConfigPath, globalConfigURL, replaceGlobalConfig); err != nil {
		return nil, fmt.Errorf("prepare global config: %w", err)
	}

	globalCfg, err := liteclient.GetConfigFromFile(cfg.GlobalConfigPath)
	if err != nil {
		return nil, fmt.Errorf("load global config file: %w", err)
	}
	return globalCfg, nil
}

func buildSignedDHTNodeJSON(key ed25519.PrivateKey, addr address.Address, networkID int32, version int32) (signedDHTNodeJSON, error) {
	list := &address.List{
		Addresses:  []address.Address{addr},
		Version:    version,
		ReinitDate: version,
	}
	pub := key.Public().(ed25519.PublicKey)
	node, err := dht.BuildSignedNode(keys.PublicKeyED25519{Key: pub}, list, version, networkID, key)
	if err != nil {
		return signedDHTNodeJSON{}, err
	}
	if err = node.CheckSignatureWithNetworkID(networkID); err != nil {
		return signedDHTNodeJSON{}, fmt.Errorf("check generated dht node signature: %w", err)
	}

	return dhtNodeToGlobalConfigJSON(node)
}

func dhtNodeToGlobalConfigJSON(node *dht.Node) (signedDHTNodeJSON, error) {
	pub, ok := node.ID.(keys.PublicKeyED25519)
	if !ok {
		return signedDHTNodeJSON{}, fmt.Errorf("unsupported dht node id type %T", node.ID)
	}

	addrs := make([]signedDHTAddressJSON, 0, len(node.AddrList.Addresses))
	for _, addr := range node.AddrList.Addresses {
		jsonAddr, err := dhtAddressToGlobalConfigJSON(addr)
		if err != nil {
			return signedDHTNodeJSON{}, err
		}
		addrs = append(addrs, jsonAddr)
	}

	return signedDHTNodeJSON{
		Type: "dht.node",
		ID: liteclient.ServerID{
			Type: "pub.ed25519",
			Key:  base64.StdEncoding.EncodeToString(pub.Key),
		},
		AddrList: signedDHTAddressListJSON{
			Type:       "adnl.addressList",
			Addrs:      addrs,
			Version:    int(node.AddrList.Version),
			ReinitDate: int(node.AddrList.ReinitDate),
			Priority:   int(node.AddrList.Priority),
			ExpireAt:   int(node.AddrList.ExpireAt),
		},
		Version:   int(node.Version),
		Signature: base64.StdEncoding.EncodeToString(node.Signature),
	}, nil
}

func dhtAddressToGlobalConfigJSON(addr address.Address) (signedDHTAddressJSON, error) {
	switch a := addr.(type) {
	case *address.UDP:
		return udpAddressToGlobalConfigJSON("adnl.address.udp", a.IP, a.Port)
	case *address.UDP6:
		return udp6AddressToGlobalConfigJSON(a.IP, a.Port)
	default:
		return signedDHTAddressJSON{}, fmt.Errorf("unsupported dht address type %T", addr)
	}
}

func udpAddressToGlobalConfigJSON(addrType string, ip net.IP, port int32) (signedDHTAddressJSON, error) {
	ip4 := net.IP(ip).To4()
	if ip4 == nil {
		return signedDHTAddressJSON{}, fmt.Errorf("invalid ipv4 address")
	}
	return signedDHTAddressJSON{
		Type: addrType,
		IP:   int(int32(binary.BigEndian.Uint32(ip4))),
		Port: int(port),
	}, nil
}

func udp6AddressToGlobalConfigJSON(ip net.IP, port int32) (signedDHTAddressJSON, error) {
	ip6 := net.IP(ip).To16()
	if ip6 == nil {
		return signedDHTAddressJSON{}, fmt.Errorf("invalid ipv6 address")
	}
	return signedDHTAddressJSON{
		Type: "adnl.address.udp6",
		IP:   ip6.String(),
		Port: int(port),
	}, nil
}

package dht

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xssnick/tonutils-go/adnl"
	"github.com/xssnick/tonutils-go/adnl/address"
	"github.com/xssnick/tonutils-go/adnl/keys"
	"github.com/xssnick/tonutils-go/adnl/overlay"
	"github.com/xssnick/tonutils-go/liteclient"
	"github.com/xssnick/tonutils-go/tl"
)

const (
	queryTimeout           = 3000 * time.Millisecond
	lookupHedgeDelay       = 300 * time.Millisecond
	retryableQueryAttempts = 2
	maxCrawlQueries        = 4096
)

type ADNL interface {
	Query(ctx context.Context, req, result tl.Serializable) error
	SetDisconnectHandler(handler func(addr string, key ed25519.PublicKey))
	Close()
}

type Gateway interface {
	Close() error
	GetID() []byte
	GetPublicKey() ed25519.PublicKey
	GetAddressList() address.List
	RegisterClient(addr string, key ed25519.PublicKey) (adnl.Peer, error)
	SetConnectionHandler(handler func(client adnl.Peer) error)
}

type Client struct {
	buckets [256]*Bucket

	gateway     Gateway
	selfID      []byte
	networkID   int32
	k           int
	a           int
	queryPrefix func() ([]byte, error)

	globalCtx       context.Context
	globalCtxCancel func()
}

// Continuation allows to check value on the next nodes.
// Suitable for overlays, different DHT nodes may contain different node addresses.
// Can be used in case of everything is offline in single DHT node, to check another values.
type Continuation struct {
	checkedNodes []*dhtNode
	checkedLocal bool
}

type NodeInfo struct {
	Address string
	Key     ed25519.PublicKey
}

// RoutingTableStats describes current DHT routing bucket occupancy.
type RoutingTableStats struct {
	ActiveNodes   int
	BackupNodes   int
	FilledBuckets int
	TotalBuckets  int
}

var Logger func(v ...any)

func NewClientFromConfigUrl(ctx context.Context, gateway Gateway, cfgUrl string) (*Client, error) {
	cfg, err := liteclient.GetConfigFromUrl(ctx, cfgUrl)
	if err != nil {
		return nil, err
	}

	return NewClientFromConfig(gateway, cfg)
}

func NewClientFromConfig(gateway Gateway, cfg *liteclient.GlobalConfig) (*Client, error) {
	nodes, err := nodesFromConfig(cfg)
	if err != nil {
		return nil, err
	}

	networkID := _UnknownNetworkID
	if cfg.DHT.NetworkID != nil {
		networkID = *cfg.DHT.NetworkID
	}

	k, a, err := configKA(cfg.DHT.K, cfg.DHT.A)
	if err != nil {
		return nil, err
	}
	return newClient(gateway, nodes, networkID, k, a)
}

func NewClient(gateway Gateway, nodes []*Node) (*Client, error) {
	k, a := normalizeKA(0, 0)
	return newClient(gateway, nodes, _UnknownNetworkID, k, a)
}

func newClient(gateway Gateway, nodes []*Node, networkID int32, k, a int) (*Client, error) {
	globalCtx, cancel := context.WithCancel(context.Background())

	buckets := [256]*Bucket{}
	for i := 0; i < 256; i++ {
		buckets[i] = newBucket(k)
	}

	c := &Client{
		buckets:         buckets,
		globalCtx:       globalCtx,
		globalCtxCancel: cancel,
		gateway:         gateway,
		selfID:          gateway.GetID(),
		networkID:       networkID,
		k:               k,
		a:               a,
	}

	for _, node := range nodes {
		_, err := c.addNodeWithStatus(node, true)
		if err != nil {
			logAddr := "<unknown>"
			if node != nil {
				logAddr = describeNodeAddress(node.AddrList)
			}
			if Logger != nil {
				Logger("failed to add DHT node", logAddr, " from config, err:", err.Error())
			}
			continue
		}
	}

	return c, nil
}

const (
	_defaultK = 10
	_defaultA = 3
	_maxK     = 10
	_maxA     = 10
)

func normalizeKA(k, a int) (int, int) {
	if k <= 0 {
		k = _defaultK
	} else if k > _maxK {
		k = _maxK
	}

	if a <= 0 {
		a = _defaultA
	} else if a > _maxA {
		a = _maxA
	}
	return k, a
}

func configKA(k, a int) (int, int, error) {
	if k > _maxK {
		return 0, 0, fmt.Errorf("bad value k=%d", k)
	}
	if a > _maxA {
		return 0, 0, fmt.Errorf("bad value a=%d", a)
	}
	k, a = normalizeKA(k, a)
	return k, a, nil
}

func (c *Client) Close() {
	c.globalCtxCancel()
	_ = c.gateway.Close()
}

// ActiveNodesCount returns the number of active DHT nodes in routing buckets.
func (c *Client) ActiveNodesCount() int {
	return c.RoutingTableStats().ActiveNodes
}

// RoutingTableStats returns current DHT routing bucket occupancy.
func (c *Client) RoutingTableStats() RoutingTableStats {
	stats := RoutingTableStats{
		TotalBuckets: len(c.buckets),
	}
	for i := range c.buckets {
		active, backup := c.buckets[i].nodeCounts()
		stats.ActiveNodes += active
		stats.BackupNodes += backup
		if active > 0 {
			stats.FilledBuckets++
		}
	}
	return stats
}

// RoutingNodes returns a snapshot of active DHT nodes currently known in routing buckets.
func (c *Client) RoutingNodes() []*Node {
	nodes := make([]*Node, 0, c.k*len(c.buckets))
	for i := range c.buckets {
		nodes = append(nodes, c.buckets[i].routingNodes(c.k)...)
	}
	return nodes
}

func (c *Client) addNode(node *Node) (_ *dhtNode, err error) {
	return c.addNodeWithStatus(node, false)
}

func (c *Client) addNodeWithStatus(node *Node, setActive bool) (_ *dhtNode, err error) {
	return c.addNodeChecked(node, setActive, false)
}

// addValidatedNode accepts only descriptors that came from findNodes/findValue,
// where filterValidNodes already verified the network-aware signature. It keeps
// the version check below but avoids repeating the expensive signature work.
func (c *Client) addValidatedNode(node *Node) (_ *dhtNode, err error) {
	return c.addNodeChecked(node, false, true)
}

func (c *Client) addNodeChecked(node *Node, setActive, signatureValidated bool) (_ *dhtNode, err error) {
	if node == nil {
		return nil, fmt.Errorf("nil node")
	}

	pub, ok := node.ID.(keys.PublicKeyED25519)
	if !ok {
		return nil, fmt.Errorf("unsupported id type %T", node.ID)
	}
	if len(pub.Key) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("invalid ed25519 public key")
	}

	kid, err := tl.Hash(pub)
	if err != nil {
		return nil, err
	}

	affinity := affinity(kid, c.selfID)
	if affinity >= uint(len(c.buckets)) {
		return nil, fmt.Errorf("self node")
	}
	bucket := c.buckets[affinity]

	var currentVersion int32
	if existing := bucket.findNode(kid); existing != nil {
		currentVersion = existing.descriptorVersion()
	}
	if signatureValidated {
		if currentVersion != 0 && node.Version <= currentVersion {
			return nil, fmt.Errorf("too old version")
		}
	} else {
		if err := node.validate(currentVersion, c.networkID); err != nil {
			return nil, err
		}
	}

	addresses := node.AddrList.Addresses
	if len(addresses) > 5 {
		// max 5 addresses to check
		addresses = addresses[:5]
	}

	_, addr, err := firstDialAddress(addresses)
	if err != nil {
		return nil, err
	}

	if hf := bucket.findNode(kid); hf != nil {
		if hf.matchesDescriptor(addr, node.Version) {
			return nil, fmt.Errorf("node already exists")
		}
		// updated address otherwise
	}

	kNode := c.initNode(kid, addr, node)

	return bucket.addNode(kNode, setActive), nil
}

func (c *Client) markNodeReady(node *dhtNode) {
	affinity := affinity(node.adnlId, c.selfID)
	if affinity >= uint(len(c.buckets)) {
		return
	}

	node.markPingSuccess()
	c.buckets[affinity].addNode(node, true)
}

// hasMatchingNode avoids revalidating the signature of a descriptor already
// accepted into the routing table. An inbound packet does not prove that an
// outbound query to this node will succeed.
func (c *Client) hasMatchingNode(id []byte, addr string, version int32) bool {
	if len(id) != ed25519.PublicKeySize || len(c.selfID) != ed25519.PublicKeySize {
		return false
	}

	affinity := affinity(id, c.selfID)
	if affinity >= uint(len(c.buckets)) {
		return false
	}
	bucket := c.buckets[affinity]
	if bucket == nil {
		return false
	}

	bucket.mx.RLock()
	defer bucket.mx.RUnlock()
	if node, _ := findNodeInList(bucket.active, id); node != nil {
		descriptor := node.descriptorSnapshot()
		return descriptor.node != nil && descriptor.addr == addr && descriptor.version == version
	}
	if node, _ := findNodeInList(bucket.backup, id); node != nil {
		descriptor := node.descriptorSnapshot()
		return descriptor.node != nil && descriptor.addr == addr && descriptor.version == version
	}

	return false
}

// FindNodes searches the DHT for nodes closest to keyID.
func (c *Client) FindNodes(ctx context.Context, keyID []byte) []*Node {
	if len(keyID) != len(nearestNodeID{}) {
		return nil
	}
	return exportDHTNodes(c.collectNearestNodes(ctx, keyID))
}

// CrawlNodes searches near keyID and continues querying discovered nodes up to maxQueries.
func (c *Client) CrawlNodes(ctx context.Context, keyID []byte, maxQueries int) []*Node {
	if len(keyID) != len(nearestNodeID{}) {
		return nil
	}
	return exportDHTNodes(c.crawlNearestNodes(ctx, keyID, maxQueries))
}

func exportDHTNodes(nearest []*dhtNode) []*Node {
	nodes := make([]*Node, 0, len(nearest))
	for _, node := range nearest {
		if exported := node.asNode(); exported != nil {
			nodes = append(nodes, exported)
		}
	}
	return nodes
}

func (c *Client) FindOverlayNodes(ctx context.Context, overlayKey []byte, continuation ...*Continuation) (*overlay.NodesList, *Continuation, error) {
	keyHash, err := tl.Hash(keys.PublicKeyOverlay{
		Key: overlayKey,
	})

	if err != nil {
		return nil, nil, fmt.Errorf("failed to get key for overlay: %w", err)
	}

	vv, cont, err := c.FindValue(ctx, &Key{
		ID:    keyHash,
		Name:  []byte("nodes"),
		Index: 0,
	}, continuation...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find dht key for overlay: %w", err)
	}

	var nodes overlay.NodesList
	_, err = tl.ParseNoCopy(&nodes, vv.Data, true)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse dht data for overlay nodes: %w", err)
	}
	return &nodes, cont, nil
}

func (c *Client) FindAddresses(ctx context.Context, key []byte) (*address.List, ed25519.PublicKey, error) {
	if len(key) != 32 {
		return nil, nil, fmt.Errorf("key should have 256 bits")
	}

	val, _, err := c.FindValue(ctx, &Key{
		ID:    key,
		Name:  []byte("address"),
		Index: 0,
	})
	if err != nil {
		return nil, nil, err
	}

	var list address.List
	_, err = tl.ParseNoCopy(&list, val.Data, true)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to parse address list: %w", err)
	}

	keyID, ok := val.KeyDescription.ID.(keys.PublicKeyED25519)
	if !ok {
		return nil, nil, fmt.Errorf("unsupported key type %T", val.KeyDescription.ID)
	}

	return &list, keyID.Key, nil
}

var ErrDHTValueIsNotFound = errors.New("value is not found")

func (c *Client) StoreAddress(
	ctx context.Context,
	addresses address.List,
	ttl time.Duration,
	ownerKey ed25519.PrivateKey,
) (storedCount int, adnlID []byte, err error) {
	for i, addr := range addresses.Addresses {
		if address.IsZero(addr) {
			return 0, nil, fmt.Errorf("address %d is zero", i)
		}
	}

	data, err := tl.Serialize(addresses, true)
	if err != nil {
		return 0, nil, err
	}

	id := keys.PublicKeyED25519{Key: ownerKey.Public().(ed25519.PublicKey)}
	adnlID, err = tl.Hash(id)
	if err != nil {
		return 0, nil, err
	}

	storedCount, _, err = c.Store(ctx, id, []byte("address"), 0, data, UpdateRuleSignature{}, ttl, ownerKey)
	return storedCount, adnlID, err
}

func (c *Client) StoreOverlayNodes(
	ctx context.Context,
	overlayKey []byte,
	nodes *overlay.NodesList,
	ttl time.Duration,
) (storedCount int, overlayID []byte, err error) {
	if nodes == nil || len(nodes.List) == 0 {
		return 0, nil, fmt.Errorf("0 nodes in list")
	}

	id := keys.PublicKeyOverlay{Key: overlayKey}
	overlayID, err = tl.Hash(id)
	if err != nil {
		return 0, nil, err
	}

	for i := range nodes.List {
		err := checkOverlayNode(&nodes.List[i], overlayID, c.networkID)
		if err != nil {
			return 0, nil, fmt.Errorf("untrusted overlay node in list: %w", err)
		}
	}

	data, err := tl.Serialize(nodes, true)
	if err != nil {
		return 0, nil, err
	}

	storedCount, _, err = c.Store(ctx, id, []byte("nodes"), 0, data, UpdateRuleOverlayNodes{}, ttl, nil)
	return storedCount, overlayID, err
}

func (c *Client) Store(
	ctx context.Context,
	id any,
	name []byte,
	index int32,
	value []byte,
	rule any,
	ttl time.Duration,
	ownerKey ed25519.PrivateKey,
) (storedCount int, idKey []byte, err error) {
	val, keyId, err := buildStoreValue(id, name, index, value, rule, ttl, ownerKey)
	if err != nil {
		return 0, nil, err
	}
	storedCount, err = c.storePreparedValue(ctx, &val, keyId)
	return storedCount, keyId, err
}

func (c *Client) storePreparedValue(ctx context.Context, val *Value, keyId []byte) (storedCount int, err error) {
	if val == nil {
		return 0, fmt.Errorf("nil value")
	}

	nearest := c.collectNearestNodesForStore(ctx, keyId)
	if err := ctx.Err(); err != nil {
		return 0, fmt.Errorf("nearest-node lookup: %w", err)
	}
	if len(nearest) == 0 {
		return 0, fmt.Errorf("no alive nodes found to store this key")
	}

	return c.storeValueToNodes(ctx, keyId, val, nearest)
}

func (c *Client) storeValueToNodes(ctx context.Context, keyId []byte, val *Value, nodes []*dhtNode) (storedCount int, err error) {
	payload, err := c.prepareStoreValuePayload(keyId, val)
	if err != nil {
		return 0, err
	}

	var wg sync.WaitGroup
	var stored int32

	for _, node := range nodes {
		if node == nil {
			continue
		}
		wg.Add(1)

		go func(n *dhtNode) {
			defer wg.Done()

			ctxStore, cancel := context.WithTimeout(ctx, queryTimeout)
			defer cancel()

			if err := n.storePayload(ctxStore, payload); err == nil {
				atomic.AddInt32(&stored, 1)
			}
		}(node)
	}
	wg.Wait()

	if stored == 0 {
		if err := ctx.Err(); err != nil {
			return 0, fmt.Errorf("store queries: %w", err)
		}
		return 0, fmt.Errorf("no alive nodes found to store this key")
	}

	return int(stored), nil
}

func (c *Client) prepareStoreValuePayload(keyId []byte, val *Value) ([]byte, error) {
	if err := checkValueWithNetworkID(keyId, val, c.networkID); err != nil {
		return nil, fmt.Errorf("corrupted value: %w", err)
	}

	payload, err := tl.Serialize(Store{
		Value: val,
	}, true)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize dht query: %w", err)
	}
	payload, err = c.applyQueryPrefix(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to wrap dht query: %w", err)
	}
	return payload, nil
}

func (c *Client) collectNearestNodes(ctx context.Context, keyId []byte) []*dhtNode {
	// Allow several fallback shortlists without letting a fast-failing table
	// drive an unbounded number of outbound queries in one lookup.
	return c.queryNearestNodes(ctx, keyId, c.k, c.k*2, c.k*8, true)
}

// Reserve one query timeout for sending Store after the nearest-node lookup.
func (c *Client) collectNearestNodesForStore(ctx context.Context, keyId []byte) []*dhtNode {
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) <= queryTimeout {
		return c.collectNearestNodes(ctx, keyId)
	}

	searchCtx, cancel := context.WithDeadline(ctx, deadline.Add(-queryTimeout))
	defer cancel()
	return c.collectNearestNodes(searchCtx, keyId)
}

func (c *Client) crawlNearestNodes(ctx context.Context, keyId []byte, maxQueries int) []*dhtNode {
	if maxQueries <= 0 {
		maxQueries = c.k
	} else if maxQueries > maxCrawlQueries {
		maxQueries = maxCrawlQueries
	}

	maxPending := maxQueries * 2
	if maxPending < c.k*2 {
		maxPending = c.k * 2
	}
	return c.queryNearestNodes(ctx, keyId, maxQueries, maxPending, maxQueries, false)
}

func (c *Client) queryNearestNodes(ctx context.Context, keyId []byte, resultLimit, maxPending, queryLimit int, returnWhenNearestComplete bool) []*dhtNode {
	if ctx.Err() != nil {
		return nil
	}

	baseActive := c.a
	if baseActive <= 0 {
		baseActive = 1
	}
	activeLimit := baseActive

	maxActive := activeLimit * 2
	if c.k > activeLimit && maxActive > c.k {
		maxActive = c.k
	}
	if maxActive < activeLimit {
		maxActive = activeLimit
	}

	attempts := make(map[nearestNodeID]uint8, maxPending)
	search := newNearestNodeSearch(keyId, resultLimit, maxPending)
	c.seedNearestNodeSearch(search)
	seedExhausted := false

	type queryResult struct {
		node    *dhtNode
		nodes   []*Node
		err     error
		attempt uint8
	}

	searchCtx, stopSearch := context.WithCancel(ctx)
	var queryWorkers sync.WaitGroup
	defer func() {
		stopSearch()
		queryWorkers.Wait()
	}()

	result := make(chan queryResult, maxActive)
	active := 0
	queries := 0

	launchQueries := func() {
		for active < activeLimit {
			if queryLimit > 0 && queries >= queryLimit {
				return
			}

			// Prefer untried routing entries to a second timeout against a
			// known unresponsive node. Refill only when the bounded shortlist
			// has no fresh candidate left.
			node := search.next(false)
			if node == nil && !seedExhausted {
				if c.seedNearestNodeSearch(search) == 0 {
					seedExhausted = true
				}
				node = search.next(false)
			}
			if node == nil {
				node = search.Next()
			}
			if node == nil {
				break
			}

			nodeID, ok := nearestNodeIDOf(node)
			if !ok {
				search.Finish(node, false)
				continue
			}
			if attempts[nodeID] >= retryableQueryAttempts {
				search.Finish(node, false)
				continue
			}
			attempts[nodeID]++
			attempt := attempts[nodeID]
			active++
			queries++
			queryNode := node
			queryAttempt := attempt

			queryWorkers.Go(func() {
				ctxQuery, cancel := context.WithTimeout(searchCtx, queryTimeout)
				defer cancel()

				nodes, err := queryNode.findNodes(ctxQuery, keyId, int32(c.k))
				select {
				case result <- queryResult{node: queryNode, nodes: nodes, err: err, attempt: queryAttempt}:
				case <-searchCtx.Done():
				}
			})
		}
	}

	growActive := func() {
		if activeLimit >= maxActive {
			return
		}
		activeLimit += baseActive
		if activeLimit > maxActive {
			activeLimit = maxActive
		}
	}

	stopTimer := func(timer *time.Timer) {
		if timer == nil {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}

	for {
		launchQueries()
		if returnWhenNearestComplete && search.CanReturn() {
			if !seedExhausted && c.seedNearestNodeSearch(search) == 0 {
				seedExhausted = true
			}
			if !search.CanReturn() {
				continue
			}
			stopSearch()
			return search.Results()
		}
		if active == 0 {
			break
		}

		var hedge *time.Timer
		var hedgeChan <-chan time.Time
		if activeLimit < maxActive {
			hedge = time.NewTimer(lookupHedgeDelay)
			hedgeChan = hedge.C
		}

		select {
		case res := <-result:
			stopTimer(hedge)
			active--

			if res.err != nil {
				if errors.Is(res.err, context.DeadlineExceeded) && res.attempt < retryableQueryAttempts {
					search.Retry(res.node)
				} else {
					search.Finish(res.node, false)
				}
			} else {
				search.Finish(res.node, true)
				c.markNodeReady(res.node)
				for _, newN := range res.nodes {
					if an, err := c.addValidatedNode(newN); err == nil {
						search.Add(an)
					}
				}
			}

			if search.ResultCount()+active < search.k && search.k > maxActive {
				growActive()
			}
		case <-hedgeChan:
			growActive()
		case <-ctx.Done():
			stopTimer(hedge)
			stopSearch()
			return search.Results()
		}
	}
	return search.Results()
}

func (c *Client) seedNearestNodeSearch(search *nearestNodeSearch) int {
	seed := newNearestNodeSeed(search.keyID, search.maxPending)
	consider := func(node *dhtNode) {
		if id, ok := nearestNodeIDOf(node); ok {
			if _, known := search.known[id]; !known {
				seed.Consider(node)
			}
		}
	}
	for i := 255; i >= 0; i-- {
		c.buckets[i].rangeNodes(consider)
	}
	nodes := seed.Sorted()
	for _, node := range nodes {
		search.Add(node)
	}
	return len(nodes)
}

type nearestNodeState uint8

const (
	nearestNodePending nearestNodeState = iota
	nearestNodeDeferred
	nearestNodeInFlight
	nearestNodeDone
)

type nearestNodeItem struct {
	id     nearestNodeID
	node   *dhtNode
	state  nearestNodeState
	retry  bool
	result bool
}

type nearestNodeID [32]byte

type nearestNodeSearch struct {
	keyID      []byte
	k          int
	maxPending int
	items      []*nearestNodeItem
	itemArena  []nearestNodeItem
	nextArena  int
	known      map[nearestNodeID]struct{}
	byID       map[nearestNodeID]*nearestNodeItem
	results    []*nearestNodeItem
}

func newNearestNodeSearch(keyID []byte, k, maxPending int) *nearestNodeSearch {
	if maxPending < k {
		maxPending = k
	}
	return &nearestNodeSearch{
		keyID:      keyID,
		k:          k,
		maxPending: maxPending,
		items:      make([]*nearestNodeItem, 0, maxPending),
		itemArena:  make([]nearestNodeItem, maxPending),
		known:      make(map[nearestNodeID]struct{}, maxPending),
		byID:       make(map[nearestNodeID]*nearestNodeItem, maxPending),
		results:    make([]*nearestNodeItem, 0, k),
	}
}

func (s *nearestNodeSearch) Add(node *dhtNode) bool {
	id, ok := nearestNodeIDOf(node)
	if !ok {
		return false
	}
	if _, ok := s.known[id]; ok {
		return false
	}

	item := s.newItem(id, node)
	s.known[id] = struct{}{}
	s.byID[id] = item
	s.insertItem(item)
	s.rebalancePending()
	return true
}

// addSeed installs the already bounded and sorted initial candidate set. Routing
// table entries are unique by ADNL ID, so candidates rejected by the seed heap
// do not need to occupy the per-query duplicate map.
func (s *nearestNodeSearch) addSeed(nodes []*dhtNode) {
	for _, node := range nodes {
		id, ok := nearestNodeIDOf(node)
		if !ok {
			continue
		}
		if _, exists := s.known[id]; exists {
			continue
		}
		item := s.newItem(id, node)
		s.known[id] = struct{}{}
		s.byID[id] = item
		s.items = append(s.items, item)
	}
	s.rebalancePending()
}

func (s *nearestNodeSearch) newItem(id nearestNodeID, node *dhtNode) *nearestNodeItem {
	var item *nearestNodeItem
	if s.nextArena < len(s.itemArena) {
		item = &s.itemArena[s.nextArena]
		s.nextArena++
	} else {
		// Discovered nodes can outlive or exceed the bounded seed arena while
		// requests are in flight. Allocate only for that incremental case.
		item = &nearestNodeItem{}
	}
	*item = nearestNodeItem{id: id, node: node, state: nearestNodePending}
	return item
}

func (s *nearestNodeSearch) Next() *dhtNode {
	if node := s.next(false); node != nil {
		return node
	}
	return s.next(true)
}

func (s *nearestNodeSearch) next(retry bool) *dhtNode {
	worst := s.worstResult()
	for _, item := range s.items {
		if item.state != nearestNodePending {
			continue
		}
		if item.retry != retry {
			continue
		}
		if worst != nil && !xorDistanceLess(s.keyID, item.node.adnlId, worst.node.adnlId) {
			return nil
		}
		item.state = nearestNodeInFlight
		return item.node
	}
	return nil
}

func (s *nearestNodeSearch) Retry(node *dhtNode) {
	item := s.item(node)
	if item == nil || item.result {
		return
	}
	item.state = nearestNodePending
	item.retry = true
	s.rebalancePending()
}

func (s *nearestNodeSearch) Finish(node *dhtNode, success bool) {
	item := s.item(node)
	if item == nil {
		return
	}
	s.removeItem(item)
	item.state = nearestNodeDone
	s.rebalancePending()
	if !success || item.result || s.k <= 0 {
		return
	}

	item.result = true
	index := sort.Search(len(s.results), func(i int) bool {
		return nearestNodeItemLess(s.keyID, item, s.results[i])
	})
	s.results = append(s.results, nil)
	copy(s.results[index+1:], s.results[index:])
	s.results[index] = item
	if len(s.results) > s.k {
		s.results[len(s.results)-1] = nil
		s.results = s.results[:s.k]
	}
}

func (s *nearestNodeSearch) Results() []*dhtNode {
	res := make([]*dhtNode, 0, len(s.results))
	for _, item := range s.results {
		if item != nil && item.node != nil {
			res = append(res, item.node)
		}
	}
	return res
}

func (s *nearestNodeSearch) ResultCount() int {
	return len(s.results)
}

func (s *nearestNodeSearch) CanReturn() bool {
	worst := s.worstResult()
	if worst == nil {
		return false
	}

	for _, item := range s.items {
		if item.state == nearestNodePending || item.state == nearestNodeDeferred || item.state == nearestNodeInFlight {
			return !xorDistanceLess(s.keyID, item.node.adnlId, worst.node.adnlId)
		}
	}
	return true
}

func (s *nearestNodeSearch) item(node *dhtNode) *nearestNodeItem {
	if node == nil {
		return nil
	}
	id, ok := nearestNodeIDOf(node)
	if !ok {
		return nil
	}
	return s.byID[id]
}

func (s *nearestNodeSearch) worstResult() *nearestNodeItem {
	if len(s.results) < s.k {
		return nil
	}
	return s.results[len(s.results)-1]
}

func (s *nearestNodeSearch) rebalancePending() {
	slots := s.maxPending
	for _, retry := range [...]bool{false, true} {
		for _, item := range s.items {
			if (item.state != nearestNodePending && item.state != nearestNodeDeferred) || item.retry != retry {
				continue
			}
			item.state = nearestNodeDeferred
			if slots > 0 {
				item.state = nearestNodePending
				slots--
			}
		}
	}
}

func (s *nearestNodeSearch) insertItem(item *nearestNodeItem) {
	index := sort.Search(len(s.items), func(i int) bool {
		return nearestNodeItemLess(s.keyID, item, s.items[i])
	})
	s.items = append(s.items, nil)
	copy(s.items[index+1:], s.items[index:])
	s.items[index] = item
}

func (s *nearestNodeSearch) removeItem(item *nearestNodeItem) {
	for i, candidate := range s.items {
		if candidate == item {
			s.dropItemAt(i)
			return
		}
	}
}

func (s *nearestNodeSearch) dropItemAt(index int) {
	item := s.items[index]
	delete(s.byID, item.id)
	copy(s.items[index:], s.items[index+1:])
	s.items[len(s.items)-1] = nil
	s.items = s.items[:len(s.items)-1]
}

func nearestNodeIDOf(node *dhtNode) (nearestNodeID, bool) {
	var id nearestNodeID
	if node == nil || len(node.adnlId) != len(id) {
		return id, false
	}
	copy(id[:], node.adnlId)
	return id, true
}

func nearestNodeItemLess(keyID []byte, left, right *nearestNodeItem) bool {
	if left == nil || left.node == nil {
		return false
	}
	if right == nil || right.node == nil {
		return true
	}
	if xorDistanceLess(keyID, left.node.adnlId, right.node.adnlId) {
		return true
	}
	if xorDistanceLess(keyID, right.node.adnlId, left.node.adnlId) {
		return false
	}
	return bytes.Compare(left.id[:], right.id[:]) < 0
}

// nearestNodeSeed is a bounded max-heap. Its root is the farthest retained
// candidate, so scanning the complete routing table costs O(R log P) while
// memory remains O(P), where P is maxPending.
type nearestNodeSeed struct {
	keyID []byte
	limit int
	nodes []*dhtNode
}

func newNearestNodeSeed(keyID []byte, limit int) *nearestNodeSeed {
	if limit < 0 {
		limit = 0
	}
	return &nearestNodeSeed{
		keyID: keyID,
		limit: limit,
		nodes: make([]*dhtNode, 0, limit),
	}
}

func (s *nearestNodeSeed) Consider(node *dhtNode) {
	if node == nil || len(node.adnlId) != len(nearestNodeID{}) || s.limit == 0 {
		return
	}
	if len(s.nodes) < s.limit {
		s.nodes = append(s.nodes, node)
		s.siftUp(len(s.nodes) - 1)
		return
	}
	if !nearestNodeLess(s.keyID, node, s.nodes[0]) {
		return
	}
	s.nodes[0] = node
	s.siftDown(0)
}

func (s *nearestNodeSeed) Sorted() []*dhtNode {
	sort.Slice(s.nodes, func(i, j int) bool {
		return nearestNodeLess(s.keyID, s.nodes[i], s.nodes[j])
	})
	return s.nodes
}

func (s *nearestNodeSeed) siftUp(index int) {
	for index > 0 {
		parent := (index - 1) / 2
		if !s.farther(index, parent) {
			return
		}
		s.nodes[index], s.nodes[parent] = s.nodes[parent], s.nodes[index]
		index = parent
	}
}

func (s *nearestNodeSeed) siftDown(index int) {
	for {
		left := index*2 + 1
		if left >= len(s.nodes) {
			return
		}
		farthest := left
		right := left + 1
		if right < len(s.nodes) && s.farther(right, left) {
			farthest = right
		}
		if !s.farther(farthest, index) {
			return
		}
		s.nodes[index], s.nodes[farthest] = s.nodes[farthest], s.nodes[index]
		index = farthest
	}
}

func (s *nearestNodeSeed) farther(left, right int) bool {
	return nearestNodeLess(s.keyID, s.nodes[right], s.nodes[left])
}

func nearestNodeLess(keyID []byte, left, right *dhtNode) bool {
	if left == nil {
		return false
	}
	if right == nil {
		return true
	}
	if xorDistanceLess(keyID, left.adnlId, right.adnlId) {
		return true
	}
	if xorDistanceLess(keyID, right.adnlId, left.adnlId) {
		return false
	}
	return bytes.Compare(left.adnlId, right.adnlId) < 0
}

func buildStoreValue(
	id any,
	name []byte,
	index int32,
	value []byte,
	rule any,
	ttl time.Duration,
	ownerKey ed25519.PrivateKey,
) (Value, []byte, error) {
	if err := checkValuePublicKey(id); err != nil {
		return Value{}, nil, err
	}
	if err := checkValueUpdateRule(rule); err != nil {
		return Value{}, nil, err
	}

	idKey, err := tl.Hash(id)
	if err != nil {
		return Value{}, nil, err
	}

	val := Value{
		KeyDescription: KeyDescription{
			Key: Key{
				ID:    idKey,
				Name:  name,
				Index: index,
			},
			ID:         id,
			UpdateRule: rule,
		},
		Data: value,
		TTL:  int32(time.Now().Add(ttl).Unix()),
	}

	switch rule.(type) {
	case UpdateRuleSignature:
		if len(ownerKey) != ed25519.PrivateKeySize {
			return Value{}, nil, fmt.Errorf("invalid ed25519 private key")
		}
		val.KeyDescription.Signature, err = signTL(val.KeyDescription, ownerKey)
		if err != nil {
			return Value{}, nil, fmt.Errorf("failed to sign key description: %w", err)
		}
		val.Signature, err = signTL(val, ownerKey)
		if err != nil {
			return Value{}, nil, fmt.Errorf("failed to sign value: %w", err)
		}
	}

	keyId, err := tl.Hash(val.KeyDescription.Key)
	if err != nil {
		return Value{}, nil, err
	}
	if err = checkValue(keyId, &val); err != nil {
		return Value{}, nil, err
	}
	return val, keyId, nil
}

func signTL(obj tl.Serializable, key ed25519.PrivateKey) ([]byte, error) {
	data, err := tl.Serialize(obj, true)
	if err != nil {
		return nil, err
	}
	return ed25519.Sign(key, data), nil
}

type foundResult struct {
	value *Value
	node  *dhtNode
}

// FindValue attempts to retrieve a value from the DHT based on the given key.
func (c *Client) FindValue(ctx context.Context, key *Key, continuation ...*Continuation) (*Value, *Continuation, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	id, keyErr := tl.Hash(key)
	if keyErr != nil {
		return nil, nil, keyErr
	}

	plist := c.buildPriorityList(id)
	cont := &Continuation{}
	if len(continuation) > 0 && continuation[0] != nil {
		cont = continuation[0]
		for _, n := range cont.checkedNodes {
			plist.MarkUsed(n, true)
		}
	}

	threadCtx, stopThreads := context.WithCancel(ctx)
	threads := max(1, c.a)
	result := make(chan foundResult, 1)
	attempts := make(map[nearestNodeID]uint8, threads)

	cond := sync.NewCond(&sync.Mutex{})
	waitingThreads := 0
	stopped := false
	var workers sync.WaitGroup

	stopWorkers := func() {
		stopThreads()
		cond.L.Lock()
		stopped = true
		cond.Broadcast()
		cond.L.Unlock()
		workers.Wait()
	}
	defer stopWorkers()

	launchWorker := func() {
		for {
			cond.L.Lock()
			var node *dhtNode
			for {
				if stopped {
					cond.L.Unlock()
					return
				}
				node, _ = plist.Get()
				if node != nil {
					break
				}

				waitingThreads++
				if waitingThreads == threads {
					stopped = true
					cond.Broadcast()
					cond.L.Unlock()
					select {
					case result <- foundResult{}:
					case <-threadCtx.Done():
					}
					return
				}

				cond.Wait()
				waitingThreads--
			}
			cond.L.Unlock()

			nodeID, ok := nearestNodeIDOf(node)
			if !ok {
				continue
			}
			cond.L.Lock()
			attempts[nodeID]++
			attempt := attempts[nodeID]
			cond.L.Unlock()

			findCtx, cancel := context.WithTimeout(threadCtx, queryTimeout)
			val, err := node.findValue(findCtx, id, int32(c.k))
			cancel()
			if err != nil {
				if errors.Is(err, context.DeadlineExceeded) && attempt < retryableQueryAttempts {
					plist.MarkUsed(node, false)
					cond.L.Lock()
					if !stopped {
						cond.Broadcast()
					}
					cond.L.Unlock()
				}
				continue
			}
			c.markNodeReady(node)

			switch v := val.(type) {
			case *Value:
				shouldSend := false
				cond.L.Lock()
				if !stopped {
					stopped = true
					shouldSend = true
					cond.Broadcast()
				}
				cond.L.Unlock()
				if shouldSend {
					select {
					case result <- foundResult{value: v, node: node}:
					case <-threadCtx.Done():
					}
				}
				return
			case []*Node:
				added := false
				for _, n := range v {
					if newNode, err := c.addValidatedNode(n); err == nil {
						added = plist.Add(newNode) || added
					}
				}
				if !added && attempt < retryableQueryAttempts {
					plist.MarkUsed(node, false)
				}

				cond.L.Lock()
				if added {
					cond.Broadcast()
				} else if attempt < retryableQueryAttempts && !stopped {
					cond.Broadcast()
				}
				cond.L.Unlock()
			}
		}
	}

	for i := 0; i < threads; i++ {
		workers.Go(launchWorker)
	}

	select {
	case <-ctx.Done():
		cond.L.Lock()
		if !stopped {
			stopped = true
			cond.Broadcast()
		}
		cond.L.Unlock()
		return nil, nil, ctx.Err()
	case val := <-result:
		if val.value == nil {
			return nil, cont, ErrDHTValueIsNotFound
		}

		cont.checkedNodes = append(cont.checkedNodes, val.node)
		return val.value, cont, nil
	}
}

func (c *Client) buildPriorityList(id []byte) *priorityList {
	goodLimit := c.k + c.k/2
	goodSeed := newNearestNodeSeed(id, goodLimit)
	badSeed := newNearestNodeSeed(id, c.k/2)

	for i := 255; i >= 0; i-- {
		c.buckets[i].rangeNodes(func(node *dhtNode) {
			if node == nil {
				return
			}

			if atomic.LoadInt32(&node.badScore) == 0 {
				goodSeed.Consider(node)
			} else {
				badSeed.Consider(node)
			}
		})
	}

	// Preserve the previous health policy: consider the nearest K+K/2 healthy
	// nodes and up to K/2 unhealthy nodes, then keep the nearest K+K/2 overall.
	plist := newPriorityList(goodLimit, id)
	plist.addSeed(goodSeed.Sorted())
	plist.addSeed(badSeed.Sorted())
	return plist
}

package dht

import (
	"sort"
	"sync"
)

// priorityList maintains a fixed-size list of nodes ordered by exact XOR
// distance to a target ID. It is safe for concurrent use.
type priorityList struct {
	maxLen   int
	targetID []byte
	items    []*nodePriority
	storage  []nodePriority
	byID     map[nearestNodeID]*nodePriority
	mu       sync.Mutex
}

// nodePriority holds a node reference along with its computed priority.
type nodePriority struct {
	id       nearestNodeID
	node     *dhtNode
	priority int
	used     bool
}

// newPriorityList constructs a new priorityList with the given capacity and target ID.
func newPriorityList(maxLen int, targetID []byte) *priorityList {
	return &priorityList{
		maxLen:   maxLen,
		targetID: targetID,
		items:    make([]*nodePriority, 0, maxLen),
		storage:  make([]nodePriority, 0, maxLen),
		byID:     make(map[nearestNodeID]*nodePriority, maxLen),
	}
}

// Add inserts a previously unknown node. It returns true if the bounded list changed.
func (p *priorityList) Add(node *dhtNode) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.addLocked(node)
}

func (p *priorityList) addLocked(node *dhtNode) bool {
	id, ok := nearestNodeIDOf(node)
	if !ok || p.maxLen <= 0 {
		return false
	}
	if _, exists := p.byID[id]; exists {
		return false
	}

	// The list is intentionally small (K + K/2), so a binary search plus a
	// contiguous insert is faster and allocates less than sorting after every
	// routing-table candidate. Ordering uses the complete XOR distance; affinity
	// alone cannot deterministically order nodes that share a prefix length.
	index := sort.Search(len(p.items), func(i int) bool {
		return nearestNodeLess(p.targetID, node, p.items[i].node)
	})
	if len(p.items) == p.maxLen && index == len(p.items) {
		return false
	}

	value := nodePriority{
		id:       id,
		node:     node,
		priority: int(affinity(node.adnlId, p.targetID)),
	}
	if len(p.items) < p.maxLen {
		// Keep item storage contiguous so building a request-local priority list
		// does not allocate one object per retained routing node. Its capacity is
		// fixed, therefore pointers remain stable for the lifetime of the list.
		p.storage = append(p.storage, value)
		item := &p.storage[len(p.storage)-1]
		p.items = append(p.items, nil)
		copy(p.items[index+1:], p.items[index:])
		p.items[index] = item
		p.byID[id] = item
		return true
	}

	// Reuse the evicted item's fixed storage after the list reaches capacity.
	// Workers retain only *dhtNode, never *nodePriority, so this cannot alias an
	// in-flight query's state.
	last := len(p.items) - 1
	item := p.items[last]
	delete(p.byID, item.id)
	copy(p.items[index+1:], p.items[index:last])
	*item = value
	p.items[index] = item
	p.byID[id] = item
	return true
}

func (p *priorityList) addSeed(nodes []*dhtNode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, node := range nodes {
		p.addLocked(node)
	}
}

// Get returns the next unused node and its priority, marking it used.
// Returns (nil,0) if all nodes are used.
func (p *priorityList) Get() (*dhtNode, int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, np := range p.items {
		if !np.used {
			np.used = true
			return np.node, np.priority
		}
	}
	return nil, 0
}

func (p *priorityList) GetBestAffinity() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.items) == 0 {
		return 0
	}
	return p.items[0].priority
}

// Len reports the current number of items in the list.
func (p *priorityList) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.items)
}

func (p *priorityList) Items() []*dhtNode {
	p.mu.Lock()
	defer p.mu.Unlock()

	items := make([]*dhtNode, 0, len(p.items))
	for _, item := range p.items {
		if item != nil && item.node != nil {
			items = append(items, item.node)
		}
	}
	return items
}

// MarkUsed sets or clears the used flag for a given node, adding it if absent.
func (p *priorityList) MarkUsed(node *dhtNode, used bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id, ok := nearestNodeIDOf(node)
	if !ok {
		return
	}
	item := p.byID[id]
	if item == nil {
		p.addLocked(node)
		item = p.byID[id]
	}
	if item != nil {
		item.used = used
	}
}

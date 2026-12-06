package clusters

import (
	"errors"
	"sync"
)

type Cluster struct {
	mu        sync.RWMutex
	localNode Node
	nodes     map[string]Node
	active    map[string]bool
	ring      *HashRing
	votes     map[string]map[string]struct{}
	quorum    int
}

func (c *Cluster) LocalNode() Node {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.localNode
}

func NewCluster(localNode Node, peers []Node, virtualNodes int) (*Cluster, error) {
	if localNode.ID == "" || localNode.Address == "" {
		return nil, errors.New("invalid local node")
	}

	cluster := &Cluster{
		localNode: localNode,
		nodes:     make(map[string]Node),
		active:    make(map[string]bool),
		ring:      NewHashRing(virtualNodes),
		votes:     make(map[string]map[string]struct{}),
		quorum:    (len(peers)+1)/2 + 1,
	}

	allNodes := append([]Node{localNode}, peers...)

	for _, node := range allNodes {
		if node.ID == "" || node.Address == "" {
			return nil, errors.New("invalid node configuration")
		}

		if _, exists := cluster.nodes[node.ID]; exists {
			return nil, errors.New("duplicate node ID")
		}

		if !cluster.ring.AddNode(node.ID) {
			return nil, errors.New("failed to add node to hash ring")
		}

		cluster.nodes[node.ID] = node
		cluster.active[node.ID] = true
	}

	return cluster, nil
}

func (c *Cluster) GetNode(key string) (Node, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	nodeID := c.ring.GetNode(key)

	node, exists := c.nodes[nodeID]

	return node, exists && c.active[nodeID]
}

func (c *Cluster) GetNodesForKey(key string, count int) []Node {
	c.mu.RLock()
	defer c.mu.RUnlock()

	nodeIDs := c.ring.GetNodes(key, count)

	selectedNodes := make([]Node, 0, len(nodeIDs))

	for _, nodeID := range nodeIDs {
		node, exists := c.nodes[nodeID]

		if exists && c.active[nodeID] {
			selectedNodes = append(selectedNodes, node)
		}
	}

	return selectedNodes
}

// SetNodeActive updates a node's membership status and hash-ring membership.
func (c *Cluster) SetNodeActive(nodeID string, isActive bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.nodes[nodeID]; !exists {
		return false
	}

	if c.active[nodeID] == isActive {
		return true
	}

	if isActive {
		if !c.ring.AddNode(nodeID) {
			return false
		}
	} else {
		if !c.ring.RemoveNode(nodeID) {
			return false
		}
	}

	c.active[nodeID] = isActive

	return true
}

// IsNodeActive reports whether a configured node is currently active.
func (c *Cluster) IsNodeActive(nodeID string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.active[nodeID]
}

// GetActiveNodes returns the currently active nodes.
func (c *Cluster) GetActiveNodes() []Node {
	c.mu.RLock()
	defer c.mu.RUnlock()

	activeNodes := make([]Node, 0, len(c.active))

	for nodeID, isActive := range c.active {
		if isActive {
			activeNodes = append(activeNodes, c.nodes[nodeID])
		}
	}

	return activeNodes
}

func (c *Cluster) RecordFailureVote(
	nodeID string,
	voterID string,
) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Both nodes must belong to the configured cluster.
	if _, exists := c.nodes[nodeID]; !exists {
		return false
	}

	if _, exists := c.nodes[voterID]; !exists {
		return false
	}

	// A node cannot vote for its own failure.
	if nodeID == voterID {
		return false
	}

	// Only active nodes can vote.
	if !c.active[voterID] {
		return false
	}

	// Never remove this process's own node from its ring.
	if nodeID == c.localNode.ID {
		return false
	}

	// Initialize the vote collection for this failed node.
	if _, exists := c.votes[nodeID]; !exists {
		c.votes[nodeID] = make(map[string]struct{})
	}

	// A map prevents duplicate votes.
	c.votes[nodeID][voterID] = struct{}{}

	// Wait until a majority has voted.
	if len(c.votes[nodeID]) < c.quorum {
		return false
	}

	// Already inactive.
	if !c.active[nodeID] {
		return true
	}

	// Remove the failed node from the hash ring.
	if !c.ring.RemoveNode(nodeID) {
		return false
	}

	c.active[nodeID] = false

	return true
}

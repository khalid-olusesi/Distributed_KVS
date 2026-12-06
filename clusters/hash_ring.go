package clusters

import (
	"fmt"
	"hash/crc32"
	"sort"
	"sync"
)

type HashRing struct {
	mu           sync.RWMutex
	positions    []uint32
	nodes        map[uint32]string
	virtualNodes int
	members      map[string]struct{}
}

func NewHashRing(virtualNodes int) *HashRing {
	return &HashRing{
		nodes:        make(map[uint32]string),
		members:      make(map[string]struct{}),
		virtualNodes: virtualNodes,
	}
}

func generateHash(value string) uint32 {
	return crc32.ChecksumIEEE([]byte(value))
}

func (h *HashRing) AddNode(nodeID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	if nodeID == "" || h.virtualNodes <= 0 {
		return false
	}

	if _, exists := h.members[nodeID]; exists {
		return false
	}

	newPositions := make([]uint32, 0, h.virtualNodes)
	seen := make(map[uint32]struct{}, h.virtualNodes)

	// Calculate and validate all virtual node positions first.
	for i := 0; i < h.virtualNodes; i++ {
		virtualNodeID := fmt.Sprintf("%s#%d", nodeID, i)
		hashPosition := generateHash(virtualNodeID)

		if _, exists := h.nodes[hashPosition]; exists {
			return false
		}

		if _, exists := seen[hashPosition]; exists {
			return false
		}

		seen[hashPosition] = struct{}{}
		newPositions = append(newPositions, hashPosition)
	}

	// Insert the validated virtual nodes.
	for _, hashPosition := range newPositions {
		h.nodes[hashPosition] = nodeID

		index := sort.Search(len(h.positions), func(i int) bool {
			return h.positions[i] >= hashPosition
		})

		h.positions = append(h.positions, 0)
		copy(h.positions[index+1:], h.positions[index:])
		h.positions[index] = hashPosition
	}

	h.members[nodeID] = struct{}{}

	return true
}

func (h *HashRing) GetNode(key string) string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if len(h.positions) == 0 {
		return ""
	}

	hashPosition := generateHash(key)

	index := sort.Search(len(h.positions), func(i int) bool {
		return h.positions[i] >= hashPosition
	})

	if index == len(h.positions) {
		index = 0
	}

	return h.nodes[h.positions[index]]
}

func (h *HashRing) RemoveNode(nodeID string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	if _, exists := h.members[nodeID]; !exists {
		return false
	}

	for i := 0; i < h.virtualNodes; i++ {
		virtualNodeID := fmt.Sprintf("%s#%d", nodeID, i)
		hashPosition := generateHash(virtualNodeID)

		index := sort.Search(len(h.positions), func(i int) bool {
			return h.positions[i] >= hashPosition
		})

		if index < len(h.positions) && h.positions[index] == hashPosition {
			h.positions = append(
				h.positions[:index],
				h.positions[index+1:]...,
			)
		}

		delete(h.nodes, hashPosition)
	}

	delete(h.members, nodeID)

	return true
}

func (h *HashRing) GetNodes(key string, count int) []string {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if len(h.positions) == 0 || count <= 0 {
		return nil
	}

	if count > len(h.members) {
		count = len(h.members)
	}

	hashPosition := generateHash(key)

	index := sort.Search(len(h.positions), func(i int) bool {
		return h.positions[i] >= hashPosition
	})

	if index == len(h.positions) {
		index = 0
	}

	selectedNodes := make([]string, 0, count)
	seen := make(map[string]struct{})

	for i := 0; i < len(h.positions) && len(selectedNodes) < count; i++ {
		position := h.positions[(index+i)%len(h.positions)]
		nodeID := h.nodes[position]

		if _, exists := seen[nodeID]; exists {
			continue
		}

		seen[nodeID] = struct{}{}
		selectedNodes = append(selectedNodes, nodeID)
	}

	return selectedNodes
}

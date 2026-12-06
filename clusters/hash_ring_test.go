package clusters

import (
	"fmt"
	"sync"
	"testing"
)

func TestAddNode(t *testing.T) {
	ring := NewHashRing(3)
	added := ring.AddNode("node-1")
	if !added {
		t.Fatal("expected node to be added successfully")
	}
}

func TestAddDuplicateNode(t *testing.T) {
	ring := NewHashRing(3)

	first := ring.AddNode("node-1")
	second := ring.AddNode("node-1")

	if !first {
		t.Fatal("expected first node addition to succeed")
	}

	if second {
		t.Fatal("expected duplicate node addition to fail")
	}
}

func TestGetNode(t *testing.T) {
	ring := NewHashRing(3)

	ring.AddNode("node-1")
	ring.AddNode("node-2")

	node := ring.GetNode("user-123")

	if node == "" {
		t.Fatal("expected a node to be returned")
	}

	if node != "node-1" && node != "node-2" {
		t.Fatalf("unexpected node returned: %s", node)
	}
}
func TestRemoveNode(t *testing.T) {
	ring := NewHashRing(3)

	ring.AddNode("node-1")
	ring.AddNode("node-2")

	removed := ring.RemoveNode("node-1")

	if !removed {
		t.Fatal("expected node to be removed successfully")
	}

	// Verify that node-1 no longer owns any keys.
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key-%d", i)
		node := ring.GetNode(key)

		if node == "node-1" {
			t.Fatalf("removed node still owns key: %s", key)
		}
	}
}

func TestEmptyRing(t *testing.T) {
	ring := NewHashRing(3)

	node := ring.GetNode("user-123")

	if node != "" {
		t.Fatalf("expected empty string, got %s", node)
	}
}

func TestKeyDistribution(t *testing.T) {
	ring := NewHashRing(1000)

	ring.AddNode("node-1")
	ring.AddNode("node-2")
	ring.AddNode("node-3")

	distribution := make(map[string]int)
	totalKeys := 10000

	// Distribute keys across the hash ring.
	for i := 0; i < totalKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		node := ring.GetNode(key)

		distribution[node]++
	}

	// Verify that all three nodes received keys.
	if len(distribution) != 3 {
		t.Fatalf("expected 3 nodes to receive keys, got %d", len(distribution))
	}

	// Find the highest and lowest key counts.
	highest := 0
	lowest := totalKeys

	for _, count := range distribution {
		if count > highest {
			highest = count
		}

		if count < lowest {
			lowest = count
		}
	}

	// Calculate the percentage spread.
	spread := float64(highest-lowest) / float64(totalKeys) * 100

	if spread > 10 {
		t.Fatalf("key distribution imbalance too high: %.2f%%", spread)
	}

	// Display distribution results.
	for node, count := range distribution {
		percentage := float64(count) / float64(totalKeys) * 100
		t.Logf("%s: %d keys (%.2f%%)", node, count, percentage)
	}
}
func TestKeyMovementOnAdd(t *testing.T) {
	ring := NewHashRing(1000)

	ring.AddNode("node-1")
	ring.AddNode("node-2")
	ring.AddNode("node-3")

	totalKeys := 10000

	before := make(map[string]string)

	for i := 0; i < totalKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		before[key] = ring.GetNode(key)
	}

	ring.AddNode("node-4")

	movedKeys := 0

	for key, oldNode := range before {
		newNode := ring.GetNode(key)

		if oldNode != newNode {
			movedKeys++
		}
	}

	movement := float64(movedKeys) / float64(totalKeys) * 100

	expectedMovement := 25.0
	tolerance := 5.0

	if movement > expectedMovement+tolerance {
		t.Fatalf(
			"key movement exceeded expected limit: got %.2f%%, maximum %.2f%%",
			movement,
			expectedMovement+tolerance,
		)
	}

	t.Logf("Total keys: %d", totalKeys)
	t.Logf("Moved keys: %d", movedKeys)
	t.Logf("Movement: %.2f%%", movement)
}

func TestKeyMovementOnRemove(t *testing.T) {
	ring := NewHashRing(1000)

	ring.AddNode("node-1")
	ring.AddNode("node-2")
	ring.AddNode("node-3")
	ring.AddNode("node-4")

	totalKeys := 10000

	before := make(map[string]string)

	for i := 0; i < totalKeys; i++ {
		key := fmt.Sprintf("key-%d", i)
		before[key] = ring.GetNode(key)
	}

	ring.RemoveNode("node-4")

	movedKeys := 0

	for key, oldNode := range before {
		newNode := ring.GetNode(key)

		if oldNode != newNode {
			movedKeys++
		}
	}

	movement := float64(movedKeys) / float64(totalKeys) * 100

	expectedMovement := 25.0
	tolerance := 5.0

	if movement > expectedMovement+tolerance {
		t.Fatalf(
			"key movement exceeded expected limit: got %.2f%%, maximum %.2f%%",
			movement,
			expectedMovement+tolerance,
		)
	}

	t.Logf("Total keys: %d", totalKeys)
	t.Logf("Moved keys: %d", movedKeys)
	t.Logf("Movement: %.2f%%", movement)
}

func TestConcurrentAccess(t *testing.T) {
	ring := NewHashRing(100)

	ring.AddNode("node-1")
	ring.AddNode("node-2")
	ring.AddNode("node-3")

	var wg sync.WaitGroup

	// Start concurrent readers.
	for i := 0; i < 10; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			for j := 0; j < 1000; j++ {
				key := fmt.Sprintf("user-%d", j)
				node := ring.GetNode(key)

				if node == "" {
					t.Errorf("reader %d: expected a node for key %s", id, key)
				}
			}
		}(i)
	}

	// Start concurrent writers.
	for i := 0; i < 3; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			nodeID := fmt.Sprintf("dynamic-node-%d", id)

			for j := 0; j < 100; j++ {
				added := ring.AddNode(nodeID)

				if !added {
					t.Errorf("failed to add node: %s", nodeID)
					return
				}

				removed := ring.RemoveNode(nodeID)

				if !removed {
					t.Errorf("failed to remove node: %s", nodeID)
					return
				}
			}
		}(i)
	}

	wg.Wait()
}

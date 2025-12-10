// pkg/reshard/hypergraph.go
// Hypergraph data structure for shard redistribution.
//
// In our model:
// - Vertices = Account IDs (data items)
// - Hyperedges = Transactions (connecting sender and receiver accounts)
//
// Goal: Partition vertices into K groups (shards) such that:
// 1. Groups are roughly equal in size
// 2. Number of hyperedges crossing partitions is minimized

package reshard

import (
	"sort"
	"strconv"
)

// Hypergraph represents the transaction hypergraph.
type Hypergraph struct {
	// Vertices: account IDs
	Vertices map[string]bool

	// Hyperedges: each edge connects accounts involved in a transaction
	// For our case, each edge connects exactly 2 vertices (sender, receiver)
	Edges []HyperEdge

	// Vertex to partition assignment
	Partition map[string]int

	// Number of partitions (shards)
	K int
}

// HyperEdge represents a transaction connecting accounts.
type HyperEdge struct {
	Vertices []string // Accounts involved (typically 2: sender, receiver)
	Weight   int      // Number of times this transaction pattern occurred
}

// NewHypergraph creates a new hypergraph from transaction records.
func NewHypergraph(records []TxRecord, numPartitions int) *Hypergraph {
	h := &Hypergraph{
		Vertices:  make(map[string]bool),
		Partition: make(map[string]int),
		K:         numPartitions,
	}

	// Build edge frequency map
	edgeFreq := make(map[string]int) // "sender:receiver" -> count

	for _, r := range records {
		h.Vertices[r.Sender] = true
		h.Vertices[r.Receiver] = true

		// Create canonical edge key (sorted to handle both directions)
		key := canonicalEdgeKey(r.Sender, r.Receiver)
		edgeFreq[key]++
	}

	// Convert to hyperedges
	for key, weight := range edgeFreq {
		v1, v2 := parseEdgeKey(key)
		h.Edges = append(h.Edges, HyperEdge{
			Vertices: []string{v1, v2},
			Weight:   weight,
		})
	}

	// Initialize partitions based on current shard assignment
	for v := range h.Vertices {
		h.Partition[v] = currentShardForAccount(v)
	}

	return h
}

// canonicalEdgeKey creates a consistent key for an edge regardless of order.
func canonicalEdgeKey(a, b string) string {
	if a < b {
		return a + ":" + b
	}
	return b + ":" + a
}

// parseEdgeKey splits a canonical edge key back into vertices.
func parseEdgeKey(key string) (string, string) {
	for i, c := range key {
		if c == ':' {
			return key[:i], key[i+1:]
		}
	}
	return key, ""
}

// Configurable shard settings for reshard (mirrors shard package)
var (
	reshardNumShards        = 3
	reshardTotalAccounts    = 9000
	reshardAccountsPerShard int
)

func init() {
	reshardAccountsPerShard = reshardTotalAccounts / reshardNumShards
}

// SetReshardConfig sets the shard configuration for resharding
func SetReshardConfig(numShards, totalAccounts int) {
	reshardNumShards = numShards
	reshardTotalAccounts = totalAccounts
	reshardAccountsPerShard = totalAccounts / numShards
}

// currentShardForAccount returns the current shard (1-indexed) for an account.
func currentShardForAccount(acc string) int {
	id, err := strconv.Atoi(acc)
	if err != nil || id < 1 || id > reshardTotalAccounts {
		return 1 // default to shard 1
	}
	shard := ((id - 1) / reshardAccountsPerShard) + 1
	if shard > reshardNumShards {
		shard = reshardNumShards
	}
	return shard
}

// CutSize calculates the number of hyperedges crossing partition boundaries.
// This is the cost function we want to minimize.
func (h *Hypergraph) CutSize() int {
	cut := 0
	for _, edge := range h.Edges {
		if h.isCutEdge(edge) {
			cut += edge.Weight
		}
	}
	return cut
}

// isCutEdge returns true if the edge crosses partition boundaries.
func (h *Hypergraph) isCutEdge(edge HyperEdge) bool {
	if len(edge.Vertices) < 2 {
		return false
	}
	firstPart := h.Partition[edge.Vertices[0]]
	for _, v := range edge.Vertices[1:] {
		if h.Partition[v] != firstPart {
			return true
		}
	}
	return false
}

// PartitionSizes returns the number of vertices in each partition.
func (h *Hypergraph) PartitionSizes() map[int]int {
	sizes := make(map[int]int)
	for _, p := range h.Partition {
		sizes[p]++
	}
	return sizes
}

// Gain calculates the gain of moving a vertex to a new partition.
// Positive gain means moving reduces the cut size.
func (h *Hypergraph) Gain(vertex string, newPartition int) int {
	oldPartition := h.Partition[vertex]
	if oldPartition == newPartition {
		return 0
	}

	gain := 0
	for _, edge := range h.Edges {
		if !containsVertex(edge.Vertices, vertex) {
			continue
		}

		// Check if edge is currently cut
		wasCut := h.isCutEdge(edge)

		// Temporarily move vertex
		h.Partition[vertex] = newPartition
		isCut := h.isCutEdge(edge)
		h.Partition[vertex] = oldPartition

		if wasCut && !isCut {
			gain += edge.Weight // Edge is no longer cut
		} else if !wasCut && isCut {
			gain -= edge.Weight // Edge becomes cut
		}
	}

	return gain
}

// MoveVertex moves a vertex to a new partition.
func (h *Hypergraph) MoveVertex(vertex string, newPartition int) {
	h.Partition[vertex] = newPartition
}

// GetVertexList returns all vertices as a sorted slice.
func (h *Hypergraph) GetVertexList() []string {
	vertices := make([]string, 0, len(h.Vertices))
	for v := range h.Vertices {
		vertices = append(vertices, v)
	}
	sort.Strings(vertices)
	return vertices
}

// containsVertex checks if a vertex list contains a specific vertex.
func containsVertex(vertices []string, target string) bool {
	for _, v := range vertices {
		if v == target {
			return true
		}
	}
	return false
}

// GetMoves returns a list of account moves needed to achieve the new partitioning.
// Returns: map[account] = newShardID
func (h *Hypergraph) GetMoves() map[string]int {
	moves := make(map[string]int)
	for vertex, newShard := range h.Partition {
		currentShard := currentShardForAccount(vertex)
		if currentShard != newShard {
			moves[vertex] = newShard
		}
	}
	return moves
}

// Stats returns statistics about the hypergraph.
func (h *Hypergraph) Stats() HypergraphStats {
	return HypergraphStats{
		NumVertices:    len(h.Vertices),
		NumEdges:       len(h.Edges),
		CutSize:        h.CutSize(),
		PartitionSizes: h.PartitionSizes(),
	}
}

// HypergraphStats holds statistics about the hypergraph.
type HypergraphStats struct {
	NumVertices    int
	NumEdges       int
	CutSize        int
	PartitionSizes map[int]int
}

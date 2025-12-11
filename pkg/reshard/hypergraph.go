// Hypergraph data structure for shard redistribution using FM partitioning.
// Vertices = Account IDs, Hyperedges = Transactions (sender, receiver pairs).

package reshard

import (
	"sort"
	"strconv"
)

// Hypergraph represents the transaction hypergraph.
type Hypergraph struct {
	Vertices  map[string]bool
	Edges     []HyperEdge
	Partition map[string]int
	K         int
}

type HyperEdge struct {
	Vertices []string
	Weight   int
}

func NewHypergraph(records []TxRecord, numPartitions int) *Hypergraph {
	h := &Hypergraph{
		Vertices:  make(map[string]bool),
		Partition: make(map[string]int),
		K:         numPartitions,
	}

	edgeFreq := make(map[string]int)

	for _, r := range records {
		h.Vertices[r.Sender] = true
		h.Vertices[r.Receiver] = true

		key := canonicalEdgeKey(r.Sender, r.Receiver)
		edgeFreq[key]++
	}

	for key, weight := range edgeFreq {
		v1, v2 := parseEdgeKey(key)
		h.Edges = append(h.Edges, HyperEdge{
			Vertices: []string{v1, v2},
			Weight:   weight,
		})
	}

	for v := range h.Vertices {
		h.Partition[v] = currentShardForAccount(v)
	}

	return h
}

func canonicalEdgeKey(a, b string) string {
	if a < b {
		return a + ":" + b
	}
	return b + ":" + a
}

func parseEdgeKey(key string) (string, string) {
	for i, c := range key {
		if c == ':' {
			return key[:i], key[i+1:]
		}
	}
	return key, ""
}

var (
	reshardNumShards        = 3
	reshardTotalAccounts    = 9000
	reshardAccountsPerShard int
)

func init() {
	reshardAccountsPerShard = reshardTotalAccounts / reshardNumShards
}

func SetReshardConfig(numShards, totalAccounts int) {
	reshardNumShards = numShards
	reshardTotalAccounts = totalAccounts
	reshardAccountsPerShard = totalAccounts / numShards
}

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

// CutSize returns the number of hyperedges crossing partition boundaries.
func (h *Hypergraph) CutSize() int {
	cut := 0
	for _, edge := range h.Edges {
		if h.isCutEdge(edge) {
			cut += edge.Weight
		}
	}
	return cut
}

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

func (h *Hypergraph) PartitionSizes() map[int]int {
	sizes := make(map[int]int)
	for _, p := range h.Partition {
		sizes[p]++
	}
	return sizes
}

// Gain returns the change in cut size from moving a vertex to a new partition.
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

		wasCut := h.isCutEdge(edge)

		h.Partition[vertex] = newPartition
		isCut := h.isCutEdge(edge)
		h.Partition[vertex] = oldPartition

		if wasCut && !isCut {
			gain += edge.Weight
		} else if !wasCut && isCut {
			gain -= edge.Weight
		}
	}

	return gain
}

func (h *Hypergraph) MoveVertex(vertex string, newPartition int) {
	h.Partition[vertex] = newPartition
}

func (h *Hypergraph) GetVertexList() []string {
	vertices := make([]string, 0, len(h.Vertices))
	for v := range h.Vertices {
		vertices = append(vertices, v)
	}
	sort.Strings(vertices)
	return vertices
}

func containsVertex(vertices []string, target string) bool {
	for _, v := range vertices {
		if v == target {
			return true
		}
	}
	return false
}

// GetMoves returns account moves needed to achieve the new partitioning.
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

func (h *Hypergraph) Stats() HypergraphStats {
	return HypergraphStats{
		NumVertices:    len(h.Vertices),
		NumEdges:       len(h.Edges),
		CutSize:        h.CutSize(),
		PartitionSizes: h.PartitionSizes(),
	}
}

type HypergraphStats struct {
	NumVertices    int
	NumEdges       int
	CutSize        int
	PartitionSizes map[int]int
}

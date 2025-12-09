// pkg/reshard/partition.go
// Fiduccia-Mattheyses (FM) style hypergraph partitioning algorithm.
//
// The FM algorithm is a classic heuristic for hypergraph partitioning:
// 1. Start with an initial partition
// 2. Iteratively move vertices to reduce cut size
// 3. Use a "gain" metric to prioritize moves
// 4. Apply balance constraints to keep partitions roughly equal
//
// Reference: Fiduccia & Mattheyses, "A Linear-Time Heuristic for Improving
// Network Partitions", DAC 1982.

package reshard

import (
	"container/heap"
	"math"
	"sort"
)

// PartitionConfig holds configuration for the partitioning algorithm.
type PartitionConfig struct {
	// MaxImbalance: maximum allowed imbalance ratio (e.g., 0.1 = 10% deviation)
	MaxImbalance float64

	// MaxPasses: maximum number of FM passes
	MaxPasses int

	// TargetSizes: optional target size for each partition (nil = equal sizes)
	TargetSizes map[int]int
}

// DefaultPartitionConfig returns sensible default configuration.
func DefaultPartitionConfig() PartitionConfig {
	return PartitionConfig{
		MaxImbalance: 0.1, // 10% imbalance allowed
		MaxPasses:    10,
	}
}

// PartitionResult holds the result of partitioning.
type PartitionResult struct {
	// New partition assignment
	Partition map[string]int

	// Moves required (account -> newShard)
	Moves map[string]int

	// Statistics
	InitialCutSize int
	FinalCutSize   int
	NumMoves       int
	Iterations     int
}

// FMPartition runs the Fiduccia-Mattheyses algorithm on the hypergraph.
func FMPartition(h *Hypergraph, cfg PartitionConfig) PartitionResult {
	result := PartitionResult{
		Partition:      make(map[string]int),
		InitialCutSize: h.CutSize(),
	}

	// Copy initial partition
	for v, p := range h.Partition {
		result.Partition[v] = p
	}

	// Calculate target size per partition
	totalVertices := len(h.Vertices)
	targetSize := totalVertices / h.K
	maxSize := int(float64(targetSize) * (1 + cfg.MaxImbalance))
	minSize := int(float64(targetSize) * (1 - cfg.MaxImbalance))

	bestCut := h.CutSize()
	bestPartition := copyPartition(h.Partition)

	// Run multiple passes
	for pass := 0; pass < cfg.MaxPasses; pass++ {
		improved := fmPass(h, minSize, maxSize)

		currentCut := h.CutSize()
		if currentCut < bestCut {
			bestCut = currentCut
			bestPartition = copyPartition(h.Partition)
		}

		result.Iterations++

		if !improved {
			break
		}
	}

	// Restore best partition found
	h.Partition = bestPartition
	result.FinalCutSize = bestCut

	// Calculate final partition and moves
	for v, p := range h.Partition {
		result.Partition[v] = p
	}
	result.Moves = h.GetMoves()
	result.NumMoves = len(result.Moves)

	return result
}

// fmPass runs a single pass of the FM algorithm.
// Returns true if any improvement was made.
func fmPass(h *Hypergraph, minSize, maxSize int) bool {
	vertices := h.GetVertexList()
	locked := make(map[string]bool)

	// Track the best state in this pass
	initialCut := h.CutSize()
	bestCut := initialCut
	bestState := copyPartition(h.Partition)
	currentCut := initialCut

	// Move vertices until all are locked
	for len(locked) < len(vertices) {
		// Find best unlocked vertex to move
		bestVertex, bestTargetPart, bestGain := findBestMove(h, locked, minSize, maxSize)

		if bestVertex == "" {
			break // No valid move found
		}

		// Execute the move
		h.MoveVertex(bestVertex, bestTargetPart)
		locked[bestVertex] = true
		currentCut -= bestGain

		// Track best state
		if currentCut < bestCut {
			bestCut = currentCut
			bestState = copyPartition(h.Partition)
		}
	}

	// Restore best state from this pass
	h.Partition = bestState

	return bestCut < initialCut
}

// findBestMove finds the best vertex to move that maintains balance constraints.
func findBestMove(h *Hypergraph, locked map[string]bool, minSize, maxSize int) (string, int, int) {
	bestVertex := ""
	bestTarget := 0
	bestGain := math.MinInt32

	sizes := h.PartitionSizes()

	for v := range h.Vertices {
		if locked[v] {
			continue
		}

		currentPart := h.Partition[v]

		// Try moving to each other partition
		for targetPart := 1; targetPart <= h.K; targetPart++ {
			if targetPart == currentPart {
				continue
			}

			// Check balance constraints
			newSourceSize := sizes[currentPart] - 1
			newTargetSize := sizes[targetPart] + 1

			if newSourceSize < minSize || newTargetSize > maxSize {
				continue // Would violate balance
			}

			gain := h.Gain(v, targetPart)
			if gain > bestGain {
				bestGain = gain
				bestVertex = v
				bestTarget = targetPart
			}
		}
	}

	return bestVertex, bestTarget, bestGain
}

// copyPartition creates a copy of a partition map.
func copyPartition(p map[string]int) map[string]int {
	cp := make(map[string]int, len(p))
	for k, v := range p {
		cp[k] = v
	}
	return cp
}

// LabelPropagation is an alternative simpler algorithm.
// It iteratively assigns each vertex to the partition most common among its neighbors.
func LabelPropagation(h *Hypergraph, maxIterations int, maxImbalance float64) PartitionResult {
	result := PartitionResult{
		Partition:      make(map[string]int),
		InitialCutSize: h.CutSize(),
	}

	targetSize := len(h.Vertices) / h.K
	maxSize := int(float64(targetSize) * (1 + maxImbalance))

	// Build adjacency: vertex -> list of connected vertices with weights
	adjacency := buildAdjacency(h)

	for iter := 0; iter < maxIterations; iter++ {
		changed := false
		vertices := h.GetVertexList()

		// Shuffle for randomness (simple deterministic shuffle)
		for i := len(vertices) - 1; i > 0; i-- {
			j := (i * 7) % (i + 1)
			vertices[i], vertices[j] = vertices[j], vertices[i]
		}

		sizes := h.PartitionSizes()

		for _, v := range vertices {
			currentPart := h.Partition[v]

			// Count weighted votes for each partition from neighbors
			votes := make(map[int]int)
			for neighbor, weight := range adjacency[v] {
				votes[h.Partition[neighbor]] += weight
			}

			// Find best partition
			bestPart := currentPart
			bestVotes := votes[currentPart]

			for part, vote := range votes {
				if part == currentPart {
					continue
				}

				// Check balance
				if sizes[part] >= maxSize {
					continue
				}

				if vote > bestVotes {
					bestVotes = vote
					bestPart = part
				}
			}

			if bestPart != currentPart {
				sizes[currentPart]--
				sizes[bestPart]++
				h.Partition[v] = bestPart
				changed = true
			}
		}

		result.Iterations++

		if !changed {
			break
		}
	}

	result.FinalCutSize = h.CutSize()
	for v, p := range h.Partition {
		result.Partition[v] = p
	}
	result.Moves = h.GetMoves()
	result.NumMoves = len(result.Moves)

	return result
}

// buildAdjacency builds vertex adjacency list from hyperedges.
func buildAdjacency(h *Hypergraph) map[string]map[string]int {
	adj := make(map[string]map[string]int)

	for v := range h.Vertices {
		adj[v] = make(map[string]int)
	}

	for _, edge := range h.Edges {
		// For each pair of vertices in the edge, add weighted connection
		for i := 0; i < len(edge.Vertices); i++ {
			for j := i + 1; j < len(edge.Vertices); j++ {
				v1, v2 := edge.Vertices[i], edge.Vertices[j]
				adj[v1][v2] += edge.Weight
				adj[v2][v1] += edge.Weight
			}
		}
	}

	return adj
}

// ========== Priority Queue for FM algorithm ==========

type gainEntry struct {
	vertex string
	target int
	gain   int
	index  int
}

type gainHeap []*gainEntry

func (h gainHeap) Len() int           { return len(h) }
func (h gainHeap) Less(i, j int) bool { return h[i].gain > h[j].gain } // Max heap
func (h gainHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}
func (h *gainHeap) Push(x interface{}) {
	n := len(*h)
	entry := x.(*gainEntry)
	entry.index = n
	*h = append(*h, entry)
}
func (h *gainHeap) Pop() interface{} {
	old := *h
	n := len(old)
	entry := old[n-1]
	old[n-1] = nil
	entry.index = -1
	*h = old[0 : n-1]
	return entry
}

var _ heap.Interface = (*gainHeap)(nil)

// ========== Combined Partitioner ==========

// Partition runs the best available partitioning algorithm.
func Partition(records []TxRecord, numShards int, cfg PartitionConfig) PartitionResult {
	// Build hypergraph from transaction records
	h := NewHypergraph(records, numShards)

	stats := h.Stats()
	if stats.NumVertices == 0 || stats.NumEdges == 0 {
		return PartitionResult{
			Partition:      h.Partition,
			Moves:          make(map[string]int),
			InitialCutSize: 0,
			FinalCutSize:   0,
		}
	}

	// Run FM algorithm
	result := FMPartition(h, cfg)

	return result
}

// QuickPartition runs a faster label propagation algorithm.
func QuickPartition(records []TxRecord, numShards int) PartitionResult {
	h := NewHypergraph(records, numShards)
	return LabelPropagation(h, 20, 0.1)
}

// AnalyzeTransactions analyzes transaction patterns and returns stats.
func AnalyzeTransactions(records []TxRecord) TransactionAnalysis {
	analysis := TransactionAnalysis{
		TotalTransactions: len(records),
		PairFrequency:     make(map[string]int),
		AccountFrequency:  make(map[string]int),
	}

	for _, r := range records {
		key := canonicalEdgeKey(r.Sender, r.Receiver)
		analysis.PairFrequency[key]++
		analysis.AccountFrequency[r.Sender]++
		analysis.AccountFrequency[r.Receiver]++

		if r.CrossShard {
			analysis.CrossShardCount++
		} else {
			analysis.IntraShardCount++
		}
	}

	// Find hotspots (top accounts by frequency)
	type accFreq struct {
		Account string
		Freq    int
	}
	var freqs []accFreq
	for acc, freq := range analysis.AccountFrequency {
		freqs = append(freqs, accFreq{acc, freq})
	}
	sort.Slice(freqs, func(i, j int) bool {
		return freqs[i].Freq > freqs[j].Freq
	})

	for i := 0; i < 10 && i < len(freqs); i++ {
		analysis.Hotspots = append(analysis.Hotspots, freqs[i].Account)
	}

	return analysis
}

// TransactionAnalysis holds analysis of transaction patterns.
type TransactionAnalysis struct {
	TotalTransactions int
	CrossShardCount   int
	IntraShardCount   int
	PairFrequency     map[string]int
	AccountFrequency  map[string]int
	Hotspots          []string // Top accounts by frequency
}

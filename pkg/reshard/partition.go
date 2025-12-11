// Fiduccia-Mattheyses (FM) hypergraph partitioning algorithm.

package reshard

import (
	"container/heap"
	"math"
	"sort"
)

type PartitionConfig struct {
	MaxImbalance float64
	MaxPasses    int
	TargetSizes  map[int]int
}

func DefaultPartitionConfig() PartitionConfig {
	return PartitionConfig{
		MaxImbalance: 0.1,
		MaxPasses:    10,
	}
}

type PartitionResult struct {
	Partition      map[string]int
	Moves          map[string]int
	InitialCutSize int
	FinalCutSize   int
	NumMoves       int
	Iterations     int
}

func FMPartition(h *Hypergraph, cfg PartitionConfig) PartitionResult {
	result := PartitionResult{
		Partition:      make(map[string]int),
		InitialCutSize: h.CutSize(),
	}

	for v, p := range h.Partition {
		result.Partition[v] = p
	}

	totalVertices := len(h.Vertices)
	targetSize := totalVertices / h.K
	maxSize := int(float64(targetSize) * (1 + cfg.MaxImbalance))
	minSize := int(float64(targetSize) * (1 - cfg.MaxImbalance))

	bestCut := h.CutSize()
	bestPartition := copyPartition(h.Partition)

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

	h.Partition = bestPartition
	result.FinalCutSize = bestCut

	for v, p := range h.Partition {
		result.Partition[v] = p
	}
	result.Moves = h.GetMoves()
	result.NumMoves = len(result.Moves)

	return result
}

func fmPass(h *Hypergraph, minSize, maxSize int) bool {
	vertices := h.GetVertexList()
	locked := make(map[string]bool)

	initialCut := h.CutSize()
	bestCut := initialCut
	bestState := copyPartition(h.Partition)
	currentCut := initialCut

	for len(locked) < len(vertices) {
		bestVertex, bestTargetPart, bestGain := findBestMove(h, locked, minSize, maxSize)

		if bestVertex == "" {
			break
		}

		h.MoveVertex(bestVertex, bestTargetPart)
		locked[bestVertex] = true
		currentCut -= bestGain

		if currentCut < bestCut {
			bestCut = currentCut
			bestState = copyPartition(h.Partition)
		}
	}

	h.Partition = bestState

	return bestCut < initialCut
}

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

		for targetPart := 1; targetPart <= h.K; targetPart++ {
			if targetPart == currentPart {
				continue
			}

			newSourceSize := sizes[currentPart] - 1
			newTargetSize := sizes[targetPart] + 1

			if newSourceSize < minSize || newTargetSize > maxSize {
				continue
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

func copyPartition(p map[string]int) map[string]int {
	cp := make(map[string]int, len(p))
	for k, v := range p {
		cp[k] = v
	}
	return cp
}

// LabelPropagation is a simpler alternative to FM algorithm.
func LabelPropagation(h *Hypergraph, maxIterations int, maxImbalance float64) PartitionResult {
	result := PartitionResult{
		Partition:      make(map[string]int),
		InitialCutSize: h.CutSize(),
	}

	targetSize := len(h.Vertices) / h.K
	maxSize := int(float64(targetSize) * (1 + maxImbalance))

	adjacency := buildAdjacency(h)

	for iter := 0; iter < maxIterations; iter++ {
		changed := false
		vertices := h.GetVertexList()

		for i := len(vertices) - 1; i > 0; i-- {
			j := (i * 7) % (i + 1)
			vertices[i], vertices[j] = vertices[j], vertices[i]
		}

		sizes := h.PartitionSizes()

		for _, v := range vertices {
			currentPart := h.Partition[v]

			votes := make(map[int]int)
			for neighbor, weight := range adjacency[v] {
				votes[h.Partition[neighbor]] += weight
			}

			bestPart := currentPart
			bestVotes := votes[currentPart]

			for part, vote := range votes {
				if part == currentPart {
					continue
				}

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

func buildAdjacency(h *Hypergraph) map[string]map[string]int {
	adj := make(map[string]map[string]int)

	for v := range h.Vertices {
		adj[v] = make(map[string]int)
	}

	for _, edge := range h.Edges {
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

type gainEntry struct {
	vertex string
	target int
	gain   int
	index  int
}

type gainHeap []*gainEntry

func (h gainHeap) Len() int           { return len(h) }
func (h gainHeap) Less(i, j int) bool { return h[i].gain > h[j].gain }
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

func Partition(records []TxRecord, numShards int, cfg PartitionConfig) PartitionResult {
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

	result := FMPartition(h, cfg)

	return result
}

func QuickPartition(records []TxRecord, numShards int) PartitionResult {
	h := NewHypergraph(records, numShards)
	return LabelPropagation(h, 20, 0.1)
}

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

type TransactionAnalysis struct {
	TotalTransactions int
	CrossShardCount   int
	IntraShardCount   int
	PairFrequency     map[string]int
	AccountFrequency  map[string]int
	Hotspots          []string
}

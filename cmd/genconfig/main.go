// cmd/genconfig/main.go
// Tool to generate node configuration files for a configurable number of clusters and nodes
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
)

// NodeConfig matches the structure expected by cmd/node/main.go (original schema)
type NodeConfig struct {
	NodeID        string     `json:"node_id"`
	ClusterID     string     `json:"cluster_id"`
	ShardID       uint32     `json:"shard_id"`
	Addr          string     `json:"addr"`
	Peers         []PeerInfo `json:"peers"`
	AllNodes      []NodeInfo `json:"all_nodes"`
	InitialLeader bool       `json:"initial_leader"`
	TotalAccounts int        `json:"total_accounts"`
}

// PeerInfo for peers array (includes node_id)
type PeerInfo struct {
	NodeID string `json:"node_id"`
	Addr   string `json:"addr"`
}

// ClientConfig for client.json (matches runner's expected format)
type ClientConfig struct {
	Bootstrap     []string            `json:"bootstrap"`
	ShardMap      map[string]int      `json:"shard_map"`
	Nodes         map[string]string   `json:"nodes"`
	Clusters      map[string][]string `json:"clusters"`
	TotalAccounts int                 `json:"total_accounts"`
}

// NodeInfo for all_nodes in node configs
type NodeInfo struct {
	NodeID        string `json:"node_id"`
	ClusterID     string `json:"cluster_id"`
	ShardID       uint32 `json:"shard_id"`
	Addr          string `json:"addr"`
	InitialLeader bool   `json:"initial_leader"`
}

func main() {
	clusters := flag.Int("clusters", 3, "Number of clusters (shards)")
	nodes := flag.Int("nodes", 3, "Number of nodes per cluster")
	basePort := flag.Int("port", 5001, "Starting port number")
	outDir := flag.String("out", "configs", "Output directory for config files")
	totalAccounts := flag.Int("accounts", 9000, "Total number of accounts to distribute")
	flag.Parse()

	if *clusters < 1 || *nodes < 1 {
		fmt.Fprintf(os.Stderr, "Error: clusters and nodes must be >= 1\n")
		os.Exit(1)
	}

	// Create output directory
	if err := os.MkdirAll(*outDir, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "Error creating output directory: %v\n", err)
		os.Exit(1)
	}

	// Calculate accounts per shard
	accountsPerShard := *totalAccounts / *clusters

	// First pass: build all nodes info
	allNodes := []NodeInfo{}
	port := *basePort
	nodeNum := 1

	// Structure to hold cluster info for second pass
	type clusterNode struct {
		nodeID    string
		clusterID string
		shardID   uint32
		addr      string
		isLeader  bool
	}
	clusterNodes := make(map[int][]clusterNode) // clusterID -> nodes

	for c := 1; c <= *clusters; c++ {
		clusterID := fmt.Sprintf("c%d", c)

		for n := 1; n <= *nodes; n++ {
			nodeID := fmt.Sprintf("n%d", nodeNum)
			addr := fmt.Sprintf("127.0.0.1:%d", port+n-1)
			isLeader := (n == 1)

			allNodes = append(allNodes, NodeInfo{
				NodeID:        nodeID,
				ClusterID:     clusterID,
				ShardID:       uint32(c),
				Addr:          addr,
				InitialLeader: isLeader,
			})

			clusterNodes[c] = append(clusterNodes[c], clusterNode{
				nodeID:    nodeID,
				clusterID: clusterID,
				shardID:   uint32(c),
				addr:      addr,
				isLeader:  isLeader,
			})

			nodeNum++
		}
		port += *nodes
	}

	// Second pass: create node config files
	fileNum := 1
	for c := 1; c <= *clusters; c++ {
		shardStart := (c-1)*accountsPerShard + 1
		shardEnd := c * accountsPerShard
		if c == *clusters {
			shardEnd = *totalAccounts
		}

		for _, node := range clusterNodes[c] {
			// Build peers (other nodes in same cluster)
			var peers []PeerInfo
			for _, peer := range clusterNodes[c] {
				if peer.nodeID != node.nodeID {
					peers = append(peers, PeerInfo{
						NodeID: peer.nodeID,
						Addr:   peer.addr,
					})
				}
			}

			cfg := NodeConfig{
				NodeID:        node.nodeID,
				ClusterID:     node.clusterID,
				ShardID:       node.shardID,
				Addr:          node.addr,
				Peers:         peers,
				AllNodes:      allNodes,
				InitialLeader: node.isLeader,
				TotalAccounts: *totalAccounts,
			}

			filename := filepath.Join(*outDir, fmt.Sprintf("node%d.json", fileNum))
			data, err := json.MarshalIndent(cfg, "", "    ")
			if err != nil {
				fmt.Fprintf(os.Stderr, "Error marshaling config for %s: %v\n", node.nodeID, err)
				os.Exit(1)
			}
			if err := os.WriteFile(filename, data, 0644); err != nil {
				fmt.Fprintf(os.Stderr, "Error writing %s: %v\n", filename, err)
				os.Exit(1)
			}
			fmt.Printf("Generated %s (shard %d, accounts %d-%d)\n", filename, node.shardID, shardStart, shardEnd)
			fileNum++
		}
	}

	// Write client.json in runner-compatible format
	clientCfg := ClientConfig{
		Bootstrap:     make([]string, 0, *clusters),
		ShardMap:      make(map[string]int),
		Nodes:         make(map[string]string),
		Clusters:      make(map[string][]string),
		TotalAccounts: *totalAccounts,
	}

	// Build bootstrap (leader addresses) and clusters
	for c := 1; c <= *clusters; c++ {
		shardKey := fmt.Sprintf("%d", c)
		var clusterAddrs []string
		for _, node := range clusterNodes[c] {
			clientCfg.Nodes[node.nodeID] = node.addr
			clusterAddrs = append(clusterAddrs, node.addr)
			if node.isLeader {
				clientCfg.Bootstrap = append(clientCfg.Bootstrap, node.addr)
			}
		}
		clientCfg.Clusters[shardKey] = clusterAddrs
	}

	clientData, err := json.MarshalIndent(clientCfg, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error marshaling client config: %v\n", err)
		os.Exit(1)
	}
	clientFile := filepath.Join(*outDir, "client.json")
	if err := os.WriteFile(clientFile, clientData, 0644); err != nil {
		fmt.Fprintf(os.Stderr, "Error writing client.json: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Generated %s (%d nodes total)\n", clientFile, len(allNodes))

	// Print summary
	fmt.Printf("\nTopology: %d clusters × %d nodes = %d total nodes\n", *clusters, *nodes, *clusters**nodes)
	fmt.Printf("Ports: %d-%d\n", *basePort, *basePort+*clusters**nodes-1)
	fmt.Printf("Accounts: %d total, ~%d per shard\n", *totalAccounts, accountsPerShard)
}

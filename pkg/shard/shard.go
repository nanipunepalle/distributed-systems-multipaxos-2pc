package shard

import (
	"fmt"
	"strconv"
)

var (
	numShards        = 3
	totalAccounts    = 9000
	accountsPerShard int
)

func init() {
	accountsPerShard = totalAccounts / numShards
}

func SetShardConfig(shards, accounts int) {
	numShards = shards
	totalAccounts = accounts
	accountsPerShard = totalAccounts / numShards
}

func NumShards() int {
	return numShards
}

func TotalAccounts() int {
	return totalAccounts
}

// ShardRange returns account range [start, end] for a shard (1-indexed).
func ShardRange(shardID int) (start, end int) {
	if shardID < 1 || shardID > numShards {
		return 0, 0
	}
	start = (shardID-1)*accountsPerShard + 1
	end = shardID * accountsPerShard
	if shardID == numShards {
		end = totalAccounts
	}
	return start, end
}

type NodeInfo struct {
	NodeID        string `json:"node_id"`
	ClusterID     string `json:"cluster_id"`
	ShardID       uint32 `json:"shard_id"`
	Addr          string `json:"addr"`
	InitialLeader bool   `json:"initial_leader"`
}

type Mapping struct {
	nodes []NodeInfo
}

func NewMappingFromConfig(ns []NodeInfo) *Mapping {
	return &Mapping{nodes: ns}
}

func (m *Mapping) DebugString() string {
	return fmt.Sprintf("%+v", m.nodes)
}

func (m *Mapping) LeaderAddr(shardID uint32) (string, bool) {
	for _, n := range m.nodes {
		if n.ShardID == shardID && n.InitialLeader {
			return n.Addr, true
		}
	}
	return "", false
}

// ShardForAccount returns which shard owns this account.
func (m *Mapping) ShardForAccount(acc string) uint32 {
	id, err := strconv.Atoi(acc)
	if err != nil || id < 1 || id > totalAccounts {
		return 0
	}
	shard := ((id - 1) / accountsPerShard) + 1
	if shard > numShards {
		shard = numShards
	}
	return uint32(shard)
}

func ShardForAccountStatic(acc string) uint32 {
	id, err := strconv.Atoi(acc)
	if err != nil || id < 1 || id > totalAccounts {
		return 0
	}
	shard := ((id - 1) / accountsPerShard) + 1
	if shard > numShards {
		shard = numShards
	}
	return uint32(shard)
}

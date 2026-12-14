// Package shard maps a userId to its Postgres shard through fixed virtual buckets.
package shard

import (
	"fmt"
	"hash/fnv"

	"gorm.io/gorm"
)

// GetBucketID: stable bucket for a user. bucketCount never changes, so a user's
// bucket never changes; only the bucket → shard mapping can.
func GetBucketID(userID string, bucketCount int) int {
	h := fnv.New32a()
	h.Write([]byte(userID))
	return int(h.Sum32() % uint32(bucketCount))
}

type ShardConnections struct {
	ID     int
	Writer *gorm.DB
}

type ShardRegistry struct {
	BucketCount int
	Connections map[int]*ShardConnections
}

func NewShardRegistry(bucketCount int, shards []*ShardConnections) *ShardRegistry {
	conns := make(map[int]*ShardConnections, len(shards))
	for _, s := range shards {
		conns[s.ID] = s
	}
	return &ShardRegistry{BucketCount: bucketCount, Connections: conns}
}

// GetShardID: even split of buckets into contiguous ranges
// (2 shards, 1024 buckets: 0–511 → 0, 512–1023 → 1).
func (r *ShardRegistry) GetShardID(userID string) int {
	bucket := GetBucketID(userID, r.BucketCount)
	return bucket * len(r.Connections) / r.BucketCount
}

func (r *ShardRegistry) GetShardForUser(userID string) (*ShardConnections, error) {
	shardID := r.GetShardID(userID)

	shard, exists := r.Connections[shardID]
	if !exists {
		return nil, fmt.Errorf("shard %d not found", shardID)
	}
	return shard, nil
}

package shard

import (
	"fmt"
	"testing"
)

func TestGetBucketID_ForAnyUserID_ReturnsStableBucketWithinRange(t *testing.T) {
	g := NewUserIDGenerator(testSecret)

	for i := range 1000 {
		id := g.Generate(fmt.Sprint(i))
		b := GetBucketID(id, 1024)

		if b < 0 || b >= 1024 {
			t.Fatalf("bucket %d out of range [0, 1024)", b)
		}
		if again := GetBucketID(id, 1024); again != b {
			t.Fatalf("bucket for the same id changed: %d → %d", b, again)
		}
	}
}

func TestShardRegistryGetShardID_WithTwoShards_SplitsUsersRoughlyEvenly(t *testing.T) {
	r := NewShardRegistry(1024, []*ShardConnections{{ID: 0}, {ID: 1}})
	g := NewUserIDGenerator(testSecret)

	const n = 20000
	counts := map[int]int{}
	for i := range n {
		counts[r.GetShardID(g.Generate(fmt.Sprint(i)))]++
	}

	if len(counts) != 2 {
		t.Fatalf("users landed on shards %v, want exactly 0 and 1", counts)
	}
	for id, c := range counts {
		share := float64(c) / n
		if share < 0.45 || share > 0.55 {
			t.Errorf("shard %d got %.1f%% of users, want ~50%%", id, share*100)
		}
	}
}

func TestShardRegistryGetShardID_WithTwoShards_MapsLowerHalfOfBucketsToShard0(t *testing.T) {
	// 2 shards, 1024 buckets: buckets 0–511 → shard 0, 512–1023 → shard 1.
	r := NewShardRegistry(1024, []*ShardConnections{{ID: 0}, {ID: 1}})
	g := NewUserIDGenerator(testSecret)

	for i := range 2000 {
		id := g.Generate(fmt.Sprint(i))
		bucket := GetBucketID(id, 1024)

		want := 0
		if bucket >= 512 {
			want = 1
		}
		if got := r.GetShardID(id); got != want {
			t.Fatalf("bucket %d → shard %d, want %d", bucket, got, want)
		}
	}
}

func TestShardRegistryGetShardForUser_WhenShardExists_ReturnsThatShard(t *testing.T) {
	r := NewShardRegistry(1024, []*ShardConnections{{ID: 0}, {ID: 1}})
	id := NewUserIDGenerator(testSecret).Generate("1001")

	s, err := r.GetShardForUser(id)
	if err != nil {
		t.Fatalf("GetShardForUser: %v", err)
	}
	if s.ID != r.GetShardID(id) {
		t.Fatalf("got shard %d, want %d", s.ID, r.GetShardID(id))
	}
}

func TestShardRegistryGetShardForUser_WhenShardHasNoConnection_ReturnsError(t *testing.T) {
	// Two connections but with IDs 0 and 5: users routed to shard 1 have no connection.
	r := NewShardRegistry(1024, []*ShardConnections{{ID: 0}, {ID: 5}})
	g := NewUserIDGenerator(testSecret)

	for i := range 1000 {
		id := g.Generate(fmt.Sprint(i))
		if r.GetShardID(id) != 1 {
			continue
		}
		if _, err := r.GetShardForUser(id); err == nil {
			t.Fatal("expected an error for a shard with no connection")
		}
		return
	}
	t.Fatal("no user routed to shard 1 in 1000 tries")
}

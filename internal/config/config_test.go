package config

import (
	"strings"
	"testing"
	"time"
)

const validSecret = "test-secret-0123456789abcdefghijklmnop"

func setRequiredEnv(t *testing.T) {
	t.Setenv("AUTH_USER_ID_SECRET", validSecret)
	t.Setenv("DB_SHARD_DSNS", "postgres://a/0|postgres://b/1")
}

func TestLoad_WithOnlyRequiredVars_UsesDefaultsAndSplitsShardDSNs(t *testing.T) {
	setRequiredEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if len(cfg.Database.ShardDSNs) != 2 || cfg.Database.ShardDSNs[1] != "postgres://b/1" {
		t.Fatalf("ShardDSNs = %v, want 2 entries split on |", cfg.Database.ShardDSNs)
	}
	if cfg.Database.BucketCount != 1024 || cfg.Database.PoolSize != 7 {
		t.Fatalf("db defaults = %+v", cfg.Database)
	}
	if cfg.Queue.BatchWait != 100*time.Millisecond || cfg.Queue.RetryMaxAttempts != 5 {
		t.Fatalf("queue defaults = %+v", cfg.Queue)
	}
	if cfg.Server.RequestTimeout != 7*time.Second || cfg.Server.ShutdownTimeout != 15*time.Second {
		t.Fatalf("server defaults = %+v", cfg.Server)
	}
}

func TestLoad_WhenRequiredVarsAreEmpty_ReturnsError(t *testing.T) {
	t.Setenv("AUTH_USER_ID_SECRET", "")
	t.Setenv("DB_SHARD_DSNS", "")

	if _, err := Load(); err == nil {
		t.Fatal("expected an error when required variables are empty")
	}
}

func TestLoad_WhenUserIDSecretIsShorterThan32Chars_ReturnsError(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("AUTH_USER_ID_SECRET", "too-short")

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "AUTH_USER_ID_SECRET") {
		t.Fatalf("err = %v, want a secret-length error", err)
	}
}

func TestLoad_WhenBucketCountIsBelowShardCount_ReturnsError(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("DB_BUCKET_COUNT", "1")

	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "DB_BUCKET_COUNT") {
		t.Fatalf("err = %v, want a bucket-count error", err)
	}
}

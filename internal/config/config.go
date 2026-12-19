// Package config loads settings from the environment (.env in local dev).
package config

import (
	"errors"
	"io/fs"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/joho/godotenv"
)

type Config struct {
	Server   ServerConfig   `envPrefix:"SERVER_"`
	Auth     AuthConfig     `envPrefix:"AUTH_"`
	Database DatabaseConfig `envPrefix:"DB_"`
	Queue    QueueConfig    `envPrefix:"QUEUE_"`
}

// QueueConfig: one set of values, used by every shard's queue.

type QueueConfig struct {
	Capacity  int           `env:"CAPACITY"   envDefault:"10000"`
	BatchSize int           `env:"BATCH_SIZE" envDefault:"500"`
	BatchWait time.Duration `env:"BATCH_WAIT" envDefault:"100ms"`

	// Circuit breaker
	MaxErrorsInWindow  int           `env:"BREAKER_MAX_ERRORS"      envDefault:"5"`
	ErrorWindow        time.Duration `env:"BREAKER_ERROR_WINDOW"    envDefault:"30s"`
	InitialBackoffTime time.Duration `env:"BREAKER_INITIAL_BACKOFF" envDefault:"2s"`
	MaxBackoffTime     time.Duration `env:"BREAKER_MAX_BACKOFF"     envDefault:"30s"`

	// Retry scheduler
	RetryBaseBackoff time.Duration `env:"RETRY_BASE_BACKOFF" envDefault:"1s"`
	RetryMaxBackoff  time.Duration `env:"RETRY_MAX_BACKOFF"  envDefault:"16s"`
	RetryMaxAttempts uint32        `env:"RETRY_MAX_ATTEMPTS" envDefault:"5"` // DB failures before a batch is failed
}

type ServerConfig struct {
	Port string `env:"PORT" envDefault:"8080"`
	// How long a signup request waits for its job's result.
	RequestTimeout time.Duration `env:"REQUEST_TIMEOUT" envDefault:"7s"`
	// Total time allowed for graceful shutdown (HTTP + queue draining).
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"15s"`
}

type AuthConfig struct {
	// HMAC key for userId = HMAC(secret, googleSub). Never rotate (see future.md).
	UserIDSecret string `env:"USER_ID_SECRET,required,unset"`
}

type DatabaseConfig struct {
	// One DSN per shard, "|"-separated. The position is the shard ID: never reorder.
	ShardDSNs []string `env:"SHARD_DSNS,required,unset" envSeparator:"|"`
	// Fixed number of virtual buckets. Decided once; changing it moves every user.
	BucketCount int `env:"BUCKET_COUNT" envDefault:"1024"`
	// Connections per shard on this instance.
	PoolSize int `env:"POOL_SIZE" envDefault:"7"`
}

const minSecretLen = 32

// Load reads .env if present, then parses and validates the environment.
func Load() (Config, error) {
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return Config{}, err
	}

	var cfg Config
	if err := env.Parse(&cfg); err != nil {
		return Config{}, err
	}
	if err := errors.Join(cfg.Auth.validate(), cfg.Database.validate()); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (a AuthConfig) validate() error {
	if len(a.UserIDSecret) < minSecretLen {
		return errors.New("AUTH_USER_ID_SECRET must be at least 32 characters")
	}
	return nil
}

func (d DatabaseConfig) validate() error {
	var errs []error
	if d.BucketCount < len(d.ShardDSNs) {
		errs = append(errs, errors.New("DB_BUCKET_COUNT must be at least the number of shards"))
	}
	if d.PoolSize < 1 {
		errs = append(errs, errors.New("DB_POOL_SIZE must be at least 1"))
	}
	return errors.Join(errs...)
}

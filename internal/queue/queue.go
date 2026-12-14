// Package queue holds one in-memory signup queue per shard and its workers.
// It knows nothing about HTTP.
package queue

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"gorm.io/gorm"

	"high-throughput-signup/internal/config"
	"high-throughput-signup/internal/domain"
)

var (
	ErrQueueFull        = errors.New("signup queue is full")
	ErrRetriesExhausted = errors.New("signup failed after all retries")
)

type Queue struct {
	MainJobChannel    chan *domain.SignupJob // fresh signups
	RetryJobChannel   chan *domain.JobsBatch // failed / breaker-rejected batches → scheduler
	ReadyRetryChannel chan *domain.JobsBatch // batches whose backoff is over → workers

	BatchSize int
	BatchWait time.Duration

	// One breaker per shard queue, shared by all its workers.
	circuitBreaker *CircuitBreaker

	nextBatchID atomic.Int64

	workerCount int
	wg          sync.WaitGroup

	writer *gorm.DB

	retryBaseBackoff time.Duration
	retryMaxBackoff  time.Duration
	retryMaxAttempts uint32
}

func NewQueue(cfg config.QueueConfig, workerCount int, writer *gorm.DB) *Queue {
	return &Queue{
		MainJobChannel:    make(chan *domain.SignupJob, cfg.Capacity),
		RetryJobChannel:   make(chan *domain.JobsBatch, cfg.Capacity),
		ReadyRetryChannel: make(chan *domain.JobsBatch, cfg.Capacity),

		BatchSize:   cfg.BatchSize,
		BatchWait:   cfg.BatchWait,
		workerCount: workerCount,

		writer: writer,

		circuitBreaker: NewCircuitBreaker(
			cfg.MaxErrorsInWindow,
			cfg.ErrorWindow,
			cfg.InitialBackoffTime,
			cfg.MaxBackoffTime,
		),

		retryBaseBackoff: cfg.RetryBaseBackoff,
		retryMaxBackoff:  cfg.RetryMaxBackoff,
		retryMaxAttempts: cfg.RetryMaxAttempts,
	}
}

// Enqueue never blocks: a full queue is rejected immediately (the caller answers 503).
func (q *Queue) Enqueue(job *domain.SignupJob) error {
	select {
	case q.MainJobChannel <- job:
		return nil
	default:
		return ErrQueueFull
	}
}

// Start runs the workers and the retry scheduler.
func (q *Queue) Start(ctx context.Context) {
	q.StartWorkers(ctx)

	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		q.RetryScheduler(ctx)
	}()
}

// Wait blocks until every goroutine started by Start has returned.
func (q *Queue) Wait() {
	q.wg.Wait()
}

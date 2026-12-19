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
	ErrShuttingDown     = errors.New("signup queue is shutting down")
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

	// Shutdown.
	admitMu  sync.RWMutex // Enqueue holds R; BeginShutdown holds W → no job slips in after draining starts
	draining atomic.Bool  // set once; workers and processBatch read it

	// ctrl + c handle krne ke liye
	stop          context.CancelFunc
	schedulerDone chan struct{} // closed when the scheduler has handed every pending retry to the workers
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

		schedulerDone: make(chan struct{}),
	}
}

// Enqueue never blocks: a full queue is rejected immediately (the caller answers 503).
// Once shutdown has begun, every new job is rejected.
func (q *Queue) Enqueue(job *domain.SignupJob) error {
	q.admitMu.RLock()
	defer q.admitMu.RUnlock()

	if q.draining.Load() {
		return ErrShuttingDown
	}

	select {
	case q.MainJobChannel <- job:
		return nil
	default:
		return ErrQueueFull
	}
}

// Start runs the workers and the retry scheduler until BeginShutdown (or ctx) stops them.
func (q *Queue) Start(ctx context.Context) {
	runCtx, cancel := context.WithCancel(ctx)
	q.stop = cancel

	q.StartWorkers(runCtx)

	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		q.RetryScheduler(runCtx)
	}()
}

// BeginShutdown stops admitting jobs and switches workers and scheduler to drain mode:
//   - workers flush their partial batches now (no waiting for BatchWait),
//   - the scheduler releases every pending retry immediately for one last attempt,
//   - failures are no longer re-queued; jobs get their final result.
//
// It returns immediately; use Wait to block until draining is done.
func (q *Queue) BeginShutdown() {
	q.admitMu.Lock()
	alreadyDraining := q.draining.Swap(true)
	q.admitMu.Unlock()

	if !alreadyDraining && q.stop != nil {
		q.stop()
	}
}

// Wait blocks until every worker and the scheduler have finished draining,
// or ctx ends first (then the remaining work is abandoned).
func (q *Queue) Wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		q.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

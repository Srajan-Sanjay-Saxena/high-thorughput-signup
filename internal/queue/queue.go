// Package queue holds one in-memory signup queue per shard and its workers.
// It knows nothing about HTTP.
package queue

import (
	"context"
	"errors"
	"sync"
	"time"

	"high-throughput-signup/internal/domain"
)

var ErrQueueFull = errors.New("signup queue is full")

type Queue struct {
	MainJobChannel    chan *domain.SignupJob
	RetryJobChannel   chan *domain.JobsBatch
	ReadyRetryChannel chan *domain.JobsBatch

	BatchSize int
	BatchWait time.Duration

	workerCount int
	wg          sync.WaitGroup
}

func NewQueue(capacity, batchSize int, batchWait time.Duration, workerCount int) *Queue {
	return &Queue{
		MainJobChannel:    make(chan *domain.SignupJob, capacity),
		RetryJobChannel:   make(chan *domain.JobsBatch, capacity),
		ReadyRetryChannel: make(chan *domain.JobsBatch, capacity),
		BatchSize:         batchSize,
		BatchWait:         batchWait,
		workerCount:       workerCount,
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

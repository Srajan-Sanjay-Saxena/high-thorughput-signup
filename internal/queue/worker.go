package queue

import (
	"context"
	"time"

	"high-throughput-signup/internal/domain"
)

// StartWorkers starts workerCount goroutines, each with its own local batch.
func (q *Queue) StartWorkers(ctx context.Context) {
	for i := 0; i < q.workerCount; i++ {
		q.wg.Add(1)

		go func() {
			defer q.wg.Done()
			q.worker(ctx)
		}()
	}
}

func (q *Queue) newBatch() *domain.JobsBatch {
	return &domain.JobsBatch{Jobs: make([]*domain.SignupJob, 0, q.BatchSize)}
}

// worker collects jobs into a batch:
//   - the first job of an empty batch starts a one-shot timer (and gets the batch an ID),
//   - a full batch is flushed immediately,
//   - otherwise the batch is flushed when the timer fires.
//
// Cancelling ctx stops it immediately (no draining yet).
func (q *Queue) worker(ctx context.Context) {
	batch := q.newBatch()

	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	var batchTimerC <-chan time.Time // nil until the batch's first job

	for {
		// One select. The retry case is first for readability only:
		// Go picks randomly among ready cases, so order is not priority.
		select {
		case <-ctx.Done():
			return

		case retryBatch := <-q.ReadyRetryChannel:
			// Flush pending new jobs before the already-formed retry batch.
			if len(batch.Jobs) > 0 {
				q.flush(batch)
				batch = q.newBatch()

				stopAndDrainTimer(timer)
				batchTimerC = nil
			}

			q.processBatch(retryBatch)

		case job := <-q.MainJobChannel:
			if len(batch.Jobs) == 0 {
				batch.ID = q.nextBatchID.Add(1)

				timer.Reset(q.BatchWait)
				batchTimerC = timer.C
			}

			batch.Jobs = append(batch.Jobs, job)

			if len(batch.Jobs) >= q.BatchSize {
				q.flush(batch)
				batch = q.newBatch()

				stopAndDrainTimer(timer)
				batchTimerC = nil
			}

		case <-batchTimerC:
			q.flush(batch)
			batch = q.newBatch()

			batchTimerC = nil
		}
	}
}

// stopAndDrainTimer stops the timer and, if it already fired, removes the
// pending value from timer.C without blocking.
func stopAndDrainTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func (q *Queue) flush(batch *domain.JobsBatch) {
	q.processBatch(batch)
}

// processBatch is the single entry point to the DB, for fresh and retry batches.
// Every path ends with each job's Result filled, or the batch sent to retry.
func (q *Queue) processBatch(batch *domain.JobsBatch) {
	// Breaker open: don't touch the DB. Not a DB attempt, so RetryAttempt stays.
	if !q.circuitBreaker.AllowRequest() {
		q.RetryJobChannel <- batch
		return
	}

	if err := insertBatch(q.writer, batch); err != nil {
		q.circuitBreaker.RecordFailure()

		batch.RetryAttempt++
		if batch.RetryAttempt > q.retryMaxAttempts {
			batch.Complete(ErrRetriesExhausted) // final signal: the handlers stop waiting
			return
		}

		q.RetryJobChannel <- batch
		return
	}

	q.circuitBreaker.RecordSuccess()
	batch.Complete(nil) // final signal: every user in the batch is saved
}

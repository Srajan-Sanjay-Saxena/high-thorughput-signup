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

// addJob appends a job, giving the batch its ID at the first job.
func (q *Queue) addJob(batch *domain.JobsBatch, job *domain.SignupJob) {
	if len(batch.Jobs) == 0 {
		batch.ID = q.nextBatchID.Add(1)
	}
	batch.Jobs = append(batch.Jobs, job)
}

// worker collects jobs into a batch:
//   - the first job of an empty batch starts a one-shot timer (and gets the batch an ID),
//   - a full batch is flushed immediately,
//   - otherwise the batch is flushed when the timer fires.
//
// When ctx is cancelled (shutdown), the worker doesn't just return: it drains.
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
			q.drain(batch)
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
				timer.Reset(q.BatchWait)
				batchTimerC = timer.C
			}

			q.addJob(batch, job)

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

// drain runs after shutdown starts. It processes everything still in flight:
// the worker's own partial batch, queued jobs, and every retry the scheduler
// releases. It never waits for BatchWait: whenever nothing is ready, the
// partial batch is flushed. It returns once the scheduler is done and all
// channels are empty.
func (q *Queue) drain(batch *domain.JobsBatch) {
	for {
		select {
		case rb := <-q.ReadyRetryChannel:
			q.processBatch(rb)

		case rb := <-q.RetryJobChannel: // re-queued just before draining started
			q.processBatch(rb)

		case job := <-q.MainJobChannel:
			q.addJob(batch, job)
			if len(batch.Jobs) >= q.BatchSize {
				q.flush(batch)
				batch = q.newBatch()
			}

		default:
			// Nothing ready right now: send what we hold instead of waiting.
			if len(batch.Jobs) > 0 {
				q.flush(batch)
				batch = q.newBatch()
				continue
			}

			// Empty-handed: block until more arrives or the scheduler finishes.
			select {
			case rb := <-q.ReadyRetryChannel:
				q.processBatch(rb)
			case rb := <-q.RetryJobChannel:
				q.processBatch(rb)
			case job := <-q.MainJobChannel:
				q.addJob(batch, job)
			case <-q.schedulerDone:
				if q.channelsEmpty() {
					return
				}
			}
		}
	}
}

func (q *Queue) channelsEmpty() bool {
	return len(q.MainJobChannel) == 0 && len(q.ReadyRetryChannel) == 0 && len(q.RetryJobChannel) == 0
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
// While draining, nothing is re-queued: every job gets its final result.
func (q *Queue) processBatch(batch *domain.JobsBatch) {
	// Breaker open: don't touch the DB. Not a DB attempt, so RetryAttempt stays.
	if !q.circuitBreaker.AllowRequest() {
		if q.draining.Load() {
			batch.Complete(ErrShuttingDown)
			return
		}
		q.RetryJobChannel <- batch
		return
	}

	if err := insertBatch(q.writer, batch); err != nil {
		q.circuitBreaker.RecordFailure()

		batch.RetryAttempt++
		switch {
		case batch.RetryAttempt > q.retryMaxAttempts:
			batch.Complete(ErrRetriesExhausted) // final signal: the handlers stop waiting
		case q.draining.Load():
			batch.Complete(ErrShuttingDown) // no retries after shutdown began
		default:
			q.RetryJobChannel <- batch
		}
		return
	}

	q.circuitBreaker.RecordSuccess()
	batch.Complete(nil) // final signal: every user in the batch is saved
}

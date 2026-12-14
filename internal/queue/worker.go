package queue

import (
	"time"

	"high-throughput-signup/internal/domain"
)

// StartWorkers starts workerCount goroutines, each with its own local batch.
func (q *Queue) StartWorkers() {
	for i := 0; i < q.workerCount; i++ {
		q.wg.Add(1)

		go func() {
			defer q.wg.Done()
			q.worker()
		}()
	}
}

// worker collects jobs into a batch:
//   - the first job of an empty batch starts a one-shot timer,
//   - a full batch is flushed immediately,
//   - otherwise the batch is flushed when the timer fires.
func (q *Queue) worker() {
	batch := make([]*domain.SignupJob, 0, q.BatchSize)

	timer := time.NewTimer(time.Hour)
	timer.Stop()

	var batchTimerC <-chan time.Time // nil until the batch's first job

	for {
		// One select. The retry case is first for readability only:
		// Go picks randomly among ready cases, so order is not priority.
		select {
		case retryBatch := <-q.ReadyRetryChannel:
			// Flush pending new jobs before the already-formed retry batch.
			if len(batch) > 0 {
				q.flush(batch)
				batch = make([]*domain.SignupJob, 0, q.BatchSize)

				stopAndDrainTimer(timer)
				batchTimerC = nil
			}

			q.flush(retryBatch.Jobs)

		case job := <-q.MainJobChannel:
			if len(batch) == 0 {
				timer.Reset(q.BatchWait)
				batchTimerC = timer.C
			}

			batch = append(batch, job)

			if len(batch) >= q.BatchSize {
				q.flush(batch)
				batch = make([]*domain.SignupJob, 0, q.BatchSize)

				stopAndDrainTimer(timer)
				batchTimerC = nil
			}

		case <-batchTimerC:
			q.flush(batch)
			batch = make([]*domain.SignupJob, 0, q.BatchSize)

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

func (q *Queue) flush(jobs []*domain.SignupJob) {
	// TODO: batch processing pipeline.
	_ = jobs
}

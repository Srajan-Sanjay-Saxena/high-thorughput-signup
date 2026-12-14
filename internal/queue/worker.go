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

// worker collects jobs and flushes when the batch is full or the ticker fires.
// Note: the ticker runs from worker startup, not from the batch's first job.
func (q *Queue) worker() {
	batch := make([]*domain.SignupJob, 0, q.BatchSize)
	ticker := time.NewTicker(q.BatchWait)
	defer ticker.Stop()

	for {
		select {
		case job := <-q.MainJobChannel:
			batch = append(batch, job)

			if len(batch) >= q.BatchSize {
				q.flush(batch)
				batch = make([]*domain.SignupJob, 0, q.BatchSize)
			}

		case retryBatch := <-q.ReadyRetryChannel:
			// TODO: process retryBatch (wired into the pipeline later).
			_ = retryBatch

		case <-ticker.C:
			if len(batch) > 0 {
				q.flush(batch)
				batch = make([]*domain.SignupJob, 0, q.BatchSize)
			}
		}
	}
}

func (q *Queue) flush(jobs []*domain.SignupJob) {
	// TODO: batch processing pipeline.
	_ = jobs
}

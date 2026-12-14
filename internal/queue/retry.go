package queue

import (
	"container/heap"
	"context"
	"time"

	"high-throughput-signup/internal/domain"
)

// RetryEntry is one failed batch and the time it may be retried.
type RetryEntry struct {
	Batch       *domain.JobsBatch
	AvailableAt time.Time
}

// RetryHeap is a min-heap: the earliest AvailableAt is always at index 0.
type RetryHeap []*RetryEntry

func (h RetryHeap) Len() int           { return len(h) }
func (h RetryHeap) Less(i, j int) bool { return h[i].AvailableAt.Before(h[j].AvailableAt) }
func (h RetryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *RetryHeap) Push(value any) {
	*h = append(*h, value.(*RetryEntry))
}

func (h *RetryHeap) Pop() any {
	old := *h
	n := len(old)

	entry := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]

	return entry
}

// RetryScheduler keeps failed batches until their backoff ends, then releases
// them to ReadyRetryChannel. One reusable timer is set to the earliest deadline.
// On shutdown it releases every pending batch at once (one last attempt),
// then closes schedulerDone.
func (q *Queue) RetryScheduler(ctx context.Context) {
	retryQueue := &RetryHeap{}
	heap.Init(retryQueue)

	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	var timerC <-chan time.Time

	for {
		// Point the timer at the earliest retry, or disable it when nothing waits.
		if retryQueue.Len() > 0 {
			next := (*retryQueue)[0]
			duration := time.Until(next.AvailableAt)
			if duration < 0 {
				duration = 0
			}

			stopAndDrainTimer(timer)
			timer.Reset(duration)
			timerC = timer.C
		} else {
			stopAndDrainTimer(timer)
			timerC = nil
		}

		select {
		case <-ctx.Done():
			q.releaseAll(retryQueue)
			return

		case batch := <-q.RetryJobChannel:
			// RetryAttempt is NOT incremented here: processBatch does that only
			// after a real DB failure. A breaker rejection keeps its count.
			heap.Push(retryQueue, &RetryEntry{
				Batch:       batch,
				AvailableAt: time.Now().Add(q.retryDelay(batch.RetryAttempt)),
			})

		case <-timerC:
			now := time.Now()

			// Release every batch whose retry time has passed.
			for retryQueue.Len() > 0 {
				entry := (*retryQueue)[0]
				if entry.AvailableAt.After(now) {
					break
				}

				heap.Pop(retryQueue)

				select {
				case q.ReadyRetryChannel <- entry.Batch:
				case <-ctx.Done():
					heap.Push(retryQueue, entry) // don't lose it: release it with the rest
					q.releaseAll(retryQueue)
					return
				}
			}
		}
	}
}

// releaseAll hands every pending batch to the draining workers, ignoring backoff,
// then signals that the scheduler is done.
func (q *Queue) releaseAll(retryQueue *RetryHeap) {
	for retryQueue.Len() > 0 {
		entry := heap.Pop(retryQueue).(*RetryEntry)
		q.ReadyRetryChannel <- entry.Batch // workers are draining, so this is consumed
	}
	close(q.schedulerDone)
}

// retryDelay: attempt 0 (breaker rejection) and 1 → base; then doubles, capped.
// With base 1s, max 16s: 1s, 1s, 2s, 4s, 8s, 16s.
func (q *Queue) retryDelay(retryAttempt uint32) time.Duration {
	delay := q.retryBaseBackoff
	if retryAttempt == 0 {
		return delay
	}

	for i := uint32(1); i < retryAttempt; i++ {
		delay *= 2
		if delay >= q.retryMaxBackoff {
			return q.retryMaxBackoff
		}
	}

	return min(delay, q.retryMaxBackoff)
}

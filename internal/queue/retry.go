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
func (q *Queue) RetryScheduler(ctx context.Context) {
	retryQueue := &RetryHeap{}
	heap.Init(retryQueue)

	timer := time.NewTimer(time.Hour)
	timer.Stop()

	var timerC <-chan time.Time

	for {
		// Point the timer at the earliest retry, or disable it when nothing waits.
		if retryQueue.Len() > 0 {
			next := (*retryQueue)[0]
			duration := time.Until(next.AvailableAt)
			if duration < 0 {
				duration = 0
			}

			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}

			timer.Reset(duration)
			timerC = timer.C
		} else {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}

			timerC = nil
		}

		select {
		case <-ctx.Done():
			timer.Stop()
			return

		case batch := <-q.RetryJobChannel:
			batch.RetryAttempt++

			if batch.RetryAttempt > 5 {
				// TODO: handle exhausted retries.
				continue
			}

			// Exponential backoff: 1s, 2s, 4s, 8s, 16s.
			backoff := time.Second * time.Duration(1<<(batch.RetryAttempt-1))

			heap.Push(retryQueue, &RetryEntry{
				Batch:       batch,
				AvailableAt: time.Now().Add(backoff),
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
					timer.Stop()
					return
				}
			}
		}
	}
}

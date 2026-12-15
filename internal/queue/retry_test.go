package queue

import (
	"container/heap"
	"testing"
	"time"
)

func TestQueueRetryDelay_ForEachAttempt_DoublesFromBaseAndCapsAtMax(t *testing.T) {
	q := &Queue{retryBaseBackoff: time.Second, retryMaxBackoff: 16 * time.Second}

	cases := []struct {
		attempt uint32
		want    time.Duration
	}{
		{0, 1 * time.Second}, // breaker rejection
		{1, 1 * time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{5, 16 * time.Second},
		{6, 16 * time.Second}, // capped
		{60, 16 * time.Second},
	}

	for _, c := range cases {
		if got := q.retryDelay(c.attempt); got != c.want {
			t.Errorf("retryDelay(%d) = %v, want %v", c.attempt, got, c.want)
		}
	}
}

func TestRetryHeapPop_WithEntriesPushedOutOfOrder_ReturnsEarliestFirst(t *testing.T) {
	now := time.Now()
	h := &RetryHeap{}
	heap.Init(h)

	for _, offset := range []time.Duration{5, 1, 4, 2, 3} {
		heap.Push(h, &RetryEntry{AvailableAt: now.Add(offset * time.Second)})
	}

	var last time.Time
	for h.Len() > 0 {
		e := heap.Pop(h).(*RetryEntry)
		if e.AvailableAt.Before(last) {
			t.Fatalf("popped %v after %v: heap order broken", e.AvailableAt, last)
		}
		last = e.AvailableAt
	}
}

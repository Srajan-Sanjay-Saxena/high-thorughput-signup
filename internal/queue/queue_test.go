package queue

import (
	"errors"
	"testing"
	"time"

	"high-throughput-signup/internal/config"
	"high-throughput-signup/internal/domain"
)

func newTestQueueConfig() config.QueueConfig {
	return config.QueueConfig{
		Capacity:           100,
		BatchSize:          10,
		BatchWait:          20 * time.Millisecond,
		MaxErrorsInWindow:  100, // keep the breaker out of the way unless a test opens it
		ErrorWindow:        time.Second,
		InitialBackoffTime: time.Second,
		MaxBackoffTime:     time.Second,
		RetryBaseBackoff:   20 * time.Millisecond,
		RetryMaxBackoff:    100 * time.Millisecond,
		RetryMaxAttempts:   3,
	}
}

func newTestJob(id string) *domain.SignupJob {
	return domain.NewSignupJob(id, "sub-"+id, id+"@x.com", "N")
}

func forceBreakerOpen(q *Queue) {
	q.circuitBreaker.mu.Lock()
	q.circuitBreaker.state = CircuitOpen
	q.circuitBreaker.openUntil = time.Now().Add(time.Hour)
	q.circuitBreaker.mu.Unlock()
}

func TestQueueEnqueue_WhenQueueIsFull_ReturnsErrQueueFullWithoutBlocking(t *testing.T) {
	cfg := newTestQueueConfig()
	cfg.Capacity = 1
	q := NewQueue(cfg, 1, nil)

	if err := q.Enqueue(newTestJob("a")); err != nil {
		t.Fatalf("first Enqueue: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- q.Enqueue(newTestJob("b")) }()

	select {
	case err := <-done:
		if !errors.Is(err, ErrQueueFull) {
			t.Fatalf("err = %v, want ErrQueueFull", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Enqueue blocked on a full queue")
	}
}

func TestQueueEnqueue_AfterBeginShutdown_ReturnsErrShuttingDown(t *testing.T) {
	q := NewQueue(newTestQueueConfig(), 1, nil)
	q.BeginShutdown()

	if err := q.Enqueue(newTestJob("a")); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("err = %v, want ErrShuttingDown", err)
	}
}

func TestQueueProcessBatch_WhenBreakerIsOpen_SendsBatchToRetryWithoutCountingAnAttempt(t *testing.T) {
	q := NewQueue(newTestQueueConfig(), 1, nil) // nil writer: the DB must not be touched
	forceBreakerOpen(q)

	batch := &domain.JobsBatch{Jobs: []*domain.SignupJob{newTestJob("a")}}
	q.processBatch(batch)

	select {
	case got := <-q.RetryJobChannel:
		if got.RetryAttempt != 0 {
			t.Fatalf("RetryAttempt = %d, want 0 (no DB attempt happened)", got.RetryAttempt)
		}
	default:
		t.Fatal("breaker-rejected batch was not sent to the retry scheduler")
	}
}

func TestQueueProcessBatch_WhenBreakerIsOpenWhileDraining_CompletesJobsWithErrShuttingDown(t *testing.T) {
	q := NewQueue(newTestQueueConfig(), 1, nil)
	forceBreakerOpen(q)
	q.BeginShutdown()

	job := newTestJob("a")
	q.processBatch(&domain.JobsBatch{Jobs: []*domain.SignupJob{job}})

	if err := <-job.Result; !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("Result = %v, want ErrShuttingDown", err)
	}
	if len(q.RetryJobChannel) != 0 {
		t.Fatal("nothing may be re-queued while draining")
	}
}

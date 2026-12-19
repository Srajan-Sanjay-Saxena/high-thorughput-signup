//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"high-throughput-signup/internal/domain"
	"high-throughput-signup/internal/queue"
)

// ---------- pipeline ----------

func TestQueue_EveryJobGetsSavedAndAnswered(t *testing.T) {
	db := newDB(t, true)
	q := queue.NewQueue(queueConfig(), 4, db)
	startQueue(t, q)

	jobs := make([]*domain.SignupJob, 50)
	for i := range jobs {
		jobs[i] = newJob(fmt.Sprintf("u%02d", i))
		if err := q.Enqueue(jobs[i]); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	for _, job := range jobs {
		if err := waitResult(t, job, 5*time.Second); err != nil {
			t.Fatalf("job %s: %v", job.UserID, err)
		}
	}
	if n := countUsers(t, db); n != 50 {
		t.Fatalf("rows = %d, want 50", n)
	}
}

func TestQueue_DuplicatesAreSkippedNotFailed(t *testing.T) {
	db := newDB(t, true)
	q := queue.NewQueue(queueConfig(), 1, db)
	startQueue(t, q)

	// "a" signs up first.
	first := newJob("a")
	_ = q.Enqueue(first)
	if err := waitResult(t, first, 3*time.Second); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// "a" again (retry), and "b" twice in a row (double-click, likely the same batch).
	again, b1, b2 := newJob("a"), newJob("b"), newJob("b")
	for _, j := range []*domain.SignupJob{again, b1, b2} {
		_ = q.Enqueue(j)
	}
	for _, j := range []*domain.SignupJob{again, b1, b2} {
		if err := waitResult(t, j, 3*time.Second); err != nil {
			t.Fatalf("duplicate %s must succeed, got %v", j.UserID, err)
		}
	}

	if n := countUsers(t, db); n != 2 {
		t.Fatalf("rows = %d, want 2 (a, b)", n)
	}
}

func TestQueue_FullBatchIsSentWithoutWaiting(t *testing.T) {
	db := newDB(t, true)
	cfg := queueConfig()
	cfg.BatchSize = 5
	cfg.BatchWait = time.Hour // only "batch is full" can trigger the flush
	q := queue.NewQueue(cfg, 1, db)
	startQueue(t, q)

	jobs := make([]*domain.SignupJob, 5)
	for i := range jobs {
		jobs[i] = newJob(fmt.Sprintf("f%d", i))
		_ = q.Enqueue(jobs[i])
	}

	for _, job := range jobs {
		if err := waitResult(t, job, 3*time.Second); err != nil {
			t.Fatalf("job %s: %v", job.UserID, err)
		}
	}
}

// ---------- retries ----------

func TestQueue_RetrySucceedsOnceTheDBRecovers(t *testing.T) {
	db := newDB(t, false) // no users table yet: every INSERT fails
	q := queue.NewQueue(queueConfig(), 1, db)
	startQueue(t, q)

	job := newJob("r1")
	_ = q.Enqueue(job)

	time.Sleep(60 * time.Millisecond) // first attempt fails → retry scheduler
	createUsersTable(t, db)           // the "DB recovers"

	if err := waitResult(t, job, 3*time.Second); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}
	if n := countUsers(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestQueue_RetriesExhaustedIsReportedToTheJob(t *testing.T) {
	db := newDB(t, false) // no users table: every attempt fails
	cfg := queueConfig()
	cfg.RetryMaxAttempts = 2
	q := queue.NewQueue(cfg, 1, db)
	startQueue(t, q)

	job := newJob("x1")
	_ = q.Enqueue(job)

	if err := waitResult(t, job, 3*time.Second); !errors.Is(err, queue.ErrRetriesExhausted) {
		t.Fatalf("Result = %v, want ErrRetriesExhausted", err)
	}
}

// ---------- graceful shutdown ----------

func TestShutdown_FlushesPartialBatchImmediately(t *testing.T) {
	db := newDB(t, true)
	cfg := queueConfig()
	cfg.BatchSize = 100
	cfg.BatchWait = time.Hour // without draining, these jobs would wait an hour
	q := queue.NewQueue(cfg, 2, db)
	q.Start(context.Background())

	jobs := []*domain.SignupJob{newJob("s1"), newJob("s2"), newJob("s3")}
	for _, job := range jobs {
		_ = q.Enqueue(job)
	}
	time.Sleep(30 * time.Millisecond) // let a worker pick them into its local batch

	started := time.Now()
	shutdownQueue(t, q)

	for _, job := range jobs {
		if err := waitResult(t, job, 2*time.Second); err != nil {
			t.Fatalf("job %s: %v", job.UserID, err)
		}
	}
	if took := time.Since(started); took > time.Second {
		t.Fatalf("drain took %v: partial batch should be flushed immediately", took)
	}
	if n := countUsers(t, db); n != 3 {
		t.Fatalf("rows = %d, want 3", n)
	}
}

func TestShutdown_PendingRetryGetsALastAttempt(t *testing.T) {
	db := newDB(t, false) // first attempt will fail
	cfg := queueConfig()
	cfg.RetryBaseBackoff = time.Hour // without draining it would wait an hour
	cfg.RetryMaxBackoff = time.Hour
	q := queue.NewQueue(cfg, 1, db)
	q.Start(context.Background())

	job := newJob("p1")
	_ = q.Enqueue(job)

	time.Sleep(100 * time.Millisecond) // first attempt fails → parked in the retry heap
	createUsersTable(t, db)

	shutdownQueue(t, q) // scheduler must release it for one last attempt

	if err := waitResult(t, job, 3*time.Second); err != nil {
		t.Fatalf("expected the last attempt to succeed, got %v", err)
	}
	if n := countUsers(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestShutdown_NewJobsRejectedAfterDraining(t *testing.T) {
	db := newDB(t, true)
	q := queue.NewQueue(queueConfig(), 1, db)
	q.Start(context.Background())
	shutdownQueue(t, q)

	if err := q.Enqueue(newJob("late")); !errors.Is(err, queue.ErrShuttingDown) {
		t.Fatalf("err = %v, want ErrShuttingDown", err)
	}
}

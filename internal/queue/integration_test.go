package queue

// Integration tests: a real Postgres in a testcontainers container.
// Skipped with `go test -short`. Each test gets its own fresh database.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"gorm.io/gorm"

	"high-throughput-signup/internal/database"
	"high-throughput-signup/internal/domain"
)

var (
	pgOnce    sync.Once
	pgCtr     *tcpostgres.PostgresContainer
	pgBaseDSN string // .../signup?sslmode=disable
	pgErr     error
	dbCounter atomic.Int64
)

func TestMain(m *testing.M) {
	code := m.Run()
	if pgCtr != nil {
		_ = testcontainers.TerminateContainer(pgCtr)
	}
	os.Exit(code)
}

// startPostgres starts one container for the whole package, on first use.
func startPostgres(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("integration test: needs Docker (run without -short)")
	}

	pgOnce.Do(func() {
		ctx := context.Background()
		pgCtr, pgErr = tcpostgres.Run(ctx, "postgres:17-alpine",
			tcpostgres.WithDatabase("signup"),
			tcpostgres.WithUsername("app"),
			tcpostgres.WithPassword("app"),
			tcpostgres.BasicWaitStrategies(),
		)
		if pgErr != nil {
			return
		}
		pgBaseDSN, pgErr = pgCtr.ConnectionString(ctx, "sslmode=disable")
	})
	if pgErr != nil {
		t.Fatalf("start postgres container: %v", pgErr)
	}
}

// newDB creates an isolated database; migrate controls whether the users table exists.
func newDB(t *testing.T, migrate bool) *gorm.DB {
	t.Helper()
	startPostgres(t)

	name := fmt.Sprintf("test_%d", dbCounter.Add(1))
	admin, err := database.Open(pgBaseDSN, 1)
	if err != nil {
		t.Fatalf("open admin db: %v", err)
	}
	if err := admin.Exec("CREATE DATABASE " + name).Error; err != nil {
		t.Fatalf("create database: %v", err)
	}
	closeDB(admin)

	db, err := database.Open(strings.Replace(pgBaseDSN, "/signup?", "/"+name+"?", 1), 4)
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	t.Cleanup(func() { closeDB(db) })

	if migrate {
		migrateUsers(t, db)
	}
	return db
}

func migrateUsers(t *testing.T, db *gorm.DB) {
	t.Helper()
	var h database.DBHandler
	if err := h.MigrateUser(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
}

func closeDB(db *gorm.DB) {
	if s, err := db.DB(); err == nil {
		_ = s.Close()
	}
}

func countUsers(t *testing.T, db *gorm.DB) int64 {
	t.Helper()
	var n int64
	if err := db.Model(&domain.User{}).Count(&n).Error; err != nil {
		t.Fatalf("count users: %v", err)
	}
	return n
}

func waitResult(t *testing.T, job *domain.SignupJob, within time.Duration) error {
	t.Helper()
	select {
	case err := <-job.Result:
		return err
	case <-time.After(within):
		t.Fatalf("job %s: no result within %v", job.UserID, within)
		return nil
	}
}

// startQueue starts q and makes sure it is shut down when the test ends.
func startQueue(t *testing.T, q *Queue) {
	t.Helper()
	q.Start(context.Background())
	t.Cleanup(func() {
		q.BeginShutdown()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := q.Wait(ctx); err != nil {
			t.Errorf("queue did not drain: %v", err)
		}
	})
}

// ---------- insertBatch ----------

func TestIntegration_InsertBatch_WritesAllRows(t *testing.T) {
	db := newDB(t, true)
	batch := &domain.JobsBatch{Jobs: []*domain.SignupJob{newJob("a"), newJob("b"), newJob("c")}}

	if err := insertBatch(db, batch); err != nil {
		t.Fatalf("insertBatch: %v", err)
	}
	if n := countUsers(t, db); n != 3 {
		t.Fatalf("rows = %d, want 3", n)
	}
}

func TestIntegration_InsertBatch_DuplicatesAreSkippedNotFailed(t *testing.T) {
	db := newDB(t, true)

	// "a" already exists (an earlier signup).
	if err := insertBatch(db, &domain.JobsBatch{Jobs: []*domain.SignupJob{newJob("a")}}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	// Same user again, the same user twice in one batch (double-click), and one new user.
	batch := &domain.JobsBatch{Jobs: []*domain.SignupJob{newJob("a"), newJob("b"), newJob("b")}}
	if err := insertBatch(db, batch); err != nil {
		t.Fatalf("insertBatch with duplicates must not fail: %v", err)
	}
	if n := countUsers(t, db); n != 2 {
		t.Fatalf("rows = %d, want 2 (a, b)", n)
	}
}

// ---------- queue pipeline ----------

func TestIntegration_Queue_EveryJobGetsSavedAndAnswered(t *testing.T) {
	db := newDB(t, true)
	q := NewQueue(testConfig(), 4, db)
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

func TestIntegration_Queue_FullBatchIsSentWithoutWaiting(t *testing.T) {
	db := newDB(t, true)
	cfg := testConfig()
	cfg.BatchSize = 5
	cfg.BatchWait = time.Hour // only "batch is full" can trigger the flush
	q := NewQueue(cfg, 1, db)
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

func TestIntegration_Queue_RetrySucceedsOnceTheDBRecovers(t *testing.T) {
	db := newDB(t, false) // no users table yet: every INSERT fails
	q := NewQueue(testConfig(), 1, db)
	startQueue(t, q)

	job := newJob("r1")
	_ = q.Enqueue(job)

	time.Sleep(60 * time.Millisecond) // first attempt fails, batch goes to the retry scheduler
	migrateUsers(t, db)               // the "DB recovers"

	if err := waitResult(t, job, 3*time.Second); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}
	if n := countUsers(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestIntegration_Queue_RetriesExhaustedIsReportedToTheJob(t *testing.T) {
	db := newDB(t, false) // never migrated: every attempt fails
	cfg := testConfig()
	cfg.RetryMaxAttempts = 2
	q := NewQueue(cfg, 1, db)
	startQueue(t, q)

	job := newJob("x1")
	_ = q.Enqueue(job)

	if err := waitResult(t, job, 3*time.Second); !errors.Is(err, ErrRetriesExhausted) {
		t.Fatalf("Result = %v, want ErrRetriesExhausted", err)
	}
}

// ---------- graceful shutdown ----------

func TestIntegration_Shutdown_FlushesPartialBatchImmediately(t *testing.T) {
	db := newDB(t, true)
	cfg := testConfig()
	cfg.BatchSize = 100
	cfg.BatchWait = time.Hour // without draining, these jobs would wait an hour
	q := NewQueue(cfg, 2, db)
	q.Start(context.Background())

	jobs := []*domain.SignupJob{newJob("s1"), newJob("s2"), newJob("s3")}
	for _, job := range jobs {
		_ = q.Enqueue(job)
	}
	time.Sleep(30 * time.Millisecond) // let a worker pick them into its local batch

	started := time.Now()
	q.BeginShutdown()

	for _, job := range jobs {
		if err := waitResult(t, job, 2*time.Second); err != nil {
			t.Fatalf("job %s: %v", job.UserID, err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.Wait(ctx); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	if took := time.Since(started); took > time.Second {
		t.Fatalf("drain took %v: partial batch should be flushed immediately", took)
	}
	if n := countUsers(t, db); n != 3 {
		t.Fatalf("rows = %d, want 3", n)
	}
}

func TestIntegration_Shutdown_PendingRetryGetsALastAttempt(t *testing.T) {
	db := newDB(t, false) // first attempt will fail
	cfg := testConfig()
	cfg.RetryBaseBackoff = time.Hour // without draining it would wait an hour
	cfg.RetryMaxBackoff = time.Hour
	q := NewQueue(cfg, 1, db)
	q.Start(context.Background())

	job := newJob("p1")
	_ = q.Enqueue(job)

	time.Sleep(100 * time.Millisecond) // first attempt fails → parked in the retry heap
	migrateUsers(t, db)

	q.BeginShutdown() // scheduler must release it for one last attempt

	if err := waitResult(t, job, 3*time.Second); err != nil {
		t.Fatalf("expected the last attempt to succeed, got %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.Wait(ctx); err != nil {
		t.Fatalf("Wait: %v", err)
	}
	if n := countUsers(t, db); n != 1 {
		t.Fatalf("rows = %d, want 1", n)
	}
}

func TestIntegration_Shutdown_NewJobsRejectedAfterDraining(t *testing.T) {
	db := newDB(t, true)
	q := NewQueue(testConfig(), 1, db)
	q.Start(context.Background())

	q.BeginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.Wait(ctx); err != nil {
		t.Fatalf("Wait: %v", err)
	}

	if err := q.Enqueue(newJob("late")); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("err = %v, want ErrShuttingDown", err)
	}
}

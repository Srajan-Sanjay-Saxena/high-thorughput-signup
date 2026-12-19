//go:build integration

// Package integration runs the service against a real Postgres started with
// testcontainers. Run with:
//
//	go test -tags=integration ./test/...
//
// One container is shared by the package; every test gets its own fresh databases.
package integration

import (
	"context"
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

	"high-throughput-signup/internal/config"
	"high-throughput-signup/internal/database"
	"high-throughput-signup/internal/domain"
	"high-throughput-signup/internal/queue"
)

const testSecret = "integration-secret-0123456789abcdefghij"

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

func startPostgres(t *testing.T) {
	t.Helper()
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

// newDB creates an isolated database. withTable controls whether the users table exists
// (a missing table is how tests simulate a failing database).
func newDB(t *testing.T, withTable bool) *gorm.DB {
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

	if withTable {
		createUsersTable(t, db)
	}
	return db
}

// createUsersTable is a test fixture. The service itself never creates schema.
func createUsersTable(t *testing.T, db *gorm.DB) {
	t.Helper()
	if err := db.AutoMigrate(&domain.User{}); err != nil {
		t.Fatalf("create users table: %v", err)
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

// queueConfig: fast timings so tests finish quickly; breaker kept out of the way.
func queueConfig() config.QueueConfig {
	return config.QueueConfig{
		Capacity:           1000,
		BatchSize:          10,
		BatchWait:          20 * time.Millisecond,
		MaxErrorsInWindow:  100,
		ErrorWindow:        time.Second,
		InitialBackoffTime: time.Second,
		MaxBackoffTime:     time.Second,
		RetryBaseBackoff:   20 * time.Millisecond,
		RetryMaxBackoff:    100 * time.Millisecond,
		RetryMaxAttempts:   3,
	}
}

func newJob(id string) *domain.SignupJob {
	return domain.NewSignupJob(id, "sub-"+id, id+"@x.com", "N")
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

// startQueue starts q and drains it when the test ends.
func startQueue(t *testing.T, q *queue.Queue) {
	t.Helper()
	q.Start(context.Background())
	t.Cleanup(func() { shutdownQueue(t, q) })
}

func shutdownQueue(t *testing.T, q *queue.Queue) {
	t.Helper()
	q.BeginShutdown()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := q.Wait(ctx); err != nil {
		t.Errorf("queue did not drain: %v", err)
	}
}

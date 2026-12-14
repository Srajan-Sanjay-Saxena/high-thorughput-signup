package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"high-throughput-signup/internal/config"
	"high-throughput-signup/internal/database"
	"high-throughput-signup/internal/handler"
	"high-throughput-signup/internal/queue"
	"high-throughput-signup/internal/service"
	"high-throughput-signup/internal/shard"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// One pool, one queue (with its breaker, workers and retry scheduler) per shard.
	var dbh database.DBHandler
	shards := make([]*shard.ShardConnections, 0, len(cfg.Database.ShardDSNs))
	queues := make(map[int]*queue.Queue, len(cfg.Database.ShardDSNs))
	writers := make([]*gorm.DB, 0, len(cfg.Database.ShardDSNs))
	defer func() { closeAll(writers) }() // closure: sees the slice after it's filled

	for id, dsn := range cfg.Database.ShardDSNs {
		writer, err := database.Open(dsn, cfg.Database.PoolSize)
		if err != nil {
			return err
		}
		writers = append(writers, writer)

		// v1 convenience; production runs migrations as a separate deploy step.
		if err := dbh.MigrateUser(writer); err != nil {
			return err
		}

		shards = append(shards, &shard.ShardConnections{ID: id, Writer: writer})
		queues[id] = queue.NewQueue(cfg.Queue, cfg.Database.PoolSize, writer) // one worker per connection
	}

	registry := shard.NewShardRegistry(cfg.Database.BucketCount, shards)
	ids := shard.NewUserIDGenerator(cfg.Auth.UserIDSecret)

	for _, q := range queues {
		q.Start(context.Background()) // stopped explicitly by BeginShutdown below
	}

	signupHandler := handler.NewSignupHandler(
		service.NewSignupService(ids, registry, queues),
		cfg.Server.RequestTimeout,
	)

	router := gin.New()
	router.Use(gin.Recovery())
	router.POST("/signup", signupHandler.Signup)

	srv := &http.Server{
		Addr:              ":" + cfg.Server.Port,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      cfg.Server.RequestTimeout + 3*time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("listening on %s (%d shards)", srv.Addr, len(shards))
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.Printf("shutdown signal received")
	case err := <-errCh:
		return err
	}

	return shutdown(srv, queues, cfg.Server.ShutdownTimeout)
}

// shutdown, in order, within one time budget:
//  1. queues stop admitting and start draining: partial batches are flushed now
//     and pending retries get one last attempt, so in-flight handlers get their
//     results quickly instead of waiting for BatchWait or a backoff;
//  2. the HTTP server stops accepting connections and waits for in-flight handlers;
//  3. we wait for every queue to finish draining;
//  4. the DB pools are closed (deferred in run).
func shutdown(srv *http.Server, queues map[int]*queue.Queue, budget time.Duration) error {
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), budget)
	defer cancel()

	for _, q := range queues {
		q.BeginShutdown()
	}

	var errs []error
	if err := srv.Shutdown(ctx); err != nil {
		errs = append(errs, err)
	}

	for id, q := range queues {
		if err := q.Wait(ctx); err != nil {
			errs = append(errs, err)
			log.Printf("shard %d queue did not finish draining: %v", id, err)
		}
	}

	if err := errors.Join(errs...); err != nil {
		log.Printf("shutdown incomplete after %s: %v", time.Since(started).Round(time.Millisecond), err)
		return err
	}
	log.Printf("shutdown complete in %s", time.Since(started).Round(time.Millisecond))
	return nil
}

func closeAll(writers []*gorm.DB) {
	for _, w := range writers {
		if sqlDB, err := w.DB(); err == nil {
			_ = sqlDB.Close()
		}
	}
}

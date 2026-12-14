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

	for id, dsn := range cfg.Database.ShardDSNs {
		writer, err := database.Open(dsn, cfg.Database.PoolSize)
		if err != nil {
			return err
		}
		// v1 convenience; production runs migrations as a separate deploy step.
		if err := dbh.MigrateUser(writer); err != nil {
			return err
		}

		shards = append(shards, &shard.ShardConnections{ID: id, Writer: writer})
		queues[id] = queue.NewQueue(cfg.Queue, cfg.Database.PoolSize, writer) // one worker per connection
	}

	registry := shard.NewShardRegistry(cfg.Database.BucketCount, shards)
	ids := shard.NewUserIDGenerator(cfg.Auth.UserIDSecret)

	queueCtx, stopQueues := context.WithCancel(context.Background())
	defer stopQueues()
	for _, q := range queues {
		q.Start(queueCtx)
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
	case err := <-errCh:
		return err
	}

	// Stop accepting requests, let in-flight handlers finish, then stop the queues.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Server.RequestTimeout+time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}

	stopQueues()
	for _, q := range queues {
		q.BeginShutdown()
	}
	for _, q := range queues {
		_ = q.Wait(context.Background())
	}
	return nil
}

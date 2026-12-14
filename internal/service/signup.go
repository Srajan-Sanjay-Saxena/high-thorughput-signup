// Package service: the signup use case. No HTTP, no SQL.
package service

import (
	"context"
	"errors"
	"fmt"

	"high-throughput-signup/internal/domain"
	"high-throughput-signup/internal/queue"
	"high-throughput-signup/internal/shard"
)

var ErrTimeout = errors.New("signup timed out")

type SignupRequest struct {
	GoogleSub string
	Email     string
	Name      string
}

type SignupService struct {
	ids      *shard.UserIDGenerator
	registry *shard.ShardRegistry
	queues   map[int]*queue.Queue // shard ID → that shard's queue
}

func NewSignupService(ids *shard.UserIDGenerator, registry *shard.ShardRegistry, queues map[int]*queue.Queue) *SignupService {
	return &SignupService{ids: ids, registry: registry, queues: queues}
}

// Signup routes the user to its shard's queue and waits for the worker's result.
// Returns the userId on success. ctx carries the request deadline.
func (s *SignupService) Signup(ctx context.Context, req SignupRequest) (string, error) {
	userID := s.ids.Generate(req.GoogleSub)

	sh, err := s.registry.GetShardForUser(userID)
	if err != nil {
		return "", err
	}
	q, ok := s.queues[sh.ID]
	if !ok {
		return "", fmt.Errorf("no queue for shard %d", sh.ID)
	}

	job := domain.NewSignupJob(userID, req.GoogleSub, req.Email, req.Name)
	if err := q.Enqueue(job); err != nil {
		return "", err // queue.ErrQueueFull
	}

	select {
	case err := <-job.Result: // the worker's final signal
		if err != nil {
			return "", err
		}
		return userID, nil
	case <-ctx.Done():
		return "", ErrTimeout
	}
}

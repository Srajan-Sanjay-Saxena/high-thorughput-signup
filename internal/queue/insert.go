package queue

import (
	"context"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"high-throughput-signup/internal/domain"
)

const insertTimeout = 5 * time.Second

// insertBatch writes the whole batch with one multi-row INSERT.
// ON CONFLICT DO NOTHING: a user who already exists (double-click, retry after
// an ambiguous failure) is skipped instead of failing the batch.
func insertBatch(db *gorm.DB, batch *domain.JobsBatch) error {
	users := make([]domain.User, 0, len(batch.Jobs))
	for _, job := range batch.Jobs {
		users = append(users, domain.User{
			UserID:    job.UserID,
			GoogleSub: job.GoogleSub,
			Email:     job.Email,
			Name:      job.Name,
		})
	}

	ctx, cancel := context.WithTimeout(context.Background(), insertTimeout)
	defer cancel()

	return db.WithContext(ctx).
		Clauses(clause.OnConflict{DoNothing: true}).
		Create(&users).Error
}

package domain

// JobsBatch is a group of signups written with one INSERT.
// RetryAttempt travels with the batch through the retry pipeline.
type JobsBatch struct {
	ID           int64
	Jobs         []*SignupJob
	RetryAttempt uint32
}

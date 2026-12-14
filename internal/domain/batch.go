package domain

// JobsBatch is a group of signups written with one INSERT.
// RetryAttempt travels with the batch through the retry pipeline.
type JobsBatch struct {
	ID           int64
	Jobs         []*SignupJob
	RetryAttempt uint32
}

// Complete reports the same outcome to every job in the batch.
func (b *JobsBatch) Complete(err error) {
	for _, job := range b.Jobs {
		job.Complete(err)
	}
}

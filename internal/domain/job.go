package domain

// SignupJob carries one signup from the HTTP handler goroutine to a batch worker.
// The handler blocks on Result until the worker reports the outcome.
type SignupJob struct {
	User   User
	Result chan error // buffered(1): the worker can always send, even if the handler already left
}

func NewSignupJob(u User) *SignupJob {
	return &SignupJob{User: u, Result: make(chan error, 1)}
}

package domain

// SignupJob carries one signup from the HTTP handler goroutine to a batch worker.
// The handler blocks on Result until the worker reports the outcome.
type SignupJob struct {
	User   User
	Result chan error
}

func NewSignupJob(u User) *SignupJob {
	return &SignupJob{User: u, Result: make(chan error)}
}

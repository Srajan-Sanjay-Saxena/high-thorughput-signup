package domain

// SignupJob carries one signup from the HTTP handler goroutine to a batch worker.
// The handler blocks on Result until the worker reports the outcome.
type SignupJob struct {
	UserID    string
	GoogleSub string
	Email     string
	Name      string

	Result chan error // buffered(1): the worker can always send, even if the handler already left
}

func NewSignupJob(userID, googleSub, email, name string) *SignupJob {
	return &SignupJob{
		UserID:    userID,
		GoogleSub: googleSub,
		Email:     email,
		Name:      name,
		Result:    make(chan error, 1),
	}
}

package domain

import (
	"errors"
	"testing"
)

func TestSignupJobComplete_WhenCalledTwice_DeliversOnlyFirstResultWithoutBlocking(t *testing.T) {
	job := NewSignupJob("u1", "sub", "a@x.com", "A")
	first := errors.New("first")

	job.Complete(first)
	job.Complete(errors.New("second")) // must not block, must be ignored

	if got := <-job.Result; !errors.Is(got, first) {
		t.Fatalf("Result = %v, want the first outcome", got)
	}
	select {
	case extra := <-job.Result:
		t.Fatalf("a second result was delivered: %v", extra)
	default:
	}
}

func TestSignupJobComplete_WhenNoReceiverIsWaiting_BuffersTheResult(t *testing.T) {
	// The handler may already have timed out: the buffered channel still accepts the result.
	job := NewSignupJob("u1", "sub", "a@x.com", "A")
	job.Complete(nil)

	if got := <-job.Result; got != nil {
		t.Fatalf("Result = %v, want nil", got)
	}
}

func TestJobsBatchComplete_WithSeveralJobs_DeliversResultToEveryJob(t *testing.T) {
	batch := &JobsBatch{}
	for i := range 3 {
		batch.Jobs = append(batch.Jobs, NewSignupJob(string(rune('a'+i)), "sub", "e", "n"))
	}

	want := errors.New("boom")
	batch.Complete(want)

	for i, job := range batch.Jobs {
		if got := <-job.Result; !errors.Is(got, want) {
			t.Fatalf("job %d got %v, want %v", i, got, want)
		}
	}
}

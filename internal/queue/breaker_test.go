package queue

import (
	"testing"
	"time"
)

// Short real durations keep these tests fast; margins are generous to avoid flakiness.
const (
	window  = 200 * time.Millisecond
	backoff = 60 * time.Millisecond
	maxBack = 200 * time.Millisecond
)

func newBreaker(maxErrors int) *CircuitBreaker {
	return NewCircuitBreaker(maxErrors, window, backoff, maxBack)
}

func failTimes(cb *CircuitBreaker, n int) {
	for range n {
		cb.RecordFailure()
	}
}

func TestBreaker_StartsClosed(t *testing.T) {
	cb := newBreaker(3)
	if !cb.AllowRequest() {
		t.Fatal("a new breaker must allow requests")
	}
}

func TestBreaker_OpensAfterMaxErrorsInWindow(t *testing.T) {
	cb := newBreaker(3)

	failTimes(cb, 2)
	if !cb.AllowRequest() {
		t.Fatal("2 of 3 errors must not open the breaker")
	}

	cb.RecordFailure()
	if cb.AllowRequest() {
		t.Fatal("3 errors in the window must open the breaker")
	}
	if cb.state != CircuitOpen {
		t.Fatalf("state = %v, want OPEN", cb.state)
	}
}

func TestBreaker_ErrorsOutsideWindowDontCount(t *testing.T) {
	cb := newBreaker(3)

	failTimes(cb, 2)
	time.Sleep(window + 50*time.Millisecond)
	failTimes(cb, 2)

	if cb.state != CircuitClosed {
		t.Fatal("2 old + 2 new errors (never 3 inside one window) must keep it CLOSED")
	}
}

func TestBreaker_HalfOpenAllowsExactlyOneProbe(t *testing.T) {
	cb := newBreaker(1)
	cb.RecordFailure() // open

	if cb.AllowRequest() {
		t.Fatal("must reject while OPEN")
	}

	time.Sleep(backoff + 30*time.Millisecond)

	if !cb.AllowRequest() {
		t.Fatal("after the backoff, the first caller must get the probe")
	}
	if cb.state != CircuitHalfOpen {
		t.Fatalf("state = %v, want HALF-OPEN", cb.state)
	}
	if cb.AllowRequest() {
		t.Fatal("a second caller must be rejected while the probe runs")
	}
}

func TestBreaker_ProbeSuccessCloses(t *testing.T) {
	cb := newBreaker(1)
	cb.RecordFailure()
	time.Sleep(backoff + 30*time.Millisecond)
	cb.AllowRequest() // probe

	cb.RecordSuccess()

	if cb.state != CircuitClosed || !cb.AllowRequest() {
		t.Fatal("a successful probe must close the breaker")
	}
	if cb.currentBackoff != backoff || len(cb.errorTimestamps) != 0 {
		t.Fatal("closing must reset backoff and error history")
	}
}

func TestBreaker_ProbeFailureReopensWithDoubledBackoff(t *testing.T) {
	cb := newBreaker(1)
	cb.RecordFailure()
	time.Sleep(backoff + 30*time.Millisecond)
	cb.AllowRequest() // probe

	cb.RecordFailure() // probe failed

	if cb.state != CircuitOpen {
		t.Fatalf("state = %v, want OPEN", cb.state)
	}
	if cb.currentBackoff != 2*backoff {
		t.Fatalf("backoff = %v, want %v", cb.currentBackoff, 2*backoff)
	}

	time.Sleep(backoff + 20*time.Millisecond) // past the old backoff, before the new one
	if cb.AllowRequest() {
		t.Fatal("must still be OPEN: the backoff doubled")
	}
}

func TestBreaker_BackoffIsCapped(t *testing.T) {
	cb := newBreaker(1)
	cb.RecordFailure()

	for range 5 { // fail the probe repeatedly
		cb.mu.Lock()
		cb.state = CircuitHalfOpen
		cb.mu.Unlock()
		cb.RecordFailure()
	}

	if cb.currentBackoff != maxBack {
		t.Fatalf("backoff = %v, want the cap %v", cb.currentBackoff, maxBack)
	}
}

func TestBreaker_SuccessWhileClosedIsANoOp(t *testing.T) {
	cb := newBreaker(3)
	failTimes(cb, 2)

	cb.RecordSuccess()

	if len(cb.errorTimestamps) != 2 {
		t.Fatal("RecordSuccess only acts in HALF-OPEN; CLOSED error history must stay")
	}
}

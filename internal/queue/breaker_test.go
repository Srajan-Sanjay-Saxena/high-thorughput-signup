package queue

import (
	"testing"
	"time"
)

// Short real durations keep these tests fast; margins are generous to avoid flakiness.
const (
	testErrorWindow    = 200 * time.Millisecond
	testInitialBackoff = 60 * time.Millisecond
	testMaxBackoff     = 200 * time.Millisecond
)

func newTestBreaker(maxErrors int) *CircuitBreaker {
	return NewCircuitBreaker(maxErrors, testErrorWindow, testInitialBackoff, testMaxBackoff)
}

func recordFailures(cb *CircuitBreaker, n int) {
	for range n {
		cb.RecordFailure()
	}
}

func TestCircuitBreakerAllowRequest_WhenNew_AllowsRequests(t *testing.T) {
	cb := newTestBreaker(3)
	if !cb.AllowRequest() {
		t.Fatal("a new breaker must allow requests")
	}
}

func TestCircuitBreakerRecordFailure_WhenMaxErrorsReachedInWindow_OpensCircuit(t *testing.T) {
	cb := newTestBreaker(3)

	recordFailures(cb, 2)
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

func TestCircuitBreakerRecordFailure_WhenErrorsAreSpreadAcrossWindows_StaysClosed(t *testing.T) {
	cb := newTestBreaker(3)

	recordFailures(cb, 2)
	time.Sleep(testErrorWindow + 50*time.Millisecond)
	recordFailures(cb, 2)

	if cb.state != CircuitClosed {
		t.Fatal("2 old + 2 new errors (never 3 inside one window) must keep it CLOSED")
	}
}

func TestCircuitBreakerAllowRequest_AfterOpenBackoffExpires_AllowsExactlyOneProbe(t *testing.T) {
	cb := newTestBreaker(1)
	cb.RecordFailure() // open

	if cb.AllowRequest() {
		t.Fatal("must reject while OPEN")
	}

	time.Sleep(testInitialBackoff + 30*time.Millisecond)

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

func TestCircuitBreakerRecordSuccess_WhenHalfOpenProbeSucceeds_ClosesAndResetsState(t *testing.T) {
	cb := newTestBreaker(1)
	cb.RecordFailure()
	time.Sleep(testInitialBackoff + 30*time.Millisecond)
	cb.AllowRequest() // probe

	cb.RecordSuccess()

	if cb.state != CircuitClosed || !cb.AllowRequest() {
		t.Fatal("a successful probe must close the breaker")
	}
	if cb.currentBackoff != testInitialBackoff || len(cb.errorTimestamps) != 0 {
		t.Fatal("closing must reset backoff and error history")
	}
}

func TestCircuitBreakerRecordFailure_WhenHalfOpenProbeFails_ReopensWithDoubledBackoff(t *testing.T) {
	cb := newTestBreaker(1)
	cb.RecordFailure()
	time.Sleep(testInitialBackoff + 30*time.Millisecond)
	cb.AllowRequest() // probe

	cb.RecordFailure() // probe failed

	if cb.state != CircuitOpen {
		t.Fatalf("state = %v, want OPEN", cb.state)
	}
	if cb.currentBackoff != 2*testInitialBackoff {
		t.Fatalf("backoff = %v, want %v", cb.currentBackoff, 2*testInitialBackoff)
	}

	time.Sleep(testInitialBackoff + 20*time.Millisecond) // past the old backoff, before the new one
	if cb.AllowRequest() {
		t.Fatal("must still be OPEN: the backoff doubled")
	}
}

func TestCircuitBreakerRecordFailure_WhenProbesKeepFailing_CapsBackoffAtMax(t *testing.T) {
	cb := newTestBreaker(1)
	cb.RecordFailure()

	for range 5 { // fail the probe repeatedly
		cb.mu.Lock()
		cb.state = CircuitHalfOpen
		cb.mu.Unlock()
		cb.RecordFailure()
	}

	if cb.currentBackoff != testMaxBackoff {
		t.Fatalf("backoff = %v, want the cap %v", cb.currentBackoff, testMaxBackoff)
	}
}

func TestCircuitBreakerRecordSuccess_WhenClosed_KeepsErrorHistory(t *testing.T) {
	cb := newTestBreaker(3)
	recordFailures(cb, 2)

	cb.RecordSuccess()

	if len(cb.errorTimestamps) != 2 {
		t.Fatal("RecordSuccess only acts in HALF-OPEN; CLOSED error history must stay")
	}
}

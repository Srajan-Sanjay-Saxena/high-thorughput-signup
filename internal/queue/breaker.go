package queue

import (
	"sync"
	"time"
)

type CircuitState uint8

const (
	CircuitClosed   CircuitState = iota // normal: batches reach the DB
	CircuitOpen                         // DB unhealthy: batches go to retry without touching the DB
	CircuitHalfOpen                     // one probe batch is testing recovery
)

// CircuitBreaker is shared by all workers of one shard queue.
type CircuitBreaker struct {
	mu sync.Mutex

	maxErrorsInWindow int
	errorWindow       time.Duration
	maxBackoffTime    time.Duration

	initialBackoffTime time.Duration
	currentBackoff     time.Duration

	currentErrorCount int
	lastRecordedError time.Time
	errorTimestamps   []time.Time // sliding window

	openUntil time.Time

	state CircuitState
}

func NewCircuitBreaker(
	maxErrorsInWindow int,
	errorWindow time.Duration,
	initialBackoffTime time.Duration,
	maxBackoffTime time.Duration,
) *CircuitBreaker {
	return &CircuitBreaker{
		maxErrorsInWindow:  maxErrorsInWindow,
		errorWindow:        errorWindow,
		initialBackoffTime: initialBackoffTime,
		currentBackoff:     initialBackoffTime,
		maxBackoffTime:     maxBackoffTime,
		errorTimestamps:    make([]time.Time, 0, maxErrorsInWindow),
		state:              CircuitClosed,
	}
}

// AllowRequest: CLOSED → yes. OPEN → no until openUntil, then the first caller
// becomes the HALF-OPEN probe. HALF-OPEN → no (a probe is already running).
func (cb *CircuitBreaker) AllowRequest() bool {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case CircuitClosed:
		return true

	case CircuitOpen:
		if time.Now().Before(cb.openUntil) {
			return false
		}
		cb.state = CircuitHalfOpen
		return true

	case CircuitHalfOpen:
		return false
	}

	return false
}

func (cb *CircuitBreaker) RecordFailure() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := time.Now()

	// The HALF-OPEN probe failed: back off longer.
	if cb.state == CircuitHalfOpen {
		cb.currentBackoff = min(cb.currentBackoff*2, cb.maxBackoffTime)
		cb.openCircuitLocked(now)
		return
	}

	if cb.state != CircuitClosed {
		return
	}

	// A long quiet period since the last error resets the history.
	if !cb.lastRecordedError.IsZero() && now.Sub(cb.lastRecordedError) > cb.errorWindow {
		cb.errorTimestamps = cb.errorTimestamps[:0]
		cb.currentErrorCount = 0
		cb.currentBackoff = cb.initialBackoffTime
	}

	cb.errorTimestamps = append(cb.errorTimestamps, now)
	cb.lastRecordedError = now

	cb.removeExpiredErrorsLocked(now)

	if cb.currentErrorCount >= cb.maxErrorsInWindow {
		cb.openCircuitLocked(now)
	}
}

// RecordSuccess: a successful HALF-OPEN probe closes the circuit and resets everything.
func (cb *CircuitBreaker) RecordSuccess() {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state != CircuitHalfOpen {
		return
	}

	cb.state = CircuitClosed
	cb.currentErrorCount = 0
	cb.lastRecordedError = time.Time{}
	cb.errorTimestamps = cb.errorTimestamps[:0]
	cb.currentBackoff = cb.initialBackoffTime
	cb.openUntil = time.Time{}
}

// removeExpiredErrorsLocked keeps only errors inside the last errorWindow.
func (cb *CircuitBreaker) removeExpiredErrorsLocked(now time.Time) {
	cutoff := now.Add(-cb.errorWindow)

	valid := cb.errorTimestamps[:0]
	for _, ts := range cb.errorTimestamps {
		if ts.After(cutoff) {
			valid = append(valid, ts)
		}
	}

	cb.errorTimestamps = valid
	cb.currentErrorCount = len(valid)
}

// openCircuitLocked opens for currentBackoff. It does not double the backoff:
// only a failed probe does.
func (cb *CircuitBreaker) openCircuitLocked(now time.Time) {
	cb.state = CircuitOpen
	cb.openUntil = now.Add(cb.currentBackoff)
}

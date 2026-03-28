package resilience

import (
	"context"
	"errors"
	"time"

	"github.com/bjaus/etl"
	"github.com/sony/gobreaker/v2"
)

// CircuitBreaker implements [etl.CircuitBreaker] using the circuit breaker pattern.
// Wraps github.com/sony/gobreaker for circuit breaking.
//
// States:
//   - Closed: Normal operation, requests pass through
//   - Open: Circuit tripped, requests fail immediately
//   - Half-Open: Testing if service recovered
type CircuitBreaker struct {
	cb *gobreaker.CircuitBreaker[any]
}

// BreakerOption configures a CircuitBreaker.
type BreakerOption func(*gobreaker.Settings)

// NewCircuitBreaker creates a new CircuitBreaker with the given name and options.
//
// Default configuration:
//   - Threshold: 5 consecutive failures to trip
//   - Timeout: 60s before attempting recovery
//   - MaxRequests: 1 request in half-open state
func NewCircuitBreaker(name string, opts ...BreakerOption) *CircuitBreaker {
	settings := gobreaker.Settings{
		Name:        name,
		MaxRequests: 1,
		Interval:    0, // No time-based reset in closed state
		Timeout:     60 * time.Second,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return counts.ConsecutiveFailures >= 5
		},
	}

	for _, opt := range opts {
		opt(&settings)
	}

	return &CircuitBreaker{
		cb: gobreaker.NewCircuitBreaker[any](settings),
	}
}

// WithBreakerThreshold sets the number of consecutive failures required to trip.
func WithBreakerThreshold(n uint32) BreakerOption {
	return func(s *gobreaker.Settings) {
		if n == 0 {
			s.ReadyToTrip = func(gobreaker.Counts) bool { return false }
			return
		}
		s.ReadyToTrip = func(counts gobreaker.Counts) bool {
			return counts.ConsecutiveFailures >= n
		}
	}
}

// WithBreakerTimeout sets how long the circuit stays open before half-opening.
func WithBreakerTimeout(d time.Duration) BreakerOption {
	return func(s *gobreaker.Settings) {
		s.Timeout = d
	}
}

// WithBreakerMaxRequests sets how many requests to allow in half-open state.
func WithBreakerMaxRequests(n uint32) BreakerOption {
	return func(s *gobreaker.Settings) {
		s.MaxRequests = n
	}
}

// WithBreakerInterval sets the cyclic period of the closed state.
func WithBreakerInterval(d time.Duration) BreakerOption {
	return func(s *gobreaker.Settings) {
		s.Interval = d
	}
}

// WithBreakerOnStateChange sets a callback for state transitions.
func WithBreakerOnStateChange(fn func(name string, from, to string)) BreakerOption {
	return func(s *gobreaker.Settings) {
		if fn == nil {
			return
		}
		s.OnStateChange = func(name string, from, to gobreaker.State) {
			fn(name, from.String(), to.String())
		}
	}
}

// WithBreakerIsSuccessful sets a function to determine if an error should count as failure.
func WithBreakerIsSuccessful(fn func(error) bool) BreakerOption {
	return func(s *gobreaker.Settings) {
		s.IsSuccessful = fn
	}
}

// Execute runs the function through the circuit breaker.
// Returns early if context is already cancelled.
func (c *CircuitBreaker) Execute(ctx context.Context, fn func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err := c.cb.Execute(func() (any, error) {
		return nil, fn()
	})
	if err != nil && (errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests)) {
		return errors.Join(etl.ErrCircuitOpen, err)
	}
	return err
}

// State returns the current state of the circuit breaker.
func (c *CircuitBreaker) State() string {
	return c.cb.State().String()
}

// Counts returns the internal counts of the circuit breaker:
// requests, successes, failures, consecutiveSuccesses, consecutiveFailures.
func (c *CircuitBreaker) Counts() (uint32, uint32, uint32, uint32, uint32) {
	counts := c.cb.Counts()
	return counts.Requests, counts.TotalSuccesses, counts.TotalFailures,
		counts.ConsecutiveSuccesses, counts.ConsecutiveFailures
}

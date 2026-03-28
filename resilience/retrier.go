package resilience

import (
	"context"
	"time"

	"github.com/avast/retry-go/v4"
)

// Retrier implements [etl.Retrier] using exponential backoff.
// Wraps github.com/avast/retry-go for retry logic.
type Retrier struct {
	maxAttempts  uint
	initialDelay time.Duration
	maxDelay     time.Duration
	retryIf      func(error) bool
	onRetry      func(attempt uint, err error)
}

// RetrierOption configures a Retrier.
type RetrierOption func(*Retrier)

// NewRetrier creates a new Retrier with the given options.
//
// Default configuration:
//   - MaxAttempts: 3
//   - InitialDelay: 100ms
//   - MaxDelay: 10s
func NewRetrier(opts ...RetrierOption) *Retrier {
	r := &Retrier{
		maxAttempts:  3,
		initialDelay: 100 * time.Millisecond,
		maxDelay:     10 * time.Second,
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// WithMaxAttempts sets the maximum number of retry attempts.
// Setting to 0 means retry forever (use with caution).
func WithMaxAttempts(n uint) RetrierOption {
	return func(r *Retrier) {
		r.maxAttempts = n
	}
}

// WithInitialDelay sets the initial delay before the first retry.
func WithInitialDelay(d time.Duration) RetrierOption {
	return func(r *Retrier) {
		r.initialDelay = d
	}
}

// WithMaxDelay sets the maximum delay between retries.
func WithMaxDelay(d time.Duration) RetrierOption {
	return func(r *Retrier) {
		r.maxDelay = d
	}
}

// WithRetryIf sets a predicate to determine if an error should be retried.
// By default, all errors are retried.
func WithRetryIf(fn func(error) bool) RetrierOption {
	return func(r *Retrier) {
		r.retryIf = fn
	}
}

// WithOnRetry sets a callback that's called before each retry attempt.
func WithOnRetry(fn func(attempt uint, err error)) RetrierOption {
	return func(r *Retrier) {
		r.onRetry = fn
	}
}

// Do executes the function with retry logic.
func (r *Retrier) Do(ctx context.Context, fn func() error) error {
	opts := []retry.Option{
		retry.Context(ctx),
		retry.Attempts(r.maxAttempts),
		retry.Delay(r.initialDelay),
		retry.MaxDelay(r.maxDelay),
		retry.DelayType(retry.BackOffDelay),
	}

	if r.retryIf != nil {
		opts = append(opts, retry.RetryIf(r.retryIf))
	}

	if r.onRetry != nil {
		opts = append(opts, retry.OnRetry(func(n uint, err error) {
			r.onRetry(n, err)
		}))
	}

	return retry.Do(fn, opts...)
}

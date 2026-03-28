package resilience

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/ratelimit"
	"golang.org/x/time/rate"
)

var ErrInvalidArgument = errors.New("invalid argument")

// TokenBucketLimiter implements [etl.RateLimiter] using a token bucket algorithm.
// Wraps golang.org/x/time/rate for rate limiting.
//
// Token bucket allows bursts up to the bucket capacity, then rate-limits.
// Use this when temporary spikes are acceptable but you want to maintain
// an average rate over time.
type TokenBucketLimiter struct {
	limiter *rate.Limiter
}

// NewTokenBucketLimiter creates a new token bucket rate limiter.
//
// Returns an error if rps <= 0 or burst < 0.
func NewTokenBucketLimiter(rps float64, burst int) (*TokenBucketLimiter, error) {
	if rps <= 0 {
		return nil, fmt.Errorf("%w: rps must be positive", ErrInvalidArgument)
	}
	if burst < 0 {
		return nil, fmt.Errorf("%w: burst must be non-negative", ErrInvalidArgument)
	}
	return &TokenBucketLimiter{
		limiter: rate.NewLimiter(rate.Limit(rps), burst),
	}, nil
}

// Wait blocks until the rate limiter allows an event or the context is canceled.
func (r *TokenBucketLimiter) Wait(ctx context.Context) error {
	return r.limiter.Wait(ctx)
}

// Allow reports whether an event may happen now.
func (r *TokenBucketLimiter) Allow() bool {
	return r.limiter.Allow()
}

// Limit returns the current rate limit.
func (r *TokenBucketLimiter) Limit() float64 {
	return float64(r.limiter.Limit())
}

// Burst returns the current burst size.
func (r *TokenBucketLimiter) Burst() int {
	return r.limiter.Burst()
}

// SetLimit adjusts the rate limit dynamically.
// Values <= 0 are ignored to prevent invalid state.
func (r *TokenBucketLimiter) SetLimit(rps float64) {
	if rps <= 0 {
		return
	}
	r.limiter.SetLimit(rate.Limit(rps))
}

// SetBurst adjusts the burst size dynamically.
// Negative values are ignored to prevent panic.
func (r *TokenBucketLimiter) SetBurst(burst int) {
	if burst < 0 {
		return
	}
	r.limiter.SetBurst(burst)
}

// LeakyBucketLimiter implements [etl.RateLimiter] using a leaky bucket algorithm.
// Wraps go.uber.org/ratelimit for rate limiting.
//
// Leaky bucket smooths traffic to a constant rate with no bursts.
// Use this when downstream systems require strictly uniform request rates.
//
// Performance note: Wait() spawns a goroutine per call because the underlying
// library doesn't support context cancellation. For hot paths with frequent
// cancellations, prefer [TokenBucketLimiter] which has native context support,
// or use [LeakyBucketLimiter.Take] directly if cancellation isn't needed.
type LeakyBucketLimiter struct {
	limiter ratelimit.Limiter
	rate    int
}

// LeakyBucketOption configures a LeakyBucketLimiter.
type LeakyBucketOption func(*leakyBucketConfig)

type leakyBucketConfig struct {
	slack     int
	withClock ratelimit.Clock
}

// NewLeakyBucketLimiter creates a new leaky bucket rate limiter.
//
// Returns an error if rps <= 0.
func NewLeakyBucketLimiter(rps int, opts ...LeakyBucketOption) (*LeakyBucketLimiter, error) {
	if rps <= 0 {
		return nil, fmt.Errorf("%w: rps must be positive", ErrInvalidArgument)
	}
	cfg := &leakyBucketConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	// Always set slack explicitly (default 0 = strict, no bursts)
	rlOpts := []ratelimit.Option{ratelimit.WithSlack(cfg.slack)}
	if cfg.withClock != nil {
		rlOpts = append(rlOpts, ratelimit.WithClock(cfg.withClock))
	}

	return &LeakyBucketLimiter{
		limiter: ratelimit.New(rps, rlOpts...),
		rate:    rps,
	}, nil
}

// WithSlack configures the limiter to allow some slack in timing.
func WithSlack(n int) LeakyBucketOption {
	return func(c *leakyBucketConfig) {
		c.slack = n
	}
}

// WithoutSlack disables slack entirely for strict rate limiting.
func WithoutSlack() LeakyBucketOption {
	return func(c *leakyBucketConfig) {
		c.slack = 0
	}
}

// Wait blocks until the rate limiter allows an event or the context is canceled.
func (r *LeakyBucketLimiter) Wait(ctx context.Context) error {
	// Fast path: check if context is already done
	if err := ctx.Err(); err != nil {
		return err
	}

	done := make(chan struct{})
	go func() {
		r.limiter.Take()
		close(done)
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

// Take blocks until the rate limiter allows an event (non-context version).
func (r *LeakyBucketLimiter) Take() time.Time {
	return r.limiter.Take()
}

// Rate returns the configured rate limit.
func (r *LeakyBucketLimiter) Rate() int {
	return r.rate
}

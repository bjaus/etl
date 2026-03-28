package etl

import "context"

// executeWithResilience wraps an operation with rate limiting, circuit breaker, and retry.
// Order: rate limit → circuit breaker → retry → operation
func executeWithResilience(ctx context.Context, p *Pipeline, stage Stage, fn func() error) error {
	// Rate limit first (controls throughput)
	rl := p.resolveRateLimiter(stage)
	if rl != nil {
		if err := rl.Wait(ctx); err != nil {
			return err
		}
	}

	// Circuit breaker wraps retry (prevents cascading failures)
	cb := p.resolveCircuitBreaker(stage)
	if cb != nil {
		return cb.Execute(ctx, func() error {
			return executeWithRetry(ctx, p, stage, fn)
		})
	}

	return executeWithRetry(ctx, p, stage, fn)
}

// executeWithRetry wraps an operation with retry logic.
func executeWithRetry(ctx context.Context, p *Pipeline, stage Stage, fn func() error) error {
	r := p.resolveRetrier(stage)
	if r != nil {
		return r.Do(ctx, fn)
	}
	return fn()
}

// executeCheckpointWithRetry wraps a checkpoint operation with retry logic.
// Uses checkpoint-specific retrier if configured, falls back to global.
func executeCheckpointWithRetry(ctx context.Context, cfg *config, fn func() error) error {
	r := cfg.checkpointRetrier
	if r == nil {
		r = cfg.retrier
	}
	if r != nil {
		return r.Do(ctx, fn)
	}
	return fn()
}

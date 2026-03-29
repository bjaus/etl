// Package resilience provides implementations of ETL resilience interfaces.
//
// This package wraps popular Go resilience libraries to provide ready-to-use
// implementations of [etl.Retrier], [etl.RateLimiter], and [etl.CircuitBreaker].
//
// # Retrier
//
// Wraps github.com/avast/retry-go for exponential backoff retry:
//
//	retrier := resilience.NewRetrier(
//	    resilience.WithMaxAttempts(5),
//	    resilience.WithInitialDelay(100*time.Millisecond),
//	    resilience.WithMaxDelay(10*time.Second),
//	)
//
//	etl.Scan(job, etl.WithRetrier(retrier))
//
// # RateLimiter
//
// Two rate limiting strategies are available:
//
// Token Bucket (allows bursts):
//
//	limiter, err := resilience.NewTokenBucketLimiter(100, 10) // 100/sec, burst 10
//	if err != nil {
//	    return err
//	}
//	etl.Scan(job, etl.WithRateLimiter(limiter))
//
// Leaky Bucket (strict, no bursts):
//
//	limiter, err := resilience.NewLeakyBucketLimiter(100) // exactly 100/sec
//	if err != nil {
//	    return err
//	}
//	etl.Scan(job, etl.WithRateLimiter(limiter))
//
// # CircuitBreaker
//
// Wraps github.com/sony/gobreaker for circuit breaker pattern:
//
//	breaker := resilience.NewCircuitBreaker("my-service",
//	    resilience.WithBreakerThreshold(5),
//	    resilience.WithBreakerTimeout(30*time.Second),
//	)
//
//	etl.Scan(job, etl.WithCircuitBreaker(breaker))
package resilience

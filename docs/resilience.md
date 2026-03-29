# Resilience

`github.com/bjaus/etl/resilience`

## Resilience Stack

The pipeline applies resilience in this order for every operation:

```
Rate Limit --> Circuit Breaker --> Retry --> Operation
```

Each layer can be configured globally or per-stage. Stage-specific settings override the global setting.

## Retry

### Basic retry

```go
r := resilience.NewRetrier()

p := etl.Scan[Record, Record](job,
    etl.WithRetrier(r), // Apply to all stages
)
```

Defaults: 3 attempts, 100ms initial delay, 10s max delay, exponential backoff.

### Customized retry

```go
r := resilience.NewRetrier(
    resilience.WithMaxAttempts(5),
    resilience.WithInitialDelay(500 * time.Millisecond),
    resilience.WithMaxDelay(30 * time.Second),
    resilience.WithRetryIf(func(err error) bool {
        // Only retry transient errors
        var netErr net.Error
        return errors.As(err, &netErr) && netErr.Timeout()
    }),
    resilience.WithOnRetry(func(attempt uint, err error) {
        slog.Warn("retrying", "attempt", attempt, "error", err)
    }),
)
```

### Per-stage retriers

```go
p := etl.Scan[Record, Record](job,
    // Aggressive retry for extraction (API calls)
    etl.WithExtractRetrier(resilience.NewRetrier(
        resilience.WithMaxAttempts(5),
        resilience.WithInitialDelay(1 * time.Second),
    )),
    // Conservative retry for loading (database writes)
    etl.WithLoadRetrier(resilience.NewRetrier(
        resilience.WithMaxAttempts(2),
        resilience.WithInitialDelay(100 * time.Millisecond),
    )),
    // No retry for transforms (usually deterministic)
)
```

### Checkpoint retry

```go
p := etl.Seek[Event, Event, int64](job,
    etl.WithCheckpointer(cp),
    etl.WithCheckpointEvery(1000),
    etl.WithCheckpointRetrier(resilience.NewRetrier(
        resilience.WithMaxAttempts(3),
    )),
)
```

## Rate Limiting

### Token bucket (allows bursts)

Best for most use cases. Allows temporary spikes while maintaining an average rate.

```go
limiter, err := resilience.NewTokenBucketLimiter(100.0, 10)
// 100 requests/second, burst capacity of 10

p := etl.Scan[Record, Record](job,
    etl.WithExtractRateLimiter(limiter),
)
```

Dynamic adjustment during pipeline run:

```go
// In a ProgressReporter callback:
func (j *MyJob) OnProgress(ctx context.Context, stats *etl.Stats) {
    errorRate := float64(stats.Errors()) / float64(stats.Extracted())
    if errorRate > 0.01 {
        j.limiter.SetLimit(50.0) // Slow down on errors
    }
}
```

### Leaky bucket (strict spacing)

Uniform request spacing with no bursts. Use when downstream systems are sensitive to spiky traffic.

```go
limiter, err := resilience.NewLeakyBucketLimiter(100) // exactly 100/sec

p := etl.Scan[Record, Record](job,
    etl.WithExtractRateLimiter(limiter),
)
```

### Ramping rate limiter

Gradually increases rate over time. Use for warm-up scenarios.

```go
limiter, err := resilience.NewRampingRateLimiter(
    10.0,           // start: 10 req/s
    500.0,          // target: 500 req/s
    5 * time.Minute, // ramp over 5 minutes
    resilience.WithRampingCurve(resilience.RampingCurveEaseInOut),
    resilience.WithRampingBurst(20),
    resilience.WithRampingOnRateChange(func(rate float64) {
        slog.Info("rate changed", "rps", rate)
    }),
)

p := etl.Scan[Record, Record](job,
    etl.WithRateLimiter(limiter),
)
```

Available curves:

| Curve | Shape | Use Case |
|-------|-------|----------|
| `Linear` | Straight line | Default, predictable ramp |
| `Exponential` | Slow start, fast finish | Cache warming |
| `Stepped` | Discrete jumps | Testing at specific rates |
| `EaseIn` | Slow start, accelerating | Gentle start, quick finish |
| `EaseOut` | Fast start, decelerating | Quick start, careful finish |
| `EaseInOut` | S-curve | Smooth transitions |

### Per-stage rate limits

```go
apiLimiter, _ := resilience.NewTokenBucketLimiter(50.0, 5)
dbLimiter, _ := resilience.NewLeakyBucketLimiter(200)

p := etl.Scan[Record, Record](job,
    etl.WithExtractRateLimiter(apiLimiter),
    etl.WithLoadRateLimiter(dbLimiter),
)
```

## Circuit Breaker

Prevents cascading failures by short-circuiting requests to failing services.

### Basic circuit breaker

```go
cb := resilience.NewCircuitBreaker("user-api")

p := etl.Scan[Record, Record](job,
    etl.WithCircuitBreaker(cb),
)
```

Defaults: 5 consecutive failures to trip, 60s timeout, 1 request in half-open state.

### Customized circuit breaker

```go
cb := resilience.NewCircuitBreaker("user-api",
    resilience.WithBreakerThreshold(3),      // Trip after 3 failures
    resilience.WithBreakerTimeout(30*time.Second), // Retry after 30s
    resilience.WithBreakerMaxRequests(2),    // 2 test requests in half-open
    resilience.WithBreakerOnStateChange(func(name string, from, to string) {
        slog.Warn("circuit breaker", "name", name, "from", from, "to", to)
    }),
    resilience.WithBreakerIsSuccessful(func(err error) bool {
        // Don't count 404s as failures
        var httpErr *HTTPError
        if errors.As(err, &httpErr) && httpErr.Code == 404 {
            return true
        }
        return err == nil
    }),
)
```

### Handling circuit open errors

When the circuit is open, `etl.ErrCircuitOpen` is returned. Handle it in your error handler:

```go
func (j *MyJob) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
    if errors.Is(err, etl.ErrCircuitOpen) {
        slog.Error("circuit breaker open, stopping pipeline")
        return etl.ErrorModeFail
    }
    return etl.ErrorModeSkip
}
```

### Per-stage circuit breakers

```go
apiBreaker := resilience.NewCircuitBreaker("api",
    resilience.WithBreakerThreshold(5),
)
dbBreaker := resilience.NewCircuitBreaker("database",
    resilience.WithBreakerThreshold(3),
)

p := etl.Scan[Record, Record](job,
    etl.WithExtractCircuitBreaker(apiBreaker),
    etl.WithLoadCircuitBreaker(dbBreaker),
)
```

## Combined Patterns

### Full resilience stack

```go
retrier := resilience.NewRetrier(
    resilience.WithMaxAttempts(3),
    resilience.WithRetryIf(isRetryable),
)

limiter, _ := resilience.NewRampingRateLimiter(
    10, 200, 2*time.Minute,
    resilience.WithRampingCurve(resilience.RampingCurveLinear),
)

breaker := resilience.NewCircuitBreaker("downstream",
    resilience.WithBreakerThreshold(5),
    resilience.WithBreakerTimeout(30*time.Second),
)

p := etl.Scan[Record, Record](job,
    etl.WithBatchSize(500),
    etl.WithRetrier(retrier),
    etl.WithRateLimiter(limiter),
    etl.WithCircuitBreaker(breaker),
)
```

Execution flow per operation: `limiter.Wait()` --> `breaker.Execute(retrier.Do(operation))`.

### Different resilience per stage

```go
p := etl.Scan[Record, Record](job,
    // Extract: rate-limited API with retry and circuit breaker
    etl.WithExtractRateLimiter(apiLimiter),
    etl.WithExtractRetrier(apiRetrier),
    etl.WithExtractCircuitBreaker(apiBreaker),

    // Transform: no resilience (deterministic, in-memory)

    // Load: database with retry only
    etl.WithLoadRetrier(dbRetrier),
)
```

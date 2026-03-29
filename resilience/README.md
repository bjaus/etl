# resilience

`github.com/bjaus/etl/resilience`

Ready-to-use implementations of `etl.Retrier`, `etl.RateLimiter`, and `etl.CircuitBreaker`.

## Retrier

Exponential backoff retry. Wraps `github.com/avast/retry-go`.

```go
r := resilience.NewRetrier(
    resilience.WithMaxAttempts(5),
    resilience.WithInitialDelay(100 * time.Millisecond),
    resilience.WithMaxDelay(10 * time.Second),
    resilience.WithRetryIf(func(err error) bool {
        return !errors.Is(err, ErrNotFound) // Don't retry 404s
    }),
    resilience.WithOnRetry(func(attempt uint, err error) {
        slog.Warn("retrying", "attempt", attempt, "error", err)
    }),
)

// Apply globally or per-stage:
etl.Scan(job, etl.WithRetrier(r))
etl.Scan(job, etl.WithLoadRetrier(r))
```

**Defaults:** 3 attempts, 100ms initial delay, 10s max delay.

### Options

| Option | Description |
|--------|-------------|
| `WithMaxAttempts(n)` | Max retry attempts (0 = retry forever) |
| `WithInitialDelay(d)` | Delay before first retry |
| `WithMaxDelay(d)` | Maximum delay between retries |
| `WithRetryIf(fn)` | Predicate to filter retryable errors |
| `WithOnRetry(fn)` | Callback before each retry |

## TokenBucketLimiter

Token bucket rate limiter. Wraps `golang.org/x/time/rate`. Allows bursts up to the bucket capacity, then rate-limits to maintain an average rate.

```go
limiter, err := resilience.NewTokenBucketLimiter(
    100.0, // 100 requests per second
    10,    // burst capacity of 10
)

etl.Scan(job, etl.WithRateLimiter(limiter))
```

Methods for dynamic adjustment:

| Method | Description |
|--------|-------------|
| `SetLimit(rps)` | Adjust rate dynamically |
| `SetBurst(n)` | Adjust burst dynamically |
| `Allow() bool` | Non-blocking check |
| `Limit() float64` | Current rate |
| `Burst() int` | Current burst |

## LeakyBucketLimiter

Leaky bucket rate limiter. Wraps `go.uber.org/ratelimit`. Enforces a strict constant rate with no bursts. Use when downstream systems require uniform request spacing.

```go
limiter, err := resilience.NewLeakyBucketLimiter(100) // exactly 100/sec

etl.Scan(job, etl.WithExtractRateLimiter(limiter))
```

### Options

| Option | Description |
|--------|-------------|
| `WithSlack(n)` | Allow some timing slack |
| `WithoutSlack()` | Strict rate limiting (default) |

Additional methods: `Take() time.Time` (non-context blocking), `Rate() int`.

**Performance note:** `Wait()` spawns a goroutine per call since the underlying library lacks context support. For hot paths with frequent cancellations, prefer `TokenBucketLimiter`.

## RampingRateLimiter

Gradually increases rate from `minRate` to `maxRate` over a duration. Wraps a `TokenBucketLimiter` internally and adjusts its rate on each `Wait()` call. The ramping timer starts on the first `Wait()`, not at construction.

```go
limiter, err := resilience.NewRampingRateLimiter(
    10.0,          // start at 10 req/s
    1000.0,        // ramp to 1000 req/s
    5*time.Minute, // over 5 minutes
    resilience.WithRampingCurve(resilience.RampingCurveEaseInOut),
    resilience.WithRampingBurst(20),
)

etl.Scan(job, etl.WithRateLimiter(limiter))
```

### Curves

Six predefined curves:

| Curve | Behavior |
|-------|----------|
| `RampingCurveLinear` | Constant rate of increase (default) |
| `RampingCurveExponential` | Slow start, rapid growth |
| `RampingCurveStepped` | Discrete jumps (configurable steps) |
| `RampingCurveEaseIn` | Starts slow, accelerates (quadratic) |
| `RampingCurveEaseOut` | Starts fast, decelerates (quadratic) |
| `RampingCurveEaseInOut` | Slow-fast-slow S-curve |

Custom curve via `WithRampingCurveFunc`:

```go
resilience.WithRampingCurveFunc(func(progress float64) float64 {
    return math.Sqrt(progress) // square root curve
})
```

### Options

| Option | Description |
|--------|-------------|
| `WithRampingCurve(c)` | Predefined curve type |
| `WithRampingCurveFunc(fn)` | Custom curve function |
| `WithRampingBurst(n)` | Burst at max rate (scales proportionally) |
| `WithRampingSteps(n)` | Steps for Stepped curve (default 4) |
| `WithRampingOnRateChange(fn)` | Callback on rate change |

Methods: `CurrentRate() float64`, `Progress() float64`, `IsRampComplete() bool`, `Reset()`.

## CircuitBreaker

Circuit breaker pattern. Wraps `github.com/sony/gobreaker`.

```go
cb := resilience.NewCircuitBreaker("user-api",
    resilience.WithBreakerThreshold(5),
    resilience.WithBreakerTimeout(30 * time.Second),
    resilience.WithBreakerMaxRequests(2),
    resilience.WithBreakerOnStateChange(func(name string, from, to string) {
        slog.Warn("circuit state changed", "name", name, "from", from, "to", to)
    }),
)

etl.Scan(job, etl.WithCircuitBreaker(cb))
```

**Defaults:** 5 consecutive failures to trip, 60s timeout, 1 request in half-open state.

When the circuit is open, `Execute` returns `etl.ErrCircuitOpen` (joined with the underlying gobreaker error).

### States

- **Closed**: Normal operation, requests pass through
- **Open**: Circuit tripped, requests fail immediately
- **Half-Open**: Testing recovery with limited requests

### Options

| Option | Description |
|--------|-------------|
| `WithBreakerThreshold(n)` | Consecutive failures to trip (0 = never trip) |
| `WithBreakerTimeout(d)` | Duration before half-opening |
| `WithBreakerMaxRequests(n)` | Requests allowed in half-open state |
| `WithBreakerInterval(d)` | Cyclic period of closed state |
| `WithBreakerOnStateChange(fn)` | Callback for state transitions |
| `WithBreakerIsSuccessful(fn)` | Custom success/failure classification |

Methods: `State() string`, `Counts() (requests, successes, failures, consecutiveSuccesses, consecutiveFailures)`.

# ETL Package API Design

## Overview

A minimal, opt-in ETL pipeline framework for Go. The design prioritizes:

- **Minimal required interface** — Just 2-3 methods to implement depending on job type
- **Opt-in complexity** — Add features only when needed via optional interfaces
- **Unopinionated defaults** — No retry, no rate limiting, fail-fast errors, panics crash
- **Layered control** — Simple options for config, interfaces for behavior hooks

---

## Quick Start

```go
type job struct {
    input  <-chan Record
    output *sql.DB
}

func (j *job) Scan(ctx context.Context) iter.Seq2[Record, error] {
    return func(yield func(Record, error) bool) {
        for r := range j.input {
            if !yield(r, nil) {
                return
            }
        }
    }
}

func (j *job) Load(ctx context.Context, batch []Record) error {
    return j.output.Insert(ctx, batch)
}

// Create and run
pipeline := etl.Scan(&job{input: ch, output: db})
if err := pipeline.Run(ctx); err != nil {
    log.Fatal(err)
}
```

That's it. Two methods: `Scan` to extract records, `Load` to write them.

---

## Job Types

Four job interfaces based on extraction pattern:

|                 | One at a Time (Iterator) | In Batches (Fetcher) |
| --------------- | ------------------------ | -------------------- |
| **No Cursor**   | `ScanJob`                | `FetchJob`           |
| **With Cursor** | `SeekJob`                | `PageJob`            |

### Decision Guide

```mermaid
flowchart LR
    Q1{How do you get records?}
    Q1 -->|One at a time| Q2{Need to resume?}
    Q1 -->|In batches| Q3{Need to resume?}
    Q2 -->|No| Scan[ScanJob]
    Q2 -->|Yes| Seek[SeekJob]
    Q3 -->|No| Fetch[FetchJob]
    Q3 -->|Yes| Page[PageJob]
```

### ScanJob — Iterator, No Cursor

For streaming sources where you don't need to resume.

```go
type ScanJob[S, T any] interface {
    Scan(ctx context.Context) iter.Seq2[S, error]
    Load(ctx context.Context, batch []T) error
}
```

**Use cases:** File reading, channel consumption, Kafka streams

### FetchJob — Single Batch, No Cursor

For small datasets fetched in a single call.

```go
type FetchJob[S, T any] interface {
    Fetch(ctx context.Context) ([]S, error)
    Load(ctx context.Context, batch []T) error
}
```

**Use cases:** Config tables, "get all" endpoints, reference data

### SeekJob — Iterator, With Cursor

For record-by-record iteration with resume capability.

```go
type SeekJob[S, T, C comparable] interface {
    Seek(ctx context.Context, cursor C) iter.Seq2[S, error]
    Cursor(src S) C
    Load(ctx context.Context, batch []T) error
}
```

**Use cases:** Database table scans, file processing with byte offsets

### PageJob — Paginated, With Cursor

For paginated sources with resume capability. Checkpoints at page boundaries.

```go
type PageJob[S, T, C comparable] interface {
    Page(ctx context.Context, cursor C) (records []S, next C, err error)
    Load(ctx context.Context, batch []T) error
}
```

**Use cases:** REST APIs with pagination, database keyset pagination

**SeekJob vs PageJob:**

- **SeekJob**: Per-record cursors via `Cursor()` method — fine-grained resume
- **PageJob**: Per-page cursors via `Page()` return — simpler, page-level resume

---

## Constructors

Four constructors, one per job type:

```go
func Scan[S, T any](job ScanJob[S, T], opts ...Option[S, T, any]) *Pipeline[S, T, any]
func Fetch[S, T any](job FetchJob[S, T], opts ...Option[S, T, any]) *Pipeline[S, T, any]
func Seek[S, T, C comparable](job SeekJob[S, T, C], opts ...Option[S, T, C]) *Pipeline[S, T, C]
func Page[S, T, C comparable](job PageJob[S, T, C], opts ...Option[S, T, C]) *Pipeline[S, T, C]
```

All return the same `Pipeline` type, unified internally.

---

## Configuration

### Batching

```go
WithBatchSize(size int)                     // Max records per batch
WithBatchBytes(size int, sizer func(T) int) // Max bytes per batch
WithBatchTimeout(timeout time.Duration)     // Flush interval for partial batches
WithBatchGrouping(keyFn func(T) K)          // Group records by key
WithBatcher(b Batcher[T])                   // Custom batcher
```

### Concurrency

```go
WithTransformWorkers(n int)
WithLoadWorkers(n int)
```

### Timeouts

```go
WithTimeout(d time.Duration)               // All stages
WithExtractTimeout(d time.Duration)
WithTransformTimeout(d time.Duration)
WithLoadTimeout(d time.Duration)
```

Per-operation timeout. Fails fast if a single operation hangs.

### Graceful Shutdown

```go
WithDrainTimeout(timeout time.Duration)
```

### Progress Reporting

```go
WithReportEvery(n int)                     // Report every N records
WithReportInterval(d time.Duration)        // Report every duration
```

### Checkpointing

```go
WithCheckpoint(store Checkpointer[C], interval int)
```

### Error Mode

```go
WithErrorMode(mode ErrorMode)              // All stages: ErrorModeFail or ErrorModeSkip
WithExtractErrors(mode ErrorMode)
WithTransformErrors(mode ErrorMode)
WithLoadErrors(mode ErrorMode)
```

### Panic Recovery

```go
WithPanicRecovery()                        // Convert panics to errors (default: crash)
```

---

## Resilience

The ETL package defines thin interfaces for resilience patterns. Plug in any implementation from the Go ecosystem. Adapters are trivial (3-8 lines) — copy from the examples below.

### Retry

```go
WithRetrier(r Retrier)                     // All stages
WithExtractRetrier(r Retrier)
WithTransformRetrier(r Retrier)
WithLoadRetrier(r Retrier)
```

To filter which errors are retryable, implement `IsRetryable(err) bool` on your job.

**Interface:**

```go
type Retrier interface {
    Do(ctx context.Context, fn func() error) error
}
```

**Adapters:**

```go
// cenkalti/backoff/v4
import "github.com/cenkalti/backoff/v4"

type cenkaltiRetrier struct{ b backoff.BackOff }

func NewCenkaltiRetrier(b backoff.BackOff) Retrier {
    return &cenkaltiRetrier{b: b}
}

func (r *cenkaltiRetrier) Do(ctx context.Context, fn func() error) error {
    return backoff.Retry(fn, backoff.WithContext(r.b, ctx))
}

// Usage:
etl.WithRetrier(NewCenkaltiRetrier(backoff.NewExponentialBackOff()))
```

```go
// avast/retry-go/v4
import "github.com/avast/retry-go/v4"

type avastRetrier struct{ opts []retry.Option }

func NewAvastRetrier(opts ...retry.Option) Retrier {
    return &avastRetrier{opts: opts}
}

func (r *avastRetrier) Do(ctx context.Context, fn func() error) error {
    return retry.Do(fn, append(r.opts, retry.Context(ctx))...)
}

// Usage:
etl.WithRetrier(NewAvastRetrier(retry.Attempts(5), retry.Delay(time.Second)))
```

```go
// sethvargo/go-retry
import "github.com/sethvargo/go-retry"

type sethvargoRetrier struct{ b retry.Backoff }

func NewSethvargoRetrier(b retry.Backoff) Retrier {
    return &sethvargoRetrier{b: b}
}

func (r *sethvargoRetrier) Do(ctx context.Context, fn func() error) error {
    return retry.Do(ctx, r.b, func(ctx context.Context) error { return fn() })
}

// Usage:
etl.WithRetrier(NewSethvargoRetrier(retry.NewExponential(time.Second)))
```

### Rate Limiting

```go
WithRateLimiter(rl RateLimiter)            // All stages
WithExtractRateLimiter(rl RateLimiter)
WithLoadRateLimiter(rl RateLimiter)
```

**Interface:**

```go
type RateLimiter interface {
    Wait(ctx context.Context) error
}
```

**Adapters:**

```go
// golang.org/x/time/rate (token bucket)
// Note: *rate.Limiter already implements RateLimiter!
import "golang.org/x/time/rate"

limiter := rate.NewLimiter(100, 10)  // 100 rps, burst of 10
etl.WithRateLimiter(limiter)         // No adapter needed
```

```go
// uber-go/ratelimit (leaky bucket, no context support)
import "go.uber.org/ratelimit"

type uberLimiter struct{ rl ratelimit.Limiter }

func NewUberLimiter(rps int) RateLimiter {
    return &uberLimiter{rl: ratelimit.New(rps)}
}

func (u *uberLimiter) Wait(ctx context.Context) error {
    done := make(chan struct{})
    go func() { u.rl.Take(); close(done) }()
    select {
    case <-done:
        return nil
    case <-ctx.Done():
        return ctx.Err()
    }
}

// Usage:
etl.WithRateLimiter(NewUberLimiter(100))
```

### Circuit Breaker

```go
WithCircuitBreaker(cb CircuitBreaker)      // All stages
WithExtractCircuitBreaker(cb CircuitBreaker)
WithTransformCircuitBreaker(cb CircuitBreaker)
WithLoadCircuitBreaker(cb CircuitBreaker)
```

**Interface:**

```go
type CircuitBreaker interface {
    Execute(fn func() error) error
}
```

**Adapters:**

```go
// sony/gobreaker
import "github.com/sony/gobreaker"

type gobreakerCB struct{ cb *gobreaker.CircuitBreaker }

func NewGobreaker(settings gobreaker.Settings) CircuitBreaker {
    return &gobreakerCB{cb: gobreaker.NewCircuitBreaker(settings)}
}

func (g *gobreakerCB) Execute(fn func() error) error {
    _, err := g.cb.Execute(func() (any, error) { return nil, fn() })
    return err
}

// Usage:
etl.WithCircuitBreaker(NewGobreaker(gobreaker.Settings{
    Name:        "etl-load",
    MaxRequests: 3,
    Interval:    10 * time.Second,
    Timeout:     30 * time.Second,
}))
```

```go
// afex/hystrix-go
import "github.com/afex/hystrix-go/hystrix"

type hystrixCB struct{ name string }

func NewHystrix(name string, config hystrix.CommandConfig) CircuitBreaker {
    hystrix.ConfigureCommand(name, config)
    return &hystrixCB{name: name}
}

func (h *hystrixCB) Execute(fn func() error) error {
    return hystrix.Do(h.name, fn, nil)
}

// Usage:
etl.WithCircuitBreaker(NewHystrix("etl-load", hystrix.CommandConfig{
    Timeout:               5000,
    MaxConcurrentRequests: 100,
    ErrorPercentThreshold: 50,
}))
```

### Composing Resilience

Resilience patterns compose naturally. Order of application:

```
Rate Limit → Circuit Breaker → Retry → Operation
```

```go
etl.Page(job,
    etl.WithRateLimiter(limiter),           // Applied first (outer)
    etl.WithCircuitBreaker(breaker),        // Applied second
    etl.WithRetrier(retrier),               // Applied last (wraps operation)
)
```

This means: wait for rate limit, check circuit breaker, then retry the operation if it fails.

---

## Execution Modes

### Stream Mode (Default)

Continuous processing without checkpointing.

- Records flow continuously
- On shutdown: stop extracting, drain in-flight work
- On crash: start over from beginning

**Enabled when:** No `WithCheckpoint` option provided

### Epoch Mode

Batched processing with periodic checkpoints.

- Process records in epochs of N records
- Save checkpoint after each epoch
- On shutdown: complete current epoch, save checkpoint
- On crash: resume from last checkpoint

**Enabled when:** `WithCheckpoint` option provided (requires `SeekJob` or `PageJob`)

---

## Checkpointing

### Interface

```go
type Checkpointer[C comparable] interface {
    Load(ctx context.Context) (cursor C, stats *Stats, err error)
    Save(ctx context.Context, cursor C, stats *Stats) error
    Clear(ctx context.Context) error
}
```

### Example Implementations

Checkpointers are simple to implement. Here are examples for common storage backends.

#### File Checkpointer

```go
type FileCheckpointer[C comparable] struct {
    path string
}

func (f *FileCheckpointer[C]) Load(ctx context.Context) (C, *Stats, error) {
    var zero C
    data, err := os.ReadFile(f.path)
    if errors.Is(err, os.ErrNotExist) {
        return zero, nil, nil  // No checkpoint yet
    }
    if err != nil {
        return zero, nil, err
    }
    var cp struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }
    if err := json.Unmarshal(data, &cp); err != nil {
        return zero, nil, err
    }
    return cp.Cursor, cp.Stats, nil
}

func (f *FileCheckpointer[C]) Save(ctx context.Context, cursor C, stats *Stats) error {
    data, err := json.Marshal(struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }{cursor, stats})
    if err != nil {
        return err
    }
    // Atomic write: write to temp file, then rename
    tmp := f.path + ".tmp"
    if err := os.WriteFile(tmp, data, 0600); err != nil {
        return err
    }
    return os.Rename(tmp, f.path)
}

func (f *FileCheckpointer[C]) Clear(ctx context.Context) error {
    err := os.Remove(f.path)
    if errors.Is(err, os.ErrNotExist) {
        return nil
    }
    return err
}
```

#### Database Checkpointer (Postgres)

```go
type DBCheckpointer[C comparable] struct {
    db      *sql.DB
    jobName string
}

func (d *DBCheckpointer[C]) Load(ctx context.Context) (C, *Stats, error) {
    var zero C
    var data []byte
    err := d.db.QueryRowContext(ctx,
        "SELECT data FROM etl_checkpoints WHERE job_name = $1",
        d.jobName,
    ).Scan(&data)
    if errors.Is(err, sql.ErrNoRows) {
        return zero, nil, nil
    }
    if err != nil {
        return zero, nil, err
    }
    var cp struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }
    if err := json.Unmarshal(data, &cp); err != nil {
        return zero, nil, err
    }
    return cp.Cursor, cp.Stats, nil
}

func (d *DBCheckpointer[C]) Save(ctx context.Context, cursor C, stats *Stats) error {
    data, err := json.Marshal(struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }{cursor, stats})
    if err != nil {
        return err
    }
    _, err = d.db.ExecContext(ctx, `
        INSERT INTO etl_checkpoints (job_name, data, updated_at)
        VALUES ($1, $2, NOW())
        ON CONFLICT (job_name) DO UPDATE SET data = $2, updated_at = NOW()
    `, d.jobName, data)
    return err
}

func (d *DBCheckpointer[C]) Clear(ctx context.Context) error {
    _, err := d.db.ExecContext(ctx,
        "DELETE FROM etl_checkpoints WHERE job_name = $1",
        d.jobName,
    )
    return err
}
```

**Schema:**

```sql
CREATE TABLE etl_checkpoints (
    job_name   TEXT PRIMARY KEY,
    data       BYTEA NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW()
);
```

#### S3 Checkpointer

```go
type S3Checkpointer[C comparable] struct {
    client *s3.Client
    bucket string
    key    string
}

func (s *S3Checkpointer[C]) Load(ctx context.Context) (C, *Stats, error) {
    var zero C
    out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
        Bucket: &s.bucket,
        Key:    &s.key,
    })
    if err != nil {
        var nsk *types.NoSuchKey
        if errors.As(err, &nsk) {
            return zero, nil, nil
        }
        return zero, nil, err
    }
    defer out.Body.Close()
    var cp struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }
    if err := json.NewDecoder(out.Body).Decode(&cp); err != nil {
        return zero, nil, err
    }
    return cp.Cursor, cp.Stats, nil
}

func (s *S3Checkpointer[C]) Save(ctx context.Context, cursor C, stats *Stats) error {
    data, err := json.Marshal(struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }{cursor, stats})
    if err != nil {
        return err
    }
    _, err = s.client.PutObject(ctx, &s3.PutObjectInput{
        Bucket: &s.bucket,
        Key:    &s.key,
        Body:   bytes.NewReader(data),
    })
    return err
}

func (s *S3Checkpointer[C]) Clear(ctx context.Context) error {
    _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
        Bucket: &s.bucket,
        Key:    &s.key,
    })
    return err
}
```

#### Redis Checkpointer

```go
type RedisCheckpointer[C comparable] struct {
    client *redis.Client
    key    string
    ttl    time.Duration
}

func (r *RedisCheckpointer[C]) Load(ctx context.Context) (C, *Stats, error) {
    var zero C
    data, err := r.client.Get(ctx, r.key).Bytes()
    if errors.Is(err, redis.Nil) {
        return zero, nil, nil
    }
    if err != nil {
        return zero, nil, err
    }
    var cp struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }
    if err := json.Unmarshal(data, &cp); err != nil {
        return zero, nil, err
    }
    return cp.Cursor, cp.Stats, nil
}

func (r *RedisCheckpointer[C]) Save(ctx context.Context, cursor C, stats *Stats) error {
    data, err := json.Marshal(struct {
        Cursor C      `json:"cursor"`
        Stats  *Stats `json:"stats"`
    }{cursor, stats})
    if err != nil {
        return err
    }
    return r.client.Set(ctx, r.key, data, r.ttl).Err()
}

func (r *RedisCheckpointer[C]) Clear(ctx context.Context) error {
    return r.client.Del(ctx, r.key).Err()
}
```

### Usage

```go
cp := &DBCheckpointer[string]{db: db, jobName: "user-sync"}
pipeline := etl.Page(job, etl.WithCheckpoint(cp, 1000))
```

### Requirements

| Job Type | Checkpointing Support                |
| -------- | ------------------------------------ |
| ScanJob  | ❌ No cursor to save                 |
| FetchJob | ❌ No cursor to save                 |
| SeekJob  | ✅ Cursor from `Cursor(s)` method    |
| PageJob  | ✅ Cursor from `Page()` return value |

---

## Batching

Batching collects transformed records before calling `Load`. By default, no batching occurs (batch size 1).

### Interface

```go
type Batch[T any] []T
type Batches[T any] []Batch[T]

// Batcher collects records and emits batches when ready.
type Batcher[T any] interface {
    Add(record T) Batch[T]    // Returns a batch when ready, nil otherwise
    Flush() Batches[T]        // Returns all remaining batches
}
```

**Design notes:**

- Batchers are pure — no internal timers or goroutines
- Time-based flushing (`WithBatchTimeout`) is handled by the pipeline, which calls `Flush()` on interval

### Built-in Batchers

Batchers live in the `etl/batch` subpackage with clean constructor names:

```go
import "github.com/rewardStyle/ltk-go-kit/etl/batch"
```

| Batcher         | Constructor                                                            | Behavior                                                           |
| --------------- | ---------------------------------------------------------------------- | ------------------------------------------------------------------ |
| **Simple**      | `batch.Simple[T](size int)`                                            | Collects records, flushes when count reaches size                  |
| **Sized**       | `batch.Sized[T](maxBytes int, sizer func(T) int)`                      | Flushes when cumulative bytes exceed threshold                     |
| **Grouped**     | `batch.Grouped[T, K](size int, keyFn func(T) K)`                       | Separate batch per key, each flushes at size                       |
| **Striped**     | `batch.Striped[T](n, size int, hashFn func(T) int)`                    | Hash to N buckets, each flushes at size                            |
| **Windowed**    | `batch.Windowed[T](window time.Duration, timeFn func(T) time.Time)`    | Group by time bucket; new window flushes old                       |
| **Dedupe**      | `batch.Dedupe[T, K](size int, keyFn func(T) K)`                        | Keep latest record per key, flush at size                          |
| **Partitioned** | `batch.Partitioned[T, K](n int, keyFn func(T) K)`                      | Consistent hash to N partitions (same key → same partition always) |
| **Priority**    | `batch.Priority[T](levels int, priorityFn func(T) int, sizes []int)`   | Separate queue per priority level, different thresholds            |
| **Coalescing**  | `batch.Coalescing[T, K](size int, keyFn func(T) K, mergeFn func(T, T) T)` | Merge records with same key                                     |
| **Sorted**      | `batch.Sorted[T](size int, lessFn func(a, b T) bool)`                  | Sort records within batch before returning                         |
| **RoundRobin**  | `batch.RoundRobin[T](n, size int)`                                     | Distribute evenly across N buckets                                 |
| **Delayed**     | `batch.Delayed[T](minAge time.Duration, size int, timeFn func(T) time.Time)` | Only batch records older than minAge                         |
| **Sampled**     | `batch.Sampled[T](nth, size int)`                                      | Only batch every Nth record                                        |

**Batcher categories:**

```
Pure (stateless time logic):
├── Simple, Sized, Grouped, Striped, Dedupe
├── Partitioned, Coalescing, Sorted, RoundRobin, Sampled
└── Windowed (uses record timestamp, not wall clock)

Clock-aware (needs current time):
└── Delayed (compares record timestamp to now)
```

**Windowed** is pure — it uses the record's timestamp to determine windows. When a record arrives from a new window, the previous window flushes automatically.

**Delayed** requires a clock to determine if records are "old enough":

```go
// Clock abstracts time. Defaults to real time.
type Clock interface {
    Now() time.Time
}

func RealClock() Clock

func NewDelayedBatcher[T](minAge time.Duration, size int, timeFn func(T) time.Time, opts ...DelayedOption[T]) Batcher[T]
func WithClock[T](c Clock) DelayedOption[T]  // defaults to RealClock()
```

### Usage

```go
import "github.com/rewardStyle/ltk-go-kit/etl/batch"

// Simple batching (convenience options)
etl.Page(job,
    etl.WithBatchSize(500),
    etl.WithBatchTimeout(5*time.Second),
)

// Grouped batching (convenience options)
etl.Page(job,
    etl.WithBatchSize(100),
    etl.WithBatchGrouping(func(t T) string { return t.TenantID }),
    etl.WithBatchTimeout(5*time.Second),
)

// Striped for parallel loading
etl.Page(job,
    etl.WithLoadWorkers(4),
    etl.WithBatcher(batch.Striped[T](4, 100, func(t T) int {
        return hash(t.ID)
    })),
)

// Dedupe — keep latest per key
etl.Page(job,
    etl.WithBatcher(batch.Dedupe[T, string](500,
        func(t T) string { return t.UserID },
    )),
)

// Custom batcher
etl.Page(job,
    etl.WithBatcher(myCustomBatcher),
    etl.WithBatchTimeout(5*time.Second),
)
```

### Resolution Priority

1. `WithBatcher` — custom batcher (full control)
2. `WithBatchGrouping` — creates grouped batcher
3. `WithBatchSize` / `WithBatchBytes` — creates simple/sized batcher
4. Default — no batching (batch size 1)

---

## Error Handling

**Default:** Errors fail the pipeline immediately. This is the safest, most predictable behavior.

```mermaid
flowchart LR
    Error([Error]) --> Retry{Retry?}
    Retry -->|no| Handler{Handler?}
    Retry -->|yes| Hook{IsRetryable}
    Hook -->|false| Handler
    Hook -->|true| Attempt[Retry]
    Attempt -->|success| OK([Continue])
    Attempt -->|exhausted| Handler
    Handler -->|Skip| OK
    Handler -->|Fail| Fail([Stop])
```

### Key Points

- **IsRetryable hooks can short-circuit.** Return false to skip straight to error handling.
- **Without retry hooks, all errors retry** (up to the configured limit).
- **Stage-specific handlers take precedence.** `OnExtractError` is checked before `OnError`.
- **Default is ErrorModeFail.** Without a handler, errors stop the pipeline.

### Dead-Lettering

Dead-lettering is a first-class concept. When a record cannot be processed, send it to a dead letter queue (DLQ) for later inspection or reprocessing.

#### ErrorMode

```go
const (
    ErrorModeFail       ErrorMode = iota  // Stop pipeline (default)
    ErrorModeSkip                         // Skip record silently
    ErrorModeDeadLetter                   // Send to DLQ, then skip
)
```

#### Dead Letter Interfaces

```go
// Stage-specific (checked first)
type TransformDeadLetter[S any] interface {
    DeadLetterTransform(ctx context.Context, src S, err error) error
}

type ExpandDeadLetter[S any] interface {
    DeadLetterExpand(ctx context.Context, src S, err error) error
}

type LoadDeadLetter[T any] interface {
    DeadLetterLoad(ctx context.Context, batch []T, err error) error
}

// Global fallback
type DeadLetter[S, T any] interface {
    OnDeadLetter(ctx context.Context, stage Stage, src S, batch []T, err error) error
}
```

**Resolution order:** Stage-specific → Global → Error (if not implemented)

#### Return Value Contract

The dead letter method's return value controls pipeline behavior:

| Returns | Pipeline Action |
|---------|-----------------|
| `nil` | Skip record, continue processing |
| `error` | Fail pipeline immediately |

**The implementer decides** what constitutes a failure worth stopping for:

```go
func (j *myJob) DeadLetterLoad(ctx context.Context, batch []T, err error) error {
    if err := j.primaryDLQ.Send(ctx, batch); err != nil {
        // Option 1: Fail the pipeline (DLQ failure is critical)
        return fmt.Errorf("dlq failed: %w", err)

        // Option 2: Log and continue (accept potential data loss)
        j.logger.Error("dlq failed", "err", err)
        return nil

        // Option 3: Try fallback, fail only if both fail
        if err := j.fallbackDLQ.Send(ctx, batch); err != nil {
            return err
        }
        return nil
    }
    return nil
}
```

#### Configuration

Configure dead-lettering globally or per-stage:

```go
etl.Page(job,
    etl.WithErrorMode(etl.ErrorModeDeadLetter),        // All stages
    etl.WithLoadErrors(etl.ErrorModeDeadLetter),       // Load only
    etl.WithTransformErrors(etl.ErrorModeSkip),        // Transform skips silently
)
```

#### Runtime Behavior

If `ErrorModeDeadLetter` is returned (from config or error handler) but no dead letter interface is implemented, the pipeline fails with an error. This prevents silent data loss from misconfiguration.

#### Example

```go
type myJob struct {
    dlq *sqs.Client
}

func (j *myJob) DeadLetterLoad(ctx context.Context, batch []T, err error) error {
    body, _ := json.Marshal(map[string]any{
        "batch": batch,
        "error": err.Error(),
        "time":  time.Now(),
    })
    _, err = j.dlq.SendMessage(ctx, &sqs.SendMessageInput{
        QueueUrl:    aws.String(j.dlqURL),
        MessageBody: aws.String(string(body)),
    })
    return err  // nil = continue, error = fail pipeline
}

func (j *myJob) OnLoadError(ctx context.Context, batch []T, err error) ErrorMode {
    if isCritical(err) {
        return etl.ErrorModeFail
    }
    return etl.ErrorModeDeadLetter
}
```

---

## Panic Handling

**Default:** Panics crash the process. This is intentional — panics indicate bugs, not transient failures.

To recover from panics, use `WithPanicRecovery()`:

```mermaid
flowchart LR
    Panic([Panic]) --> Recovery{Recovery?}
    Recovery -->|no| Crash([Crash])
    Recovery -->|yes| Handler{Handler?}
    Handler -->|yes| Handle[OnPanic]
    Handler -->|no| Convert[To Error]
    Handle --> Result{Error?}
    Result -->|yes| ErrorFlow[Error Flow]
    Result -->|nil| Skip([Skip])
    Convert --> ErrorFlow
```

### Key Points

- **Panics crash by default.** Use `WithPanicRecovery()` to opt into recovery.
- **Handlers can convert to error or skip.** Return an error to route to error handling, or `nil` to skip silently.
- **Panics can be retried.** If converted to an error and retry is configured, the operation may be retried. Use carefully.

---

## Hooks Reference

Implement these on your job struct to customize behavior. All are optional.

### Hook Summary

| Stage               | Before Hook          | Core Operation           | After Hook          | Error Hook           | Dead Letter Hook         | Panic Hook           |
| ------------------- | -------------------- | ------------------------ | ------------------- | -------------------- | ------------------------ | -------------------- |
| **Lifecycle**       | `Start()`            | —                        | `Stop()`            | —                    | —                        | —                    |
| **Extract**         | `BeforeExtract()`    | `Scan/Fetch/Seek/Page()` | `AfterExtract()`    | `OnExtractError()`   | —                        | `OnExtractPanic()`   |
| **Filter**          | —                    | `Include()`              | —                   | —                    | —                        | —                    |
| **Transform (1:1)** | `BeforeTransform()`  | `Transform()`            | `AfterTransform()`  | `OnTransformError()` | `DeadLetterTransform()`  | `OnTransformPanic()` |
| **Transform (1:N)** | `BeforeExpand()`     | `Expand()`               | `AfterExpand()`     | `OnExpandError()`    | `DeadLetterExpand()`     | `OnExpandPanic()`    |
| **Batch**           | `BeforeBatch()`      | (internal)               | `AfterBatch()`      | —                    | —                        | —                    |
| **Load**            | `BeforeLoad()`       | `Load()`                 | `AfterLoad()`       | `OnLoadError()`      | `DeadLetterLoad()`       | `OnLoadPanic()`      |
| **Checkpoint**      | `BeforeCheckpoint()` | (internal)               | `AfterCheckpoint()` | —                    | —                        | —                    |
| **Progress**        | —                    | `OnProgress()`           | —                   | —                    | —                        | —                    |
| **Global Fallback** | —                    | —                        | —                   | `OnError(stage)`     | `OnDeadLetter(stage)`    | `OnPanic(stage)`     |

**Retry hooks:**

```go
IsRetryable(err error) bool              // Global — applies to all stages
IsExtractRetryable(err error) bool       // Extract stage only
IsTransformRetryable(err error) bool     // Transform stage only
IsExpandRetryable(err error) bool        // Expand stage only
IsLoadRetryable(err error) bool          // Load stage only
```

**Fallback order:**

- Error/Panic/DeadLetter: Stage-specific → Global → Default (fail/crash/error)
- Retry: Stage-specific → Global `IsRetryable` → Default (all errors retry)

### Lifecycle Hooks

```go
type Starter interface {
    Start(ctx context.Context) context.Context
}

type Stopper interface {
    Stop(ctx context.Context, stats *Stats, err error)
}
```

### Extraction Hooks

```go
type BeforeExtract[C any] interface {
    BeforeExtract(ctx context.Context, cursor C)
}

type AfterExtract[S any] interface {
    AfterExtract(ctx context.Context, record S, err error)
}
```

### Filter Hook

```go
type Filter[S any] interface {
    Include(src S) bool
}
```

### Transform Hooks

```go
type BeforeTransform[S any] interface {
    BeforeTransform(ctx context.Context, src S)
}

type BeforeExpand[S any] interface {
    BeforeExpand(ctx context.Context, src S)
}

type Transformer[S, T any] interface {
    Transform(ctx context.Context, src S) (T, error)
}

type Expander[S, T any] interface {
    Expand(ctx context.Context, src S) ([]T, error)
}

type AfterTransform[S, T any] interface {
    AfterTransform(ctx context.Context, src S, result T, err error)
}

type AfterExpand[S, T any] interface {
    AfterExpand(ctx context.Context, src S, results []T, err error)
}
```

### Batch Hooks

```go
type BeforeBatch[T any] interface {
    BeforeBatch(ctx context.Context, batch []T)
}

type AfterBatch[T any] interface {
    AfterBatch(ctx context.Context, batch []T, err error)
}
```

### Load Hooks

```go
type BeforeLoad[T any] interface {
    BeforeLoad(ctx context.Context, batch []T)
}

type AfterLoad[T any] interface {
    AfterLoad(ctx context.Context, batch []T, err error)
}
```

### Checkpoint Hooks

```go
type BeforeCheckpoint[C any] interface {
    BeforeCheckpoint(ctx context.Context, cursor C, stats *Stats)
}

type AfterCheckpoint[C any] interface {
    AfterCheckpoint(ctx context.Context, cursor C, stats *Stats, err error)
}
```

### Progress Hook

```go
type ProgressReporter interface {
    OnProgress(ctx context.Context, stats *Stats)
}
```

### Error Handling Hooks

```go
type ErrorMode int

const (
    ErrorModeFail       ErrorMode = iota  // Stop pipeline (default)
    ErrorModeSkip                         // Skip record, continue
    ErrorModeDeadLetter                   // Send to DLQ, then skip
)

// Stage-specific (checked first)
type ExtractErrorHandler interface {
    OnExtractError(ctx context.Context, err error) ErrorMode
}

type TransformErrorHandler[S any] interface {
    OnTransformError(ctx context.Context, src S, err error) ErrorMode
}

type ExpandErrorHandler[S any] interface {
    OnExpandError(ctx context.Context, src S, err error) ErrorMode
}

type LoadErrorHandler[T any] interface {
    OnLoadError(ctx context.Context, batch []T, err error) ErrorMode
}

// Global fallback
type ErrorHandler interface {
    OnError(ctx context.Context, stage Stage, err error) ErrorMode
}
```

### Dead Letter Hooks

```go
// Stage-specific (checked first)
type TransformDeadLetter[S any] interface {
    DeadLetterTransform(ctx context.Context, src S, err error) error
}

type ExpandDeadLetter[S any] interface {
    DeadLetterExpand(ctx context.Context, src S, err error) error
}

type LoadDeadLetter[T any] interface {
    DeadLetterLoad(ctx context.Context, batch []T, err error) error
}

// Global fallback
type DeadLetter[S, T any] interface {
    OnDeadLetter(ctx context.Context, stage Stage, src S, batch []T, err error) error
}
```

**Return value contract:**
- `nil` — Skip record, continue processing
- `error` — Fail pipeline immediately

### Panic Handling Hooks

```go
// Stage-specific (checked first)
type ExtractPanicHandler interface {
    OnExtractPanic(ctx context.Context, recovered any) error
}

type TransformPanicHandler interface {
    OnTransformPanic(ctx context.Context, recovered any) error
}

type ExpandPanicHandler interface {
    OnExpandPanic(ctx context.Context, recovered any) error
}

type LoadPanicHandler interface {
    OnLoadPanic(ctx context.Context, recovered any) error
}

// Global fallback
type PanicHandler interface {
    OnPanic(ctx context.Context, stage Stage, recovered any) error
}
```

### Retry Hooks

```go
// Global
type Retryable interface {
    IsRetryable(err error) bool
}

// Stage-specific (checked first)
type ExtractRetryable interface {
    IsExtractRetryable(err error) bool
}

type TransformRetryable interface {
    IsTransformRetryable(err error) bool
}

type ExpandRetryable interface {
    IsExpandRetryable(err error) bool
}

type LoadRetryable interface {
    IsLoadRetryable(err error) bool
}
```

**Example:**

```go
func (j *myJob) IsRetryable(err error) bool {
    var httpErr *HTTPError
    if errors.As(err, &httpErr) {
        return httpErr.StatusCode >= 500  // Only retry server errors
    }
    return true
}
```

---

## Architecture

### Pipeline Flow

```mermaid
flowchart LR
    Start([Start]) --> E[Extract] --> F[Filter] --> T[Transform] --> B[Batch] --> L[Load]
    L --> More{More?}
    More -->|yes| E
    More -->|no| Stop([Stop])
```

With checkpointing enabled:

```mermaid
flowchart LR
    Start([Start]) --> Load[(Load Checkpoint)]
    Load --> E[Extract] --> F[Filter] --> T[Transform] --> B[Batch] --> L[Load]
    L --> Save[(Save Checkpoint)]
    Save --> More{More?}
    More -->|yes| E
    More -->|no| Clear[(Clear Checkpoint)] --> Stop([Stop])
```

### Stage Details

Each stage follows the same pattern: before hook → operation → after hook, with errors flowing to retry then error handler.

#### Extract

```mermaid
flowchart LR
    Before[BeforeExtract] --> Op[Scan / Fetch / Seek / Page]
    Op --> After[AfterExtract]
    After --> Next[Next Stage]
    Op -.->|error| Err[Error Flow]
```

#### Filter

```mermaid
flowchart LR
    Record[Record] --> Include{Include?}
    Include -->|true| Next[Next Stage]
    Include -->|false| Skip[Skip Record]
```

#### Transform

```mermaid
flowchart LR
    Before[BeforeTransform] --> Op[Transform / Expand]
    Op --> After[AfterTransform]
    After --> Next[Next Stage]
    Op -.->|error| Err[Error Flow]
```

#### Batch

```mermaid
flowchart LR
    Record[Record] --> Add[Add to Batch]
    Add --> Ready{Batch Ready?}
    Ready -->|no| Wait[Wait for More]
    Ready -->|yes| Before[BeforeBatch]
    Before --> Load[Load Stage]
    Load --> After[AfterBatch]
```

#### Load

```mermaid
flowchart LR
    Before[BeforeLoad] --> Op[Load]
    Op --> After[AfterLoad]
    After --> Progress[OnProgress]
    Progress --> Next[Next Stage]
    Op -.->|error| Err[Error Flow]
```

#### Checkpoint

```mermaid
flowchart LR
    Before[BeforeCheckpoint] --> Save[(Save)]
    Save --> After[AfterCheckpoint]
    After --> More{More Records?}
    More -->|yes| Extract[Back to Extract]
    More -->|no| Clear[(Clear)] --> Stop([Stop])
```

### Lifecycle

```mermaid
flowchart LR
    Start[Starter.Start] --> Pipeline[Pipeline Runs] --> Stop[Stopper.Stop]
```

---

## Examples

### With Hooks

```go
type userSyncJob struct {
    client *api.Client
    db     *sql.DB
    logger *slog.Logger
}

// Required methods
func (j *userSyncJob) Page(ctx context.Context, cursor string) ([]User, string, error) {
    return j.client.ListUsers(ctx, cursor, 100)
}

func (j *userSyncJob) Load(ctx context.Context, batch []User) error {
    return j.db.UpsertUsers(ctx, batch)
}

// Optional hooks — implement only what you need
func (j *userSyncJob) Start(ctx context.Context) context.Context {
    j.logger.Info("starting user sync")
    return ctx
}

func (j *userSyncJob) Stop(ctx context.Context, stats *Stats, err error) {
    j.logger.Info("user sync complete", "stats", stats, "error", err)
}

func (j *userSyncJob) Include(u User) bool {
    return u.Active  // Skip inactive users
}

func (j *userSyncJob) Transform(ctx context.Context, u User) (DBUser, error) {
    return DBUser{ID: u.ID, Name: strings.ToUpper(u.Name)}, nil
}

func (j *userSyncJob) OnError(ctx context.Context, stage Stage, err error) ErrorMode {
    if isTransient(err) {
        return etl.ErrorModeSkip
    }
    return etl.ErrorModeFail
}

func (j *userSyncJob) OnProgress(ctx context.Context, stats *Stats) {
    j.logger.Info("progress", "loaded", stats.Loaded())
}

pipeline := etl.Page(job,
    etl.WithBatchSize(500),
    etl.WithReportEvery(1000),
)
```

### Production Ready

```go
// Checkpointer (see Checkpointing section for implementation)
cp := &DBCheckpointer[string]{db: db, jobName: "user-sync"}

// Retry adapter (cenkalti/backoff)
retrier := NewCenkaltiRetrier(backoff.NewExponentialBackOff())

// Rate limiter (golang.org/x/time/rate — implements RateLimiter directly)
limiter := rate.NewLimiter(100, 10)

pipeline := etl.Page(job,
    // Checkpoint every 1000 records
    etl.WithCheckpoint(cp, 1000),

    // Resilience
    etl.WithRetrier(retrier),
    etl.WithRateLimiter(limiter),
    etl.WithTimeout(30 * time.Second),

    // Error handling
    etl.WithExtractErrors(etl.ErrorModeSkip),
    etl.WithTransformErrors(etl.ErrorModeSkip),
    etl.WithLoadErrors(etl.ErrorModeFail),

    // Don't crash on panics
    etl.WithPanicRecovery(),

    // Batch settings
    etl.WithBatchSize(500),

    // Graceful shutdown
    etl.WithDrainTimeout(30*time.Second),
)

if err := pipeline.Run(ctx); err != nil {
    log.Fatal(err)
}
```

---

## Package Structure

```
etl/
├── doc.go              # Package documentation
├── etl.go              # Job interfaces: ScanJob, FetchJob, SeekJob, PageJob
├── pipeline.go         # Pipeline struct and Run method
├── constructors.go     # Scan(), Fetch(), Seek(), Page() constructors
├── hooks.go            # All optional hook interfaces
├── options.go          # All With* option functions
├── config.go           # Default values, internal resolution helpers
├── errors.go           # ErrorMode, Stage types
├── stats.go            # Stats struct
├── clock.go            # Clock interface
├── resilience.go       # Retrier, RateLimiter, CircuitBreaker interfaces
├── checkpoint.go       # Checkpointer interface
├── streaming.go        # Stream mode execution
├── epoch.go            # Epoch mode execution (with checkpointing)
│
└── batch/              # Batcher implementations (separate subpackage)
    ├── batcher.go      # Batcher, Batch[T], Batches[T] types
    ├── simple.go       # Simple, Sized
    ├── grouped.go      # Grouped
    ├── striped.go      # Striped, Partitioned
    ├── windowed.go     # Windowed
    ├── dedupe.go       # Dedupe, Coalescing
    ├── priority.go     # Priority
    ├── sorted.go       # Sorted
    └── misc.go         # RoundRobin, Delayed, Sampled
```

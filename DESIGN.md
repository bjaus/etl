# ETL Framework - API Reference

`github.com/bjaus/etl`

## Pipeline Flow

```
Extract --> Filter --> Transform/Expand --> Batch --> Load
                                              |
                                          Checkpoint
```

Each stage supports resilience wrappers applied in order: **Rate Limit --> Circuit Breaker --> Retry --> Operation**.

---

## Job Types

Four job types correspond to four extraction patterns. Each job must implement an extract method and a `Load` method.

### ScanJob[S, T any]

Streams records one at a time using Go iterators. No resume capability.

```go
type ScanJob[S, T any] interface {
    Scan(ctx context.Context) iter.Seq2[S, error]
    Load(ctx context.Context, batch []T) error
}
```

**Constructor:** `func Scan[S, T any](job ScanJob[S, T], opts ...Option) *Pipeline`

### FetchJob[S, T any]

Retrieves all records in a single call. Suited for small datasets or cached data.

```go
type FetchJob[S, T any] interface {
    Fetch(ctx context.Context) ([]S, error)
    Load(ctx context.Context, batch []T) error
}
```

**Constructor:** `func Fetch[S, T any](job FetchJob[S, T], opts ...Option) *Pipeline`

### SeekJob[S, T, C comparable]

Streams records with a per-record cursor for fine-grained resume. Supports checkpointing.

```go
type SeekJob[S, T, C comparable] interface {
    Seek(ctx context.Context, cursor C) iter.Seq2[SeekResult[S, C], error]
    Load(ctx context.Context, batch []T) error
}

type SeekResult[S, C any] struct {
    Record S
    Cursor C
}
```

**Constructor:** `func Seek[S, T, C comparable](job SeekJob[S, T, C], opts ...Option) *Pipeline`

### PageJob[S, T, C comparable]

Paginated extraction with per-page cursor. Supports checkpointing. Returns empty `Records` or zero-value `Cursor` to signal completion.

```go
type PageJob[S, T, C comparable] interface {
    Page(ctx context.Context, cursor C) (PageResult[S, C], error)
    Load(ctx context.Context, batch []T) error
}

type PageResult[S, C any] struct {
    Records []S
    Cursor  C
}
```

**Constructor:** `func Page[S, T, C comparable](job PageJob[S, T, C], opts ...Option) *Pipeline`

---

## Running a Pipeline

```go
p := etl.Scan(job, etl.WithBatchSize(500))
err := p.Run(ctx)
stats := p.Stats()
```

`Run` validates configuration, resets stats, and executes the pipeline. The pipeline respects context cancellation for graceful shutdown.

---

## Transform Interfaces

Optional interfaces implemented on the job struct. If `S == T`, no transform is needed (passthrough).

### Transformer[S, T any] -- 1:1

```go
type Transformer[S, T any] interface {
    Transform(ctx context.Context, src S) (T, error)
}
```

### Expander[S, T any] -- 1:N

```go
type Expander[S, T any] interface {
    Expand(ctx context.Context, src S) ([]T, error)
}
```

### Filter[S any]

Runs before transformation. Return `false` to skip the record.

```go
type Filter[S any] interface {
    Include(src S) bool
}
```

---

## Error Handling

### ErrorMode

Controls pipeline behavior when an error occurs:

| Mode | Value | Behavior |
|------|-------|----------|
| `ErrorModeFail` | 0 | Stop the pipeline (default) |
| `ErrorModeSkip` | 1 | Skip the record, continue |
| `ErrorModeDeadLetter` | 2 | Send to dead letter handler, then skip |

### ErrorHandler (global)

```go
type ErrorHandler interface {
    OnError(ctx context.Context, stage Stage, err error) ErrorMode
}
```

### Stage-specific Error Handlers

Stage-specific handlers take precedence over the global `ErrorHandler`.

| Interface | Method |
|-----------|--------|
| `ExtractErrorHandler` | `OnExtractError(ctx, err) ErrorMode` |
| `TransformErrorHandler[S]` | `OnTransformError(ctx, src, err) ErrorMode` |
| `ExpandErrorHandler[S]` | `OnExpandError(ctx, src, err) ErrorMode` |
| `LoadErrorHandler[T]` | `OnLoadError(ctx, batch, err) ErrorMode` |
| `CheckpointErrorHandler` | `OnCheckpointError(ctx, err) ErrorMode` |

### Dead Letter Handlers

Invoked when an error handler returns `ErrorModeDeadLetter`. Return an error from the handler to fail the pipeline (e.g., DLQ unavailable).

| Interface | Method |
|-----------|--------|
| `DeadLetter[S, T]` | `OnDeadLetter(ctx, stage, src, batch, err) error` |
| `TransformDeadLetter[S]` | `DeadLetterTransform(ctx, src, err) error` |
| `ExpandDeadLetter[S]` | `DeadLetterExpand(ctx, src, err) error` |
| `LoadDeadLetter[T]` | `DeadLetterLoad(ctx, batch, err) error` |

**Resolution order:** stage-specific dead letter --> global `DeadLetter`.

---

## Panic Handling

Enable with `WithPanicRecovery()`. Without a panic handler, recovered panics flow through the error handler as a `PanicError` (wraps `ErrPanic`).

### PanicHandler (global)

```go
type PanicHandler interface {
    OnPanic(ctx context.Context, stage Stage, recovered any) error
}
```

Return `nil` to continue, return an error to fail the pipeline.

### Stage-specific Panic Handlers

| Interface | Method |
|-----------|--------|
| `ExtractPanicHandler` | `OnExtractPanic(ctx, recovered) error` |
| `TransformPanicHandler` | `OnTransformPanic(ctx, recovered) error` |
| `ExpandPanicHandler` | `OnExpandPanic(ctx, recovered) error` |
| `LoadPanicHandler` | `OnLoadPanic(ctx, recovered) error` |

### PanicError

```go
type PanicError struct {
    Recovered any
}
```

Unwraps to `ErrPanic`. Check with `errors.Is(err, etl.ErrPanic)`.

---

## Lifecycle Hooks

Implement on the job struct. Detected via type assertion at construction time.

### Starter

Called before extraction begins. Can enrich the context.

```go
type Starter interface {
    Start(ctx context.Context) context.Context
}
```

### Stopper

Called after pipeline completes (success or failure). Receives final stats and error.

```go
type Stopper interface {
    Stop(ctx context.Context, stats *Stats, err error)
}
```

### ProgressReporter

Receives periodic progress updates triggered by `WithReportEvery` or `WithReportInterval`.

```go
type ProgressReporter interface {
    OnProgress(ctx context.Context, stats *Stats)
}
```

---

## Stage Hooks

All stage hooks are optional interfaces detected via type assertion at construction time.

| Hook | Signature |
|------|-----------|
| `BeforeExtract` | `BeforeExtract(ctx)` |
| `AfterExtract[S]` | `AfterExtract(ctx, src)` |
| `BeforeFilter[S]` | `BeforeFilter(ctx, src)` |
| `AfterFilter[S]` | `AfterFilter(ctx, src, included)` |
| `BeforeTransform[S]` | `BeforeTransform(ctx, src)` |
| `AfterTransform[S, T]` | `AfterTransform(ctx, src, dst)` |
| `BeforeExpand[S]` | `BeforeExpand(ctx, src)` |
| `AfterExpand[S, T]` | `AfterExpand(ctx, src, dst)` |
| `BeforeBatch[T]` | `BeforeBatch(ctx, batch)` |
| `AfterBatch[T]` | `AfterBatch(ctx, batch)` |
| `BeforeLoad[T]` | `BeforeLoad(ctx, batch)` |
| `AfterLoad[T]` | `AfterLoad(ctx, batch)` |
| `BeforeCheckpoint` | `BeforeCheckpoint(ctx)` |
| `AfterCheckpoint` | `AfterCheckpoint(ctx)` |

`AfterBatch` and `AfterLoad` always run regardless of success/failure (observability hooks).

---

## Resilience Interfaces

### Retrier

```go
type Retrier interface {
    Do(ctx context.Context, fn func() error) error
}
```

### RateLimiter

```go
type RateLimiter interface {
    Wait(ctx context.Context) error
}
```

### CircuitBreaker

```go
type CircuitBreaker interface {
    Execute(ctx context.Context, fn func() error) error
}
```

See the `resilience` subpackage for ready-to-use implementations.

---

## Checkpointing

Available for `SeekJob` and `PageJob` only. ScanJob and FetchJob return `ErrInvalidConfig` if a checkpointer is provided.

### Checkpointer[C comparable]

```go
type Checkpointer[C comparable] interface {
    Load(ctx context.Context) (cursor C, stats *Stats, err error)
    Save(ctx context.Context, cursor C, stats *Stats) error
    Clear(ctx context.Context) error
}
```

**Behavior:**
- On startup, `Load` restores cursor and stats for resume.
- During execution, `Save` is triggered by `WithCheckpointEvery` (record count) or `WithCheckpointInterval` (time).
- On success, `Clear` removes checkpoint state.
- On context cancellation, a best-effort final save is attempted using the drain timeout.

**Epoch-based:** Checkpoints are saved after records are loaded, not during extraction. This ensures the checkpoint cursor reflects fully-processed data.

---

## Configuration Options

| Option | Default | Description |
|--------|---------|-------------|
| `WithBatchSize(n)` | 1 | Records per batch |
| `WithBatchTimeout(d)` | 0 (disabled) | Max wait before flushing partial batch |
| `WithBatchBytes[T](max, sizer)` | -- | Size-based batching by bytes |
| `WithBatchGrouping[T, K](size, keyFn)` | -- | Group records by key |
| `WithBatchCollector[T](col)` | -- | Custom shared collector |
| `WithBatchCollectorFactory[T](fn)` | -- | Per-worker collector factory |
| `WithTransformWorkers(n)` | 1 | Concurrent transform workers |
| `WithLoadWorkers(n)` | 1 | Concurrent load workers |
| `WithDrainTimeout(d)` | 0 (wait forever) | Shutdown timeout for in-flight work |
| `WithReportEvery(n)` | 0 (disabled) | Progress report every n records |
| `WithReportInterval(d)` | 0 (disabled) | Progress report at time intervals |
| `WithPanicRecovery()` | disabled | Enable panic recovery in stages |
| `WithRetrier(r)` | nil | Default retrier for all stages |
| `WithExtractRetrier(r)` | nil | Extract-specific retrier |
| `WithTransformRetrier(r)` | nil | Transform-specific retrier |
| `WithLoadRetrier(r)` | nil | Load-specific retrier |
| `WithRateLimiter(rl)` | nil | Default rate limiter for all stages |
| `WithExtractRateLimiter(rl)` | nil | Extract-specific rate limiter |
| `WithTransformRateLimiter(rl)` | nil | Transform-specific rate limiter |
| `WithLoadRateLimiter(rl)` | nil | Load-specific rate limiter |
| `WithCircuitBreaker(cb)` | nil | Default circuit breaker for all stages |
| `WithExtractCircuitBreaker(cb)` | nil | Extract-specific circuit breaker |
| `WithTransformCircuitBreaker(cb)` | nil | Transform-specific circuit breaker |
| `WithLoadCircuitBreaker(cb)` | nil | Load-specific circuit breaker |
| `WithCheckpointRetrier(r)` | nil | Checkpoint-specific retrier |
| `WithCheckpointer[C](cp)` | nil | Checkpointer for resumable jobs |
| `WithCheckpointEvery(n)` | 0 (disabled) | Checkpoint every n records loaded |
| `WithCheckpointInterval(d)` | 0 (disabled) | Checkpoint at time intervals |

Stage-specific resilience options override the global option for that stage.

---

## Stats

Thread-safe counters updated during pipeline execution.

```go
type Stats struct { /* atomic fields */ }

func (s *Stats) Extracted() int64
func (s *Stats) Filtered() int64
func (s *Stats) Transformed() int64
func (s *Stats) Loaded() int64
func (s *Stats) Errors() int64
```

When checkpointing is configured, stats are persisted alongside the cursor and restored on resume.

---

## Sentinel Errors

| Error | Description |
|-------|-------------|
| `ErrCircuitOpen` | Circuit breaker is open |
| `ErrDrainTimeout` | Drain timeout exceeded during shutdown |
| `ErrInvalidConfig` | Invalid pipeline configuration |
| `ErrPanic` | Panic recovered (wrapped by `PanicError`) |
| `ErrStopped` | Pipeline stopped |

## Stages

```go
type Stage string

const (
    StageExtract   Stage = "extract"
    StageTransform Stage = "transform"
    StageLoad      Stage = "load"
)
```

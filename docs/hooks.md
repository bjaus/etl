# Lifecycle and Stage Hooks

All hooks are optional interfaces detected via type assertion at construction time. Implement them on your job struct to get callbacks at various pipeline stages.

## Lifecycle Hooks

### Starter

Called once before extraction begins. Use to initialize resources, set up timing, or enrich the context.

```go
func (j *MyJob) Start(ctx context.Context) context.Context {
    j.startTime = time.Now()
    slog.InfoContext(ctx, "pipeline starting")

    // Enrich context with request-scoped values
    return context.WithValue(ctx, traceKey, generateTraceID())
}
```

### Stopper

Called once after the pipeline completes, whether successful or not. Receives final stats and any error.

```go
func (j *MyJob) Stop(ctx context.Context, stats *etl.Stats, err error) {
    duration := time.Since(j.startTime)
    if err != nil {
        slog.ErrorContext(ctx, "pipeline failed",
            "error", err,
            "duration", duration,
            "loaded", stats.Loaded(),
        )
    } else {
        slog.InfoContext(ctx, "pipeline completed",
            "duration", duration,
            "extracted", stats.Extracted(),
            "loaded", stats.Loaded(),
        )
    }

    // Report metrics
    metrics.Histogram("pipeline.duration", duration.Seconds())
    metrics.Counter("pipeline.loaded", stats.Loaded())
}
```

### ProgressReporter

Called periodically during execution. Triggered by `WithReportEvery` (record count) or `WithReportInterval` (time).

```go
func (j *MyJob) OnProgress(ctx context.Context, stats *etl.Stats) {
    slog.InfoContext(ctx, "progress",
        "extracted", stats.Extracted(),
        "loaded", stats.Loaded(),
        "errors", stats.Errors(),
    )
}
```

Configure triggers:

```go
etl.Scan[Record, Record](job,
    etl.WithReportEvery(10000),              // Every 10k records
    etl.WithReportInterval(30 * time.Second), // Every 30 seconds
)
```

Both can be used together. Record-based reporting triggers from the extraction loop. Time-based reporting runs on a separate ticker goroutine.

### Using compose helpers

```go
type MyJob struct {
    compose.Lifecycle
    compose.Progress
}

job := &MyJob{
    Lifecycle: *compose.LifecycleWithLog(slog.Default()),
    Progress:  *compose.ProgressWithLog(slog.Default()),
}
```

Chain multiple lifecycle or progress handlers:

```go
lifecycle := compose.ChainLifecycle(
    compose.LifecycleWithLog(logger),
    compose.LifecycleWithCallback(func(ctx context.Context, stats *etl.Stats, err error, d time.Duration) {
        metrics.Histogram("pipeline.duration", d.Seconds())
    }),
)
```

## Stage Hooks

Stage hooks fire around specific pipeline operations. They provide observability without affecting pipeline behavior.

### Extract Hooks

```go
func (j *MyJob) BeforeExtract(ctx context.Context) {
    slog.DebugContext(ctx, "starting extraction")
}

func (j *MyJob) AfterExtract(ctx context.Context, src Record) {
    slog.DebugContext(ctx, "extracted record", "id", src.ID)
}
```

`BeforeExtract` is called once before the extraction loop starts. `AfterExtract` is called for each extracted record (after stats are incremented).

### Filter Hooks

```go
func (j *MyJob) BeforeFilter(ctx context.Context, src Record) {
    // Called before Include() check
}

func (j *MyJob) AfterFilter(ctx context.Context, src Record, included bool) {
    if !included {
        slog.DebugContext(ctx, "filtered out", "id", src.ID)
    }
}
```

Only called when the job implements `Filter[S]`.

### Transform Hooks

```go
func (j *MyJob) BeforeTransform(ctx context.Context, src RawRecord) {
    slog.DebugContext(ctx, "transforming", "id", src.ID)
}

func (j *MyJob) AfterTransform(ctx context.Context, src RawRecord, dst Record) {
    slog.DebugContext(ctx, "transformed", "src_id", src.ID, "dst_id", dst.ID)
}
```

### Expand Hooks

For jobs implementing `Expander` instead of `Transformer`:

```go
func (j *MyJob) BeforeExpand(ctx context.Context, src Order) {
    slog.DebugContext(ctx, "expanding order", "id", src.ID)
}

func (j *MyJob) AfterExpand(ctx context.Context, src Order, dst []LineItem) {
    slog.DebugContext(ctx, "expanded order", "id", src.ID, "items", len(dst))
}
```

### Batch Hooks

Called around each batch before it enters the load stage:

```go
func (j *MyJob) BeforeBatch(ctx context.Context, batch []Record) {
    slog.DebugContext(ctx, "batch ready", "size", len(batch))
}

func (j *MyJob) AfterBatch(ctx context.Context, batch []Record) {
    // Always runs, even if load fails (observability hook)
    slog.DebugContext(ctx, "batch processed", "size", len(batch))
}
```

### Load Hooks

```go
func (j *MyJob) BeforeLoad(ctx context.Context, batch []Record) {
    slog.DebugContext(ctx, "loading batch", "size", len(batch))
}

func (j *MyJob) AfterLoad(ctx context.Context, batch []Record) {
    // Always runs, even if load fails (observability hook)
    slog.DebugContext(ctx, "load complete", "size", len(batch))
}
```

`AfterBatch` and `AfterLoad` always run regardless of load success or failure. They are deferred at the start of the load operation, making them reliable for observability.

### Checkpoint Hooks

```go
func (j *MyJob) BeforeCheckpoint(ctx context.Context) {
    slog.DebugContext(ctx, "saving checkpoint")
}

func (j *MyJob) AfterCheckpoint(ctx context.Context) {
    slog.DebugContext(ctx, "checkpoint saved")
}
```

`AfterCheckpoint` only fires on successful checkpoint saves.

## Hook Execution Order

For a single record flowing through the pipeline:

1. `BeforeExtract` (once, before loop starts)
2. `AfterExtract` (per record)
3. `BeforeFilter` / `AfterFilter` (per record, if Filter is implemented)
4. `BeforeTransform` / `AfterTransform` (per record, in transform worker)
5. `BeforeExpand` / `AfterExpand` (alternative to transform, for Expander)
6. `BeforeBatch` / `AfterBatch` (per batch, in load worker)
7. `BeforeLoad` / `AfterLoad` (per batch, in load worker)
8. `BeforeCheckpoint` / `AfterCheckpoint` (periodic, if checkpointing is configured)

## Example: Full Observability

```go
type ObservableJob struct {
    compose.Lifecycle
    compose.Progress
    db *sql.DB
}

func (j *ObservableJob) AfterExtract(ctx context.Context, src Record) {
    metrics.Counter("extract.records", 1)
}

func (j *ObservableJob) AfterFilter(ctx context.Context, src Record, included bool) {
    if !included {
        metrics.Counter("filter.excluded", 1)
    }
}

func (j *ObservableJob) AfterLoad(ctx context.Context, batch []Record) {
    metrics.Counter("load.batches", 1)
    metrics.Counter("load.records", int64(len(batch)))
}

func main() {
    job := &ObservableJob{
        Lifecycle: *compose.LifecycleWithLog(slog.Default()),
        Progress:  *compose.ProgressWithLog(slog.Default()),
        db:        db,
    }

    p := etl.Scan[Record, Record](job,
        etl.WithBatchSize(500),
        etl.WithReportEvery(10000),
        etl.WithReportInterval(30*time.Second),
    )
    _ = p.Run(ctx)
}
```

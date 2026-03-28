# compose

`github.com/bjaus/etl/compose`

Embeddable types that implement ETL interfaces. Instead of writing boilerplate interface methods, embed these composables in your job struct and configure via callbacks or constructor functions.

## Error Handling

### ErrorSkip

Implements `etl.ErrorHandler`. Skips all errors.

```go
type MyJob struct {
    compose.ErrorSkip
}

// Constructor helpers:
compose.ErrorSkipAll()                    // No callback
compose.ErrorSkipWithLog(slog.Default())  // Logs each skipped error
```

Set `OnSkip` for a custom callback:

```go
job := &MyJob{
    ErrorSkip: compose.ErrorSkip{
        OnSkip: func(ctx context.Context, stage etl.Stage, err error) {
            metrics.IncrCounter("etl.skipped", 1)
        },
    },
}
```

### ErrorSkipN

Implements `etl.ErrorHandler`. Skips up to N errors, then fails.

```go
type MyJob struct {
    compose.ErrorSkipN
}

// Constructor helpers:
compose.ErrorSkipUpTo(100)                          // Skip up to 100
compose.ErrorSkipUpToWithLog(100, slog.Default())   // With logging
```

Fields: `Max`, `OnSkip`, `OnLimit`. Methods: `Count() int`, `Reset()`.

### ErrorStage

Implements `etl.ErrorHandler`. Different error mode per stage.

```go
type MyJob struct {
    compose.ErrorStage
}

// Constructor helpers:
compose.ErrorStageSkipTransform()              // Skip transform errors, fail others
compose.ErrorStageSkipExtractAndTransform()    // Skip extract+transform, fail load

// Custom:
job := &MyJob{
    ErrorStage: compose.ErrorStage{
        Extract:   etl.ErrorModeSkip,
        Transform: etl.ErrorModeDeadLetter,
        Load:      etl.ErrorModeFail,
        Callback: func(ctx context.Context, stage etl.Stage, err error, mode etl.ErrorMode) {
            slog.WarnContext(ctx, "error handled", "stage", stage, "mode", mode)
        },
    },
}
```

### ErrorSkipIf

Implements `etl.ErrorHandler`. Skips errors matching a predicate, fails otherwise.

```go
type MyJob struct {
    compose.ErrorSkipIf
}

// Constructor helpers:
compose.ErrorSkipMatching(func(err error) bool {
    return errors.Is(err, ErrNotFound)
})

compose.ErrorSkipNonRetryable(func(err error) bool {
    return errors.Is(err, ErrTimeout)
})
```

Fields: `Predicate`, `OnSkip`, `OnFail`.

## Panic Handling

### PanicSkip

Implements `etl.PanicHandler`. Recovers from panics and continues.

```go
type MyJob struct {
    compose.PanicSkip
}

compose.PanicSkipAll()                    // No callback
compose.PanicSkipWithLog(slog.Default())  // Logs recovered panics
```

### PanicFail

Implements `etl.PanicHandler`. Recovers, optionally logs, then fails.

```go
type MyJob struct {
    compose.PanicFail
}

compose.PanicFailAll()                    // No callback
compose.PanicFailWithLog(slog.Default())  // Logs before failing
```

## Lifecycle

Implements `etl.Starter` and `etl.Stopper`. Tracks timing automatically.

```go
type MyJob struct {
    compose.Lifecycle
}

// Constructor helpers:
compose.LifecycleWithLog(slog.Default())  // Logs start/stop with stats

compose.LifecycleWithCallback(func(ctx context.Context, stats *etl.Stats, err error, duration time.Duration) {
    slog.InfoContext(ctx, "done", "duration", duration, "loaded", stats.Loaded())
})
```

Methods: `StartTime() time.Time`, `Duration() time.Duration`.

## Progress

Implements `etl.ProgressReporter`. Receives periodic progress updates.

```go
type MyJob struct {
    compose.Progress
}

// Constructor helpers:
compose.ProgressWithLog(slog.Default())  // Logs stats

compose.ProgressWithCallback(func(ctx context.Context, stats *etl.Stats) {
    gauge.Set("pipeline.loaded", float64(stats.Loaded()))
})
```

## Chaining

Combine multiple composables of the same type:

```go
lifecycle := compose.ChainLifecycle(
    compose.LifecycleWithLog(logger),
    compose.LifecycleWithCallback(metricsCallback),
)

progress := compose.ChainProgress(
    compose.ProgressWithLog(logger),
    compose.ProgressWithCallback(metricsCallback),
)
```

All callbacks are invoked in order.

## Usage Pattern

Embed composables alongside your job's fields:

```go
type UserSyncJob struct {
    compose.Lifecycle
    compose.ErrorSkipN
    compose.Progress

    db     *sql.DB
    client *http.Client
}

job := &UserSyncJob{
    Lifecycle:  *compose.LifecycleWithLog(slog.Default()),
    ErrorSkipN: *compose.ErrorSkipUpTo(50),
    Progress:   *compose.ProgressWithLog(slog.Default()),
    db:         db,
    client:     client,
}

p := etl.Scan[User, User](job,
    etl.WithBatchSize(500),
    etl.WithReportEvery(1000),
)
err := p.Run(ctx)
```

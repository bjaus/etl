# Error Handling

## Error Modes

Every error handler returns an `ErrorMode` that controls pipeline behavior:

| Mode | Behavior |
|------|----------|
| `ErrorModeFail` | Stop the pipeline. This is the default when no handler is configured. |
| `ErrorModeSkip` | Skip the record and continue processing. |
| `ErrorModeDeadLetter` | Send to a dead letter handler, then skip. |

## Handler Resolution Order

The pipeline checks handlers in this order, using the first match:

1. **Stage-specific handler** (e.g., `OnTransformError`)
2. **Global handler** (`OnError`)
3. **Default** (`ErrorModeFail`)

All handlers are optional interfaces detected via type assertion at construction time.

## Implementing Error Handlers

### Global handler

```go
func (j *MyJob) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
    switch stage {
    case etl.StageTransform:
        return etl.ErrorModeSkip
    default:
        return etl.ErrorModeFail
    }
}
```

### Stage-specific handlers

```go
func (j *MyJob) OnTransformError(ctx context.Context, src RawRecord, err error) etl.ErrorMode {
    slog.Warn("transform failed", "record", src.ID, "error", err)
    return etl.ErrorModeSkip
}

func (j *MyJob) OnLoadError(ctx context.Context, batch []Record, err error) etl.ErrorMode {
    return etl.ErrorModeFail // Always fail on load errors
}
```

### Checkpoint error handler

```go
func (j *MyJob) OnCheckpointError(ctx context.Context, err error) etl.ErrorMode {
    slog.Error("checkpoint failed", "error", err)
    return etl.ErrorModeSkip // Continue without checkpoint
}
```

Default behavior for checkpoint errors is `ErrorModeFail` (fail-safe).

## Dead Letter Queues

When an error handler returns `ErrorModeDeadLetter`, the record is sent to a dead letter handler before being skipped.

### Global dead letter

```go
func (j *MyJob) OnDeadLetter(ctx context.Context, stage etl.Stage, src RawRecord, batch []Record, err error) error {
    // Return nil to continue, return error to fail pipeline
    return j.dlq.Send(ctx, src, err)
}
```

### Stage-specific dead letter

```go
func (j *MyJob) DeadLetterTransform(ctx context.Context, src RawRecord, err error) error {
    data, _ := json.Marshal(map[string]any{
        "record": src,
        "error":  err.Error(),
        "time":   time.Now(),
    })
    return j.writeToDeadLetterTable(ctx, "transform_failures", data)
}

func (j *MyJob) DeadLetterLoad(ctx context.Context, batch []Record, err error) error {
    for _, r := range batch {
        if err := j.writeToDeadLetterTable(ctx, "load_failures", r); err != nil {
            return err // Fail pipeline if DLQ is unavailable
        }
    }
    return nil
}
```

Resolution order: stage-specific dead letter --> global `DeadLetter`. If no dead letter handler is configured, the record is silently skipped.

## Compose Helpers

The `compose` package provides embeddable error handlers.

### Skip all errors

```go
type MyJob struct {
    compose.ErrorSkip
}

// With logging:
job := &MyJob{ErrorSkip: *compose.ErrorSkipWithLog(slog.Default())}
```

### Skip up to N errors

```go
type MyJob struct {
    compose.ErrorSkipN
}

job := &MyJob{ErrorSkipN: *compose.ErrorSkipUpTo(100)}

// After run, check count:
fmt.Println("Errors skipped:", job.ErrorSkipN.Count())
```

### Different mode per stage

```go
type MyJob struct {
    compose.ErrorStage
}

// Skip transform errors, fail on everything else:
job := &MyJob{ErrorStage: *compose.ErrorStageSkipTransform()}

// Custom per-stage modes:
job := &MyJob{
    ErrorStage: compose.ErrorStage{
        Extract:   etl.ErrorModeSkip,
        Transform: etl.ErrorModeDeadLetter,
        Load:      etl.ErrorModeFail,
    },
}
```

### Conditional skip

```go
type MyJob struct {
    compose.ErrorSkipIf
}

// Skip specific error types:
job := &MyJob{
    ErrorSkipIf: *compose.ErrorSkipMatching(func(err error) bool {
        return errors.Is(err, ErrNotFound)
    }),
}
```

## Patterns

### Tolerant extraction, strict loading

```go
type MyJob struct {
    compose.ErrorStage
}

job := &MyJob{
    ErrorStage: compose.ErrorStage{
        Extract:   etl.ErrorModeSkip,
        Transform: etl.ErrorModeSkip,
        Load:      etl.ErrorModeFail,
    },
}
```

### Percentage-based failure threshold

```go
func (j *MyJob) OnError(ctx context.Context, stage etl.Stage, err error) etl.ErrorMode {
    stats := j.pipeline.Stats()
    errorRate := float64(stats.Errors()) / float64(stats.Extracted())
    if errorRate > 0.05 { // More than 5% errors
        return etl.ErrorModeFail
    }
    return etl.ErrorModeSkip
}
```

### Dead letter with fallback

```go
func (j *MyJob) DeadLetterTransform(ctx context.Context, src Record, err error) error {
    if dlqErr := j.primaryDLQ.Send(ctx, src, err); dlqErr != nil {
        // Primary DLQ failed, try backup
        if backupErr := j.backupDLQ.Send(ctx, src, err); backupErr != nil {
            return backupErr // Both failed, stop pipeline
        }
    }
    return nil
}
```

# Checkpointing

Checkpointing enables resumable pipelines. When a pipeline is interrupted, it can restart from the last saved checkpoint instead of reprocessing everything.

## Requirements

- Only `SeekJob` and `PageJob` support checkpointing (they have cursors).
- `ScanJob` and `FetchJob` return `ErrInvalidConfig` if a checkpointer is provided.
- A checkpointer must be paired with at least one trigger: `WithCheckpointEvery` or `WithCheckpointInterval`.

## Checkpointer Interface

```go
type Checkpointer[C comparable] interface {
    Load(ctx context.Context) (cursor C, stats *Stats, err error)
    Save(ctx context.Context, cursor C, stats *Stats) error
    Clear(ctx context.Context) error
}
```

- **Load**: Called at pipeline startup. Returns the saved cursor and stats. Return zero values if no checkpoint exists.
- **Save**: Called periodically during execution. Persists cursor and stats.
- **Clear**: Called on successful pipeline completion. Removes checkpoint state.

## Configuration

```go
p := etl.Seek[Event, Event, int64](job,
    etl.WithCheckpointer(cp),
    etl.WithCheckpointEvery(5000),          // Save every 5000 records loaded
    etl.WithCheckpointInterval(time.Minute), // Save every minute
)
```

Both triggers can be used together. `WithCheckpointEvery` fires based on loaded record count. `WithCheckpointInterval` fires on a time ticker.

## Epoch-Based Checkpointing

Checkpoints are saved **after records are loaded**, not during extraction. This ensures the saved cursor reflects data that has been fully processed through the pipeline. The extraction loop tracks the latest cursor, and load workers trigger checkpoint saves after batch completion.

## Shutdown Behavior

- **Successful completion**: `Clear()` is called to remove checkpoint state.
- **Context cancellation**: A best-effort final `Save()` is attempted using a fresh context with the drain timeout.
- **Error during run**: Checkpoint state is preserved. The next run will resume from the last saved checkpoint.

## Checkpoint Retry

Checkpoint saves can be retried independently:

```go
p := etl.Seek[Event, Event, int64](job,
    etl.WithCheckpointer(cp),
    etl.WithCheckpointEvery(1000),
    etl.WithCheckpointRetrier(resilience.NewRetrier(
        resilience.WithMaxAttempts(3),
    )),
)
```

Falls back to the global retrier if no checkpoint-specific retrier is configured.

## Checkpoint Error Handling

Implement `CheckpointErrorHandler` to control behavior when checkpoint saves fail:

```go
func (j *MyJob) OnCheckpointError(ctx context.Context, err error) etl.ErrorMode {
    slog.Error("checkpoint save failed", "error", err)
    return etl.ErrorModeSkip // Continue without checkpoint
}
```

Default behavior is `ErrorModeFail` (stop the pipeline on checkpoint failure).

## Example Implementations

### File-based Checkpointer

```go
type FileCheckpointer[C comparable] struct {
    path string
}

type checkpoint[C comparable] struct {
    Cursor      C          `json:"cursor"`
    Extracted   int64      `json:"extracted"`
    Filtered    int64      `json:"filtered"`
    Transformed int64      `json:"transformed"`
    Loaded      int64      `json:"loaded"`
    Errors      int64      `json:"errors"`
}

func (f *FileCheckpointer[C]) Load(ctx context.Context) (C, *etl.Stats, error) {
    data, err := os.ReadFile(f.path)
    if errors.Is(err, os.ErrNotExist) {
        var zero C
        return zero, nil, nil // No checkpoint
    }
    if err != nil {
        return *new(C), nil, err
    }

    var cp checkpoint[C]
    if err := json.Unmarshal(data, &cp); err != nil {
        return *new(C), nil, err
    }

    // Restore stats (Stats fields are unexported atomics, so
    // you would store/restore the counter values separately)
    return cp.Cursor, nil, nil
}

func (f *FileCheckpointer[C]) Save(ctx context.Context, cursor C, stats *etl.Stats) error {
    cp := checkpoint[C]{
        Cursor:      cursor,
        Extracted:   stats.Extracted(),
        Filtered:    stats.Filtered(),
        Transformed: stats.Transformed(),
        Loaded:      stats.Loaded(),
        Errors:      stats.Errors(),
    }
    data, err := json.Marshal(cp)
    if err != nil {
        return err
    }
    return os.WriteFile(f.path, data, 0644)
}

func (f *FileCheckpointer[C]) Clear(ctx context.Context) error {
    err := os.Remove(f.path)
    if errors.Is(err, os.ErrNotExist) {
        return nil
    }
    return err
}
```

### Database Checkpointer

```go
type DBCheckpointer[C comparable] struct {
    db    *sql.DB
    jobID string
}

func (d *DBCheckpointer[C]) Load(ctx context.Context) (C, *etl.Stats, error) {
    var cursorJSON []byte
    err := d.db.QueryRowContext(ctx,
        "SELECT cursor_value FROM checkpoints WHERE job_id = ?",
        d.jobID,
    ).Scan(&cursorJSON)

    if errors.Is(err, sql.ErrNoRows) {
        var zero C
        return zero, nil, nil
    }
    if err != nil {
        return *new(C), nil, err
    }

    var cursor C
    return cursor, nil, json.Unmarshal(cursorJSON, &cursor)
}

func (d *DBCheckpointer[C]) Save(ctx context.Context, cursor C, stats *etl.Stats) error {
    cursorJSON, err := json.Marshal(cursor)
    if err != nil {
        return err
    }

    _, err = d.db.ExecContext(ctx, `
        INSERT INTO checkpoints (job_id, cursor_value, loaded, updated_at)
        VALUES (?, ?, ?, NOW())
        ON CONFLICT (job_id) DO UPDATE SET
            cursor_value = ?,
            loaded = ?,
            updated_at = NOW()
    `, d.jobID, cursorJSON, stats.Loaded(), cursorJSON, stats.Loaded())
    return err
}

func (d *DBCheckpointer[C]) Clear(ctx context.Context) error {
    _, err := d.db.ExecContext(ctx,
        "DELETE FROM checkpoints WHERE job_id = ?", d.jobID)
    return err
}
```

### Redis Checkpointer

```go
type RedisCheckpointer[C comparable] struct {
    client *redis.Client
    key    string
    ttl    time.Duration
}

func (r *RedisCheckpointer[C]) Load(ctx context.Context) (C, *etl.Stats, error) {
    data, err := r.client.Get(ctx, r.key).Bytes()
    if errors.Is(err, redis.Nil) {
        var zero C
        return zero, nil, nil
    }
    if err != nil {
        return *new(C), nil, err
    }

    var cp struct {
        Cursor C     `json:"cursor"`
        Loaded int64 `json:"loaded"`
    }
    if err := json.Unmarshal(data, &cp); err != nil {
        return *new(C), nil, err
    }
    return cp.Cursor, nil, nil
}

func (r *RedisCheckpointer[C]) Save(ctx context.Context, cursor C, stats *etl.Stats) error {
    data, err := json.Marshal(map[string]any{
        "cursor": cursor,
        "loaded": stats.Loaded(),
    })
    if err != nil {
        return err
    }
    return r.client.Set(ctx, r.key, data, r.ttl).Err()
}

func (r *RedisCheckpointer[C]) Clear(ctx context.Context) error {
    return r.client.Del(ctx, r.key).Err()
}
```

## Full Example: Resumable Event Processing

```go
type EventProcessor struct {
    compose.Lifecycle
    db *sql.DB
}

func (j *EventProcessor) Seek(ctx context.Context, cursor int64) iter.Seq2[etl.SeekResult[Event, int64], error] {
    return func(yield func(etl.SeekResult[Event, int64], error) bool) {
        rows, err := j.db.QueryContext(ctx,
            "SELECT id, type, data FROM events WHERE id > ? ORDER BY id",
            cursor,
        )
        if err != nil {
            yield(etl.SeekResult[Event, int64]{}, err)
            return
        }
        defer rows.Close()

        for rows.Next() {
            var e Event
            if err := rows.Scan(&e.ID, &e.Type, &e.Data); err != nil {
                if !yield(etl.SeekResult[Event, int64]{}, err) {
                    return
                }
                continue
            }
            if !yield(etl.SeekResult[Event, int64]{Record: e, Cursor: e.ID}, nil) {
                return
            }
        }
    }
}

func (j *EventProcessor) Load(ctx context.Context, batch []Event) error {
    return processEvents(ctx, batch)
}

func main() {
    job := &EventProcessor{
        Lifecycle: *compose.LifecycleWithLog(slog.Default()),
        db:        db,
    }

    cp := &DBCheckpointer[int64]{db: db, jobID: "event-processor"}

    p := etl.Seek[Event, Event, int64](job,
        etl.WithBatchSize(200),
        etl.WithCheckpointer(cp),
        etl.WithCheckpointEvery(1000),
        etl.WithCheckpointInterval(time.Minute),
        etl.WithCheckpointRetrier(resilience.NewRetrier(
            resilience.WithMaxAttempts(3),
        )),
    )

    // Graceful shutdown on SIGINT
    ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
    defer cancel()

    if err := p.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
        log.Fatal(err)
    }
    // On interrupt: final checkpoint is saved automatically
    // On next run: resumes from last checkpoint
}
```
